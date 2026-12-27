//! Numbers written as text, as DuckDB casts them: `12`, `-1_000.5`, `.5`, `1e3`. A number is read
//! where it lies, its digits walked and never copied. The spaces, tabs and ends of line around it
//! are left out.
//!
//! A CSV file's numbers have a reader of their own (`wcol-exec`'s `scan/csv/values.rs`), which takes
//! fewer spellings and gives the same values: a cast reads `007` and `+7`, which there make a
//! column text. By this one a query of a CSV took 2.0 times the
//! instructions for floats of 17 digits, walked here and then again by `str::parse`, 2.2% more for
//! short decimals and 1.2% more for integers.

fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t'..=b'\r')
}

/// `text` from its first byte that is no space, tab or end of line.
#[inline(never)]
fn after_spaces(mut text: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = text {
        if !is_space(*first) {
            break;
        }
        text = rest;
    }
    text
}

/// `text` up to its last such byte.
#[inline(never)]
fn before_spaces(mut text: &[u8]) -> &[u8] {
    while let [rest @ .., last] = text {
        if !is_space(*last) {
            break;
        }
        text = rest;
    }
    text
}

/// The integer nearest the number `text` is, a half away from zero, by its digits: 2 of `1.5`
/// and 1 of `1.4999999999999999999`. Or of `0x1F` and `0b11`, with no space after them. None past an `i64`, as a number
/// divided by its exponent is if what is before its point is past one, nor with an exponent past
/// an `i16`.
pub fn integer(text: &[u8]) -> Option<i64> {
    let text = after_spaces(text);
    match text {
        [b'0', b'x' | b'X', digits @ ..] => return based(digits, 16)?.try_into().ok(),
        [b'0', b'b' | b'B', digits @ ..] => return based(digits, 2)?.try_into().ok(),
        _ => {}
    }
    let number = decimal(before_spaces(text))?;
    if number.scale() == 0 && number.significant <= 19 {
        return with_sign(number.negative, number.head);
    }
    let exponent = i64::from(i16::try_from(number.exponent).ok()?);
    let point = number.whole as i64;
    if exponent < 0 {
        with_sign(number.negative, number.first(point)?.0)?;
    }
    with_sign(number.negative, number.first(point + exponent)?.1)
}

/// The double nearest the number `text` is, its last bit even on a tie, or the infinity or NaN
/// it names.
pub fn double(text: &[u8]) -> Option<f64> {
    let text = before_spaces(after_spaces(text));
    let Some(number) = decimal(text) else {
        let (negative, name) = signed(text);
        const NAMES: [(&str, f64); 3] = [
            ("inf", f64::INFINITY),
            ("infinity", f64::INFINITY),
            ("nan", f64::NAN),
        ];
        let mut names = NAMES.iter();
        let (_, value) = *names.find(|(own, _)| name.eq_ignore_ascii_case(own.as_bytes()))?;
        return Some(if negative { -value } else { value });
    };
    let value = match number.short() {
        Some(value) => value,
        // Rust's parser is the faster, but its tables are some 16 KB gzipped, and a `_` is
        // Rust's no part of a number. Both round exactly.
        None if cfg!(target_family = "wasm") || text.contains(&b'_') => number.divided(),
        None => return std::str::from_utf8(text).ok()?.parse().ok(),
    };
    Some(if number.negative { -value } else { value })
}

/// A number as written: its digits, those before its point and after, times 10^`exponent`.
struct Decimal<'t> {
    negative: bool,
    /// Its digits, with their point and each `_` between two.
    written: &'t [u8],
    /// How many digits are before the point, and after it.
    whole: usize,
    fraction: usize,
    /// The first 19 digits from the first that is not 0, and how many there are from it.
    head: u64,
    significant: usize,
    /// Past every double, and every `i16`, where more digits write it.
    exponent: i64,
}

fn signed(text: &[u8]) -> (bool, &[u8]) {
    match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        rest => (false, rest),
    }
}

fn with_sign(negative: bool, value: u64) -> Option<i64> {
    match negative {
        false => i64::try_from(value).ok(),
        true => 0i64.checked_sub_unsigned(value),
    }
}

/// The integer `digits` write in `base`, without a sign, a `_` between two of them: past a `u64`,
/// its most.
fn based(digits: &[u8], base: u32) -> Option<u64> {
    let mut value = 0u64;
    let mut after_digit = false;
    for &byte in digits {
        match char::from(byte).to_digit(base) {
            Some(digit) => {
                value = value
                    .saturating_mul(u64::from(base))
                    .saturating_add(u64::from(digit))
            }
            None if byte == b'_' && after_digit => {}
            None => return None,
        }
        after_digit = byte != b'_';
    }
    after_digit.then_some(value)
}

/// The number `text` is: `[+-] digits [. [digits]] [e [+-] digits]` or `[+-] . digits ...`, a `_`
/// between two digits.
fn decimal(text: &[u8]) -> Option<Decimal<'_>> {
    let (negative, unsigned) = signed(text);
    let mut number = Decimal {
        negative,
        written: unsigned,
        whole: 0,
        fraction: 0,
        head: 0,
        significant: 0,
        exponent: 0,
    };
    let mut point = false;
    let mut at = 0;
    while let Some(&byte) = unsigned.get(at) {
        let digit = byte.wrapping_sub(b'0');
        if digit <= 9 {
            if number.significant < 19 {
                number.head = number.head * 10 + u64::from(digit);
            }
            number.significant += usize::from(number.significant > 0 || digit > 0);
            match point {
                false => number.whole += 1,
                true => number.fraction += 1,
            }
        } else if byte == b'.' && !point {
            point = true;
        } else if !(byte == b'_' && between_digits(unsigned, at)) {
            break;
        }
        at += 1;
    }
    if number.whole + number.fraction == 0 {
        return None;
    }
    let rest;
    (number.written, rest) = unsigned.split_at(at);
    number.exponent = match rest {
        [] => 0,
        [b'e' | b'E', exponent @ ..] => {
            let (negative, digits) = signed(exponent);
            let size = based(digits, 10)?.min(1 << 40) as i64;
            match negative {
                true => -size,
                false => size,
            }
        }
        _ => return None,
    };
    Some(number)
}

fn between_digits(text: &[u8], at: usize) -> bool {
    let digit = |at: Option<usize>| {
        at.and_then(|at| text.get(at))
            .is_some_and(u8::is_ascii_digit)
    };
    digit(at.checked_sub(1)) && digit(Some(at + 1))
}

/// The words of [`Decimal::divided`]'s number: 800 digits are 84 of them, and dividing by the
/// most it does, 10^1130 of a subnormal's 800 digits, takes 119 more under the point.
const WORDS: usize = 224;
/// The digits it reads. A tie between two doubles has at most 768, so of more only whether any
/// is not 0 matters.
const DIGITS: usize = 800;

impl Decimal<'_> {
    fn digits(&self) -> impl Iterator<Item = u8> + '_ {
        (self.written.iter())
            .map(|byte| byte.wrapping_sub(b'0'))
            .filter(|digit| *digit <= 9)
    }

    /// The integer its first `places` digits are, and that rounded by the next, a half up.
    #[inline(never)]
    fn first(&self, places: i64) -> Option<(u64, u64)> {
        let mut digits = self.digits();
        let mut value = 0u64;
        let mut place = 0;
        while place < places {
            // Past the last digit, each place is ten times what is there: of zero, still zero.
            let digit = digits.next();
            if digit.is_none() && value == 0 {
                break;
            }
            value = (value.checked_mul(10)?).checked_add(u64::from(digit.unwrap_or(0)))?;
            place += 1;
        }
        // The first digit left out alone says whether the rest is a half or more.
        let up = place == places && places >= 0 && digits.next().is_some_and(|digit| digit >= 5);
        Some((value, value.checked_add(u64::from(up))?))
    }

    /// The power of ten its digits, as one integer, are multiplied by.
    fn scale(&self) -> i64 {
        self.exponent - self.fraction as i64
    }

    /// Its size as a double where one multiplication or division gives it: both its digits and
    /// the power of ten are doubles themselves, so it is rounded once.
    #[inline]
    fn short(&self) -> Option<f64> {
        let scale = self.scale();
        if self.significant > 15 || !(-22..=22).contains(&scale) {
            return None;
        }
        let digits = self.head as f64;
        // Each product on the way is a double itself, so this is exact.
        let power = (0..scale.abs()).fold(1.0, |power, _| power * 10.0);
        Some(if scale < 0 {
            digits / power
        } else {
            digits * power
        })
    }

    /// Its size as a double by long division in a fixed buffer: its digits as an integer, over a
    /// power of ten, and what is left of them only as whether anything is.
    #[cold]
    #[inline(never)]
    fn divided(&self) -> f64 {
        // Where its first digit stands says it is past every double, or under half the least.
        let magnitude = self.scale() + self.significant as i64;
        if self.significant == 0 || magnitude < -330 {
            return 0.0;
        }
        if magnitude > 310 {
            return f64::INFINITY;
        }
        let mut number = Words {
            words: [0; WORDS],
            held: 0,
        };
        let mut left = false;
        let significant = self.digits().skip_while(|digit| *digit == 0);
        for (at, digit) in significant.enumerate() {
            match at < DIGITS {
                true => number.times_plus(10, u32::from(digit)),
                false => left |= digit != 0,
            }
        }
        let mut scale = self.scale() + self.significant.saturating_sub(DIGITS) as i64;
        while scale > 0 {
            let by = scale.min(9);
            number.times_plus(10u32.pow(by as u32), 0);
            scale -= by;
        }
        // At least 64 bits under the point more than the division takes, a digit under 4 of
        // them: a double's 53, and the one that rounds it.
        let mut under = 0;
        if scale < 0 {
            let words = ((-scale * 4 + 64) as usize)
                .div_ceil(32)
                .min(WORDS - number.held);
            for _ in 0..words * 2 {
                number.times_plus(1 << 16, 0);
            }
            under = words as i32 * 32;
        }
        while scale < 0 {
            let by = scale.max(-9);
            left |= number.divide(10u32.pow(-by as u32));
            scale -= by;
        }
        number.rounded(under, left)
    }
}

/// An integer, its lowest word first.
struct Words {
    words: [u32; WORDS],
    /// How many words from the lowest may not be 0.
    held: usize,
}

impl Words {
    #[inline(never)]
    fn times_plus(&mut self, by: u32, add: u32) {
        let mut carry = u64::from(add);
        for word in self.words.iter_mut().take(self.held) {
            let value = u64::from(*word) * u64::from(by) + carry;
            *word = value as u32;
            carry = value >> 32;
        }
        if carry != 0 {
            if let Some(word) = self.words.get_mut(self.held) {
                *word = carry as u32;
                self.held += 1;
            }
        }
    }

    /// Divide it, and whether anything was left.
    fn divide(&mut self, by: u32) -> bool {
        let mut rest = 0;
        for word in self.words.iter_mut().take(self.held).rev() {
            let value = (rest << 32) | u64::from(*word);
            *word = (value / u64::from(by)) as u32;
            rest = value % u64::from(by);
        }
        rest != 0
    }

    fn bit(&self, at: i32) -> bool {
        let word = usize::try_from(at / 32)
            .ok()
            .and_then(|at| self.words.get(at));
        at >= 0 && word.is_some_and(|word| (word >> (at % 32)) & 1 != 0)
    }

    /// The double nearest it over 2^`under`, where `left` says it is a little more.
    fn rounded(&self, under: i32, left: bool) -> f64 {
        let Some(top) = self.words.iter().rposition(|&word| word != 0) else {
            return 0.0;
        };
        let bits = (top as i32 + 1) * 32 - self.words[top].leading_zeros() as i32;
        // The lowest bit it keeps: of 53, or of fewer under the least normal double.
        let lowest = (bits - 53).max(under - 1074);
        let mut kept = 0u64;
        for at in (lowest..bits).rev() {
            kept = (kept << 1) | u64::from(self.bit(at));
        }
        let half = self.bit(lowest - 1);
        let more = left || (0..lowest - 1).any(|at| self.bit(at));
        kept += u64::from(half && (more || kept & 1 == 1));
        // A double's bits count up through its exponents: one more than the most a mantissa
        // holds is the next one's least, and past the last exponent is an infinity.
        let exponent = lowest - under + 1074;
        match exponent >= 2046 {
            true => f64::INFINITY,
            false => f64::from_bits(((exponent as u64) << 52) + kept),
        }
    }
}

#[cfg(test)]
mod tests;
