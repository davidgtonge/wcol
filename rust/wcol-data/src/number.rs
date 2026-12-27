//! Numbers written as text, as DuckDB casts them: `12`, `-1_000.5`, `.5`, `1e3`. A number is read
//! where it lies, its digits walked and never copied.
//!
//! A CSV file's numbers have a reader of their own (`wcol-exec`'s `scan/csv/values.rs`), which takes
//! fewer spellings and gives the same values. By this one a query of a CSV took 2.0 times the
//! instructions for floats of 17 digits, walked here and then again by `str::parse`, 2.2% more for
//! short decimals and 1.2% more for integers.

/// `text` without the spaces, tabs and ends of line around it, which DuckDB's casts leave out.
pub fn trimmed(mut text: &[u8]) -> &[u8] {
    let space = |byte: &u8| matches!(byte, b' ' | b'\t'..=b'\r');
    while let [first, rest @ ..] = text {
        if !space(first) {
            break;
        }
        text = rest;
    }
    while let [rest @ .., last] = text {
        if !space(last) {
            break;
        }
        text = rest;
    }
    text
}

/// The integer `text` is, digits alone with or without a sign: none past an `i64`.
#[inline]
fn digits(text: &[u8]) -> Option<i64> {
    let (negative, digits) = signed(text);
    // 19 digits fit in a u64.
    if digits.is_empty() || digits.len() > 19 {
        return None;
    }
    let mut value = 0u64;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        value = value * 10 + u64::from(digit);
    }
    with_sign(negative, value)
}

/// The integer nearest the number `text` is, a half away from zero, by its digits: 2 of `1.5`
/// and 1 of `1.4999999999999999999`. Or of `0x1F` and `0b11`. None past an `i64`, as a number
/// divided by its exponent is if what is before its point is past one.
pub fn integer(text: &[u8]) -> Option<i64> {
    if let Some(value) = digits(text) {
        return Some(value);
    }
    match text {
        [b'0', b'x' | b'X', digits @ ..] => return based(digits, 16),
        [b'0', b'b' | b'B', digits @ ..] => return based(digits, 2),
        _ => {}
    }
    let number = decimal(text)?;
    let exponent = i64::from(i32::try_from(number.exponent).ok()?);
    let whole = |places: i64| {
        let mut digits = number.digits();
        let mut value = 0u64;
        let mut place = 0;
        while place < places {
            // Past the last digit, each place is ten times what is there: of zero, still zero.
            let digit = digits.next();
            if digit.is_none() && value == 0 {
                break;
            }
            let digit = u64::from(digit.unwrap_or(0));
            value = value.checked_mul(10)?.checked_add(digit)?;
            place += 1;
        }
        // The first digit left out alone says whether the rest is a half or more.
        let up = place == places && places >= 0 && digits.next().is_some_and(|digit| digit >= 5);
        Some((value, value.checked_add(u64::from(up))?))
    };
    let point = number.whole as i64;
    if exponent < 0 {
        with_sign(number.negative, whole(point)?.0)?;
    }
    with_sign(number.negative, whole(point + exponent)?.1)
}

/// The double nearest the number `text` is, its last bit even on a tie, or the infinity or NaN
/// it names.
pub fn double(text: &[u8]) -> Option<f64> {
    let Some(number) = decimal(text) else {
        let (negative, name) = signed(text);
        let named = |names: &[&str]| {
            (names.iter()).any(|other| name.eq_ignore_ascii_case(other.as_bytes()))
        };
        let value = match () {
            () if named(&["inf", "infinity"]) => f64::INFINITY,
            () if named(&["nan"]) => f64::NAN,
            () => return None,
        };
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
    /// Past every double, and every `i32`, where more digits write it.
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

/// The integer `digits` write in `base`, without a sign, a `_` between two of them.
fn based(digits: &[u8], base: u32) -> Option<i64> {
    let mut value = 0i64;
    let mut after_digit = false;
    for &byte in digits {
        match char::from(byte).to_digit(base) {
            Some(digit) => {
                value = (value.checked_mul(i64::from(base))?).checked_add(i64::from(digit))?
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
            let mut value = 0i64;
            for (at, &byte) in digits.iter().enumerate() {
                match byte.wrapping_sub(b'0') {
                    digit @ 0..=9 => value = (value * 10 + i64::from(digit)).min(1 << 40),
                    _ if byte == b'_' && between_digits(digits, at) => {}
                    _ => return None,
                }
            }
            match (digits.is_empty(), negative) {
                (true, _) => return None,
                (false, true) => -value,
                (false, false) => value,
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

    /// The power of ten its digits, as one integer, are multiplied by.
    fn scale(&self) -> i64 {
        self.exponent - self.fraction as i64
    }

    /// Its size as a double where one multiplication or division gives it: both its digits and
    /// the power of ten are doubles themselves, so it is rounded once.
    #[inline]
    fn short(&self) -> Option<f64> {
        const POWERS: [f64; 23] = [
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
            1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
        ];
        if self.significant > 15 {
            return None;
        }
        let digits = self.head as f64;
        let scale = self.scale();
        let power = *POWERS.get(usize::try_from(scale.unsigned_abs()).ok()?)?;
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
        // Enough bits under the point for the division, a digit taking under 4, and a double's.
        let mut under = 0;
        if scale < 0 {
            let words = (((-scale * 4 + 64) / 32) as usize).min(WORDS - number.held);
            number.words.copy_within(..number.held, words);
            number.words[..words].fill(0);
            number.held += words;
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
