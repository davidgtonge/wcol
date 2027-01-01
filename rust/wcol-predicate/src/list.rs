//! The numbers of an `IN`.

use rustc_hash::FxHashSet;

/// An `IN`'s numbers, each once, which [`crate::IntPred::excludes`] counts on. A float is
/// listed by the bits of its key.
#[derive(Clone, Debug)]
pub struct List(Numbers);

/// Few enough to compare with each in turn; a bit for each number of a range they are dense in,
/// as keys counted from one are; or hashed.
#[derive(Clone, Debug)]
enum Numbers {
    Few(Vec<i64>),
    Bits(Bits),
    Hashed(FxHashSet<i64>),
}

/// The numbers `least + i` for each bit `i` that is set.
#[derive(Clone, Debug)]
pub(crate) struct Bits {
    least: i64,
    words: Vec<u64>,
}

/// The most numbers a list compares with each in turn.
pub(crate) const FEW: usize = 8;
/// The most bytes a number that [`Bits`] take, no more than a hash table's, past
/// [`BITS_BYTES`].
const BITS_NUMBER_BYTES: usize = 16;
/// The bytes [`Bits`] may take however few their numbers: a cache holds them, and testing one
/// costs less than hashing.
pub(crate) const BITS_BYTES: usize = 128 << 10;

impl Bits {
    /// `numbers`, more than none, unless they are too sparse.
    fn of(numbers: &[i64]) -> Option<Self> {
        let (least, most) = (*numbers.iter().min()?, *numbers.iter().max()?);
        let span = most.abs_diff(least);
        let most_bytes = BITS_BYTES.max(numbers.len().saturating_mul(BITS_NUMBER_BYTES));
        if span / 8 >= most_bytes as u64 {
            return None;
        }
        let mut words = vec![0; span as usize / 64 + 1];
        for number in numbers {
            let bit = number.abs_diff(least);
            words[bit as usize / 64] |= 1 << (bit % 64);
        }
        Some(Self { least, words })
    }

    /// Whether `v` is one of them, without a branch that goes by `v` if it lies in their range.
    #[inline(always)]
    pub(crate) fn holds(&self, v: i64) -> bool {
        let bit = v.wrapping_sub(self.least) as u64;
        let word = usize::try_from(bit / 64)
            .ok()
            .and_then(|at| self.words.get(at));
        word.is_some_and(|word| word >> (bit % 64) & 1 == 1)
    }

    fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        let bits = |word: u64| (0..64).filter(move |bit| word >> bit & 1 == 1);
        (self.words.iter().zip(0..))
            .flat_map(move |(&word, at)| bits(word).map(move |bit| self.least + (at * 64 + bit)))
    }
}

impl List {
    pub fn of(numbers: impl IntoIterator<Item = i64>) -> Self {
        let mut numbers: Vec<i64> = numbers.into_iter().collect();
        if numbers.len() > FEW {
            if let Some(bits) = Bits::of(&numbers) {
                return Self(Numbers::Bits(bits));
            }
        }
        numbers.sort_unstable();
        numbers.dedup();
        Self(match numbers.len() {
            0..=FEW => Numbers::Few(numbers),
            _ => Numbers::Hashed(numbers.into_iter().collect()),
        })
    }

    pub(crate) fn len(&self) -> usize {
        match &self.0 {
            Numbers::Few(numbers) => numbers.len(),
            Numbers::Bits(bits) => bits.words.iter().map(|w| w.count_ones() as usize).sum(),
            Numbers::Hashed(numbers) => numbers.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Its numbers as bits, where it holds them so: a test without a branch.
    #[inline]
    pub(crate) fn bits(&self) -> Option<&Bits> {
        match &self.0 {
            Numbers::Bits(bits) => Some(bits),
            Numbers::Few(_) | Numbers::Hashed(_) => None,
        }
    }

    #[inline]
    pub(crate) fn holds(&self, v: i64) -> bool {
        match &self.0 {
            Numbers::Few(numbers) => numbers.contains(&v),
            Numbers::Bits(bits) => bits.holds(v),
            Numbers::Hashed(numbers) => numbers.contains(&v),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        let (few, bits, hashed) = match &self.0 {
            Numbers::Few(numbers) => (Some(numbers), None, None),
            Numbers::Bits(bits) => (None, Some(bits), None),
            Numbers::Hashed(numbers) => (None, None, Some(numbers)),
        };
        let listed = few.into_iter().flatten();
        let hashed = hashed.into_iter().flatten();
        (listed.chain(hashed).copied()).chain(bits.into_iter().flat_map(Bits::iter))
    }

    /// Those of its numbers that pass `keep`.
    pub(crate) fn keeping(&self, keep: impl Fn(i64) -> bool) -> Self {
        Self::of(self.iter().filter(|&v| keep(v)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// However it holds them, a list holds each of its numbers once, however often it was given,
    /// and no other.
    #[test]
    fn a_list_holds_each_number_once() {
        let far = BITS_BYTES as i64 * 8;
        let few = vec![3, 1, 3, 3];
        let dense: Vec<i64> = (-70..70).step_by(3).chain([-70, 69]).collect();
        let widest = (0..9).chain([far - 1]).collect();
        let sparse = (0..9).chain([far]).collect();
        let ends = (0..9).chain([i64::MIN, i64::MAX]).collect();
        for (given, bits) in [
            (few, false),
            (dense, true),
            (widest, true),
            (sparse, false),
            (ends, false),
        ] {
            let list = List::of(given.iter().copied());
            assert_eq!(list.bits().is_some(), bits, "{given:?}");
            let mut numbers = given.clone();
            numbers.sort_unstable();
            numbers.dedup();
            let mut listed: Vec<i64> = list.iter().collect();
            listed.sort_unstable();
            assert_eq!(listed, numbers);
            assert_eq!(list.len(), numbers.len());
            let near = numbers
                .iter()
                .flat_map(|&v| [v.wrapping_sub(1), v, v.wrapping_add(1)]);
            for v in near.chain([i64::MIN, 0, i64::MAX]) {
                assert_eq!(list.holds(v), numbers.contains(&v), "{v} of {given:?}");
            }
            let small: Vec<i64> = numbers.iter().copied().filter(|&v| v < 3).collect();
            let mut kept: Vec<i64> = list.keeping(|v| v < 3).iter().collect();
            kept.sort_unstable();
            assert_eq!(kept, small);
        }
    }
}
