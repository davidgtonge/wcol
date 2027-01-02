//! The numbers of an `IN`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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

/// The numbers `least + i` for each bit `i` that is set. A clone shares them, so that a set is held
/// once however many scans test for it, and scans may add to it together ([`Bits::add`]), each
/// before any that tests for it opens.
#[derive(Clone, Debug)]
pub struct Bits {
    pub least: i64,
    words: Arc<[AtomicU64]>,
}

impl PartialEq for Bits {
    fn eq(&self, other: &Self) -> bool {
        self.least == other.least && self.words().eq(other.words())
    }
}

impl Eq for Bits {}

/// The most numbers a list compares with each in turn.
pub(crate) const FEW: usize = 8;
/// The most bytes a number that [`Bits`] take, no more than a hash table's, past
/// [`BITS_BYTES`].
const BITS_NUMBER_BYTES: usize = 16;
/// The bytes [`Bits`] may take however few their numbers: a cache holds them, and testing one
/// costs less than hashing.
pub(crate) const BITS_BYTES: usize = 128 << 10;

impl Bits {
    /// Of no number.
    pub fn none() -> Self {
        Self::within_span(0, 0)
    }

    /// Of none yet of the `span` numbers from `least` on, the only ones it can hold. Made where it
    /// is shared from: a copy would hold them twice.
    pub fn within_span(least: i64, span: u64) -> Self {
        let words = (0..span.div_ceil(64)).map(|_| AtomicU64::new(0));
        Self {
            least,
            words: words.collect(),
        }
    }

    /// Those whose bits the `count` words that `next` gives have, from `least` on.
    pub fn read<E>(
        least: i64,
        count: usize,
        mut next: impl FnMut() -> Result<u64, E>,
    ) -> Result<Self, E> {
        let bits = Self::within_span(least, count as u64 * 64);
        for word in bits.words.iter() {
            word.store(next()?, Ordering::Relaxed);
        }
        Ok(bits)
    }

    /// Each 64 of them, in order.
    pub fn words(&self) -> impl ExactSizeIterator<Item = u64> + Clone + '_ {
        self.words.iter().map(|word| word.load(Ordering::Relaxed))
    }

    /// Word `at` of [`Self::words`].
    #[inline(always)]
    pub fn word(&self, at: usize) -> Option<u64> {
        Some(self.words.get(at)?.load(Ordering::Relaxed))
    }

    /// Whether the other holds its numbers in the same place.
    pub fn place(&self) -> *const () {
        self.words.as_ptr().cast()
    }

    /// Add `v`, if it lies where a bit is its own: in every clone.
    #[inline(always)]
    pub fn add(&self, v: i64) {
        let bit = v.wrapping_sub(self.least) as u64;
        let word = usize::try_from(bit / 64).ok();
        let Some(word) = word.and_then(|at| self.words.get(at)) else {
            return;
        };
        let own = 1 << (bit % 64);
        // Most are there already where many rows share a key, and a load is shared by all threads.
        if word.load(Ordering::Relaxed) & own == 0 {
            word.fetch_or(own, Ordering::Relaxed);
        }
    }

    /// `numbers`, more than none, where they lie close enough for `most_bytes` to hold them.
    pub fn of(numbers: impl Iterator<Item = i64> + Clone, most_bytes: usize) -> Option<Self> {
        let (least, most) = (numbers.clone().min()?, numbers.clone().max()?);
        let span = most.abs_diff(least);
        if span / 8 >= most_bytes as u64 {
            return None;
        }
        let bits = Self::within_span(least, span + 1);
        numbers.for_each(|number| bits.add(number));
        Some(bits)
    }

    /// Of the `span` numbers from `least` on, those whose bits `words` have, each 32 of them and how
    /// many such are before those: of some more than once, all that any has.
    pub fn joined(
        least: i64,
        span: u64,
        mut words: impl Iterator<Item = (u32, u32)>,
    ) -> Option<Self> {
        let joined = Self::within_span(least, span);
        words.try_for_each(|(at, bits)| {
            let word = joined.words.get(at as usize / 2)?;
            word.fetch_or(u64::from(bits) << (at % 2 * 32), Ordering::Relaxed);
            Some(())
        })?;
        Some(joined)
    }

    /// What they hold.
    pub fn bytes(&self) -> usize {
        size_of_val(&*self.words)
    }

    /// How many numbers they are.
    pub fn count(&self) -> usize {
        self.words().map(|w| w.count_ones() as usize).sum()
    }

    /// How many of them lie within `min..=max`.
    pub fn count_within(&self, min: i64, max: i64) -> usize {
        let words = self.within(min, max);
        words.map(|word| word.count_ones() as usize).sum()
    }

    /// Whether any of them lies within `min..=max`.
    pub(crate) fn any_within(&self, min: i64, max: i64) -> bool {
        self.within(min, max).any(|word| word != 0)
    }

    /// The words that hold those within `min..=max`, without the bits of any others.
    fn within(&self, min: i64, max: i64) -> impl Iterator<Item = u64> + '_ {
        let end = self.words.len() as u64 * 64;
        // Past its words where `max` is before the least of them: no bit is before it.
        let first = min.max(self.least).abs_diff(self.least).min(end);
        let past = match max.checked_sub(self.least) {
            Some(last) if last < 0 => 0,
            Some(last) => (last as u64 + 1).min(end),
            None if max < self.least => 0,
            None => end,
        };
        let from = first as usize / 64;
        let words = &self.words[from..(past.div_ceil(64) as usize).max(from)];
        (words.iter().zip(from as u64..)).map(move |(word, at)| {
            let word = word.load(Ordering::Relaxed);
            let low = first.saturating_sub(at * 64);
            let high = ((at + 1) * 64).saturating_sub(past);
            word & (u64::MAX << low) & (u64::MAX >> high)
        })
    }

    /// Whether `v` is one of them, without a branch that goes by `v` if it lies in their range.
    #[inline(always)]
    pub(crate) fn holds(&self, v: i64) -> bool {
        let bit = v.wrapping_sub(self.least) as u64;
        let word = usize::try_from(bit / 64)
            .ok()
            .and_then(|at| self.word(at));
        word.is_some_and(|word| word >> (bit % 64) & 1 == 1)
    }

    fn iter(&self) -> impl Iterator<Item = i64> + '_ {
        let bits = |word: u64| (0..64).filter(move |bit| word >> bit & 1 == 1);
        (self.words().zip(0..))
            .flat_map(move |(word, at)| bits(word).map(move |bit| self.least + (at * 64 + bit)))
    }
}

impl From<Bits> for List {
    fn from(bits: Bits) -> Self {
        Self(Numbers::Bits(bits))
    }
}

impl List {
    pub fn of(numbers: impl IntoIterator<Item = i64>) -> Self {
        let mut numbers: Vec<i64> = numbers.into_iter().collect();
        if numbers.len() > FEW {
            let most_bytes = BITS_BYTES.max(numbers.len().saturating_mul(BITS_NUMBER_BYTES));
            if let Some(bits) = Bits::of(numbers.iter().copied(), most_bytes) {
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
            Numbers::Bits(bits) => bits.count(),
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

    /// Those of its numbers that pass `keep`; `None` of a set that is held once for every scan, as
    /// each would copy it.
    pub(crate) fn keeping(&self, keep: impl Fn(i64) -> bool) -> Option<Self> {
        match &self.0 {
            Numbers::Bits(bits) if bits.bytes() > BITS_BYTES => None,
            _ => Some(Self::of(self.iter().filter(|&v| keep(v)))),
        }
    }

    /// Whether any of its numbers lies within `min..=max`.
    pub(crate) fn any_within(&self, min: i64, max: i64) -> bool {
        match &self.0 {
            Numbers::Bits(bits) => bits.any_within(min, max),
            _ => self.iter().any(|v| (min..=max).contains(&v)),
        }
    }

    /// How many of its numbers lie within `min..=max`.
    pub(crate) fn count_within(&self, min: i64, max: i64) -> usize {
        match &self.0 {
            Numbers::Bits(bits) => bits.count_within(min, max),
            _ => self.iter().filter(|v| (min..=max).contains(v)).count(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bits hold what they are given, whatever its sign and wherever it lies, and a clone is the
    /// same ones.
    #[test]
    fn bits_hold_numbers_near_each_other_wherever_they_lie() {
        for least in [i64::MIN, -65, 0, i64::MAX - 130] {
            let numbers = [0, 1, 63, 64, 130].map(|i| least + i);
            let bits = Bits::of(numbers.into_iter(), 24).expect("131 bits in three words");
            assert_eq!((bits.bytes(), bits.count()), (24, 5));
            assert!(bits.iter().eq(numbers));
            assert!(Arc::ptr_eq(&bits.words, &bits.clone().words));
            assert_eq!(Bits::of(numbers.into_iter(), 16), None);
        }
        let far = [i64::MIN, i64::MAX];
        assert_eq!(Bits::of(far.into_iter(), 1 << 20), None);
        assert_eq!(Bits::of(std::iter::empty(), 1), None);
    }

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
            let ends: Vec<i64> = near.chain([i64::MIN, 0, i64::MAX]).collect();
            for &v in &ends {
                assert_eq!(list.holds(v), numbers.contains(&v), "{v} of {given:?}");
            }
            for &min in &ends {
                for &max in &ends {
                    let within = numbers.iter().filter(|&&v| min <= v && v <= max).count();
                    let found = (list.count_within(min, max), list.any_within(min, max));
                    assert_eq!(found, (within, within > 0), "{min}..={max} of {given:?}");
                }
            }
            let small: Vec<i64> = numbers.iter().copied().filter(|&v| v < 3).collect();
            match list.keeping(|v| v < 3) {
                None => assert!(bits),
                Some(list) => {
                    let mut kept: Vec<i64> = list.iter().collect();
                    kept.sort_unstable();
                    assert_eq!(kept, small);
                }
            }
        }
    }
}
