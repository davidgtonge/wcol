//! The numbers of an `IN`.

use std::hash::Hash;

use rustc_hash::FxHashSet;

/// An `IN`'s numbers, each once, which [`crate::IntPred::excludes`] counts on.
#[derive(Clone, Debug)]
pub struct List<T>(Numbers<T>);

/// Few enough to compare with each in turn, or hashed.
#[derive(Clone, Debug)]
enum Numbers<T> {
    Small(Vec<T>),
    Set(FxHashSet<T>),
}

impl<T: Copy + Ord + Hash> List<T> {
    pub fn of(values: impl IntoIterator<Item = T>) -> Self {
        let mut numbers: Vec<T> = values.into_iter().collect();
        numbers.sort_unstable();
        numbers.dedup();
        Self(match numbers.len() {
            0..=8 => Numbers::Small(numbers),
            _ => Numbers::Set(numbers.into_iter().collect()),
        })
    }

    pub(crate) fn len(&self) -> usize {
        match &self.0 {
            Numbers::Small(values) => values.len(),
            Numbers::Set(values) => values.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn holds(&self, v: T) -> bool {
        match &self.0 {
            Numbers::Small(values) => values.contains(&v),
            Numbers::Set(values) => values.contains(&v),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = T> + '_ {
        let (small, set) = match &self.0 {
            Numbers::Small(values) => (Some(values), None),
            Numbers::Set(values) => (None, Some(values)),
        };
        let set = set.into_iter().flatten();
        small.into_iter().flatten().chain(set).copied()
    }

    /// Those of its numbers that pass `keep`.
    pub(crate) fn keeping(&self, keep: impl Fn(T) -> bool) -> Self {
        Self::of(self.iter().filter(|&v| keep(v)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Few or many, a list holds each of its numbers once, however often it was given.
    #[test]
    fn a_list_holds_each_number_once() {
        let few = List::of([3, 1, 3, 3]);
        let many = List::of((0..12).chain(0..12));
        assert!(matches!(few.0, Numbers::Small(_)) && matches!(many.0, Numbers::Set(_)));
        assert_eq!([few.iter().count(), many.iter().count()], [2, 12]);
        assert_eq!([few.len(), many.len()], [2, 12]);
        assert!(few.holds(3) && !few.holds(2) && many.holds(11) && !many.holds(12));
        assert_eq!(
            many.keeping(|v| v < 3).iter().collect::<Vec<_>>(),
            [0, 1, 2]
        );
    }
}
