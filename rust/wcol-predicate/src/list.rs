//! The numbers of an `IN`.

use std::hash::Hash;

use rustc_hash::FxHashSet;

/// An `IN`'s numbers, each once: few enough to compare with each in turn, or hashed.
#[derive(Clone, Debug)]
pub enum List<T> {
    Small(Vec<T>),
    Set(FxHashSet<T>),
}

impl<T: Copy + Ord + Hash> List<T> {
    pub(crate) fn of(values: impl IntoIterator<Item = T>) -> Self {
        let mut numbers: Vec<T> = values.into_iter().collect();
        numbers.sort_unstable();
        numbers.dedup();
        match numbers.len() {
            0..=8 => Self::Small(numbers),
            _ => Self::Set(numbers.into_iter().collect()),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    #[inline]
    pub(crate) fn holds(&self, v: T) -> bool {
        match self {
            Self::Small(values) => values.contains(&v),
            Self::Set(values) => values.contains(&v),
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = T> + '_ {
        let (small, set) = match self {
            Self::Small(values) => (Some(values), None),
            Self::Set(values) => (None, Some(values)),
        };
        let set = set.into_iter().flatten();
        small.into_iter().flatten().chain(set).copied()
    }

    /// Those of its numbers that pass `keep`.
    pub(crate) fn keeping(&self, keep: impl Fn(T) -> bool) -> Self {
        Self::of(self.iter().filter(|&v| keep(v)))
    }
}
