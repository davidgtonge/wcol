//! Few keys, as a batch's columns of flags make: its dictionaries' ids number them, so a run
//! finds its key by number, and a segment writes, hashes and looks up each key once for all the
//! runs that have it.
//!
//! Only where every key part has a dictionary, and they make at most [`FEW`] keys: a number then
//! needs no hash, and nothing outlives a segment. A cache of any dictionaries' ids was deleted
//! (`46b3a0174`), as it cost more to probe than a key to write.

use wcol_data::WcolColumn;

use super::Columns;

/// The most numbers a batch's keys take for its runs to find theirs by number: the map from one
/// to the other then stays in a first-level cache.
pub(super) const FEW: usize = 4096;

/// How many numbers the keys of a batch of `columns` take, when its `parts` key parts make few:
/// at most `most`.
pub(super) fn numbers(columns: Columns<'_, '_>, parts: usize, most: usize) -> Option<usize> {
    (0..parts).try_fold(1usize, |numbers, p| match columns.key(p) {
        WcolColumn::DictId { dictionary, .. } => numbers
            .checked_mul(dictionary.as_entries().len() + 1)
            .filter(|&numbers| numbers <= most),
        _ => None,
    })
}

/// The number of `row`'s key, of few ([`numbers`]): a digit a part, NULL's 0 and an id's the one
/// past it.
pub(super) fn number(columns: Columns<'_, '_>, parts: usize, row: usize) -> usize {
    (0..parts).fold(0, |number, p| match *columns.key(p) {
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => {
            let digit = match present[row] {
                0 => 0,
                _ => ids[row] as usize + 1,
            };
            number * (dictionary.as_entries().len() + 1) + digit
        }
        _ => unreachable!("few keys' parts have dictionaries"),
    })
}
