//! The adaptive aggregation bypass: a table whose fillings combine almost nothing stops looking
//! rows' keys up. A reducer's receiving table and a scan's combiner each have their own.
//!
//! A filling of the table, from empty to spilled or flushed, finds each row's group by key
//! ([`Find::ByKey`]), counting the bytes its rows brought and those of the rows that found a
//! group, which its spill or its frames so did not carry. A saving under one byte in its
//! table's threshold ([`RECEIVING`], `combine::COMBINING`) has the next [`APPENDED`] fillings
//! take each row as a group of its own ([`Find::Append`]): they skip the probe every new key
//! starts with, and send their rows on as they came, which the partitions' rebuild, or the
//! reducers, combine. The filling after them finds groups by key again, and measures.
//!
//! Bytes count, not rows: a repeated long key saves more than a repeated short one. A row's
//! bytes are its key's and [`fixed`]'s, its sketches aside. A filling's rows meet only that
//! filling's groups, so it measures what finding groups saves at the table's size, however
//! often keys repeat across the whole input.
//!
//! An appending table holds a key in as many groups as it came, so it must spill rather than
//! output: only a reducer that has spilled appends, and such a reducer spills every table it
//! receives into. A combiner's frames are partials, which may repeat a key.
//!
//! A reducer's first filling does not wait to be full ([`ends_early`]). A table of keys that
//! mostly come once grows past the cache only to spill, and every key then goes into a table
//! twice: that filling ends at [`EARLY`] groups, and the next [`APPENDED`] append at that size.
//! Each key is then looked up once, in its partition's rebuild, whose table is small. How often
//! keys repeat over the whole input is not known by then, so this happens once a reducer: the
//! fillings after those find groups by key in a table that grows, and what was appended is a
//! few times the groups a table would have held.

use crate::table::Find;

/// A reducer's receiving filling that saves under one byte in this many has the next fillings
/// append: 1%. What it appends it spills, and a rebuild combines it again.
pub(crate) const RECEIVING: u64 = 100;

/// Fillings appended before one finds groups by key again.
const APPENDED: u32 = 8;

/// The groups at which a reducer's first filling may end, and those appended after it: a table
/// this large, its index aside, is under a megabyte of narrow groups.
const EARLY: usize = 24_576;

/// A first filling that at [`EARLY`] groups has saved under one byte in this many ends there:
/// keys drawn evenly then repeat so rarely only when there are over four times [`EARLY`].
const EARLY_SAVES_UNDER: u64 = 8;

/// How a filling of the receiving table takes rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Intake {
    /// By key: the bytes its rows brought, and those of the rows that found a group.
    ByKey { brought: u64, saved: u64 },
    /// Appended, as are this many fillings after it.
    Append { more: u32 },
}

impl Intake {
    pub(crate) const FIRST: Intake = Intake::ByKey {
        brought: 0,
        saved: 0,
    };

    pub(crate) fn find(self) -> Find {
        match self {
            Intake::ByKey { .. } => Find::ByKey,
            Intake::Append { .. } => Find::Append,
        }
    }
}

/// The intake of the filling after `filled`, by a table that appends when a filling saves under
/// one byte in `saves_under`.
pub(crate) fn next(filled: Intake, saves_under: u64) -> Intake {
    match filled {
        Intake::ByKey { brought, saved } if saved.saturating_mul(saves_under) < brought => {
            Intake::Append { more: APPENDED - 1 }
        }
        Intake::Append { more } if more > 0 => Intake::Append { more: more - 1 },
        Intake::ByKey { .. } | Intake::Append { .. } => Intake::FIRST,
    }
}

/// What a receiving table of `groups` that `filled` takes, when it asks to grow, spills as
/// instead: its `first` filling, when it saved little so far, and each filling appended. `None`
/// when it grows.
pub(crate) fn ends_early(filled: Intake, groups: usize, first: bool) -> Option<Intake> {
    match filled {
        _ if groups < EARLY => None,
        Intake::ByKey { brought, saved } => (first
            && saved.saturating_mul(EARLY_SAVES_UNDER) < brought)
            .then_some(Intake::Append { more: APPENDED }),
        Intake::Append { .. } => Some(filled),
    }
}

/// A row's bytes besides its key's: its hash and its partial's `row_words`.
pub(crate) fn fixed(row_words: usize) -> u64 {
    8 * (1 + row_words as u64)
}

/// The bytes rows brought, and those of the rows that found a group: row `i` took group
/// `ids[i]` and its key ended at `key_ends[i + 1]`, from `key_ends[0]`. Groups are inserted in
/// row order from `before`, the groups the table held, so a row found a group unless its id is
/// the next new one.
pub(crate) fn took(key_ends: &[u32], ids: &[u32], before: usize, fixed: u64) -> (u64, u64) {
    let rows = ids.len();
    let brought = u64::from(key_ends[rows] - key_ends[0]) + rows as u64 * fixed;
    // Ids are below `u32::MAX` ([`crate::table::bytes_for`]).
    let (mut new, mut saved) = (before as u32, 0);
    for (i, &id) in ids.iter().enumerate() {
        match id == new {
            true => new += 1,
            false => saved += u64::from(key_ends[i + 1] - key_ends[i]) + fixed,
        }
    }
    (brought, saved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_filling_saving_under_one_percent_appends_the_next_eight_then_measures_again() {
        let by_key = |brought, saved| Intake::ByKey { brought, saved };
        let mut i = next(by_key(10_000, 99), RECEIVING);
        let mut appended = 0;
        while i.find() == Find::Append {
            appended += 1;
            i = next(i, RECEIVING);
        }
        assert_eq!((appended, i), (APPENDED, Intake::FIRST));
        assert_eq!(next(by_key(10_000, 100), RECEIVING), Intake::FIRST);
        assert_eq!(next(Intake::FIRST, RECEIVING), Intake::FIRST);
        // Another threshold: a tenth.
        assert_eq!(next(by_key(10_000, 999), 10).find(), Find::Append);
        assert_eq!(next(by_key(10_000, 1_000), 10), Intake::FIRST);
    }

    #[test]
    fn a_first_filling_that_saves_little_ends_early_and_the_next_eight_append_at_its_size() {
        let by_key = |saved| Intake::ByKey {
            brought: 8_000,
            saved,
        };
        assert_eq!(ends_early(by_key(0), EARLY - 1, true), None);
        assert_eq!(ends_early(by_key(1_000), EARLY, true), None);
        assert_eq!(ends_early(by_key(0), EARLY, false), None);
        let mut i = ends_early(by_key(999), EARLY, true).expect("it ends");
        for _ in 0..APPENDED {
            i = next(i, RECEIVING);
            assert_eq!(ends_early(i, EARLY, false), Some(i));
        }
        assert_eq!(next(i, RECEIVING), Intake::FIRST);
    }

    #[test]
    fn a_row_saves_its_bytes_when_it_finds_a_group_held_or_inserted_by_an_earlier_row() {
        // Keys of 3, 5, 2 and 7 bytes; the table held 10 groups. Row 0 inserts 10, row 1 finds
        // 4, row 2 finds 10, row 3 inserts 11.
        let ends = [100, 103, 108, 110, 117];
        let (brought, saved) = took(&ends, &[10, 4, 10, 11], 10, 16);
        assert_eq!((brought, saved), (17 + 4 * 16, 5 + 16 + 2 + 16));
        assert_eq!(took(&ends[2..], &[0, 1], 0, 16), (9 + 2 * 16, 0));
    }
}
