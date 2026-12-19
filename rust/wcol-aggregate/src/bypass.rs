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
//! The same measurement decides how large a reducer's receiving table grows ([`Window`]). The
//! first growth past its window ([`crate::Config::window_bytes`], about a cache's worth) looks
//! at what the filling saved so far. Under one byte in [`WINDOW`], its rows hardly repeat at a
//! size the cache holds: the table stays at the window, and each filling spills into the
//! partitions, which the rebuild combines a partition at a time, each in a table about its
//! size. Otherwise the table grows as its groups need, so that its rows find their groups.

use crate::table::Find;

/// A reducer's receiving filling that saves under one byte in this many has the next fillings
/// append: 1%. What it appends it spills, and a rebuild combines it again.
pub(crate) const RECEIVING: u64 = 100;

/// Fillings appended before one finds groups by key again.
const APPENDED: u32 = 8;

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

/// A receiving table whose filling saved under one byte in this many by the time it reached its
/// window stays there ([`Window::Partition`]). Were keys uniform, a filling from empty that saves
/// this little meets an input of more than about four windows of groups: the table would grow
/// out of the cache.
pub(crate) const WINDOW: u64 = 8;

/// Whether a reducer's receiving table grows past its window ([`crate::Config::window_bytes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Window {
    /// Not reached: the first growth past it decides ([`at_window`]).
    Open,
    /// The table stays at the window, and spills each filling into the partitions.
    Partition,
    /// The table grows past it as its groups need: its rows repeat, its groups hold states in an
    /// arena, which every filling's spill would copy again, or its blocks reach the host, where
    /// spilling every row rather than every group costs writes.
    Off,
}

/// Whether a table that took rows as `filling` until it reached its window stays there: when the
/// filling saved under one byte in [`WINDOW`].
pub(crate) fn at_window(filling: Intake) -> Window {
    match filling {
        Intake::ByKey { brought, saved } if saved.saturating_mul(WINDOW) >= brought => Window::Off,
        Intake::ByKey { .. } | Intake::Append { .. } => Window::Partition,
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

    /// A filling of uniform keys over `groups` that reaches `window` groups has brought about
    /// `-groups * ln(1 - window / groups)` rows: about 1.15 windows of rows when the input has
    /// four windows of groups, 1.39 when it has two.
    #[test]
    fn a_filling_saving_under_one_eighth_at_the_window_stays_there() {
        let by_key = |brought, saved| Intake::ByKey { brought, saved };
        // Two windows of groups: 1 - 1 / 1.39 saved, 28%.
        assert_eq!(at_window(by_key(1_386, 386)), Window::Off);
        // Four windows: 13%, just over an eighth.
        assert_eq!(at_window(by_key(1_150, 150)), Window::Off);
        assert_eq!(at_window(by_key(800, 100)), Window::Off);
        assert_eq!(at_window(by_key(801, 100)), Window::Partition);
        // Eight windows: 6%.
        assert_eq!(at_window(by_key(1_067, 67)), Window::Partition);
        assert_eq!(at_window(Intake::FIRST), Window::Off);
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
