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
//! A reducer's receiving table also stays at a window ([`crate::Config::window_bytes`], about a
//! cache's worth) while its keys hardly repeat, by the prints of those it saw ([`Seen`]),
//! which reach across fillings: each filling spills into the partitions, which the rebuild
//! combines a partition at a time, each in a table about its size. From the first filling whose
//! keys repeat, the table grows as its groups need, so that its rows find their groups.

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

/// A receiving table stays at its window while under one in this many of the keys it saw since
/// its last filling there repeat one it saw before ([`Seen::partition`]). Were keys uniform, a
/// filling meets as few repeats only in an input of more than about four windows of groups:
/// the table would grow out of the cache.
pub(crate) const WINDOW: u64 = 8;

/// Slots of [`Seen`]: 128 KiB of prints, one of each of the latest some 64K keys sampled, so
/// some 512K rows apart.
pub(crate) const PRINTS: usize = 1 << 16;

/// [`Seen`] samples a key when these bits of its hash, past the slot's and the print's, are 0:
/// one in eight.
const SAMPLED: u64 = 7 << 40;

/// A direct-mapped table of 16-bit prints of the hashes of the keys a receiving table saw, one
/// in eight sampled, which tell its window ([`WINDOW`]) whether keys repeat, across fillings
/// and further apart than its groups. A print of another key the slot held counts a repeat
/// that is not, and a print another key overwrote misses one: either only changes where the
/// table spills, never what it outputs.
pub(crate) struct Seen {
    prints: Box<[u16]>,
    /// Keys sampled since the last filling at the window, and those whose print the table held.
    sampled: u64,
    repeated: u64,
}

impl Seen {
    /// Prints of [`PRINTS`] slots, all empty: no print is 0.
    pub(crate) fn new(prints: Box<[u16]>) -> Self {
        debug_assert_eq!(prints.len(), PRINTS);
        Seen {
            prints,
            sampled: 0,
            repeated: 0,
        }
    }

    /// Note the keys of rows hashed `hashes`.
    pub(crate) fn note(&mut self, hashes: &[u64]) {
        for &hash in hashes.iter().filter(|&&hash| hash & SAMPLED == 0) {
            let slot = (hash >> 16) as usize & (PRINTS - 1);
            let print = hash as u16 | 1;
            self.repeated += u64::from(self.prints[slot] == print);
            self.prints[slot] = print;
            self.sampled += 1;
        }
    }

    /// At a filling of the window: whether the table stays there, as under one in [`WINDOW`] of
    /// the keys sampled since the last repeated one seen before; and count from here.
    pub(crate) fn partition(&mut self) -> bool {
        let stays = self.repeated.saturating_mul(WINDOW) < self.sampled.max(1);
        (self.sampled, self.repeated) = (0, 0);
        stays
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

    /// A sampled hash of print `print` in slot `slot`.
    fn sampled(slot: u64, print: u64) -> u64 {
        slot << 16 | print
    }

    fn seen() -> Seen {
        Seen::new(vec![0; PRINTS].into_boxed_slice())
    }

    /// Each filling decides by the keys sampled since the last: the table stays while under an
    /// eighth repeat, and keys it does not sample count for nothing.
    #[test]
    fn the_window_stays_while_under_an_eighth_of_the_keys_since_its_last_filling_repeat() {
        let mut s = seen();
        let first: Vec<u64> = (0..800).map(|i| sampled(i, 0x1234)).collect();
        s.note(&first);
        assert!(s.partition(), "800 new keys");
        // 99 of 800 repeat: the table stays.
        let repeats = |n: u64, from: u64| {
            (0..800).map(move |i| match i < n {
                true => sampled(i, 0x1234),
                false => sampled(from + i, 0x1234),
            })
        };
        s.note(&repeats(99, 1_000).collect::<Vec<_>>());
        assert!(s.partition(), "99 of 800 repeat");
        // 100 of 800, an eighth: it grows. Unsampled keys, repeats or not, change nothing.
        s.note(&repeats(100, 2_000).collect::<Vec<_>>());
        let unsampled: Vec<u64> = first.iter().map(|h| h | 1 << 40).collect();
        s.note(&unsampled);
        s.note(&unsampled);
        assert!(!s.partition(), "100 of 800 repeat");
        // No key sampled since the last filling: nothing repeated.
        assert!(s.partition());
        // A repeat of a key whose slot another key's print took since is missed.
        s.note(&[
            sampled(9_000, 0x1234),
            sampled(9_000, 0x5678),
            sampled(9_000, 0x1234),
        ]);
        assert!(s.partition());
    }

    /// Distinct keys' prints match another key's in the same slot about once in 2^15: of a
    /// million keys, some 4 of the 125K sampled, far from the eighth that would decide.
    #[test]
    fn distinct_keys_seldom_repeat_a_print() {
        let mut s = seen();
        let mut x = 0x9e37_79b9_7f4a_7c15_u64;
        let hashes: Vec<u64> = (0..1_000_000)
            .map(|_| {
                // SplitMix64.
                x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let z = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^ (z >> 31)
            })
            .collect();
        s.note(&hashes);
        let (sampled, repeated) = (s.sampled, s.repeated);
        assert!((120_000..130_000).contains(&sampled), "{sampled} sampled");
        assert!(
            repeated * 4_096 < sampled,
            "{repeated} of {sampled} repeated"
        );
        assert!(s.partition());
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
