//! Resident groups: fixed-width keys, their aggregate rows, and a hash index over the keys.
//!
//! Group `id`'s key is `key_words` words at `id * key_words` in `keys`, and its aggregate row is
//! `row_words` words at `id * row_words` in `rows` (laid out by [`crate::agg`]). Ids are dense
//! and assigned in insertion order; only ids below [`GroupTable::len`] are readable.
//!
//! Keys are canonical words, built once by the decoder ([`crate::pwcl`]): two keys are the same
//! group exactly when their words are equal, whichever stream they came from. Spill runs store
//! these words unchanged and are ordered by comparing them lexicographically, so the table,
//! runs and merges all agree on identity without re-encoding.
//!
//! The index is open addressing with linear probing, at most half full, so a probe always
//! reaches an empty slot. A slot holds the key hash's high 32 bits and the group id, so most
//! mismatches are rejected without reading the key. The index is derived state: [`clear`]
//! empties it with the groups.
//!
//! Every buffer is allocated by [`GroupTable::new`]; [`upsert`] never allocates and reports
//! [`Consumed::Full`] instead of growing.

use core::ops::Range;

use crate::agg::{merge_row, row_words, Agg, AggError};
use crate::{filled, ConfigError};

const EMPTY: u64 = u64::MAX;
const TAG: u64 = !0xffff_ffff;

pub struct GroupTable {
    key_words: usize,
    row_words: usize,
    capacity: usize,
    len: usize,
    keys: Box<[u64]>,
    rows: Box<[u64]>,
    slots: Box<[u64]>,
}

/// Rows in row-major words: row `i`'s key at `i * key_words`, its states at `i * row_words`.
/// The decoder builds batches with exactly `len` rows of the table's widths; [`upsert`] relies
/// on that and only checks it in debug builds.
#[derive(Clone, Copy)]
pub struct Batch<'a> {
    pub len: usize,
    pub keys: &'a [u64],
    pub rows: &'a [u64],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Consumed {
    All,
    /// The table is full: this many leading rows were applied, and the next one needs a new
    /// group. Nothing from it or any later row was applied.
    Full(usize),
}

impl GroupTable {
    /// Fails as [`bytes_for`] does, or with `OutOfMemory`.
    pub fn new(capacity: usize, key_words: usize, row_words: usize) -> Result<Self, ConfigError> {
        bytes_for(capacity, key_words, row_words)?;
        Ok(Self {
            key_words,
            row_words,
            capacity,
            len: 0,
            // Products and the slot count are checked by `bytes_for`.
            keys: filled(capacity * key_words, 0)?,
            rows: filled(capacity * row_words, 0)?,
            slots: filled(slot_count(capacity).ok_or(ConfigError::TooLarge)?, EMPTY)?,
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn key(&self, id: usize) -> &[u64] {
        &self.keys[..self.len * self.key_words][id * self.key_words..][..self.key_words]
    }

    pub fn row(&self, id: usize) -> &[u64] {
        &self.rows[..self.len * self.row_words][id * self.row_words..][..self.row_words]
    }

    /// Keys and rows of the groups in `ids`, laid out like a [`Batch`].
    pub fn groups(&self, ids: Range<usize>) -> (&[u64], &[u64]) {
        let (kw, rw) = (self.key_words, self.row_words);
        let keys = &self.keys[..self.len * kw][ids.start * kw..ids.end * kw];
        let rows = &self.rows[..self.len * rw][ids.start * rw..ids.end * rw];
        (keys, rows)
    }
}

/// Bytes [`GroupTable::new`] allocates. `Invalid` when `capacity` is outside `1..u32::MAX`
/// (ids must leave room for the empty slot marker; at least one group means every row fits an
/// empty table, so a spill always makes progress), `TooLarge` when the size overflows.
pub fn bytes_for(
    capacity: usize,
    key_words: usize,
    row_words: usize,
) -> Result<usize, ConfigError> {
    if !(1..u32::MAX as usize).contains(&capacity) {
        return Err(ConfigError::Invalid("groups"));
    }
    let words = || capacity.checked_mul(key_words.checked_add(row_words)?);
    let total = || words()?.checked_add(slot_count(capacity)?)?.checked_mul(8);
    total().ok_or(ConfigError::TooLarge)
}

/// Index slots: at least twice the capacity, so the index is at most half full.
fn slot_count(capacity: usize) -> Option<usize> {
    capacity.checked_mul(2)?.checked_next_power_of_two()
}

/// Merge each row of `batch` into its key's group, inserting groups while capacity remains.
///
/// An error is terminal. The failing row's group is unchanged, but the rows before it were
/// applied, so the table no longer corresponds to a prefix the caller tracks: the reducer must
/// fail rather than spill or resume.
pub fn upsert(t: &mut GroupTable, aggs: &[Agg], batch: Batch) -> Result<Consumed, AggError> {
    let (kw, rw) = (t.key_words, t.row_words);
    debug_assert_eq!(row_words(aggs), rw);
    debug_assert!(batch.keys.len() == batch.len * kw && batch.rows.len() == batch.len * rw);
    for i in 0..batch.len {
        let key = &batch.keys[i * kw..][..kw];
        let row = &batch.rows[i * rw..][..rw];
        let hash = hash_key(key);
        match find(t, key, hash) {
            Ok(id) => merge_row(aggs, &mut t.rows[id * rw..][..rw], row)?,
            Err(_) if t.len == t.capacity => return Ok(Consumed::Full(i)),
            Err(slot) => {
                let id = t.len;
                t.keys[id * kw..][..kw].copy_from_slice(key);
                t.rows[id * rw..][..rw].copy_from_slice(row);
                t.slots[slot] = (hash & TAG) | id as u64;
                t.len += 1;
            }
        }
    }
    Ok(Consumed::All)
}

/// Drop every group, keeping the buffers.
pub fn clear(t: &mut GroupTable) {
    t.slots.fill(EMPTY);
    t.len = 0;
}

/// `Ok(id)` of `key`'s group, or `Err(slot)`: the empty slot where it belongs.
fn find(t: &GroupTable, key: &[u64], hash: u64) -> Result<usize, usize> {
    let mask = t.slots.len() - 1;
    let mut at = hash as usize & mask;
    loop {
        let slot = t.slots[at];
        if slot == EMPTY {
            return Err(at);
        }
        let id = (slot & !TAG) as usize;
        if slot & TAG == hash & TAG && t.key(id) == key {
            return Ok(id);
        }
        at = (at + 1) & mask;
    }
}

fn hash_key(key: &[u64]) -> u64 {
    let mut h = 0x9e37_79b9_7f4a_7c15 ^ key.len() as u64;
    for &w in key {
        h = (h ^ w).wrapping_mul(0xbf58_476d_1ce4_e5b9).rotate_left(31);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::{read_at, write_at, State};
    use std::collections::HashMap;

    const AGGS: [Agg; 2] = [Agg::Count, Agg::SumInt];
    /// Count (1 word) and SumInt (3 words).
    const RW: usize = 4;

    /// `n` rows with two-word keys drawn from `distinct` values; each row counts 1 and sums `i`.
    fn input(seed: u64, n: usize, distinct: u64) -> (Vec<u64>, Vec<u64>) {
        let mut x = seed | 1;
        let mut keys = Vec::new();
        let mut rows = Vec::new();
        for i in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let k = x % distinct;
            keys.extend([k, k.wrapping_mul(31) ^ 0xff]);
            let mut row = [0; RW];
            write_at(&AGGS, &mut row, 0, State::Count(1)).unwrap();
            write_at(
                &AGGS,
                &mut row,
                1,
                State::Int {
                    count: 1,
                    value: i as i128,
                },
            )
            .unwrap();
            rows.extend(row);
        }
        (keys, rows)
    }

    fn reference(keys: &[u64], rows: &[u64]) -> HashMap<Vec<u64>, Vec<State>> {
        let mut out: HashMap<Vec<u64>, Vec<u64>> = HashMap::new();
        for (key, row) in keys.chunks(2).zip(rows.chunks(RW)) {
            let acc = out.entry(key.to_vec()).or_insert_with(|| vec![0; RW]);
            merge_row(&AGGS, acc, row).unwrap();
        }
        out.into_iter()
            .map(|(k, r)| (k, (0..AGGS.len()).map(|i| read_at(&AGGS, &r, i)).collect()))
            .collect()
    }

    fn groups(t: &GroupTable) -> HashMap<Vec<u64>, Vec<State>> {
        (0..t.len())
            .map(|id| {
                let states = (0..AGGS.len())
                    .map(|i| read_at(&AGGS, t.row(id), i))
                    .collect();
                (t.key(id).to_vec(), states)
            })
            .collect()
    }

    fn batch<'a>(keys: &'a [u64], rows: &'a [u64], range: std::ops::Range<usize>) -> Batch<'a> {
        Batch {
            len: range.len(),
            keys: &keys[range.start * 2..range.end * 2],
            rows: &rows[range.start * RW..range.end * RW],
        }
    }

    #[test]
    fn groups_match_a_reference_whatever_the_batch_size() {
        let (keys, rows) = input(3, 2000, 300);
        let expect = reference(&keys, &rows);
        for size in [1, 7, 64, 2000] {
            let mut t = GroupTable::new(300, 2, RW).unwrap();
            for start in (0..2000).step_by(size) {
                let range = start..(start + size).min(2000);
                assert_eq!(
                    upsert(&mut t, &AGGS, batch(&keys, &rows, range)),
                    Ok(Consumed::All)
                );
            }
            assert_eq!(groups(&t), expect, "batch size {size}");
        }
    }

    #[test]
    fn a_full_table_stops_at_the_first_new_key_and_applies_only_the_prefix() {
        let (keys, rows) = input(5, 500, 100);
        let mut t = GroupTable::new(10, 2, RW).unwrap();
        let Ok(Consumed::Full(n)) = upsert(&mut t, &AGGS, batch(&keys, &rows, 0..500)) else {
            panic!("expected the table to fill")
        };
        assert_eq!(t.len(), 10);
        assert_eq!(groups(&t), reference(&keys[..2 * n], &rows[..RW * n]));
        assert!(!groups(&t).contains_key(&keys[2 * n..2 * n + 2]));
    }

    #[test]
    fn existing_groups_still_merge_once_the_table_is_full() {
        let (keys, rows) = input(9, 40, 4);
        let mut t = GroupTable::new(4, 2, RW).unwrap();
        assert_eq!(
            upsert(&mut t, &AGGS, batch(&keys, &rows, 0..40)),
            Ok(Consumed::All)
        );
        assert_eq!(t.len(), 4);
        assert_eq!(
            upsert(&mut t, &AGGS, batch(&keys, &rows, 0..40)),
            Ok(Consumed::All)
        );
        let doubled = reference(
            &[&keys[..], &keys[..]].concat(),
            &[&rows[..], &rows[..]].concat(),
        );
        assert_eq!(groups(&t), doubled);
    }

    #[test]
    fn a_cleared_table_behaves_like_a_new_one() {
        let (keys, rows) = input(11, 300, 1000);
        let mut used = GroupTable::new(64, 2, RW).unwrap();
        let mut at = 0;
        while let Ok(Consumed::Full(n)) = upsert(&mut used, &AGGS, batch(&keys, &rows, at..300)) {
            at += n;
            clear(&mut used);
        }
        let mut fresh = GroupTable::new(64, 2, RW).unwrap();
        let (k2, r2) = input(13, 50, 40);
        upsert(&mut used, &AGGS, batch(&k2, &r2, 0..50)).unwrap();
        clear(&mut used);
        upsert(&mut used, &AGGS, batch(&k2, &r2, 0..50)).unwrap();
        upsert(&mut fresh, &AGGS, batch(&k2, &r2, 0..50)).unwrap();
        assert_eq!(groups(&used), groups(&fresh));
    }

    #[test]
    fn no_key_words_is_a_single_group() {
        let (_, rows) = input(17, 100, 1);
        let mut t = GroupTable::new(1, 0, RW).unwrap();
        let all = Batch {
            len: 100,
            keys: &[],
            rows: &rows,
        };
        assert_eq!(upsert(&mut t, &AGGS, all), Ok(Consumed::All));
        assert_eq!(t.len(), 1);
        assert_eq!(read_at(&AGGS, t.row(0), 0), State::Count(100));
    }

    #[test]
    fn an_overflowing_row_fails_without_changing_its_group() {
        let mut big = [0; RW];
        write_at(&AGGS, &mut big, 0, State::Count(1)).unwrap();
        write_at(
            &AGGS,
            &mut big,
            1,
            State::Int {
                count: 1,
                value: i128::MAX,
            },
        )
        .unwrap();
        let mut t = GroupTable::new(4, 1, RW).unwrap();
        let one = |rows| Batch {
            len: 1,
            keys: &[7],
            rows,
        };
        upsert(&mut t, &AGGS, one(&big)).unwrap();
        let before = t.row(0).to_vec();
        assert_eq!(upsert(&mut t, &AGGS, one(&big)), Err(AggError::Overflow));
        assert_eq!(t.row(0), before);
    }

    #[test]
    fn keys_sharing_a_hash_tag_and_home_slot_stay_separate_groups() {
        // Capacity 4 has 8 slots: find two one-word keys whose hashes agree on the tag and
        // the low three bits, so the second probes the first's slot and compares keys.
        let mut seen = HashMap::new();
        let (a, b) = (0u64..)
            .find_map(|k| {
                let h = hash_key(&[k]);
                seen.insert((h & TAG) | (h & 7), k).map(|first| (first, k))
            })
            .unwrap();
        let row = |n: u64| {
            let mut r = [0; RW];
            write_at(&AGGS, &mut r, 0, State::Count(n)).unwrap();
            r
        };
        let mut t = GroupTable::new(4, 1, RW).unwrap();
        for (key, n) in [(a, 1), (b, 2), (a, 10), (b, 20)] {
            let batch = Batch {
                len: 1,
                keys: &[key],
                rows: &row(n),
            };
            assert_eq!(upsert(&mut t, &AGGS, batch), Ok(Consumed::All));
        }
        assert_eq!(t.len(), 2);
        assert_eq!(
            (t.key(0), read_at(&AGGS, t.row(0), 0)),
            (&[a][..], State::Count(11))
        );
        assert_eq!(
            (t.key(1), read_at(&AGGS, t.row(1), 0)),
            (&[b][..], State::Count(22))
        );
    }

    #[test]
    fn capacity_arithmetic_is_checked() {
        let invalid = Err(ConfigError::Invalid("groups"));
        assert_eq!(bytes_for(0, 1, 1), invalid);
        assert_eq!(bytes_for(u32::MAX as usize, 1, 1), invalid);
        assert!(GroupTable::new(0, 1, 1).is_err());
        assert_eq!(bytes_for(8, usize::MAX / 2, 1), Err(ConfigError::TooLarge));
        assert_eq!(bytes_for(3, 2, 4), Ok(8 * (3 * 6 + 8)));
    }

    #[test]
    #[should_panic]
    fn inactive_groups_are_not_readable() {
        let t = GroupTable::new(4, 1, RW).unwrap();
        t.row(0);
    }
}
