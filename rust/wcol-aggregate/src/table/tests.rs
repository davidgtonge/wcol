/// [`bytes_for`] of `groups`, `key_bytes` and `sketch_bytes`.
fn bytes_of(
    groups: usize,
    key_bytes: usize,
    sketch_bytes: usize,
    state_bytes: usize,
    packing: &Packing,
) -> Result<usize, ConfigError> {
    let size = TableSize {
        groups,
        key_bytes,
        sketch_bytes,
    };
    bytes_for(size, state_bytes, packing)
}
use super::keys::Canonical;
use super::*;
use crate::agg::{merge_row, Agg, State};
use crate::pack::{Fixed, Segment, CANONICAL, MAX_FIXED};
use crate::testutil::{open, read_at, row_of, upsert, write_at, Groups, Rng};
use crate::Invalid;
use std::collections::HashMap;
use std::mem::size_of;

const AGGS: [Agg; 2] = [Agg::Count, Agg::SumInt];
/// Count (1 word) and SumInt (3 words).
const RW: usize = 4;

/// Keep only the groups `keep` accepts, in id order, and rebuild the index over them. Sketches
/// stay where they are: their slots move with their rows.
fn retain(t: &mut GroupTable, keep: impl Fn(&[u8], &[u64]) -> bool) {
    let mut row = vec![0; t.states.row_words()];
    let mut ids: Vec<u32> = Vec::new();
    for id in 0..t.len {
        t.row(id, &mut row);
        if keep(t.key(id), &row) {
            ids.push(id as u32);
        }
    }
    retain_ids(t, &mut ids);
}

/// A row counting `count` and summing `sum`.
fn row(count: u64, sum: i128) -> [u64; RW] {
    let mut row = [0; RW];
    write_at(&AGGS, &mut row, 0, State::Count(count)).unwrap();
    let sum = State::Int { count, value: sum };
    write_at(&AGGS, &mut row, 1, sum).unwrap();
    row
}

/// Distinct values have distinct keys of 4 to 14 bytes.
fn key(k: u64) -> Vec<u8> {
    let mut key = (k as u32).to_le_bytes().to_vec();
    key.resize(4 + (k % 11) as usize, 0xab);
    key
}

/// `n` rows with keys drawn from `distinct` values; each row counts 1 and sums `i`.
fn input(seed: u64, n: usize, distinct: u64) -> Groups {
    let mut rng = Rng::new(seed);
    let mut rows = Groups::new(RW);
    for i in 0..n {
        rows.push(&key(rng.below(distinct)), &row(1, i as i128));
    }
    rows
}

type Summary = HashMap<Vec<u8>, Vec<State>>;

fn reference(batch: Batch) -> Summary {
    let mut out: HashMap<Vec<u8>, Vec<u64>> = HashMap::new();
    for i in 0..batch.len() {
        let acc = out.entry(batch.key(i).to_vec()).or_insert(vec![0; RW]);
        let mut none = Arena::new(0).unwrap();
        merge_row(&AGGS, acc, &mut none, &batch.rows[i * RW..][..RW], &[]).unwrap();
    }
    out.into_iter()
        .map(|(k, r)| (k, (0..AGGS.len()).map(|i| read_at(&AGGS, &r, i)).collect()))
        .collect()
}

/// The table's groups, canonical keys only, as rows.
fn table_groups(t: &GroupTable) -> Groups {
    let mut rows = Groups::new(t.states.row_words());
    for id in 0..t.len() {
        rows.push(t.key(id), &row_of(t, id));
    }
    rows
}

fn groups(t: &GroupTable) -> Summary {
    reference(table_groups(t).all())
}

fn key_bytes_used(t: &GroupTable) -> usize {
    t.keys.used()
}

/// An index past [`WARM_FROM`] bytes fetches slots and keys ahead, for either store.
#[test]
fn a_table_that_fetches_ahead_matches_a_reference() {
    let (distinct, n) = (12_000, 40_000);
    assert!(warms(slot_count(distinct).unwrap()));
    assert!(!warms(slot_count(300).unwrap()));
    let apply = |t: &mut GroupTable, rows: &Groups| {
        for start in (0..n).step_by(777) {
            let batch = rows.batch(start..(start + 777).min(n));
            assert_eq!(upsert(t, batch), Ok(Consumed::All));
        }
    };
    let rows = input(5, n, distinct as u64);
    let mut t = open(distinct, distinct * 14, 0, &AGGS, &CANONICAL).unwrap();
    apply(&mut t, &rows);
    assert_eq!(groups(&t), reference(rows.all()));

    let (rows, packing) = (canonical_input(5, n, distinct as u64), packed());
    let mut t = open(distinct, 0, 0, &AGGS, &packing).unwrap();
    apply(&mut t, &rows.stored(&packing));
    assert_eq!(unpacked(&t, &packing), reference(rows.all()));
}

#[test]
fn groups_match_a_reference_whatever_the_batch_size() {
    let rows = input(3, 2000, 300);
    let expect = reference(rows.all());
    for size in [1, 7, 64, 2000] {
        let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
        for start in (0..2000).step_by(size) {
            let batch = rows.batch(start..(start + size).min(2000));
            assert_eq!(upsert(&mut t, batch), Ok(Consumed::All));
        }
        assert_eq!(groups(&t), expect, "batch size {size}");
        // Each distinct key is stored once.
        let stored: usize = expect.keys().map(Vec::len).sum();
        assert_eq!(key_bytes_used(&t), stored);
    }
}

/// Fill `t` from `rows`, then check that it stopped, out of `part`, at the first row whose
/// new group does not fit, holding exactly the prefix, and that retrying that row changes
/// nothing.
fn fill_until_full(t: &mut GroupTable, rows: &Groups, part: Part) -> usize {
    let Ok(Consumed::Stopped(n, Short::Of(out_of))) = upsert(t, rows.all()) else {
        panic!("expected the table to fill")
    };
    assert_eq!(out_of, part);
    let prefix = reference(rows.batch(0..n));
    assert_eq!(groups(t), prefix);
    assert!(!prefix.contains_key(rows.all().key(n)));
    let (len, used) = (t.len(), key_bytes_used(t));
    assert_eq!(
        upsert(t, rows.batch(n..rows.len())),
        Ok(Consumed::Stopped(0, Short::Of(part)))
    );
    assert_eq!((groups(t), t.len(), key_bytes_used(t)), (prefix, len, used));
    n
}

#[test]
fn a_table_out_of_groups_stops_at_the_first_new_key() {
    let rows = input(5, 500, 100);
    let mut t = open(10, 10_000, 0, &AGGS, &CANONICAL).unwrap();
    fill_until_full(&mut t, &rows, Part::Groups);
    assert_eq!(t.len(), 10);
}

#[test]
fn a_table_out_of_arena_stops_at_the_first_key_that_does_not_fit() {
    let rows = input(7, 500, 100);
    let mut t = open(100, 60, 0, &AGGS, &CANONICAL).unwrap();
    let n = fill_until_full(&mut t, &rows, Part::Keys);
    assert!(t.len() < 100);
    assert!(key_bytes_used(&t) + rows.all().key(n).len() > 60);
}

#[test]
fn a_table_grown_whenever_it_fills_holds_what_one_large_enough_does() {
    let rows = input(11, 3000, 700);
    let mut t = open(1, 14, 0, &AGGS, &CANONICAL).unwrap();
    let mut from = 0;
    while let Consumed::Stopped(n, Short::Of(part)) =
        upsert(&mut t, rows.batch(from..3000)).unwrap()
    {
        let before = groups(&t);
        let to = 2 * t.capacity(part);
        grow(&mut t, part, to).unwrap();
        assert_eq!(groups(&t), before, "grown {part:?}");
        // Exactly what `bytes_for` counts, however full the part was.
        let Store::Var(Canonical {
            capacity,
            offsets,
            bytes,
        }) = &t.keys.store
        else {
            panic!("canonical keys");
        };
        let held = (
            bytes.capacity(),
            t.states.allocated(),
            t.keys.hashes.capacity(),
        );
        assert_eq!(
            held,
            (*capacity, t.groups * RW * 8, t.groups),
            "grown {part:?}"
        );
        assert_eq!(offsets.capacity(), t.groups + 1);
        from += n;
    }
    assert_eq!(groups(&t), reference(rows.all()));
    assert!(t.capacity(Part::Groups) >= 700 && t.capacity(Part::Keys) >= key_bytes_used(&t));
}

#[test]
fn memory_counts_what_bytes_for_allocates_and_what_the_groups_use() {
    let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut t, input(3, 2000, 300).all()).unwrap();
    let m = memory(&t, 4);
    let n = t.len() as u64;
    assert_eq!(
        m.total().allocated,
        bytes_of(300, 300 * 14, 0, RW * 8, &CANONICAL).unwrap() as u64
    );
    assert_eq!((m.tables, m.groups, m.capacity), (1, n, 300));
    assert_eq!(
        (m.keys.live, m.key_fixed),
        (key_bytes_used(&t) as u64, 4 * n)
    );
    assert_eq!(
        (m.index.live, m.hashes.live, m.offsets.live),
        (5 * n, 8 * n, 4 * (n + 1))
    );
    assert_eq!(m.index_least, 5 * slot_count(t.len()).unwrap() as u64);
    // At their widest, COUNT is 8 bytes and SUM 24, a count and a value.
    let states = States {
        count: 8 * n,
        sum_int: 24 * n,
        ..States::default()
    };
    assert_eq!((m.states, m.rows.live), (states, 32 * n));
}

#[test]
fn memory_reports_the_fullest_table_once_it_holds_fewer() {
    let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut t, input(3, 2000, 300).all()).unwrap();
    let full = memory(&t, 4);
    // Fewer groups after a clear, then after keeping two: still the fullest.
    clear(&mut t, Find::ByKey);
    upsert(&mut t, input(5, 100, 20).all()).unwrap();
    assert_eq!(memory(&t, 4), full);
    retain_ids(&mut t, &mut [3, 0]);
    assert_eq!(memory(&t, 4), full);
    // More groups than ever, in a table grown for them: those, and what it holds now.
    grow(&mut t, Part::Groups, 600).unwrap();
    grow(&mut t, Part::Keys, 600 * 14).unwrap();
    let more = input(7, 4000, 500);
    assert_eq!(upsert(&mut t, more.all()), Ok(Consumed::All));
    let m = memory(&t, 4);
    assert!(m.groups > full.groups);
    assert_eq!(
        (m.groups, m.keys.live),
        (t.len() as u64, key_bytes_used(&t) as u64)
    );
    assert_eq!(
        m.total().allocated,
        bytes_of(600, 600 * 14, 0, RW * 8, &CANONICAL).unwrap() as u64
    );
}

#[test]
fn a_refused_growth_leaves_the_table_as_it_was() {
    let rows = input(13, 500, 100);
    let mut t = open(10, 1000, 16, &AGGS, &CANONICAL).unwrap();
    let n = fill_until_full(&mut t, &rows, Part::Groups);
    let before = groups(&t);
    // Rows of `isize::MAX` bytes and more, and a key arena of that, are always refused: the
    // groups' growth is refused at its rows, before it frees the index.
    let huge = isize::MAX as usize / 8;
    assert_eq!(
        grow(&mut t, Part::Groups, huge),
        Err(ConfigError::OutOfMemory)
    );
    assert_eq!(
        grow(&mut t, Part::Keys, isize::MAX as usize),
        Err(ConfigError::OutOfMemory)
    );
    // A size past the arena bytes a slot indexes, where a `usize` holds one.
    #[cfg(target_pointer_width = "64")]
    assert_eq!(
        grow(&mut t, Part::Sketches, 1 << 32),
        Err(ConfigError::TooLarge)
    );
    assert_eq!((t.capacity(Part::Groups), groups(&t)), (10, before));
    assert_eq!(t.capacity(Part::Keys), 1000);
    // It is still full at the same row, and grows.
    let rest = rows.batch(n..rows.len());
    assert_eq!(
        upsert(&mut t, rest),
        Ok(Consumed::Stopped(0, Short::Of(Part::Groups)))
    );
    grow(&mut t, Part::Groups, 200).unwrap();
    assert_eq!(upsert(&mut t, rest), Ok(Consumed::All));
    assert_eq!(groups(&t), reference(rows.all()));
}

#[test]
fn existing_groups_still_merge_once_groups_or_arena_run_out() {
    let rows = input(9, 40, 4);
    let distinct = reference(rows.all());
    let exact_arena = distinct.keys().map(Vec::len).sum();
    for (groups_cap, key_bytes) in [(distinct.len(), 1000), (100, exact_arena)] {
        let mut t = open(groups_cap, key_bytes, 0, &AGGS, &CANONICAL).unwrap();
        assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), distinct.len());
        assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
        let mut twice = Groups::new(RW);
        for _ in 0..2 {
            for i in 0..rows.len() {
                twice.push(rows.key(i), rows.row(i));
            }
        }
        assert_eq!(groups(&t), reference(twice.all()));
    }
}

/// A group of a count and a sketch, keyed `k`, its sketch the test model's of `values`.
fn sketched(k: u64, values: core::ops::Range<i64>) -> (Vec<u8>, [u64; 3], Vec<u8>) {
    let mut hll = crate::testutil::hll::Hll::new();
    values.for_each(|v| hll.insert_i64(v));
    let mut sketch = Vec::new();
    hll.encode(&mut sketch);
    let slot = crate::arena::Slot::of(0..sketch.len());
    (key(k), [1, 1, slot.word()], sketch)
}

#[test]
fn a_table_out_of_sketch_arena_stops_at_the_first_row_whose_sketches_do_not_fit() {
    fn apply(
        t: &mut GroupTable,
        (key, row, sketch): (Vec<u8>, [u64; 3], Vec<u8>),
    ) -> Result<Consumed, AggError> {
        let mut g = Groups::new(3);
        g.push(&key, &row);
        let one = Batch {
            sketches: &sketch,
            ..g.all()
        };
        upsert(t, one)
    }
    let sketches = |t: &GroupTable, id: usize| {
        crate::agg::held_in(
            crate::arena::Kind::Sketch,
            &row_of(t, id)[1..],
            t.sketches(),
        )
        .to_vec()
    };
    // Room for two small sketches' slots and no more.
    let mut t = open(10, 1000, 2 * 17, &[Agg::Count, Agg::Sketch], &CANONICAL).unwrap();
    assert_eq!(apply(&mut t, sketched(1, 0..3)), Ok(Consumed::All));
    assert_eq!(apply(&mut t, sketched(2, 0..2)), Ok(Consumed::All));
    // A new group, and an existing one whose sketch must move, are both full, and change
    // nothing.
    let before = (t.len(), row_of(&t, 0).to_vec(), sketches(&t, 0));
    let full = Ok(Consumed::Stopped(0, Short::Of(Part::Sketches)));
    assert_eq!(apply(&mut t, sketched(3, 0..1)), full);
    assert_eq!(apply(&mut t, sketched(1, 3..20)), full);
    assert_eq!((t.len(), row_of(&t, 0).to_vec(), sketches(&t, 0)), before);
    // One that grows in place still merges.
    assert_eq!(apply(&mut t, sketched(1, 0..4)), Ok(Consumed::All));
    assert_eq!(sketches(&t, 0), sketched(1, 0..4).2);
    // Clearing frees the arena.
    clear(&mut t, Find::ByKey);
    assert_eq!(apply(&mut t, sketched(3, 0..1)), Ok(Consumed::All));
    assert_eq!(apply(&mut t, sketched(4, 0..4)), Ok(Consumed::All));
    // Full again, then grown, the arena takes both rows, its slots where they were.
    assert_eq!(apply(&mut t, sketched(5, 0..1)), full);
    assert_eq!(apply(&mut t, sketched(4, 4..20)), full);
    let before = (t.len(), row_of(&t, 1).to_vec(), sketches(&t, 1));
    grow(&mut t, Part::Sketches, 1000).unwrap();
    assert_eq!((t.len(), row_of(&t, 1).to_vec(), sketches(&t, 1)), before);
    assert_eq!(apply(&mut t, sketched(5, 0..1)), Ok(Consumed::All));
    assert_eq!(apply(&mut t, sketched(4, 4..20)), Ok(Consumed::All));
    assert_eq!(sketches(&t, 1), sketched(4, 0..20).2);
    // The arena's bytes in use, abandoned slots included, and each group's count and slot.
    let m = memory(&t, 0);
    assert_eq!(
        m.sketches,
        Bytes {
            allocated: 1000,
            live: t.sketches.used() as u64
        }
    );
    assert_eq!((m.states.count, m.states.sketch), (8 * 3, 16 * 3));
}

#[test]
fn a_cleared_table_behaves_like_a_new_one() {
    // Long keys first, so the arena holds stale bytes past the short keys that follow.
    let mut long = Groups::new(RW);
    for k in 0..64u64 {
        long.push(&[k as u8; 40], &row(1, 1));
    }
    let mut used = open(64, 64 * 40, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut used, long.all()).unwrap();
    clear(&mut used, Find::ByKey);
    let short = input(13, 50, 40);
    upsert(&mut used, short.all()).unwrap();
    clear(&mut used, Find::ByKey);
    upsert(&mut used, short.all()).unwrap();
    let mut fresh = open(64, 64 * 40, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut fresh, short.all()).unwrap();
    assert_eq!(groups(&used), groups(&fresh));
    assert_eq!(key_bytes_used(&used), key_bytes_used(&fresh));
    assert!(!groups(&used).contains_key(&[0; 40][..]));
}

/// A refit releases its emptied table and grows it again ([`release`]): it then holds keys
/// as a new table does, canonical or packed.
#[test]
fn a_released_table_grown_again_behaves_like_a_new_one() {
    let inputs = [
        (CANONICAL.clone(), input(13, 500, 40)),
        (packed(), canonical_input(13, 500, 40)),
    ];
    for (packing, rows) in inputs {
        let mut t = open(64, 64 * 20, 0, &AGGS, &packing).unwrap();
        upsert(&mut t, rows.batch(0..100)).unwrap();
        clear(&mut t, Find::ByKey);
        assert!(release(&mut t).unwrap() > 0);
        for (part, to) in [(Part::Groups, 64), (Part::Keys, 64 * 20)] {
            grow(&mut t, part, to).unwrap();
        }
        upsert(&mut t, rows.all()).unwrap();
        let mut fresh = open(64, 64 * 20, 0, &AGGS, &packing).unwrap();
        upsert(&mut fresh, rows.all()).unwrap();
        assert_eq!(unpacked(&t, &packing), unpacked(&fresh, &packing));
    }
}

/// A refit gives up groups of its emptied table ([`shrink_groups`]), keeping its key arena:
/// it then holds keys as a new table of that many groups does, canonical or packed.
#[test]
fn a_shrunk_table_behaves_like_a_new_one() {
    let inputs = [
        (CANONICAL.clone(), input(13, 500, 40)),
        (packed(), canonical_input(13, 500, 40)),
    ];
    for (packing, rows) in inputs {
        let mut t = open(128, 64 * 20, 0, &AGGS, &packing).unwrap();
        upsert(&mut t, rows.batch(0..100)).unwrap();
        let keys = t.capacity(Part::Keys);
        clear(&mut t, Find::ByKey);
        shrink_groups(&mut t, 48).unwrap();
        assert_eq!(t.capacity(Part::Groups), 48);
        if packing == CANONICAL {
            assert_eq!(t.capacity(Part::Keys), keys);
        }
        upsert(&mut t, rows.all()).unwrap();
        let mut fresh = open(48, 64 * 20, 0, &AGGS, &packing).unwrap();
        upsert(&mut fresh, rows.all()).unwrap();
        assert_eq!(unpacked(&t, &packing), unpacked(&fresh, &packing));
    }
}

#[test]
fn retained_groups_keep_their_order_and_their_index() {
    let rows = input(17, 3000, 400);
    let mut t = open(400, 400 * 14, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut t, rows.all()).unwrap();
    // Keep every group with more than 7 rows: some runs of kept groups, some of dropped.
    let kept = |row: &[u64]| row[0] > 7;
    let expect: Vec<(Vec<u8>, Vec<u64>)> = (0..t.len())
        .filter(|&id| kept(&row_of(&t, id)))
        .map(|id| (t.key(id).to_vec(), row_of(&t, id).to_vec()))
        .collect();
    assert!(!expect.is_empty() && expect.len() < t.len());
    retain(&mut t, |_, row| kept(row));
    let got: Vec<_> = (0..t.len())
        .map(|id| (t.key(id).to_vec(), row_of(&t, id).to_vec()))
        .collect();
    assert_eq!(got, expect);
    assert_eq!(
        key_bytes_used(&t),
        expect.iter().map(|(k, _)| k.len()).sum()
    );
    // The index finds every kept group and no dropped one: the rows again merge into the
    // kept groups and recreate the dropped ones, as they would into the kept groups alone.
    let mut expect_table = open(400, 400 * 14, 0, &AGGS, &CANONICAL).unwrap();
    let mut survivors = Groups::new(RW);
    for (key, row) in &expect {
        survivors.push(key, row);
    }
    upsert(&mut expect_table, survivors.all()).unwrap();
    upsert(&mut expect_table, rows.all()).unwrap();
    assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
    assert_eq!(t.len(), expect_table.len());
    assert_eq!(groups(&t), groups(&expect_table));
}

#[test]
fn keys_differing_only_in_length_or_trailing_zeros_are_separate_groups() {
    let keys: [&[u8]; 6] = [b"", b"\0", &[0; 8], &[0; 9], b"ab", b"ab\0"];
    let mut rows = Groups::new(RW);
    for (i, key) in keys.iter().enumerate() {
        rows.push(key, &row(1, i as i128));
        rows.push(key, &row(1, i as i128));
    }
    let mut t = open(8, 64, 0, &AGGS, &CANONICAL).unwrap();
    assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
    assert_eq!(t.len(), keys.len());
    assert_eq!(groups(&t), reference(rows.all()));
}

#[test]
fn groups_read_back_as_a_batch() {
    let rows = input(15, 300, 120);
    let mut t = open(120, 120 * 14, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut t, rows.all()).unwrap();
    let mut copy = open(120, 120 * 14, 0, &AGGS, &CANONICAL).unwrap();
    let all = table_groups(&t);
    for start in (0..t.len()).step_by(17) {
        let batch = all.batch(start..(start + 17).min(t.len()));
        assert_eq!(upsert(&mut copy, batch), Ok(Consumed::All));
    }
    assert_eq!(groups(&copy), groups(&t));
    for id in 0..t.len() {
        assert_eq!(
            (copy.key(id), row_of(&copy, id)),
            (t.key(id), row_of(&t, id))
        );
    }
}

#[test]
fn an_empty_key_needs_no_arena_and_is_a_single_group() {
    let mut rows = Groups::new(RW);
    for _ in 0..100 {
        rows.push(&[], &row(1, 1));
    }
    let mut t = open(1, 0, 0, &AGGS, &CANONICAL).unwrap();
    assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
    assert_eq!(t.len(), 1);
    assert_eq!(read_at(&AGGS, &row_of(&t, 0), 0), State::Count(100));
}

#[test]
fn an_overflowing_row_fails_without_changing_its_group() {
    let mut rows = Groups::new(RW);
    rows.push(&[7], &row(1, i128::MAX));
    let mut t = open(4, 8, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut t, rows.all()).unwrap();
    let before = row_of(&t, 0).to_vec();
    assert_eq!(upsert(&mut t, rows.all()), Err(AggError::Overflow));
    assert_eq!(row_of(&t, 0), before);
}

#[test]
fn keys_sharing_a_hash_tag_and_home_slot_stay_separate_groups() {
    // Capacity 4 has one group of 8 slots: find two eight-byte keys whose hashes agree on
    // the tag, so the second's probe matches the first's tag and compares keys.
    let mut seen = HashMap::new();
    let (a, b) = (0u64..)
        .find_map(|k| {
            let h = crate::testutil::hash(&k.to_le_bytes());
            seen.insert(tag_of(h), k).map(|first| (first, k))
        })
        .unwrap();
    let mut rows = Groups::new(RW);
    for (key, n) in [(a, 1), (b, 2), (a, 10), (b, 20)] {
        rows.push(&key.to_le_bytes(), &row(n, 0));
    }
    let mut t = open(4, 32, 0, &AGGS, &CANONICAL).unwrap();
    for i in 0..rows.len() {
        assert_eq!(upsert(&mut t, rows.batch(i..i + 1)), Ok(Consumed::All));
    }
    assert_eq!(t.len(), 2);
    assert_eq!(
        (t.key(0), read_at(&AGGS, &row_of(&t, 0), 0)),
        (&a.to_le_bytes()[..], State::Count(11))
    );
    assert_eq!(
        (t.key(1), read_at(&AGGS, &row_of(&t, 1), 0)),
        (&b.to_le_bytes()[..], State::Count(22))
    );
}

/// An index takes the fewest slots, a power of two and at least eight, that keep it at most
/// three quarters full, and `index_full` is the most groups those slots hold.
#[test]
fn an_index_is_at_most_three_quarters_full_and_index_full_fills_it() {
    for n in 1..5000 {
        let slots = slot_count(n).unwrap();
        assert!(slots.is_power_of_two() && 4 * n <= 3 * slots, "{n}");
        assert!(
            slots == 8 || 4 * n > 3 * (slots / 2),
            "{n}: half the slots hold it"
        );
        let full = index_full(n).unwrap();
        assert!(full >= n && slot_count(full) == Some(slots), "{n}");
        assert!(slot_count(full + 1).unwrap() > slots, "{n}");
    }
}

#[test]
fn capacity_arithmetic_is_checked() {
    let invalid = Err(ConfigError::Invalid(Invalid::Groups));
    assert_eq!(bytes_of(0, 1, 0, 1, &CANONICAL), invalid);
    assert_eq!(bytes_of(u32::MAX as usize, 1, 0, 1, &CANONICAL), invalid);
    assert!(open(0, 1, 0, &AGGS, &CANONICAL).is_err());
    if let Ok(past) = usize::try_from(u64::from(u32::MAX) + 1) {
        assert_eq!(
            bytes_of(1, past, 0, 1, &CANONICAL),
            Err(ConfigError::Invalid(Invalid::KeyArena))
        );
        assert_eq!(
            bytes_of(1, 0, past, 1, &CANONICAL),
            Err(ConfigError::TooLarge)
        );
    }
    assert_eq!(
        bytes_of(8, 0, 0, usize::MAX / 2, &CANONICAL),
        Err(ConfigError::TooLarge)
    );
    // 4 offsets, 3 hashes, 10 key bytes, 3 groups' states of 4 bytes, 8 slots and 5
    // sketch bytes.
    assert_eq!(
        bytes_of(3, 10, 5, 4, &CANONICAL),
        Ok(4 * 4 + 8 * 3 + 10 + 3 * 4 + 5 * 8 + 5)
    );
    // Packed keys of 5 bytes take 5 a group and a hash, whatever the key bytes.
    let five = Packing::Fixed(Fixed::new(&[Segment {
        nullable: true,
        widths: &[4],
    }]));
    assert_eq!(
        bytes_of(3, 99, 5, 4, &five),
        Ok(5 * 3 + 8 * 3 + 3 * 4 + 5 * 8 + 5)
    );
}

#[test]
fn largest_buffer_is_the_largest_that_growing_the_groups_keeps() {
    for aggs in [&[][..], &[Agg::Count], &AGGS] {
        for n in [1, 2, 3, 100, 1000] {
            for packing in [CANONICAL.clone(), packed()] {
                let t = open(n, 16, 0, aggs, &packing).unwrap();
                // Reserved capacity of what `grow` holds beside the new buffer; the index
                // is freed first.
                let hashes = t.keys.hashes.capacity() * size_of::<u64>();
                let keys = match &t.keys.store {
                    Store::Fixed(s) => [s.bytes.capacity(), hashes],
                    Store::Var(s) => [s.offsets.capacity() * size_of::<u32>(), hashes],
                };
                let columns = (0..t.states.columns()).map(|c| t.states.column_bytes(c));
                let kept = keys.into_iter().chain(columns);
                assert_eq!(
                    largest_buffer(Part::Groups, n, t.states.largest(), &packing),
                    Ok(kept.max().unwrap()),
                    "{aggs:?}, {n} groups, {packing:?}"
                );
            }
        }
    }
}

/// Keys of an INT32 part that may be NULL and an INT64 one, packed to 13 bytes of 20.
fn packed() -> Packing {
    Packing::Fixed(Fixed::new(&[Segment {
        nullable: true,
        widths: &[4, 8],
    }]))
}

/// A canonical key of [`packed`]'s parts for `k`: NULL, negative and INT32's extremes among
/// them.
fn canonical(k: u64) -> Vec<u8> {
    let null = k % 7 == 3;
    let int = match (null, k % 11) {
        (true, _) => 0,
        (false, 0) => i64::from(i32::MIN),
        (false, 1) => i64::from(i32::MAX),
        (false, _) => (k % 5000) as i64 - 2500,
    };
    let wide = (k.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (k % 64)) as i64;
    let mut key = u32::from(null).to_be_bytes().to_vec();
    key.extend(int.to_be_bytes());
    key.extend(wide.to_be_bytes());
    key
}

/// `n` rows of keys of [`canonical`] drawn from `distinct` values, as [`input`]'s.
fn canonical_input(seed: u64, n: usize, distinct: u64) -> Groups {
    let mut rng = Rng::new(seed);
    let mut rows = Groups::new(RW);
    for i in 0..n {
        rows.push(&canonical(rng.below(distinct)), &row(1, i as i128));
    }
    rows
}

/// The groups of a table storing keys as `packing` says, by canonical key.
fn unpacked(t: &GroupTable, packing: &Packing) -> Summary {
    let mut g = Groups::new(RW);
    for id in 0..t.len() {
        g.push(
            packing.unpack(t.key(id), &mut [0; MAX_FIXED]),
            &row_of(t, id),
        );
    }
    reference(g.all())
}

#[test]
fn a_table_of_packed_keys_holds_what_a_canonical_one_does() {
    let (rows, packing) = (canonical_input(17, 4000, 900), packed());
    let stored = rows.stored(&packing);
    let mut t = open(1, 0, 0, &AGGS, &packing).unwrap();
    let mut from = 0;
    while let Consumed::Stopped(n, Short::Of(part)) =
        upsert(&mut t, stored.batch(from..4000)).unwrap()
    {
        assert_eq!(part, Part::Groups, "packed keys grow with the groups");
        let to = 2 * t.capacity(part);
        grow(&mut t, part, to).unwrap();
        from += n;
    }
    let mut expect = open(1000, 1000 * 20, 0, &AGGS, &CANONICAL).unwrap();
    upsert(&mut expect, rows.all()).unwrap();
    assert_eq!(unpacked(&t, &packing), groups(&expect));
    assert_eq!(t.len(), expect.len());
    // Ids in insertion order, as the canonical table's: the same keys.
    for id in 0..t.len() {
        assert_eq!(
            packing.unpack(t.key(id), &mut [0; MAX_FIXED]),
            expect.key(id)
        );
    }
    // What the groups use: 13 bytes a key and its hash, no offsets.
    let m = memory(&t, 20);
    let n = t.len() as u64;
    assert_eq!((m.keys.live, m.key_fixed), (13 * n, 13 * n));
    assert_eq!((m.hashes.live, m.offsets), (8 * n, Bytes::default()));
    let held = bytes_of(t.capacity(Part::Groups), 0, 0, RW * 8, &packing).unwrap();
    assert_eq!(m.total().allocated, held as u64);
}

#[test]
fn retained_and_cleared_packed_tables_hold_what_canonical_ones_do() {
    let packing = packed();
    let mut t = open(1000, 0, 0, &AGGS, &packing).unwrap();
    let mut expect = open(1000, 1000 * 20, 0, &AGGS, &CANONICAL).unwrap();
    let both = |t: &mut GroupTable, expect: &mut GroupTable, rows: &Groups| {
        upsert(t, rows.stored(&packing).all()).unwrap();
        upsert(expect, rows.all()).unwrap();
    };
    both(&mut t, &mut expect, &canonical_input(1, 2000, 600));
    let mut ids: Vec<u32> = (0..t.len() as u32).filter(|id| id % 3 != 1).collect();
    retain_ids(&mut t, &mut ids.clone());
    retain_ids(&mut expect, &mut ids);
    both(&mut t, &mut expect, &canonical_input(2, 2000, 900));
    assert_eq!(unpacked(&t, &packing), groups(&expect));
    clear(&mut t, Find::ByKey);
    clear(&mut expect, Find::ByKey);
    both(&mut t, &mut expect, &canonical_input(3, 500, 300));
    assert_eq!(unpacked(&t, &packing), groups(&expect));
}

#[test]
fn a_new_packed_group_without_room_for_its_sketches_is_taken_back() {
    let aggs = [Agg::Count, Agg::Sketch];
    let packing = packed();
    let apply = |t: &mut GroupTable, k: u64, values| {
        let (_, row, sketch) = sketched(k, values);
        let mut g = Groups::new(3);
        g.push(&canonical(k), &row);
        let g = g.stored(&packed());
        let one = Batch {
            sketches: &sketch,
            ..g.all()
        };
        upsert(t, one)
    };
    // Room for two small sketches' slots and no more.
    let mut t = open(10, 0, 2 * 17, &aggs, &packing).unwrap();
    assert_eq!(apply(&mut t, 1, 0..3), Ok(Consumed::All));
    assert_eq!(apply(&mut t, 2, 0..2), Ok(Consumed::All));
    let full = Ok(Consumed::Stopped(0, Short::Of(Part::Sketches)));
    assert_eq!(apply(&mut t, 3, 0..1), full);
    assert_eq!(t.len(), 2, "the new group is taken back");
    // Its slot is empty again: the others are found, and it goes in once there is room.
    assert_eq!(apply(&mut t, 2, 0..1), Ok(Consumed::All));
    grow(&mut t, Part::Sketches, 1000).unwrap();
    assert_eq!(apply(&mut t, 3, 0..1), Ok(Consumed::All));
    assert_eq!(apply(&mut t, 1, 0..1), Ok(Consumed::All));
    assert_eq!(t.len(), 3);
    let counts: Vec<u64> = (0..3).map(|id| row_of(&t, id)[0]).collect();
    assert_eq!(counts, [2, 2, 1]);
}

#[test]
#[should_panic]
fn inactive_groups_are_not_readable() {
    let t = open(4, 8, 0, &AGGS, &CANONICAL).unwrap();
    t.key(0);
}
