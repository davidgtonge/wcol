use std::collections::BTreeMap;

use crate::testutil::hll::Hll;

use super::*;
use crate::agg::MAX_RANK;
use crate::testutil::Rng;

/// A valid sketch of `set` registers at random ranks: sparse up to [`SPARSE_MAX`], else
/// dense, as the test model holds it.
fn sketch(rng: &mut Rng, set: usize) -> Vec<u8> {
    let mut registers = BTreeMap::new();
    while registers.len() < set {
        let rank = 1 + rng.below(u64::from(MAX_RANK)) as u8;
        registers.insert(rng.below(REGISTERS as u64) as usize, rank);
    }
    from_registers(&registers)
}

fn from_registers(registers: &BTreeMap<usize, u8>) -> Vec<u8> {
    if registers.len() > SPARSE_MAX {
        let mut out = vec![0; DENSE_BYTES];
        out[0] = DENSE;
        registers.iter().for_each(|(&r, &k)| out[1 + r] = k);
        return out;
    }
    let mut out = vec![0; at(registers.len())];
    for (i, (&r, &k)) in registers.iter().enumerate() {
        put_entry(&mut out, i, r, k);
    }
    put_entries(&mut out, registers.len());
    out
}

/// The test model's merge of `a` and `b`, as its encoding.
fn model(a: &[u8], b: &[u8]) -> Vec<u8> {
    let (mut a, _) = Hll::decode(a).unwrap();
    a.merge(&Hll::decode(b).unwrap().0);
    let mut out = Vec::new();
    a.encode(&mut out);
    out
}

fn arena() -> Arena {
    Arena::new(8 << 20).unwrap()
}

/// The sketch of `values`, merged into an arena one at a time.
fn of_values(values: impl IntoIterator<Item = i64>) -> Vec<u8> {
    let (mut arena, mut slot) = (arena(), None);
    for v in values {
        slot = Some(merge(&mut arena, slot, &of_value(v)).unwrap());
    }
    slot.map_or(EMPTY.to_vec(), |slot| get(arena.bytes(), slot).to_vec())
}

#[test]
fn an_estimate_is_within_a_few_percent() {
    for n in [0i64, 1, 10, 1_000, 50_000, 400_000] {
        let estimate = estimate(&of_values(0..n));
        let error = (estimate - n as f64).abs() / (n.max(1) as f64);
        assert!(error < 0.03, "n {n}: estimate {estimate}");
    }
}

#[test]
fn duplicates_do_not_count() {
    assert_eq!(
        of_values(0..5_000),
        of_values((0..15_000).map(|v| v % 5_000))
    );
}

#[test]
fn an_estimate_is_the_models_to_the_bit() {
    let mut rng = Rng::new(11);
    for set in [
        0,
        1,
        2,
        100,
        SPARSE_MAX - 1,
        SPARSE_MAX,
        SPARSE_MAX + 1,
        12_000,
        REGISTERS,
    ] {
        let bytes = sketch(&mut rng, set);
        let (hll, _) = Hll::decode(&bytes).unwrap();
        assert_eq!(
            estimate(&bytes).to_bits(),
            hll.estimate().to_bits(),
            "{set} registers"
        );
    }
}

#[test]
fn a_value_sketches_as_the_model_inserts_it() {
    let mut rng = Rng::new(7);
    let edges = [0, 1, -1, i64::MIN, i64::MAX, 1 << 40];
    let values: Vec<i64> = edges
        .into_iter()
        .chain((0..20_000).map(|_| rng.next() as i64))
        .collect();
    let (mut arena, mut slot, mut all) = (arena(), None, Hll::new());
    for &v in &values {
        let mut one = Hll::new();
        one.insert_i64(v);
        let mut expect = Vec::new();
        one.encode(&mut expect);
        assert_eq!(of_value(v), &expect[..], "{v}");
        slot = Some(merge(&mut arena, slot, &of_value(v)).unwrap());
        all.insert_i64(v);
    }
    // Merged, they are the model's sketch of them all: dense, past `SPARSE_MAX` registers.
    let mut expect = Vec::new();
    all.encode(&mut expect);
    assert_eq!(get(arena.bytes(), slot.unwrap()), &expect[..]);
    assert_eq!(expect[0], DENSE);
}

#[test]
fn a_hash_with_nothing_past_its_register_ranks_highest() {
    // No real value is known to hash so; it ranks `MAX_RANK`.
    assert_eq!(
        of_hash(0x2abc << 50),
        [SPARSE, 1, 0, 0, 0, 0xbc, 0x2a, MAX_RANK]
    );
    assert_eq!(of_hash(1 << 49)[7], 1);
    assert_eq!(of_hash(1)[7], MAX_RANK - 1);
}

/// Merge each of `sketches` in turn into one slot, checking every step against the
/// model's merge and the bytes it allocates against [`growth`].
fn fold(arena: &mut Arena, sketches: &[Vec<u8>]) -> Option<Slot> {
    let mut slot = None;
    let mut expect = EMPTY.to_vec();
    for src in sketches {
        let (before, growth) = (arena.used(), growth(arena, slot, src));
        slot = Some(merge(arena, slot, src).unwrap());
        expect = model(&expect, src);
        let got = get(arena.bytes(), slot.unwrap());
        assert_eq!(got, &expect[..], "{} and {} bytes", got.len(), src.len());
        assert_eq!(arena.used() - before, growth);
    }
    slot
}

#[test]
fn merges_match_the_models_pair_by_pair() {
    let mut rng = Rng::new(1);
    let sizes = [0, 1, 3, 40, 1_000, 5_460, 5_461, 5_462, 9_000, REGISTERS];
    for &a in &sizes {
        for &b in &sizes {
            let (x, y) = (sketch(&mut rng, a), sketch(&mut rng, b));
            fold(&mut arena(), &[x, y]);
        }
    }
}

#[test]
fn a_growing_sketch_matches_the_models_at_every_step() {
    let mut rng = Rng::new(2);
    // Mostly small partials, now and then a large or dense one: in place, growing through
    // every capacity, densifying, then raised in place.
    let sketches: Vec<_> = (0..400)
        .map(|i| match i % 97 {
            96 => sketch(&mut rng, 7_000),
            50 => sketch(&mut rng, 900),
            _ => {
                let set = rng.below(12) as usize;
                sketch(&mut rng, set)
            }
        })
        .collect();
    fold(&mut arena(), &sketches);
}

#[test]
fn the_sparse_boundary_is_the_models() {
    let mut rng = Rng::new(3);
    let mut registers: BTreeMap<usize, u8> = BTreeMap::new();
    while registers.len() < SPARSE_MAX + 1 {
        registers.insert(rng.below(REGISTERS as u64) as usize, 1);
    }
    let last = registers.pop_last().unwrap();
    let below: BTreeMap<_, _> = registers.iter().skip(1).map(|(&r, &k)| (r, k)).collect();
    let first: BTreeMap<_, _> = registers.iter().take(1).map(|(&r, &k)| (r, k)).collect();
    // 5,460 registers and one more: sparse, the most a sparse sketch holds.
    let mut a = arena();
    let slot = fold(&mut a, &[from_registers(&below), from_registers(&first)]).unwrap();
    assert_eq!(get(a.bytes(), slot)[0], SPARSE);
    assert_eq!(get(a.bytes(), slot).len(), MAX_SKETCH);
    // One more again: dense.
    let one = from_registers(&BTreeMap::from([last]));
    let slot = merge(&mut a, Some(slot), &one).unwrap();
    assert_eq!(get(a.bytes(), slot)[0], DENSE);
    let all = from_registers(&registers.into_iter().chain([last]).collect());
    assert_eq!(get(a.bytes(), slot), &all[..]);
}

#[test]
fn registers_already_set_merge_in_place() {
    let mut rng = Rng::new(4);
    let mut a = arena();
    let big = sketch(&mut rng, 300);
    let slot = merge(&mut a, None, &big).unwrap();
    let used = a.used();
    // The same registers at their highest rank: nothing new, so nothing moves.
    let mut higher = big.clone();
    (0..entries(&big)).for_each(|i| higher[at(i) + 2] = MAX_RANK);
    assert_eq!(growth(&a, Some(slot), &higher), 0);
    assert_eq!(merge(&mut a, Some(slot), &higher), Ok(slot));
    assert_eq!(get(a.bytes(), slot), &higher[..]);
    assert_eq!(a.used(), used);
    // An empty sketch changes nothing.
    assert_eq!(merge(&mut a, Some(slot), &EMPTY), Ok(slot));
    assert_eq!(get(a.bytes(), slot), &higher[..]);
}

#[test]
fn a_full_arena_fails_and_changes_nothing() {
    let mut rng = Rng::new(5);
    let small = sketch(&mut rng, 3);
    let mut a = Arena::new(at(MIN_ENTRIES) + DENSE_BYTES - 1).unwrap();
    let slot = merge(&mut a, None, &small).unwrap();
    let (bytes, used) = (a.bytes.clone(), a.used());
    let dense = sketch(&mut rng, 9_000);
    assert_eq!(growth(&a, Some(slot), &dense), DENSE_BYTES);
    assert_eq!(merge(&mut a, Some(slot), &dense), Err(Full));
    assert_eq!((&a.bytes, a.used()), (&bytes, used));
    // A merge that fits in place still merges.
    assert_eq!(merge(&mut a, Some(slot), &small), Ok(slot));
    // Clearing makes room again; the new slot's stale bytes do not leak into it.
    a.clear();
    assert_eq!(a.used(), 0);
    a.bytes.fill(MAX_RANK);
    let slot = merge(&mut a, None, &dense).unwrap();
    assert_eq!(get(a.bytes(), slot), &dense[..]);
}

#[test]
fn an_arena_holds_four_times_its_live_sketches_and_their_slack() {
    let mut rng = Rng::new(6);
    let mut registers: Vec<usize> = (0..REGISTERS).collect();
    // Shuffled, so each merge sets one new register: the most moves a sketch can make.
    for i in (1..REGISTERS).rev() {
        registers.swap(i, rng.below(i as u64 + 1) as usize);
    }
    let mut a = arena();
    let mut slot = None;
    let mut over = 0;
    for &register in &registers[..SPARSE_MAX + 2] {
        let src = from_registers(&BTreeMap::from([(register, 1)]));
        slot = Some(merge(&mut a, slot, &src).unwrap());
        let live = get(a.bytes(), slot.unwrap()).len();
        assert!(a.used() < 4 * live + SLACK, "{} for {live}", a.used());
        over = over.max(a.used() as isize - 4 * live as isize);
    }
    assert_eq!(get(a.bytes(), slot.unwrap())[0], DENSE);
    // The heads matter: four times alone is not a bound.
    assert!(over > 0, "{over}");
}

#[test]
fn an_empty_merge_is_the_empty_sketch() {
    let mut a = arena();
    let slot = merge(&mut a, None, &EMPTY).unwrap();
    assert_eq!(get(a.bytes(), slot), &EMPTY[..]);
    assert_eq!(len(&EMPTY), EMPTY.len());
}
