//! The HyperLogLog sketch of `approx_count_distinct`: its encoding, merged in place, its
//! estimate, and the arena that holds a holder's sketches
//! ([sparse sketches](../docs/sparse-sketches.md)). Precision is fixed at 14 bits (16,384
//! registers, about 0.8% standard error) so that sketches from any worker merge.
//!
//! A sketch is sparse (tag [`SPARSE`], a `u32` count, then 3-byte `(register u16, rank u8)`
//! entries sorted by register, at most [`SPARSE_MAX`]) or dense (tag [`DENSE`], then
//! [`REGISTERS`] register bytes). It is dense exactly when more than [`SPARSE_MAX`] registers
//! are set, and [`merge`] densifies only then. So a sketch's bytes depend only on its
//! registers, however it was built (the test model, `tests/common/hll.rs`, agrees).
//!
//! Sketches here are valid: decoding checks what arrives (every rank at most [`MAX_RANK`](crate::agg::MAX_RANK)),
//! and [`merge`] keeps them so.
//!
//! An [`Arena`] allocates by bumping. A sketch that outgrows its slot moves to a new one,
//! sparse capacities doubling, and the old slot is abandoned until [`Arena::clear`]. A sparse
//! slot holds fewer than twice its sketch's entries, and the entries of the slots a sketch
//! abandoned sum to less than its current slot's. So an arena holds less than four times its
//! live sketches' bytes, plus each abandoned slot's 5-byte head: [`SLACK`] a sketch. (Doubling
//! is the best factor for this: `f` gives `f² / (f - 1)`.) Nothing allocates after
//! [`Arena::new`].

use crate::agg::{MAX_RANK, REGISTERS};
use crate::bytes::le_u32;
use crate::{filled, ConfigError};

pub const SPARSE: u8 = 0;
pub const DENSE: u8 = 1;
/// The most entries a sparse sketch has; one that would have more is dense.
pub const SPARSE_MAX: usize = REGISTERS / 3;
/// A sparse sketch's tag and count: the bytes its length follows from.
pub const HEAD: usize = 1 + 4;
const ENTRY: usize = 3;
pub const DENSE_BYTES: usize = 1 + REGISTERS;
/// The longest sketch: the largest sparse one.
pub const MAX_SKETCH: usize = HEAD + ENTRY * SPARSE_MAX;
const _: () = assert!(DENSE_BYTES < MAX_SKETCH, "a dense sketch is shorter");
/// The fewest entries a new sparse slot holds.
const MIN_ENTRIES: usize = 4;
/// What a sketch's arena use may exceed four times its bytes by: the heads of the slots it
/// abandoned, at most one per doubling from [`MIN_ENTRIES`] to [`SPARSE_MAX`].
pub const SLACK: usize = HEAD * (SPARSE_MAX / MIN_ENTRIES).ilog2() as usize;

/// The empty sketch: sparse, with no entries.
pub const EMPTY: [u8; HEAD] = [SPARSE, 0, 0, 0, 0];

/// The sketch of one value: sparse, with one entry. Its hash is xxh3 of the value's
/// little-endian bytes, whose top 14 bits pick the register and whose rank is 1 plus the leading
/// zeros of the rest. A value whose source is a float is sketched by its order key, so the
/// caller passes that.
pub fn of_value(value: i64) -> [u8; HEAD + ENTRY] {
    of_hash(xxhash_rust::xxh3::xxh3_64(&value.to_le_bytes()))
}

fn of_hash(hash: u64) -> [u8; HEAD + ENTRY] {
    let bits = REGISTERS.trailing_zeros();
    let [r0, r1, ..] = ((hash >> (64 - bits)) as u16).to_le_bytes();
    // `rest` keeps a set low bit, so its leading zeros are at most `64 - bits`: a rank of at
    // most `MAX_RANK` either way.
    let rest = hash << bits | 1 << (bits - 1);
    let rank = rest.leading_zeros() as u8 + 1;
    [SPARSE, 1, 0, 0, 0, r0, r1, rank]
}

/// The length of the sketch `sketch` starts with.
pub fn len(sketch: &[u8]) -> usize {
    match sketch[0] {
        SPARSE => HEAD + ENTRY * entries(sketch),
        _ => DENSE_BYTES,
    }
}

/// The length of the sketch whose first [`HEAD`] bytes are `head`, or `None` when no valid
/// sketch starts so: for framing bytes not yet checked, as a spill run's.
pub fn framed_len(head: &[u8]) -> Option<usize> {
    match head[0] {
        SPARSE if entries(head) <= SPARSE_MAX => Some(len(head)),
        DENSE => Some(DENSE_BYTES),
        _ => None,
    }
}

/// A sparse sketch's entries.
fn entries(sketch: &[u8]) -> usize {
    le_u32(sketch, 1) as usize
}

fn at(i: usize) -> usize {
    HEAD + ENTRY * i
}

fn register(sketch: &[u8], i: usize) -> usize {
    usize::from(u16::from_le_bytes([sketch[at(i)], sketch[at(i) + 1]]))
}

fn rank(sketch: &[u8], i: usize) -> u8 {
    sketch[at(i) + 2]
}

fn put_entry(sketch: &mut [u8], i: usize, register: usize, rank: u8) {
    // A register is below `REGISTERS`, so it fits a `u16`.
    sketch[at(i)..at(i) + 2].copy_from_slice(&(register as u16).to_le_bytes());
    sketch[at(i) + 2] = rank;
}

fn put_entries(sketch: &mut [u8], n: usize) {
    // At most `SPARSE_MAX` entries.
    sketch[1..HEAD].copy_from_slice(&(n as u32).to_le_bytes());
}

/// Where a sketch lies in its holder's bytes, and the bytes it may grow into there. A row holds
/// it as one word ([`Slot::word`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot {
    at: u32,
    capacity: u32,
}

impl Slot {
    /// The sketch in `range` of its holder's bytes, which a `u32` reaches (a frame's payload, a
    /// run record's sketches): nothing to grow into.
    pub fn of(range: core::ops::Range<usize>) -> Self {
        Self {
            at: range.start as u32,
            capacity: range.len() as u32,
        }
    }

    pub fn word(self) -> u64 {
        u64::from(self.at) | u64::from(self.capacity) << 32
    }

    pub fn from_word(word: u64) -> Self {
        Self {
            at: word as u32,
            capacity: (word >> 32) as u32,
        }
    }

    /// The bytes of its holder the slot spans.
    pub fn range(self) -> core::ops::Range<usize> {
        self.at as usize..self.at as usize + self.capacity as usize
    }
}

/// Whether `sketch` is exactly one sketch: a known tag, a sparse count at most [`SPARSE_MAX`]
/// with its entries in register order and ranks at least 1, and every rank at most
/// [`MAX_RANK`], as this module keeps them.
pub fn is_valid(sketch: &[u8]) -> bool {
    match sketch.split_first() {
        Some((&SPARSE, rest)) if rest.len() >= 4 => {
            let (count, entries) = rest.split_at(4);
            let count = le_u32(count, 0) as usize;
            // The lowest register the next entry may set.
            let mut next = 0;
            count <= SPARSE_MAX
                && entries.len() == ENTRY * count
                && entries.chunks_exact(ENTRY).all(|entry| {
                    let register = usize::from(u16::from_le_bytes([entry[0], entry[1]]));
                    let ok = register >= next
                        && register < REGISTERS
                        && (1..=MAX_RANK).contains(&entry[2]);
                    next = register + 1;
                    ok
                })
        }
        // A fold, not a search that stops early, so it vectorises over the 16 KiB.
        Some((&DENSE, ranks)) if ranks.len() == REGISTERS => {
            ranks.iter().fold(0, |highest, &rank| highest.max(rank)) <= MAX_RANK
        }
        _ => false,
    }
}

/// The sketch at `slot` in its holder's `bytes`.
pub fn get(bytes: &[u8], slot: Slot) -> &[u8] {
    let bytes = &bytes[slot.at as usize..][..slot.capacity as usize];
    &bytes[..len(bytes)]
}

/// The distinct count `sketch` estimates: the standard estimator, with the small-range
/// correction while registers are still empty. It sums in register order, so
/// the estimate is the same to the bit wherever it is taken.
pub fn estimate(sketch: &[u8]) -> f64 {
    let m = REGISTERS as f64;
    let alpha = 0.7213 / (1.0 + 1.079 / m);
    let (sum, zeros) = match sketch[0] {
        SPARSE => {
            let n = entries(sketch);
            let set: f64 = (0..n).map(|i| 2f64.powi(-i32::from(rank(sketch, i)))).sum();
            let zeros = (REGISTERS - n) as u32;
            (set + f64::from(zeros), zeros)
        }
        _ => sketch[1..DENSE_BYTES]
            .iter()
            .fold((0.0f64, 0u32), |(sum, zeros), &rank| {
                (
                    sum + 2f64.powi(-i32::from(rank)),
                    zeros + u32::from(rank == 0),
                )
            }),
    };
    let raw = alpha * m * m / sum;
    match raw <= 2.5 * m && zeros > 0 {
        true => m * (m / f64::from(zeros)).ln(),
        false => raw,
    }
}

/// The arena has no room for a merge's new slot. Nothing was changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Full;

/// A holder's sketches: bytes and how many are used, allocated by bumping.
pub struct Arena {
    bytes: Box<[u8]>,
    used: usize,
}

impl Arena {
    /// `len` bytes, every slot's offset and capacity fitting a `u32`.
    pub fn new(len: usize) -> Result<Self, ConfigError> {
        u32::try_from(len).map_err(|_| ConfigError::TooLarge)?;
        Ok(Self {
            bytes: filled(len, 0)?,
            used: 0,
        })
    }

    /// Lengthen to `len` bytes, every slot where it was. `len` must fit a `u32`, as in
    /// [`Arena::new`].
    pub(crate) fn grow(&mut self, len: usize) -> Result<(), ConfigError> {
        u32::try_from(len).map_err(|_| ConfigError::TooLarge)?;
        crate::lengthen(&mut self.bytes, len, 0)
    }

    /// Abandon every slot.
    pub fn clear(&mut self) {
        self.used = 0;
    }

    pub fn used(&self) -> usize {
        self.used
    }

    /// The bytes its slots are in.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..self.used]
    }

    /// Bytes [`Arena::new`] allocates.
    pub fn capacity(&self) -> usize {
        self.bytes.len()
    }
}

/// What a merge does with its destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    /// The destination is dense: raise its registers in place.
    Raise(Slot),
    /// The sparse result, of this many entries, fits the destination's slot.
    InPlace(Slot, usize),
    /// The result is sparse, in a new slot of this many entries.
    Sparse(usize),
    /// The result is dense, in a new slot.
    Dense,
}

impl Plan {
    /// Bytes the merge allocates.
    fn bytes(self) -> usize {
        match self {
            Plan::Raise(_) | Plan::InPlace(..) => 0,
            Plan::Sparse(entries) => at(entries),
            Plan::Dense => DENSE_BYTES,
        }
    }
}

/// How `src` merges into the sketch at `dst` (`None`: none yet): dense if either is, or if
/// their registers together pass [`SPARSE_MAX`].
fn plan(arena: &Arena, dst: Option<Slot>, src: &[u8]) -> Plan {
    let Some(slot) = dst else {
        return match src[0] {
            SPARSE => Plan::Sparse(entries_for(entries(src))),
            _ => Plan::Dense,
        };
    };
    let d = get(arena.bytes(), slot);
    match (d[0], src[0]) {
        (DENSE, _) => Plan::Raise(slot),
        (_, DENSE) => Plan::Dense,
        _ => match union(d, src) {
            n if n > SPARSE_MAX => Plan::Dense,
            n if at(n) <= slot.capacity as usize => Plan::InPlace(slot, n),
            n => Plan::Sparse(entries_for(n)),
        },
    }
}

/// A new sparse slot's entries for a sketch of `n`: doubling, so a growing sketch moves
/// O(log n) times.
fn entries_for(n: usize) -> usize {
    n.next_power_of_two().clamp(MIN_ENTRIES, SPARSE_MAX)
}

/// Bytes merging `src` into the sketch at `dst` allocates in `arena`: 0 when it merges in
/// place. A caller merging several sketches checks their sum against the arena's room first,
/// so that either all merge or none.
pub fn growth(arena: &Arena, dst: Option<Slot>, src: &[u8]) -> usize {
    plan(arena, dst, src).bytes()
}

/// Bytes left in `arena`.
pub fn room(arena: &Arena) -> usize {
    arena.bytes.len() - arena.used
}

/// Merge `src` into the sketch at `dst` (`None`: none yet), returning where the result lies:
/// in `dst`'s slot, or in a new one, abandoning `dst`'s. Fails, changing nothing, when the
/// arena has no room for a new slot ([`growth`]).
pub fn merge(arena: &mut Arena, dst: Option<Slot>, src: &[u8]) -> Result<Slot, Full> {
    let plan = plan(arena, dst, src);
    if plan.bytes() > room(arena) {
        return Err(Full);
    }
    let place = |slot: Slot| slot.at as usize..(slot.at + slot.capacity) as usize;
    match plan {
        Plan::Raise(slot) => {
            raise(&mut arena.bytes[place(slot)][1..DENSE_BYTES], src);
            return Ok(slot);
        }
        Plan::InPlace(slot, n) => {
            merge_back(&mut arena.bytes[place(slot)], src, n);
            return Ok(slot);
        }
        Plan::Sparse(_) | Plan::Dense => {}
    }
    // The new slot follows every old one, so the old sketch is read while the new is written.
    let (old, new) = arena.bytes.split_at_mut(arena.used);
    let old = dst.map_or(&EMPTY[..], |slot| get(old, slot));
    let new = &mut new[..plan.bytes()];
    match plan {
        Plan::Sparse(_) => merge_forward(new, old, src),
        _ => {
            new[0] = DENSE;
            let registers = &mut new[1..];
            registers.fill(0);
            raise(registers, old);
            raise(registers, src);
        }
    }
    Ok(bump(arena, plan.bytes()))
}

/// Copy `src` into a new slot of exactly its length, for a holder that only collects sketches
/// or starts a group afresh. Fails, changing nothing, when the arena has no room.
pub fn copy(arena: &mut Arena, src: &[u8]) -> Result<Slot, Full> {
    if src.len() > room(arena) {
        return Err(Full);
    }
    arena.bytes[arena.used..][..src.len()].copy_from_slice(src);
    Ok(bump(arena, src.len()))
}

/// Take the next `len` bytes of `arena` as a slot.
fn bump(arena: &mut Arena, len: usize) -> Slot {
    // The arena's length fits a `u32` (`Arena::new`), so its offsets and slots do.
    let slot = Slot::of(arena.used..arena.used + len);
    arena.used += len;
    slot
}

/// The first of `d`'s entries in `from..end` whose register is at least `r` (`end` if none), by
/// galloping: steps double from `from`, so a search costs the log of the distance it moves,
/// and a merge of a short list into a long one costs the short one's entries, not the long's.
fn seek(d: &[u8], from: usize, end: usize, r: usize) -> usize {
    let (mut lo, mut step) = (from, 1);
    while lo + step <= end && register(d, lo + step - 1) < r {
        lo += step;
        step *= 2;
    }
    // The last probe, if any, was at least `r`.
    bisect(d, lo, end.min(lo + step - 1), r)
}

/// The first of `d`'s entries before `end` from which every register is above `r`: galloping
/// back from `end`, as [`seek`] does forward.
fn seek_back(d: &[u8], end: usize, r: usize) -> usize {
    let (mut hi, mut step) = (end, 1);
    while step <= hi && register(d, hi - step) > r {
        hi -= step;
        step *= 2;
    }
    bisect(d, hi.saturating_sub(step - 1), hi, r + 1)
}

/// The first of `d`'s entries in `lo..hi` whose register is at least `r` (`hi` if none).
fn bisect(d: &[u8], mut lo: usize, mut hi: usize, r: usize) -> usize {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if register(d, mid) < r {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// The shorter of two sparse sketches last: merges walk it and gallop through the other.
fn by_length<'a>(a: &'a [u8], b: &'a [u8]) -> (&'a [u8], &'a [u8]) {
    match entries(a) < entries(b) {
        true => (b, a),
        false => (a, b),
    }
}

/// Registers set in either of two sparse sketches.
fn union(a: &[u8], b: &[u8]) -> usize {
    let (a, b) = by_length(a, b);
    let n = entries(a);
    let (mut i, mut both) = (0, 0);
    for j in 0..entries(b) {
        let r = register(b, j);
        i = seek(a, i, n, r);
        both += usize::from(i < n && register(a, i) == r);
    }
    n + entries(b) - both
}

/// Write the sparse union of `a` and `b`, each register at its higher rank, into `out`: the
/// longer one's runs between the shorter one's entries copied whole.
fn merge_forward(out: &mut [u8], a: &[u8], b: &[u8]) {
    let (a, b) = by_length(a, b);
    let n = entries(a);
    let (mut i, mut w) = (0, 0);
    for j in 0..entries(b) {
        let r = register(b, j);
        let q = seek(a, i, n, r);
        out[at(w)..at(w + q - i)].copy_from_slice(&a[at(i)..at(q)]);
        (w, i) = (w + q - i, q);
        let mut high = rank(b, j);
        if i < n && register(a, i) == r {
            high = high.max(rank(a, i));
            i += 1;
        }
        put_entry(out, w, r, high);
        w += 1;
    }
    out[at(w)..at(w + n - i)].copy_from_slice(&a[at(i)..at(n)]);
    out[0] = SPARSE;
    put_entries(out, w + n - i);
}

/// Merge sparse `s` into sparse `d` in place, `d`'s slot holding their union of `n` entries:
/// from the back, so every entry of `d` is read before its place is written, `d`'s runs
/// between `s`'s entries moving whole.
fn merge_back(d: &mut [u8], s: &[u8], n: usize) {
    let (mut i, mut w) = (entries(d), n);
    for j in (0..entries(s)).rev() {
        let r = register(s, j);
        let q = seek_back(d, i, r);
        d.copy_within(at(q)..at(i), at(w - (i - q)));
        (w, i) = (w - (i - q) - 1, q);
        let mut high = rank(s, j);
        if i > 0 && register(d, i - 1) == r {
            i -= 1;
            high = high.max(rank(d, i));
        }
        put_entry(d, w, r, high);
    }
    // What is left of `d` is already in place.
    debug_assert_eq!(w, i);
    put_entries(d, n);
}

/// Raise dense `registers` to `sketch`'s.
fn raise(registers: &mut [u8], sketch: &[u8]) {
    match sketch[0] {
        SPARSE => {
            for i in 0..entries(sketch) {
                let register = &mut registers[register(sketch, i)];
                *register = (*register).max(rank(sketch, i));
            }
        }
        _ => max_registers(registers, &sketch[1..DENSE_BYTES]),
    }
}

/// Raise each register in `d` to `s`'s. A plain loop: it vectorises (NEON natively, SIMD128
/// in the Workers' Wasm), and measured 2 to 2.6 times faster than eight registers at a time in
/// a `u64`.
fn max_registers(d: &mut [u8], s: &[u8]) {
    for (d, s) in d.iter_mut().zip(s) {
        *d = (*d).max(*s);
    }
}

#[cfg(test)]
mod tests {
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

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn an_arena_past_u32_is_too_large() {
        assert_eq!(
            Arena::new(u32::MAX as usize + 1).map(drop),
            Err(ConfigError::TooLarge)
        );
    }
}
