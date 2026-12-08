//! Aggregate partial state: its layout in a group's row of words, and the merge kernel.
//!
//! A group's state is one row of `u64` words: each aggregate's words, in plan order. Every
//! aggregate's first word is its count. A count of zero means empty, and the aggregate's other
//! words are then ignored, so a row needs no identity values and stale words are harmless.
//!
//! A reducer only ever combines partials, so [`merge_row`] is the one computational kernel:
//! resident aggregation, spill merging and finalisation all use it.
//!
//! AVG keeps a SUM's state; COUNT(*) and COUNT keep a [`Agg::Count`]. Which result to output is
//! decided when the result is written, not here.
//!
//! `approx_count_distinct` keeps a [`Agg::Sketch`]: its count, and the [`Slot`] where its
//! sketch, the engine's encoding, lies in the bytes of the row's holder: a frame's payload, a
//! run record, or the [`Arena`] of a table or a group. Rows stay a fixed number of words;
//! sketches cost what they encode in ([sparse sketches](../docs/sparse-sketches.md)). A row
//! whose sketch merges needs its holder's arena, and the source's bytes.

use core::ops::Range;

#[cfg(test)]
use crate::bytes::copy_short;
use crate::sketch::{self, Arena, Slot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    Count,
    SumInt,
    SumFloat,
    MinInt,
    MaxInt,
    MinFloat,
    MaxFloat,
    /// A count and the [`Slot`] of a HyperLogLog sketch.
    Sketch,
}

impl Agg {
    /// Words this aggregate occupies in a row: its count, then an `i128` (low word first), an
    /// `f64` sum's bits, a float min/max's [`float_key`], or a sketch's [`Slot::word`].
    pub const fn words(self) -> usize {
        match self {
            Agg::Count => 1,
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => 3,
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat | Agg::Sketch => 2,
        }
    }
}

/// A sketch's registers: the engine's precision of 14 bits.
pub const REGISTERS: usize = 1 << 14;

/// The highest rank a register holds: one more than the 50 hash bits left after the 14 that
/// pick the register.
pub const MAX_RANK: u8 = 51;

/// The largest count a state may hold. Partials carry counts as `i64`, so a count past this
/// would merge here and then be unreadable by the next reducer.
pub const MAX_COUNT: u64 = i64::MAX as u64;

pub fn row_words(aggs: &[Agg]) -> usize {
    aggs.iter().map(|agg| agg.words()).sum()
}

/// One aggregate's state, as the boundary reads and writes it. Empty when `count` is zero. A
/// sketch's state is its count: its registers cross the boundary as bytes, not as a `State`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum State {
    Count(u64),
    Int { count: u64, value: i128 },
    Float { count: u64, value: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggError {
    /// A count exceeds [`MAX_COUNT`] or an integer sum does not fit. Nothing in the row was
    /// changed.
    Overflow,
    /// A state's type does not match its aggregate.
    Mismatch,
    /// The destination's arena has no room for the row's sketches to grow. Nothing in the row
    /// or the arena was changed: the holder spills, or moves its sketches, and merges again.
    Full,
}

/// Merge the partial state `src`, whose sketches are in `sketches`, into `dst`, whose
/// sketches are in `arena`; both rows are laid out for `aggs`. Either every aggregate is
/// merged or, on error, `dst` and `arena` are unchanged.
pub fn merge_row(
    aggs: &[Agg],
    dst: &mut [u64],
    arena: &mut Arena,
    src: &[u64],
    sketches: &[u8],
) -> Result<(), AggError> {
    debug_assert!(dst.len() == row_words(aggs) && src.len() == dst.len());
    let mut growth = 0;
    for (agg, span) in spans(aggs) {
        let (d, s) = (&dst[span.clone()], &src[span]);
        check(agg, d, s)?;
        if agg == Agg::Sketch && s[0] != 0 {
            growth += sketch::growth(arena, slot(d), sketch_in(s, sketches));
        }
    }
    if growth > sketch::room(arena) {
        return Err(AggError::Full);
    }
    for (agg, span) in spans(aggs) {
        let (d, s) = (&mut dst[span.clone()], &src[span]);
        match agg {
            Agg::Sketch => apply_sketch(d, arena, s, sketches),
            _ => apply(agg, d, s),
        }
    }
    Ok(())
}

/// Merge `src` into the empty row `dst`, for aggregates without sketches: each state copied,
/// and those empty in `src` zeroed, as [`merge_row`] leaves an empty row. Merging into empty
/// states cannot fail.
#[cfg(test)]
pub(crate) fn new_row(aggs: &[Agg], dst: &mut [u64], src: &[u64]) {
    debug_assert!(!aggs.contains(&Agg::Sketch));
    copy_short(dst, src);
    for (_, span) in spans(aggs) {
        if src[span.start] == 0 {
            dst[span].fill(0);
        }
    }
}

/// The sketch a sketch state's words `w` hold, in its holder's `bytes`: the empty sketch when
/// the state is empty, whose slot is stale.
pub fn sketch_in<'a>(w: &[u64], bytes: &'a [u8]) -> &'a [u8] {
    match slot(w) {
        Some(slot) => sketch::get(bytes, slot),
        None => &sketch::EMPTY,
    }
}

/// `row`'s sketches in its holder's `bytes`, in aggregate order: what a run record holds.
pub fn row_sketches<'a>(
    aggs: &'a [Agg],
    row: &'a [u64],
    bytes: &'a [u8],
) -> impl Iterator<Item = &'a [u8]> + Clone + 'a {
    let sketches = spans(aggs).filter(|(agg, _)| *agg == Agg::Sketch);
    sketches.map(move |(_, span)| sketch_in(&row[span], bytes))
}

/// Point `row`'s sketch slots at `bytes`, which hold its sketches end to end in aggregate
/// order, as [`row_sketches`] gives them.
pub fn locate_sketches(aggs: &[Agg], row: &mut [u64], bytes: &[u8]) {
    let mut at = 0;
    for (_, span) in spans(aggs).filter(|(agg, _)| *agg == Agg::Sketch) {
        let len = sketch::len(&bytes[at..]);
        row[span.start + 1] = Slot::of(at..at + len).word();
        at += len;
    }
}

/// A sketch state's slot, unless the state is empty.
fn slot(w: &[u64]) -> Option<Slot> {
    (w[0] != 0).then(|| Slot::from_word(w[1]))
}

/// Copy `row`'s sketches from `from`, the bytes of the holder it was copied from, into `to`,
/// each in a slot of its length, pointing the row at them. Fails, part done, when `to` has no
/// room: callers size `to` for every sketch they copy into it.
pub fn copy_sketches(
    aggs: &[Agg],
    row: &mut [u64],
    from: &[u8],
    to: &mut Arena,
) -> Result<(), sketch::Full> {
    for (_, span) in spans(aggs).filter(|(agg, _)| *agg == Agg::Sketch) {
        let w = &mut row[span];
        if let Some(slot) = slot(w) {
            w[1] = sketch::copy(to, sketch::get(from, slot))?.word();
        }
    }
    Ok(())
}

/// The state in `w`, one aggregate's words of a row (its span from [`spans`]).
pub fn read(agg: Agg, w: &[u64]) -> State {
    match agg {
        Agg::Count | Agg::Sketch => State::Count(w[0]),
        Agg::SumInt | Agg::MinInt | Agg::MaxInt => State::Int {
            count: w[0],
            value: int_at(w),
        },
        Agg::SumFloat => State::Float {
            count: w[0],
            value: f64::from_bits(w[1]),
        },
        Agg::MinFloat | Agg::MaxFloat => State::Float {
            count: w[0],
            value: key_to_f64(w[1]),
        },
    }
}

/// Set the state in `w`, one aggregate's words of a row (its span from [`spans`]). A sketch's
/// slot is left for the caller to set.
pub fn write(agg: Agg, w: &mut [u64], state: State) -> Result<(), AggError> {
    let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
    if count > MAX_COUNT {
        return Err(AggError::Overflow);
    }
    match (agg, state) {
        (Agg::Count | Agg::Sketch, State::Count(count)) => w[0] = count,
        (Agg::SumInt | Agg::MinInt | Agg::MaxInt, State::Int { count, value }) => {
            w[0] = count;
            set_int(w, value);
        }
        (Agg::SumFloat, State::Float { count, value }) => {
            w[0] = count;
            w[1] = value.to_bits();
        }
        (Agg::MinFloat | Agg::MaxFloat, State::Float { count, value }) => {
            w[0] = count;
            w[1] = float_key(value);
        }
        _ => return Err(AggError::Mismatch),
    }
    Ok(())
}

/// Each aggregate and where its words are in a row. Callers that visit every row for one
/// aggregate take its span once, rather than finding it for each row.
pub fn spans(aggs: &[Agg]) -> impl Iterator<Item = (Agg, Range<usize>)> + Clone + '_ {
    aggs.iter().scan(0, |at, &agg| {
        let span = *at..*at + agg.words();
        *at = span.end;
        Some((agg, span))
    })
}

/// Aggregate `index`'s state in `row`.
#[cfg(test)]
pub(crate) fn read_at(aggs: &[Agg], row: &[u64], index: usize) -> State {
    let (agg, span) = spans(aggs).nth(index).expect("an aggregate of the row");
    read(agg, &row[span])
}

/// Set aggregate `index`'s state in `row`.
#[cfg(test)]
pub(crate) fn write_at(
    aggs: &[Agg],
    row: &mut [u64],
    index: usize,
    state: State,
) -> Result<(), AggError> {
    let (agg, span) = spans(aggs).nth(index).expect("an aggregate of the row");
    write(agg, &mut row[span], state)
}

/// The only ways [`apply`] could fail.
fn check(agg: Agg, d: &[u64], s: &[u64]) -> Result<(), AggError> {
    if d[0] == 0 || s[0] == 0 {
        return Ok(());
    }
    if d[0].checked_add(s[0]).is_none_or(|count| count > MAX_COUNT) {
        return Err(AggError::Overflow);
    }
    if agg == Agg::SumInt {
        int_at(d).checked_add(int_at(s)).ok_or(AggError::Overflow)?;
    }
    Ok(())
}

fn apply(agg: Agg, d: &mut [u64], s: &[u64]) {
    if s[0] == 0 {
        return;
    }
    if d[0] == 0 {
        d.copy_from_slice(s);
        return;
    }
    d[0] += s[0];
    match agg {
        Agg::Count | Agg::Sketch => {}
        Agg::SumInt => set_int(d, int_at(d) + int_at(s)),
        Agg::MinInt => set_int(d, int_at(d).min(int_at(s))),
        Agg::MaxInt => set_int(d, int_at(d).max(int_at(s))),
        // In arrival order, as the engine's reducer adds: the last bits can differ between runs
        // (`docs/hosting.md`, known properties).
        Agg::SumFloat => d[1] = (f64::from_bits(d[1]) + f64::from_bits(s[1])).to_bits(),
        Agg::MinFloat => d[1] = d[1].min(s[1]),
        Agg::MaxFloat => d[1] = d[1].max(s[1]),
    }
}

/// One aggregate's raw input for a batch, as the scan's columns hold it: row `i`'s value is at
/// `i`, or for a dictionary column at entry `ids[i]`, and NULL when `present[i]` is zero.
#[derive(Clone, Copy, Debug)]
pub enum Input<'a> {
    /// COUNT(*): every row counts.
    Rows,
    /// A column only COUNT reads, and only whether each value is NULL: a text one, say.
    Present(&'a [u8]),
    Int {
        values: &'a [i64],
        present: &'a [u8],
    },
    Float {
        values: &'a [f64],
        present: &'a [u8],
    },
    IntDict {
        ids: &'a [u32],
        entries: &'a [i64],
        present: &'a [u8],
    },
    FloatDict {
        ids: &'a [u32],
        entries: &'a [f64],
        present: &'a [u8],
    },
}

/// The group of a row that updates nothing: one the scan's filter dropped.
pub const NO_GROUP: u32 = u32::MAX;

/// Each row `i` that updates a group, and its group: not [`NO_GROUP`], and present (`None`:
/// every row is).
fn updates<'a>(
    groups: &'a [u32],
    present: Option<&'a [u8]>,
) -> impl Iterator<Item = (usize, usize)> + 'a {
    let rows = groups.iter().enumerate();
    rows.filter(move |&(i, &g)| g != NO_GROUP && present.is_none_or(|p| p[i] != 0))
        .map(|(i, &g)| (i, g as usize))
}

/// Update `agg`'s state in group `groups[i]`'s row with row `i`'s value of `input` plus
/// `offset`, as merging the row's one-value partial would: a state's first value sets it, the
/// rest combine. The state's words are at `span` in each row of `row_words` in `rows`. Any
/// aggregate but [`Agg::Sketch`] ([`update_sketches`]).
///
/// `Overflow`, before changing the failing row's state, when a count would pass [`MAX_COUNT`]
/// or an integer sum not fit; the rows before it were applied, so it is terminal. `Mismatch`
/// for an input the aggregate does not read.
pub fn update(
    agg: Agg,
    span: Range<usize>,
    rows: &mut [u64],
    row_words: usize,
    groups: &[u32],
    input: Input,
    offset: i8,
) -> Result<(), AggError> {
    use Input::*;
    let at = |g: usize| g * row_words + span.start..g * row_words + span.end;
    let (int, float) = (
        matches!(agg, Agg::SumInt | Agg::MinInt | Agg::MaxInt),
        matches!(agg, Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat),
    );
    match input {
        Rows if agg == Agg::Count => count(rows, groups, None, at),
        Present(present)
        | Int { present, .. }
        | Float { present, .. }
        | IntDict { present, .. }
        | FloatDict { present, .. }
            if agg == Agg::Count =>
        {
            count(rows, groups, Some(present), at)
        }
        Int { values, present } if int => {
            ints(agg, rows, groups, present, at, offset, |i| values[i])
        }
        IntDict {
            ids,
            entries,
            present,
        } if int => ints(agg, rows, groups, present, at, offset, |i| {
            entries[ids[i] as usize]
        }),
        Float { values, present } if float => {
            floats(agg, rows, groups, present, at, offset, |i| values[i])
        }
        FloatDict {
            ids,
            entries,
            present,
        } if float => floats(agg, rows, groups, present, at, offset, |i| {
            entries[ids[i] as usize]
        }),
        _ => Err(AggError::Mismatch),
    }
}

/// Count each row of `groups` whose value is present, in the count at `at(group)` of `rows`.
fn count(
    rows: &mut [u64],
    groups: &[u32],
    present: Option<&[u8]>,
    at: impl Fn(usize) -> Range<usize>,
) -> Result<(), AggError> {
    for (_, g) in updates(groups, present) {
        let c = &mut rows[at(g).start];
        if *c == MAX_COUNT {
            return Err(AggError::Overflow);
        }
        *c += 1;
    }
    Ok(())
}

/// [`update`] of an integer SUM, MIN or MAX, row `i`'s value `value(i)`.
fn ints(
    agg: Agg,
    rows: &mut [u64],
    groups: &[u32],
    present: &[u8],
    at: impl Fn(usize) -> Range<usize>,
    offset: i8,
    value: impl Fn(usize) -> i64,
) -> Result<(), AggError> {
    for (i, g) in updates(groups, Some(present)) {
        let v = i128::from(value(i)) + i128::from(offset);
        let w = &mut rows[at(g)];
        let value = match (w[0], agg) {
            (0, _) => v,
            (MAX_COUNT, _) => return Err(AggError::Overflow),
            (_, Agg::SumInt) => int_at(w).checked_add(v).ok_or(AggError::Overflow)?,
            (_, Agg::MinInt) => int_at(w).min(v),
            _ => int_at(w).max(v),
        };
        w[0] += 1;
        set_int(w, value);
    }
    Ok(())
}

/// [`update`] of a float SUM, MIN or MAX, row `i`'s value `value(i)`.
fn floats(
    agg: Agg,
    rows: &mut [u64],
    groups: &[u32],
    present: &[u8],
    at: impl Fn(usize) -> Range<usize>,
    offset: i8,
    value: impl Fn(usize) -> f64,
) -> Result<(), AggError> {
    for (i, g) in updates(groups, Some(present)) {
        let v = value(i) + f64::from(offset);
        let w = &mut rows[at(g)];
        w[1] = match (w[0], agg) {
            (MAX_COUNT, _) => return Err(AggError::Overflow),
            // In arrival order, as merging adds.
            (0, Agg::SumFloat) => v.to_bits(),
            (_, Agg::SumFloat) => (f64::from_bits(w[1]) + v).to_bits(),
            (0, _) => float_key(v),
            (_, Agg::MinFloat) => w[1].min(float_key(v)),
            _ => w[1].max(float_key(v)),
        };
        w[0] += 1;
    }
    Ok(())
}

/// Row `i`'s value of `input` as a sketch hashes it, `None` when NULL: an integer as it is, a
/// float by its order key, as the engine sketches it. `Mismatch` for an input with no values.
fn sketched(input: Input, i: usize) -> Result<Option<i64>, AggError> {
    use Input::*;
    let (present, value) = match input {
        Int { values, present } => (present, values[i]),
        IntDict {
            ids,
            entries,
            present,
        } => (present, entries[ids[i] as usize]),
        Float { values, present } => (present, float_key(values[i]) as i64),
        FloatDict {
            ids,
            entries,
            present,
        } => (present, float_key(entries[ids[i] as usize]) as i64),
        Rows | Present(_) => return Err(AggError::Mismatch),
    };
    Ok((present[i] != 0).then_some(value))
}

/// Insert row `i`'s value of `inputs[a]` into group `groups[i]`'s sketch, for each sketch
/// aggregate `a` of `aggs`, in `arena`; `inputs` has one per aggregate, as [`update`] takes
/// them, and the others are not read, nor a sketch's offset: a sketch counts values as they
/// are. A row's sketches insert all or none, as [`merge_row`] merges them, so this returns how
/// many leading rows were applied: fewer than all when the next row's sketches need more of
/// `arena` than is left, nothing of that row changed.
///
/// `Overflow` as [`update`], and `Mismatch` for a sketch of an input with no values.
pub fn update_sketches(
    aggs: &[Agg],
    rows: &mut [u64],
    row_words: usize,
    arena: &mut Arena,
    groups: &[u32],
    inputs: &[(Input, i8)],
) -> Result<usize, AggError> {
    debug_assert_eq!(aggs.len(), inputs.len());
    let sketches = || {
        let spans = spans(aggs).zip(inputs);
        spans.filter_map(|((agg, span), &(input, _))| (agg == Agg::Sketch).then_some((span, input)))
    };
    for (i, &g) in groups.iter().enumerate() {
        if g == NO_GROUP {
            continue;
        }
        let row = &mut rows[g as usize * row_words..][..row_words];
        let mut growth = 0;
        for (span, input) in sketches() {
            let Some(v) = sketched(input, i)? else {
                continue;
            };
            let w = &row[span];
            if w[0] == MAX_COUNT {
                return Err(AggError::Overflow);
            }
            growth += sketch::growth(arena, slot(w), &sketch::of_value(v));
        }
        if growth > sketch::room(arena) {
            return Ok(i);
        }
        for (span, input) in sketches() {
            if let Some(v) = sketched(input, i)? {
                let w = &mut row[span];
                let merged = sketch::merge(arena, slot(w), &sketch::of_value(v));
                w[1] = merged.expect("room for the row's sketches").word();
                w[0] += 1;
            }
        }
    }
    Ok(groups.len())
}

/// Merge sketch state `s`, its sketch in `sketches`, into `d`, its sketch in `arena`, which
/// [`merge_row`] checked has room.
fn apply_sketch(d: &mut [u64], arena: &mut Arena, s: &[u64], sketches: &[u8]) {
    if s[0] == 0 {
        return;
    }
    let merged = sketch::merge(arena, slot(d), sketch_in(s, sketches));
    // `merge_row` checked the room for every sketch's growth.
    d[1] = merged.expect("room for the row's sketches").word();
    d[0] += s[0];
}

fn int_at(w: &[u64]) -> i128 {
    ((u128::from(w[2]) << 64) | u128::from(w[1])) as i128
}

fn set_int(w: &mut [u64], value: i128) {
    w[1] = value as u64;
    w[2] = ((value as u128) >> 64) as u64;
}

/// DuckDB's DOUBLE total order as `u64`: `-0.0` and `0.0` share a key, and every NaN shares
/// the greatest key, so MIN skips NaN unless it is the only value and MAX returns it.
fn float_key(v: f64) -> u64 {
    let bits = canonical(v).to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | 1 << 63
    }
}

/// Whether `key` is the [`float_key`] of a value: of a canonical one, so equal values have one
/// key.
pub(crate) fn is_float_key(key: u64) -> bool {
    float_key(key_to_f64(key)) == key
}

fn key_to_f64(key: u64) -> f64 {
    let bits = if key >> 63 == 1 {
        key & !(1 << 63)
    } else {
        !key
    };
    canonical(f64::from_bits(bits))
}

/// One value for each class DuckDB's order treats as equal: every NaN as `f64::NAN`, and
/// `-0.0` as `0.0`. Float keys and float aggregates both use it.
pub(crate) fn canonical(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::Rng;
    use wcol_engine::ops::query::hll::Hll;

    #[test]
    fn a_new_row_holds_what_merging_into_an_empty_row_does() {
        let mut rng = Rng::new(17);
        for _ in 0..2000 {
            let aggs: Vec<Agg> = (0..1 + rng.below(5))
                .map(|_| ALL[rng.below(ALL.len() as u64) as usize])
                .collect();
            let rw = row_words(&aggs);
            // Any words, empty states' leftovers included; counts small enough to merge.
            let src: Vec<u64> = (0..rw).map(|_| rng.next()).collect();
            let mut src = src;
            for (_, span) in spans(&aggs) {
                src[span.start] = rng.below(3);
            }
            let mut merged = vec![0; rw];
            let mut arena = Arena::new(0).unwrap();
            merge_row(&aggs, &mut merged, &mut arena, &src, &[]).unwrap();
            let mut new = vec![u64::MAX; rw];
            new_row(&aggs, &mut new, &src);
            assert_eq!(new, merged, "{aggs:?} {src:?}");
        }
    }

    const ALL: [Agg; 7] = [
        Agg::Count,
        Agg::SumInt,
        Agg::SumFloat,
        Agg::MinInt,
        Agg::MaxInt,
        Agg::MinFloat,
        Agg::MaxFloat,
    ];

    fn row(aggs: &[Agg], states: &[State]) -> Vec<u64> {
        let mut out = vec![0; row_words(aggs)];
        for (i, &state) in states.iter().enumerate() {
            write_at(aggs, &mut out, i, state).unwrap();
        }
        out
    }

    /// Merge rows without sketches.
    fn merge(aggs: &[Agg], dst: &mut [u64], src: &[u64]) -> Result<(), AggError> {
        merge_row(aggs, dst, &mut Arena::new(0).unwrap(), src, &[])
    }

    fn states(aggs: &[Agg], row: &[u64]) -> Vec<State> {
        (0..aggs.len()).map(|i| read_at(aggs, row, i)).collect()
    }

    /// A state for `agg` from one input value, the way a node would emit it for one row.
    fn one(agg: Agg, v: i64) -> State {
        match agg {
            Agg::Count => State::Count(1),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => State::Int {
                count: 1,
                value: v.into(),
            },
            _ => State::Float {
                count: 1,
                value: v as f64,
            },
        }
    }

    /// Deterministic values in `-1000..1000`.
    fn values(seed: u64, n: usize) -> Vec<i64> {
        let mut rng = Rng::new(seed);
        (0..n).map(|_| rng.below(2000) as i64 - 1000).collect()
    }

    #[test]
    fn merging_single_values_matches_a_direct_computation() {
        for seed in 0..10 {
            let vs = values(seed, 50);
            let mut acc = vec![0; row_words(&ALL)];
            for &v in &vs {
                let src = row(&ALL, &ALL.map(|agg| one(agg, v)));
                merge(&ALL, &mut acc, &src).unwrap();
            }
            let n = vs.len() as u64;
            let sum: i64 = vs.iter().sum();
            let (min, max) = (*vs.iter().min().unwrap(), *vs.iter().max().unwrap());
            let int = |value: i64| State::Int {
                count: n,
                value: value.into(),
            };
            let float = |value: i64| State::Float {
                count: n,
                value: value as f64,
            };
            let expect = [
                State::Count(n),
                int(sum),
                float(sum),
                int(min),
                int(max),
                float(min),
                float(max),
            ];
            assert_eq!(states(&ALL, &acc), expect);
        }
    }

    #[test]
    fn merge_order_and_grouping_do_not_change_the_result() {
        let vs = values(7, 40);
        let singles: Vec<Vec<u64>> = vs
            .iter()
            .map(|&v| row(&ALL, &ALL.map(|agg| one(agg, v))))
            .collect();
        let fold = |rows: &mut dyn Iterator<Item = &Vec<u64>>| {
            let mut acc = vec![0; row_words(&ALL)];
            for r in rows {
                merge(&ALL, &mut acc, r).unwrap();
            }
            acc
        };
        let forward = fold(&mut singles.iter());
        let backward = fold(&mut singles.iter().rev());
        let halves = [
            fold(&mut singles[..13].iter()),
            fold(&mut singles[13..].iter()),
        ];
        let regrouped = fold(&mut halves.iter());
        // Small whole numbers sum exactly in f64, so even the float sum is order-independent.
        assert_eq!(forward, backward);
        assert_eq!(forward, regrouped);
    }

    #[test]
    fn empty_states_are_identities_whatever_their_other_words_hold() {
        let full = row(&ALL, &ALL.map(|agg| one(agg, 5)));
        let mut garbage = vec![0xdead_beef_u64; row_words(&ALL)];
        for (_, span) in spans(&ALL) {
            garbage[span.start] = 0;
        }
        let mut into_garbage = garbage.clone();
        merge(&ALL, &mut into_garbage, &full).unwrap();
        assert_eq!(into_garbage, full);
        let mut from_garbage = full.clone();
        merge(&ALL, &mut from_garbage, &garbage).unwrap();
        assert_eq!(from_garbage, full);
    }

    #[test]
    fn overflow_leaves_the_whole_row_unchanged() {
        let aggs = [Agg::Count, Agg::SumInt];
        let big = State::Int {
            count: 1,
            value: i128::MAX,
        };
        let mut dst = row(&aggs, &[State::Count(1), big]);
        let before = dst.clone();
        let src = row(&aggs, &[State::Count(1), big]);
        assert_eq!(merge(&aggs, &mut dst, &src), Err(AggError::Overflow));
        assert_eq!(dst, before);

        let aggs = [Agg::SumInt, Agg::Count];
        let mut dst = row(&aggs, &[one(Agg::SumInt, 1), State::Count(MAX_COUNT)]);
        let before = dst.clone();
        let src = row(&aggs, &[one(Agg::SumInt, 1), State::Count(1)]);
        assert_eq!(merge(&aggs, &mut dst, &src), Err(AggError::Overflow));
        assert_eq!(dst, before);
    }

    #[test]
    fn counts_stop_at_the_wire_range() {
        let aggs = [Agg::Count];
        let mut dst = row(&aggs, &[State::Count(MAX_COUNT - 1)]);
        merge(&aggs, &mut dst, &row(&aggs, &[State::Count(1)])).unwrap();
        assert_eq!(read_at(&aggs, &dst, 0), State::Count(MAX_COUNT));
        let mut r = vec![0; 1];
        assert_eq!(
            write_at(&aggs, &mut r, 0, State::Count(MAX_COUNT + 1)),
            Err(AggError::Overflow)
        );
    }

    #[test]
    fn sums_keep_the_full_i128_range() {
        let aggs = [Agg::SumInt];
        let at = |value: i128| State::Int { count: 1, value };
        let mut dst = row(&aggs, &[at(i128::from(i64::MAX) << 40)]);
        merge(&aggs, &mut dst, &row(&aggs, &[at(-1)])).unwrap();
        assert_eq!(
            read_at(&aggs, &dst, 0),
            State::Int {
                count: 2,
                value: (i128::from(i64::MAX) << 40) - 1
            }
        );
    }

    #[test]
    fn float_min_skips_nan_max_returns_it_and_signed_zeros_are_equal() {
        let aggs = [Agg::MinFloat, Agg::MaxFloat];
        let at = |value: f64| State::Float { count: 1, value };
        let mut acc = vec![0; row_words(&aggs)];
        for v in [f64::NAN, 2.0, -0.0, f64::INFINITY] {
            merge(&aggs, &mut acc, &row(&aggs, &[at(v), at(v)])).unwrap();
        }
        let State::Float { value: min, .. } = read_at(&aggs, &acc, 0) else {
            panic!()
        };
        let State::Float { value: max, .. } = read_at(&aggs, &acc, 1) else {
            panic!()
        };
        assert_eq!(min.to_bits(), 0.0f64.to_bits());
        assert!(max.is_nan());

        let mut only_nan = vec![0; row_words(&aggs)];
        merge(
            &aggs,
            &mut only_nan,
            &row(&aggs, &[at(f64::NAN), at(f64::NAN)]),
        )
        .unwrap();
        assert!(
            matches!(read_at(&aggs, &only_nan, 0), State::Float { value, .. } if value.is_nan())
        );
    }

    /// The engine's sketch of `values`, encoded.
    fn engine_sketch(values: impl IntoIterator<Item = i64>) -> (Hll, Vec<u8>) {
        let mut hll = Hll::new();
        for v in values {
            hll.insert_i64(v);
        }
        let bytes = encoded(&hll);
        (hll, bytes)
    }

    fn encoded(hll: &Hll) -> Vec<u8> {
        let mut bytes = Vec::new();
        hll.encode(&mut bytes);
        bytes
    }

    /// `aggs`' row of `counts`, its sketches `sketches` laid end to end, as a frame holds them,
    /// and their bytes. Every aggregate but a sketch is a count.
    fn sketch_row(aggs: &[Agg], counts: &[u64], sketches: &[&[u8]]) -> (Vec<u64>, Vec<u8>) {
        let mut row = row(
            aggs,
            &counts.iter().map(|&c| State::Count(c)).collect::<Vec<_>>(),
        );
        let mut bytes = Vec::new();
        let mut sketches = sketches.iter();
        for (_, span) in spans(aggs).filter(|(agg, _)| *agg == Agg::Sketch) {
            let sketch = sketches.next().unwrap();
            row[span.start + 1] = Slot::of(bytes.len()..bytes.len() + sketch.len()).word();
            bytes.extend_from_slice(sketch);
        }
        (row, bytes)
    }

    #[test]
    fn sketches_merge_as_the_engines_do() {
        let mut rng = Rng::new(11);
        // Empty, sparse and dense sketches, overlapping or not, and ranks up to the highest.
        let sizes = [0, 1, 40, 3_000, 5_461, 5_462, 20_000, 200_000];
        let mut arena = Arena::new(1 << 20).unwrap();
        for &a in &sizes {
            for &b in &sizes {
                let start = rng.below(100_000) as i64;
                let (mut engine, ours) = engine_sketch(0..a);
                let (theirs, other) = engine_sketch(start..start + b);
                arena.clear();
                let mut row = vec![0; 2];
                let (first, bytes) = sketch_row(&[Agg::Sketch], &[a as u64 + 1], &[&ours]);
                merge_row(&[Agg::Sketch], &mut row, &mut arena, &first, &bytes).unwrap();
                let (src, bytes) = sketch_row(&[Agg::Sketch], &[b as u64 + 1], &[&other]);
                merge_row(&[Agg::Sketch], &mut row, &mut arena, &src, &bytes).unwrap();
                engine.merge(&theirs);
                assert_eq!(
                    sketch_in(&row, arena.bytes()),
                    encoded(&engine),
                    "{a} and {b}"
                );
                assert_eq!(row[0], (a + b + 2) as u64);
            }
        }
    }

    #[test]
    fn an_empty_sketch_state_takes_the_other_and_its_stale_slot_is_ignored() {
        let (_, sketch) = engine_sketch(0..9_000);
        let aggs = [Agg::Sketch];
        let (full, bytes) = sketch_row(&aggs, &[9_000], &[&sketch]);
        // A stale slot reaching past any holder's bytes.
        let stale = [0, Slot::of(1 << 30..1 << 31).word()];
        let mut arena = Arena::new(1 << 16).unwrap();
        let mut row = stale;
        merge_row(&aggs, &mut row, &mut arena, &full, &bytes).unwrap();
        assert_eq!(
            (row[0], sketch_in(&row, arena.bytes())),
            (9_000, &sketch[..])
        );
        let before = (row, arena.used());
        merge_row(&aggs, &mut row, &mut arena, &stale, &bytes).unwrap();
        assert_eq!((row, arena.used()), before);
        // An empty state's sketch is the empty sketch, and writing a count leaves the slot.
        assert_eq!(sketch_in(&stale, &[]), sketch::EMPTY);
        write(Agg::Sketch, &mut row, State::Count(3)).unwrap();
        assert_eq!(row, [3, before.0[1]]);
    }

    #[test]
    fn a_full_arena_leaves_the_row_and_the_arena_unchanged() {
        let aggs = [Agg::Count, Agg::Sketch, Agg::Sketch];
        let (_, small) = engine_sketch(0..3);
        let (_, dense) = engine_sketch(0..20_000);
        let (first, bytes) = sketch_row(&aggs, &[1, 1, 1], &[&small, &small]);
        let place = |arena: &mut Arena| {
            let mut row = vec![0; row_words(&aggs)];
            merge_row(&aggs, &mut row, arena, &first, &bytes).unwrap();
            row
        };
        let placed = Arena::new(1 << 16)
            .map(|mut a| (place(&mut a), a.used()))
            .unwrap()
            .1;
        // Room for the first sketch's dense slot, but not for both.
        let mut arena = Arena::new(placed + sketch::DENSE_BYTES + 1).unwrap();
        let mut row = place(&mut arena);
        let (src, bytes) = sketch_row(&aggs, &[1, 1, 1], &[&dense, &dense]);
        let before = (row.clone(), arena.bytes().to_vec());
        assert_eq!(
            merge_row(&aggs, &mut row, &mut arena, &src, &bytes),
            Err(AggError::Full)
        );
        assert_eq!((row.clone(), arena.bytes().to_vec()), before);
        // The holder moves its sketches to a bigger arena and merges again.
        let mut bigger = Arena::new(1 << 16).unwrap();
        copy_sketches(&aggs, &mut row, arena.bytes(), &mut bigger).unwrap();
        merge_row(&aggs, &mut row, &mut bigger, &src, &bytes).unwrap();
        for (_, span) in spans(&aggs).skip(1) {
            assert_eq!(sketch_in(&row[span], bigger.bytes()), &dense[..]);
        }
    }

    #[test]
    fn a_sketch_beside_other_aggregates_merges_and_overflows_as_they_do() {
        let aggs = [Agg::Count, Agg::Sketch, Agg::SumInt];
        let (_, a) = engine_sketch(0..10);
        let (_, b) = engine_sketch(5..50);
        let build = |count: u64, sketch: &[u8]| {
            let (mut row, bytes) = sketch_row(&aggs[..2], &[count, count], &[sketch]);
            row.extend([0; 3]);
            write_at(&aggs, &mut row, 2, one(Agg::SumInt, 2)).unwrap();
            (row, bytes)
        };
        let mut arena = Arena::new(1 << 16).unwrap();
        let mut dst = vec![0; row_words(&aggs)];
        let (src, bytes) = build(10, &a);
        merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
        let (src, bytes) = build(45, &b);
        merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
        let (_, union) = engine_sketch(0..50);
        let sketch = spans(&aggs).nth(1).unwrap().1;
        assert_eq!(sketch_in(&dst[sketch], arena.bytes()), &union[..]);
        assert_eq!(read_at(&aggs, &dst, 0), State::Count(55));
        assert_eq!(read_at(&aggs, &dst, 1), State::Count(55));
        assert_eq!(read_at(&aggs, &dst, 2), State::Int { count: 2, value: 4 });

        let (mut dst, _) = build(MAX_COUNT, &a);
        let before = (dst.clone(), arena.used());
        assert_eq!(
            merge_row(&aggs, &mut dst, &mut arena, &src, &bytes),
            Err(AggError::Overflow)
        );
        assert_eq!((dst, arena.used()), before);
    }

    #[test]
    fn states_round_trip_and_a_mismatched_type_is_rejected() {
        let expect = ALL.map(|agg| one(agg, -42));
        assert_eq!(states(&ALL, &row(&ALL, &expect)), expect);
        let mut r = vec![0; row_words(&ALL)];
        assert_eq!(
            write_at(&ALL, &mut r, 0, one(Agg::SumInt, 1)),
            Err(AggError::Mismatch)
        );
        assert_eq!(
            write_at(&ALL, &mut r, 1, State::Count(1)),
            Err(AggError::Mismatch)
        );
        assert_eq!(
            write_at(&ALL, &mut r, 3, one(Agg::MinFloat, 1)),
            Err(AggError::Mismatch)
        );
    }

    /// Row `i`'s raw values for one aggregate, as a scan reads them, some NULL, with extremes
    /// and float specials among them; and the same values as a dictionary column, row `i` at
    /// entry `ids[i]`.
    struct Raw {
        ints: Vec<i64>,
        floats: Vec<f64>,
        present: Vec<u8>,
        ids: Vec<u32>,
        int_entries: Vec<i64>,
        float_entries: Vec<f64>,
    }

    fn raw(rng: &mut Rng, n: usize) -> Raw {
        let specials = [i64::MIN, i64::MAX, -1, 0, 1];
        let floats = [
            f64::NAN,
            -0.0,
            0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.5,
            -2.25,
        ];
        let ints: Vec<i64> = (0..n)
            .map(|_| match rng.below(4) {
                0 => specials[rng.below(5) as usize],
                _ => rng.next() as i64 >> rng.below(64),
            })
            .collect();
        let floats: Vec<f64> = (0..n)
            .map(|_| match rng.below(3) {
                0 => floats[rng.below(7) as usize],
                _ => (rng.next() as i64 >> 20) as f64 / 7.0,
            })
            .collect();
        let present = (0..n).map(|_| (rng.below(5) != 0) as u8 * rng.below(256).max(1) as u8);
        Raw {
            present: present.collect(),
            ids: (0..n as u32).rev().collect(),
            int_entries: ints.iter().rev().copied().collect(),
            float_entries: floats.iter().rev().copied().collect(),
            ints,
            floats,
        }
    }

    /// `agg`'s input from `raw`, in one of the shapes a scan's column has.
    fn input(agg: Agg, raw: &Raw, shape: u64) -> Input<'_> {
        let present = &raw.present[..];
        let float = matches!(agg, Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat);
        match (shape % 3, float) {
            (0, _) if agg == Agg::Count => Input::Rows,
            (1, _) if agg == Agg::Count => Input::Present(present),
            (0, false) => Input::Int {
                values: &raw.ints,
                present,
            },
            (0, true) => Input::Float {
                values: &raw.floats,
                present,
            },
            (1, false) => Input::IntDict {
                ids: &raw.ids,
                entries: &raw.int_entries,
                present,
            },
            (1, true) => Input::FloatDict {
                ids: &raw.ids,
                entries: &raw.float_entries,
                present,
            },
            // A sketch of floats, or a COUNT of them.
            _ if agg == Agg::Sketch || agg == Agg::Count => Input::Float {
                values: &raw.floats,
                present,
            },
            _ => input(agg, raw, 0),
        }
    }

    /// Row `i`'s one-value partial for `agg`, as the scan builds it today from `raw`: its
    /// state, and its sketch's value.
    fn partial(agg: Agg, raw: &Raw, input: Input, offset: i8, i: usize) -> (State, Option<i64>) {
        let float = matches!(input, Input::Float { .. } | Input::FloatDict { .. });
        let n = match input {
            Input::Rows => 1,
            _ => u64::from(raw.present[i] != 0),
        };
        match agg {
            Agg::Count => (State::Count(n), None),
            Agg::Sketch => {
                let v = if float {
                    float_key(raw.floats[i]) as i64
                } else {
                    raw.ints[i]
                };
                (State::Count(n), (n == 1).then_some(v))
            }
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => {
                let value = (i128::from(raw.ints[i]) + i128::from(offset)) * i128::from(n);
                (State::Int { count: n, value }, None)
            }
            _ => {
                let value = if n == 1 {
                    raw.floats[i] + f64::from(offset)
                } else {
                    0.0
                };
                (State::Float { count: n, value }, None)
            }
        }
    }

    const EVERY: [Agg; 8] = [
        Agg::Count,
        Agg::SumInt,
        Agg::SumFloat,
        Agg::MinInt,
        Agg::MaxInt,
        Agg::MinFloat,
        Agg::MaxFloat,
        Agg::Sketch,
    ];

    #[test]
    fn updating_with_raw_values_holds_what_merging_one_value_partials_does() {
        // Rows of random aggregates over a few groups, some rows filtered out: every state,
        // sketch and arena byte as the scan's one-row partials merged would leave them.
        let mut rng = Rng::new(23);
        for case in 0..400 {
            let aggs: Vec<Agg> = (0..1 + rng.below(4))
                .map(|_| EVERY[rng.below(8) as usize])
                .collect();
            let (rw, n, groups) = (
                row_words(&aggs),
                1 + rng.below(150) as usize,
                1 + rng.below(6),
            );
            let raws: Vec<Raw> = aggs.iter().map(|_| raw(&mut rng, n)).collect();
            let inputs: Vec<(Input, i8)> = aggs
                .iter()
                .zip(&raws)
                .map(|(&agg, raw)| (input(agg, raw, rng.next()), rng.next() as i8))
                .collect();
            let ids: Vec<u32> = (0..n)
                .map(|_| match rng.below(8) {
                    0 => NO_GROUP,
                    _ => rng.below(groups) as u32,
                })
                .collect();
            let (mut merged, mut updated) =
                (vec![0; groups as usize * rw], vec![0; groups as usize * rw]);
            let (mut merged_arena, mut updated_arena) =
                (Arena::new(1 << 20).unwrap(), Arena::new(1 << 20).unwrap());
            for (i, &id) in ids.iter().enumerate().filter(|&(_, &id)| id != NO_GROUP) {
                let (mut src, mut sketches) = (vec![0; rw], Vec::new());
                for (((agg, span), &(input, offset)), raw) in spans(&aggs).zip(&inputs).zip(&raws) {
                    let offset = if agg == Agg::Sketch { 0 } else { offset };
                    let (state, sketched) = partial(agg, raw, input, offset, i);
                    write(agg, &mut src[span.clone()], state).unwrap();
                    if let Some(v) = sketched {
                        let one = sketch::of_value(v);
                        src[span.start + 1] =
                            Slot::of(sketches.len()..sketches.len() + one.len()).word();
                        sketches.extend_from_slice(&one);
                    }
                }
                let dst = &mut merged[id as usize * rw..][..rw];
                merge_row(&aggs, dst, &mut merged_arena, &src, &sketches).unwrap();
            }
            let applied =
                update_sketches(&aggs, &mut updated, rw, &mut updated_arena, &ids, &inputs);
            assert_eq!(applied, Ok(n), "case {case}");
            for ((agg, span), &(input, offset)) in spans(&aggs).zip(&inputs) {
                if agg != Agg::Sketch {
                    update(agg, span, &mut updated, rw, &ids, input, offset).unwrap();
                }
            }
            assert_eq!(updated, merged, "case {case}: {aggs:?}");
            assert_eq!(
                updated_arena.bytes(),
                merged_arena.bytes(),
                "case {case}: {aggs:?}"
            );
        }
    }

    #[test]
    fn an_update_that_overflows_stops_at_that_row_with_the_rows_before_applied() {
        // Group 0 takes row 0; group 1, at its limit, fails row 1 unchanged.
        let ids = [0, 1, 0];
        let values = [5, 7, 9];
        let int = Input::Int {
            values: &values,
            present: &[1; 3],
        };
        for (agg, input, full) in [
            (Agg::Count, Input::Rows, State::Count(MAX_COUNT)),
            (
                Agg::SumInt,
                int,
                State::Int {
                    count: 1,
                    value: i128::MAX - 6,
                },
            ),
            (
                Agg::MinInt,
                int,
                State::Int {
                    count: MAX_COUNT,
                    value: 0,
                },
            ),
            (
                Agg::MaxFloat,
                Input::Float {
                    values: &[0.5, 1.5, 2.5],
                    present: &[1; 3],
                },
                State::Float {
                    count: MAX_COUNT,
                    value: 0.0,
                },
            ),
        ] {
            let mut rows = vec![0; 2 * agg.words()];
            write(agg, &mut rows[agg.words()..], full).unwrap();
            let before = rows[agg.words()..].to_vec();
            let span = 0..agg.words();
            let result = update(agg, span, &mut rows, agg.words(), &ids, input, 0);
            assert_eq!(result, Err(AggError::Overflow), "{agg:?}");
            assert_eq!(
                rows[agg.words()..],
                before[..],
                "{agg:?}: the failing row's state"
            );
            let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) =
                read(agg, &rows[..agg.words()]);
            assert_eq!(count, 1, "{agg:?}: row 0 applied");
        }
    }

    #[test]
    fn a_sketch_update_that_overflows_its_count_stops_at_that_row() {
        let (aggs, values) = ([Agg::Sketch], [5, 7, 9]);
        let rw = row_words(&aggs);
        let mut rows = vec![0; 2 * rw];
        rows[rw] = MAX_COUNT;
        let mut arena = Arena::new(1 << 16).unwrap();
        let int = Input::Int {
            values: &values,
            present: &[1; 3],
        };
        let result = update_sketches(&aggs, &mut rows, rw, &mut arena, &[0, 1, 0], &[(int, 0)]);
        assert_eq!(result, Err(AggError::Overflow));
        assert_eq!(rows[rw..], [MAX_COUNT, 0], "the failing row's state");
        assert_eq!(rows[0], 1, "row 0 applied");
    }

    #[test]
    fn sketches_stop_at_the_first_row_whose_inserts_do_not_fit() {
        // Two sketches a row in an arena with room for a few rows' new sketches: the row that
        // does not fit changes neither sketch, nor the arena.
        let aggs = [Agg::Sketch, Agg::Count, Agg::Sketch];
        let rw = row_words(&aggs);
        let values: Vec<i64> = (0..64).collect();
        let input = Input::Int {
            values: &values,
            present: &[1; 64],
        };
        let inputs = [(input, 0), (Input::Rows, 0), (input, 0)];
        let ids: Vec<u32> = (0..64).collect();
        let mut rows = vec![0; 64 * rw];
        let mut arena = Arena::new(100).unwrap();
        let n = update_sketches(&aggs, &mut rows, rw, &mut arena, &ids, &inputs).unwrap();
        assert!(0 < n && n < 64, "{n} rows");
        let used = arena.used();
        assert_eq!(rows[n * rw..], vec![0; (64 - n) * rw][..]);
        assert_eq!(
            update_sketches(&aggs, &mut rows, rw, &mut arena, &ids[n..n + 1], &inputs),
            Ok(0)
        );
        assert_eq!(arena.used(), used);
        for row in rows[..n * rw].chunks(rw) {
            assert_eq!(
                (row[0], row[2], row[3]),
                (1, 0, 1),
                "each sketch took its value"
            );
        }
    }

    #[test]
    fn inputs_of_the_wrong_type_are_rejected() {
        let mut rows = vec![0; 3];
        let floats = Input::Float {
            values: &[1.0],
            present: &[1],
        };
        assert_eq!(
            update(Agg::SumInt, 0..3, &mut rows, 3, &[0], floats, 0),
            Err(AggError::Mismatch)
        );
        assert_eq!(
            update(Agg::Sketch, 0..2, &mut rows, 3, &[0], floats, 0),
            Err(AggError::Mismatch)
        );
        assert_eq!(
            update(
                Agg::MinFloat,
                0..2,
                &mut rows,
                3,
                &[0],
                Input::Present(&[1]),
                0
            ),
            Err(AggError::Mismatch)
        );
        let mut arena = Arena::new(64).unwrap();
        for input in [Input::Rows, Input::Present(&[1])] {
            let (rows, inputs) = (&mut rows[..2], [(input, 0)]);
            let result = update_sketches(&[Agg::Sketch], rows, 2, &mut arena, &[0], &inputs);
            assert_eq!(result, Err(AggError::Mismatch));
        }
        assert_eq!(rows, [0; 3]);
    }

    #[test]
    fn floats_are_sketched_by_the_engines_order_key() {
        use wcol_engine::ops::query::float_key::float_key as engines;
        let specials = [
            f64::NAN,
            -f64::NAN,
            -0.0,
            0.0,
            1.5,
            -1.5,
            f64::INFINITY,
            f64::MIN,
        ];
        for v in specials
            .into_iter()
            .chain((0..1000).map(|i| (i as f64 - 500.0) / 3.0))
        {
            assert_eq!(float_key(v), engines(v), "{v}");
        }
    }
}
