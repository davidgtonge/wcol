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
//! `approx_count_distinct` keeps a [`Agg::Sketch`], and a text MIN or MAX a [`Agg::MinText`] or
//! [`Agg::MaxText`]: a held state, its count and the [`Slot`] where its bytes lie in the bytes
//! of the row's holder: a frame's payload, a run block, or the [`Arena`] of a table or a group.
//! A sketch is in the encoding `sketch.rs` defines, a value in `text.rs`'s. Rows stay a fixed
//! number of words; held states cost what they encode in
//! ([sparse sketches](../docs/sparse-sketches.md)). A row whose held states merge needs its
//! holder's arena, and the source's bytes.

use core::ops::Range;

use crate::arena::{self, Arena, Kind, Slot};
#[cfg(test)]
use crate::bytes::copy_short;
use crate::sketch;
use crate::text::{self, Side};

mod input;
mod runs;
mod update;

pub(crate) use input::{by_width, same, sketched, text_at};
pub use input::{
    check_inputs, FloatEntries, FloatRows, Input, IntEntries, IntRows, TextEntries, TextRows,
};
pub use runs::{KeptRows, Runs};
pub(crate) use update::{codeviations, count, floats, fold, present_count, Ints, Need, NO_INTS};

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
    /// A count and the [`Slot`] of the least text value, by bytes.
    MinText,
    /// A count and the [`Slot`] of the greatest text value, by bytes.
    MaxText,
    /// Pairs of numbers' [`Codeviation`]: a number is a pair with itself.
    Codeviation,
}

/// The values an aggregate reads of its input ([`Agg::reads`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reads {
    /// None: only whether each is NULL.
    Presence,
    Ints,
    Floats,
    /// Integers or floats.
    Numbers,
    Text,
    /// Integers or floats, or a text column of [`PAIR`]s.
    Pairs,
}

impl Agg {
    /// The values this aggregate reads: what a scan's inputs ([`check_inputs`]) and a Raw
    /// frame's columns are checked against.
    pub(crate) const fn reads(self) -> Reads {
        match self {
            Agg::Count => Reads::Presence,
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => Reads::Ints,
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => Reads::Floats,
            Agg::Sketch => Reads::Numbers,
            Agg::MinText | Agg::MaxText => Reads::Text,
            Agg::Codeviation => Reads::Pairs,
        }
    }

    /// Whether a table keeps this aggregate's state in integer columns: a count, and an integer
    /// SUM, MIN or MAX's value.
    pub(crate) const fn integer(self) -> bool {
        matches!(self.reads(), Reads::Presence | Reads::Ints)
    }

    /// Words this aggregate occupies in a row: its count, then an `i128` (low word first), an
    /// `f64` sum's bits, a float min/max's [`float_key`], a [`Codeviation`]'s three `f64`s' or a
    /// held state's [`Slot::word`].
    pub const fn words(self) -> usize {
        match self {
            Agg::Count => 1,
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => 3,
            Agg::SumFloat
            | Agg::MinFloat
            | Agg::MaxFloat
            | Agg::Sketch
            | Agg::MinText
            | Agg::MaxText => 2,
            Agg::Codeviation => 4,
        }
    }

    /// The kind of the state this aggregate holds in its holder's arena, if any.
    pub const fn held(self) -> Option<Kind> {
        match self {
            Agg::Sketch => Some(Kind::Sketch),
            Agg::MinText | Agg::MaxText => Some(Kind::Text),
            Agg::Count
            | Agg::SumInt
            | Agg::SumFloat
            | Agg::MinInt
            | Agg::MaxInt
            | Agg::MinFloat
            | Agg::MaxFloat
            | Agg::Codeviation => None,
        }
    }

    /// Which value a text MIN or MAX keeps.
    fn side(self) -> Side {
        match self {
            Agg::MinText => Side::Min,
            Agg::MaxText => Side::Max,
            Agg::Count
            | Agg::SumInt
            | Agg::SumFloat
            | Agg::MinInt
            | Agg::MaxInt
            | Agg::MinFloat
            | Agg::MaxFloat
            | Agg::Sketch
            | Agg::Codeviation => unreachable!("{self:?} keeps no text value"),
        }
    }
}

/// A sketch's registers: a precision of 14 bits, the same in every worker so that sketches merge.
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
/// held state's is its count: its sketch or value crosses the boundary as bytes, not as a
/// `State`.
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
    /// A key breaks what the plan proved of it ([`crate::schema::Proofs`]): a part wider than
    /// its width, or NULL where no part may be. Nothing was changed.
    Unproven,
    /// The destination's arena has no room for the row's held states to grow. Nothing in the
    /// row or the arena was changed: the holder spills, or moves its states, and merges again.
    Full,
    /// A text value longer than [`text::MAX_TEXT`]: a MIN or MAX of a cut one could be wrong.
    TooLong,
}

/// Merge the partial state `src`, whose held states are in `sketches`, into `dst`, whose
/// held states are in `arena`; both rows are laid out for `aggs`. Either every aggregate is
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
        growth += held_growth(agg, d, arena, s, sketches);
    }
    if growth > arena::room(arena) {
        return Err(AggError::Full);
    }
    for (agg, span) in spans(aggs) {
        let (d, s) = (&mut dst[span.clone()], &src[span]);
        match agg.held() {
            Some(_) => apply_held(agg, d, arena, s, sketches),
            None => apply(agg, d, s),
        }
    }
    Ok(())
}

/// Merge `src` into the empty row `dst`, for aggregates without held states: each state copied,
/// and those empty in `src` zeroed, as [`merge_row`] leaves an empty row. Merging into empty
/// states cannot fail.
#[cfg(test)]
pub(crate) fn new_row(aggs: &[Agg], dst: &mut [u64], src: &[u64]) {
    debug_assert!(aggs.iter().all(|agg| agg.held().is_none()));
    copy_short(dst, src);
    for (_, span) in spans(aggs) {
        if src[span.start] == 0 {
            dst[span].fill(0);
        }
    }
}

/// The state a held state's words `w` hold, in its holder's `bytes`: `kind`'s empty state when
/// the state is empty, whose slot is stale.
pub fn held_in<'a>(kind: Kind, w: &[u64], bytes: &'a [u8]) -> &'a [u8] {
    match slot(w) {
        Some(slot) => arena::get(bytes, slot),
        None => kind.empty(),
    }
}

/// Each held state's kind and its words in a row, in aggregate order.
pub fn held_spans(aggs: &[Agg]) -> impl Iterator<Item = (Kind, Range<usize>)> + Clone + '_ {
    spans(aggs).filter_map(|(agg, span)| Some((agg.held()?, span)))
}

/// `row`'s held states in its holder's `bytes`, in aggregate order: what a run's group holds.
pub fn row_held<'a>(
    aggs: &'a [Agg],
    row: &'a [u64],
    bytes: &'a [u8],
) -> impl Iterator<Item = &'a [u8]> + Clone + 'a {
    held_spans(aggs).map(move |(kind, span)| held_in(kind, &row[span], bytes))
}

/// Point `row`'s held slots at `bytes`, which hold its states end to end in aggregate order
/// from `from`, as [`row_held`] gives them.
pub fn locate_held(aggs: &[Agg], row: &mut [u64], bytes: &[u8], from: usize) {
    let mut at = from;
    for (_, span) in held_spans(aggs) {
        let len = arena::len(&bytes[at..]);
        row[span.start + 1] = Slot::of(at..at + len).word();
        at += len;
    }
}

/// A held state's slot, unless the state is empty.
pub(crate) fn slot(w: &[u64]) -> Option<Slot> {
    (w[0] != 0).then(|| Slot::from_word(w[1]))
}

/// Copy `row`'s held states from `from`, the bytes of the holder it was copied from, into
/// `to`, each in a slot of its length, pointing the row at them. Fails, part done, when `to`
/// has no room: callers size `to` for every state they copy into it.
pub fn copy_held(
    aggs: &[Agg],
    row: &mut [u64],
    from: &[u8],
    to: &mut Arena,
) -> Result<(), arena::Full> {
    for (_, span) in held_spans(aggs) {
        let w = &mut row[span];
        if let Some(slot) = slot(w) {
            w[1] = arena::copy(to, arena::get(from, slot))?.word();
        }
    }
    Ok(())
}

/// The state in `w`, one aggregate's words of a row (its span from [`spans`]).
pub fn read(agg: Agg, w: &[u64]) -> State {
    match agg {
        Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText => State::Count(w[0]),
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
        Agg::Codeviation => State::Float {
            count: w[0],
            value: Codeviation::of(w).sum,
        },
    }
}

/// Set the state in `w`, one aggregate's words of a row (its span from [`spans`]). A held
/// state's slot is left for the caller to set, and a [`Codeviation`] is no `State`.
pub fn write(agg: Agg, w: &mut [u64], state: State) -> Result<(), AggError> {
    let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
    if count > MAX_COUNT {
        return Err(AggError::Overflow);
    }
    match (agg, state) {
        (Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText, State::Count(count)) => {
            w[0] = count
        }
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
pub(crate) fn check(agg: Agg, d: &[u64], s: &[u64]) -> Result<(), AggError> {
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

/// Merge `s` into `d`, of an aggregate that holds no state in an arena ([`apply_held`]).
pub(crate) fn apply(agg: Agg, d: &mut [u64], s: &[u64]) {
    debug_assert!(agg.held().is_none());
    if s[0] == 0 {
        return;
    }
    if d[0] == 0 {
        d.copy_from_slice(s);
        return;
    }
    let count = d[0] + s[0];
    match agg {
        Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText => {}
        Agg::Codeviation => Codeviation::of(d).and(Codeviation::of(s)).put(d),
        Agg::SumInt => set_int(d, int_at(d) + int_at(s)),
        Agg::MinInt => set_int(d, int_at(d).min(int_at(s))),
        Agg::MaxInt => set_int(d, int_at(d).max(int_at(s))),
        // In arrival order: the last bits can differ between runs
        // (`docs/hosting.md`, known properties).
        Agg::SumFloat => d[1] = (f64::from_bits(d[1]) + f64::from_bits(s[1])).to_bits(),
        Agg::MinFloat => d[1] = d[1].min(s[1]),
        Agg::MaxFloat => d[1] = d[1].max(s[1]),
    }
    d[0] = count;
}

/// The bytes of a pair in a text column: two `f64`s, little-endian.
pub const PAIR: usize = 16;

/// Pairs' count, each side's mean, and the sum of the products of their deviations from the
/// means: a number's variance, of a pair with itself, and two numbers' covariance, but for the
/// division. The sum is kept beside the means, never taken from sums of squares, which lose it
/// where the means are large against the deviations. Merging is the pairwise update of Chan,
/// Golub and LeVeque; a pair merges as a state of its own, and pairs all alike sum to 0 exactly.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Codeviation {
    count: u64,
    means: [f64; 2],
    sum: f64,
}

impl Codeviation {
    fn of(w: &[u64]) -> Self {
        Self {
            count: w[0],
            means: [f64::from_bits(w[1]), f64::from_bits(w[2])],
            sum: f64::from_bits(w[3]),
        }
    }

    fn one(means: [f64; 2]) -> Self {
        Self {
            count: 1,
            means,
            sum: 0.0,
        }
    }

    fn put(self, w: &mut [u64]) {
        let [x, y] = self.means;
        w[0] = self.count;
        w[1..4].copy_from_slice(&[x.to_bits(), y.to_bits(), self.sum.to_bits()]);
    }

    /// Both's pairs, `other`'s at least one.
    #[inline(always)]
    fn and(self, other: Self) -> Self {
        if self.count == 0 {
            return other;
        }
        let count = self.count + other.count;
        let added = other.count as f64;
        let share = added / count as f64;
        let ([x, y], [own_x, own_y]) = (other.means, self.means);
        let means = [own_x + (x - own_x) * share, own_y + (y - own_y) * share];
        Self {
            count,
            means,
            // From one mean before and the other after, as DuckDB's: an infinity makes it NaN.
            sum: self.sum + other.sum + (x - own_x) * (y - means[1]) * added,
        }
    }
}

/// Bytes merging held state `s`, its bytes in `sketches`, into `d`, its bytes in `arena`,
/// allocates there ([`sketch::growth`], [`text::growth`]): none for an aggregate that holds no
/// state in an arena, or an empty `s`.
pub(crate) fn held_growth(agg: Agg, d: &[u64], arena: &Arena, s: &[u64], sketches: &[u8]) -> usize {
    let Some(kind) = agg.held().filter(|_| s[0] != 0) else {
        return 0;
    };
    let src = held_in(kind, s, sketches);
    match kind {
        Kind::Sketch => sketch::growth(arena, slot(d), src),
        Kind::Text => text::growth(arena, slot(d), text::value(src), agg.side()),
    }
}

/// Merge held state `s`, its bytes in `sketches`, into `d`, its bytes in `arena`, which the
/// caller checked has room ([`held_growth`]).
pub(crate) fn apply_held(agg: Agg, d: &mut [u64], arena: &mut Arena, s: &[u64], sketches: &[u8]) {
    let Some(kind) = agg.held().filter(|_| s[0] != 0) else {
        return;
    };
    let src = held_in(kind, s, sketches);
    let merged = match kind {
        Kind::Sketch => sketch::merge(arena, slot(d), src),
        Kind::Text => text::merge(arena, slot(d), text::value(src), agg.side()),
    };
    // The caller checked the room for every held state's growth.
    d[1] = merged.expect("room for the row's held states").word();
    d[0] += s[0];
}

/// Keep text value `value` in `w`, a text MIN or MAX's words, its bytes in `arena`, which the
/// caller checked has room ([`text::growth`]).
pub(crate) fn keep_text(agg: Agg, w: &mut [u64], arena: &mut Arena, value: &[u8]) {
    let kept = text::merge(arena, slot(w), value, agg.side());
    w[1] = kept.expect("room for the row's held states").word();
    w[0] += 1;
}

/// Bytes keeping text value `value` in `w`, a text MIN or MAX's words, allocates in `arena`.
pub(crate) fn text_growth(agg: Agg, w: &[u64], arena: &Arena, value: &[u8]) -> usize {
    text::growth(arena, slot(w), value, agg.side())
}

pub(crate) fn int_at(w: &[u64]) -> i128 {
    ((u128::from(w[2]) << 64) | u128::from(w[1])) as i128
}

pub(crate) fn set_int(w: &mut [u64], value: i128) {
    w[1] = value as u64;
    w[2] = ((value as u128) >> 64) as u64;
}

/// DuckDB's DOUBLE total order as `u64`: `-0.0` and `0.0` share a key, and every NaN shares
/// the greatest key, so MIN skips NaN unless it is the only value and MAX returns it. The
/// kernels' copy is `wcol_predicate::float_key`; this crate depends on nothing, so it keeps its
/// own, and a test holds the two equal.
pub(crate) fn float_key(v: f64) -> u64 {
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
pub fn canonical(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
}

#[cfg(test)]
mod tests;
