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

/// One aggregate's raw input for a batch, as the scan's columns hold it: row `i`'s value is at
/// `i`, at the column's physical width, or for a dictionary column at entry `ids[i]`, and NULL
/// when `present[i]` is zero.
#[derive(Clone, Copy, Debug)]
pub enum Input<'a> {
    /// COUNT(*): every row counts.
    Rows,
    /// A column only COUNT reads, and only whether each value is NULL: a text one, say.
    Present(&'a [u8]),
    Int {
        values: IntRows<'a>,
        present: &'a [u8],
    },
    Float {
        values: FloatRows<'a>,
        present: &'a [u8],
    },
    IntDict {
        ids: &'a [u32],
        entries: IntEntries<'a>,
        present: &'a [u8],
    },
    FloatDict {
        ids: &'a [u32],
        entries: FloatEntries<'a>,
        present: &'a [u8],
    },
    Text {
        values: TextRows<'a>,
        present: &'a [u8],
    },
    TextDict {
        ids: &'a [u32],
        entries: TextEntries<'a>,
        present: &'a [u8],
    },
}

impl<'a> Input<'a> {
    /// Which rows have a value: `None` for COUNT(*)'s, which counts every row.
    pub(crate) fn present(self) -> Option<&'a [u8]> {
        use Input::*;
        match self {
            Rows => None,
            Present(present)
            | Int { present, .. }
            | Float { present, .. }
            | IntDict { present, .. }
            | FloatDict { present, .. }
            | Text { present, .. }
            | TextDict { present, .. } => Some(present),
        }
    }
}

/// A batch's integers, a row each, at their physical width: INT64, INT32, and booleans a byte
/// each (0 or 1). Read as `i64`; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntRows<'a> {
    I64(&'a [i64]),
    I32(&'a [i32]),
    Bools(&'a [u8]),
}

/// A batch's floats, a row each, at their physical width: DOUBLE and FLOAT. Read as `f64`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FloatRows<'a> {
    F64(&'a [f64]),
    F32(&'a [f32]),
}

/// `$body` with `$v` bound to the slice an [`IntRows`] or [`FloatRows`] holds, whatever its
/// width: one match outside a loop, so the loop is compiled for each width rather than
/// matching each row. The body reads a row as `i64::from(v[i])` or `f64::from(v[i])`, which is
/// no conversion at all for the 64-bit widths. For [`IntEntries`], `$v` is a function reading
/// entry `id` as an `i64`, at the dictionary's width.
macro_rules! by_width {
    (IntRows, $rows:expr, |$v:ident| $body:expr) => {
        match $rows {
            #[allow(clippy::useless_conversion)]
            IntRows::I64($v) => $body,
            IntRows::I32($v) => $body,
            IntRows::Bools($v) => $body,
        }
    };
    (FloatRows, $rows:expr, |$v:ident| $body:expr) => {
        match $rows {
            #[allow(clippy::useless_conversion)]
            $crate::agg::FloatRows::F64($v) => $body,
            $crate::agg::FloatRows::F32($v) => $body,
        }
    };
    (IntEntries, $entries:expr, |$v:ident| $body:expr) => {
        match $entries {
            IntEntries::Bools(e) => {
                let $v = |id: usize| i64::from(e[id]);
                $body
            }
            IntEntries::Int32(e) => {
                let (e, _) = e.as_chunks::<4>();
                let $v = |id: usize| i64::from(i32::from_le_bytes(e[id]));
                $body
            }
            IntEntries::Int64(e) => {
                let (e, _) = e.as_chunks::<8>();
                let $v = |id: usize| i64::from_le_bytes(e[id]);
                $body
            }
        }
    };
}

pub(crate) use by_width;

impl IntRows<'_> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> i64 {
        by_width!(IntRows, self, |v| i64::from(v[i]))
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => eq(a, b),
            (Self::I32(a), Self::I32(b)) => eq(a, b),
            (Self::Bools(a), Self::Bools(b)) => eq(a, b),
            _ => false,
        }
    }
}

impl FloatRows<'_> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> f64 {
        by_width!(FloatRows, self, |v| f64::from(v[i]))
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (Self::F64(a), Self::F64(b)) => eq(a, b),
            (Self::F32(a), Self::F32(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A dictionary's integers as their Parquet page holds them, little-endian: booleans a byte
/// each, INT32 four bytes, INT64 eight. Read in place; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntEntries<'a> {
    Bools(&'a [u8]),
    Int32(&'a [u8]),
    Int64(&'a [u8]),
}

impl IntEntries<'_> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(&self, id: usize) -> i64 {
        by_width!(IntEntries, *self, |entry| entry(id))
    }

    /// Whether both lend the same bytes, so one fold serves both.
    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (IntEntries::Bools(a), IntEntries::Bools(b))
            | (IntEntries::Int32(a), IntEntries::Int32(b))
            | (IntEntries::Int64(a), IntEntries::Int64(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A dictionary's floats as their Parquet page holds them, little-endian: FLOAT four bytes,
/// DOUBLE eight. Read in place; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatEntries<'a> {
    Float(&'a [u8]),
    Double(&'a [u8]),
}

impl FloatEntries<'_> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(&self, id: usize) -> f64 {
        match *self {
            FloatEntries::Float(e) => f64::from(f32::from_le_bytes(fixed(e, id))),
            FloatEntries::Double(e) => f64::from_le_bytes(fixed(e, id)),
        }
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (FloatEntries::Float(a), FloatEntries::Float(b))
            | (FloatEntries::Double(a), FloatEntries::Double(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A batch's text values, a row each: row `i`'s bytes start at `starts[i]` in `bytes` and are
/// `lengths[i]` long, or without lengths, end where row `i + 1`'s start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextRows<'a> {
    pub starts: &'a [u32],
    pub lengths: Option<&'a [u32]>,
    pub bytes: &'a [u8],
}

impl<'a> TextRows<'a> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> &'a [u8] {
        let start = self.starts[i] as usize;
        let end = match self.lengths {
            Some(lengths) => start + lengths[i] as usize,
            None => self.starts[i + 1] as usize,
        };
        &self.bytes[start..end]
    }
}

/// A dictionary's text entries: entry `id` ends at `ends[id]` in `bytes`, where the entry
/// before it ends, or at 0, it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextEntries<'a> {
    pub ends: &'a [u32],
    pub bytes: &'a [u8],
}

impl<'a> TextEntries<'a> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, id: usize) -> &'a [u8] {
        let start = match id {
            0 => 0,
            _ => self.ends[id - 1] as usize,
        };
        &self.bytes[start..self.ends[id] as usize]
    }
}

/// The `N` bytes of fixed-width entry `id`.
#[inline]
fn fixed<const N: usize>(entries: &[u8], id: usize) -> [u8; N] {
    entries[id * N..id * N + N].try_into().expect("N bytes")
}

/// `Mismatch` unless there is an input for each aggregate and each reads its input
/// ([`Agg::reads`]). A COUNT takes any but text, whose presence it is given alone
/// ([`Input::Present`]).
pub fn check_inputs(aggs: &[Agg], inputs: &[(Input, i8)]) -> Result<(), AggError> {
    use Input::*;
    let reads = |agg: Agg, input: Input| match agg.reads() {
        Reads::Presence => !matches!(input, Text { .. } | TextDict { .. }),
        Reads::Ints => matches!(input, Int { .. } | IntDict { .. }),
        Reads::Floats => matches!(input, Float { .. } | FloatDict { .. }),
        Reads::Numbers => matches!(
            input,
            Int { .. } | IntDict { .. } | Float { .. } | FloatDict { .. }
        ),
        Reads::Text => matches!(input, Text { .. } | TextDict { .. }),
        Reads::Pairs => !matches!(input, Rows | Present(_) | TextDict { .. }),
    };
    let reads_all = aggs
        .iter()
        .zip(inputs)
        .all(|(&agg, &(input, _))| reads(agg, input));
    match aggs.len() == inputs.len() && reads_all {
        true => Ok(()),
        false => Err(AggError::Mismatch),
    }
}

/// A group and a run of its rows, as the inputs number them ([`Runs`]).
pub(crate) type Run = (usize, Range<usize>);

/// A batch's kept rows by group, as a scan keys them: run `k` is group `groups[k]`'s rows from
/// batch row `heads[k]` up to the next run's head, the last's up to `end`, and of them those
/// whose bit in `kept` is set, or all of them with no bits. The inputs' row `i` is batch row
/// `start + i`, and no row before the first head is kept. A run folds in registers and writes
/// its group's state once; a filtered one costs its kept rows, found by their bits, not every
/// row.
#[derive(Clone, Copy, Debug)]
pub struct Runs<'a> {
    pub groups: &'a [u32],
    pub heads: &'a [u32],
    pub kept: Option<&'a [u32]>,
    pub start: usize,
    pub end: usize,
}

impl<'a> Runs<'a> {
    /// The inputs' rows.
    pub(crate) fn len(&self) -> usize {
        self.end - self.start
    }

    /// Each run's group and rows.
    pub(crate) fn each(self) -> impl Iterator<Item = Run> + 'a {
        let ends = self
            .heads
            .iter()
            .skip(1)
            .map(|&h| h as usize)
            .chain([self.end]);
        let rows = self.heads.iter().zip(ends);
        let rows = rows.map(move |(&h, end)| h as usize - self.start..end - self.start);
        self.groups.iter().map(|&g| g as usize).zip(rows)
    }

    /// The runs of the first `n` rows: a run they end within ends there.
    pub(crate) fn upto(self, n: usize) -> Self {
        let end = self.start + n;
        let k = self.heads.partition_point(|&h| (h as usize) < end);
        Self {
            groups: &self.groups[..k],
            heads: &self.heads[..k],
            end,
            ..self
        }
    }

    /// The runs, `n` at a time. A chunk whose rows are all kept, as an unfiltered scan's are,
    /// drops its bits: its runs are counted by their lengths and read in order, for a popcount
    /// of its words rather than one a run.
    pub(crate) fn chunks(self, n: usize) -> impl Iterator<Item = Self> + 'a {
        (0..self.groups.len()).step_by(n).map(move |a| {
            let b = self.groups.len().min(a + n);
            let end = self.heads.get(b).map_or(self.end, |&h| h as usize);
            let rows = self.heads[a] as usize - self.start..end - self.start;
            let all = self.kept_count(rows.clone()) == rows.len() as u64;
            Self {
                groups: &self.groups[a..b],
                heads: &self.heads[a..b],
                kept: self.kept.filter(|_| !all),
                end,
                ..self
            }
        })
    }

    /// How many of `rows` are kept: a popcount a word.
    #[inline]
    pub(crate) fn kept_count(&self, rows: Range<usize>) -> u64 {
        let Some(kept) = self.kept.filter(|_| !rows.is_empty()) else {
            return rows.len() as u64;
        };
        let (first, last) = (self.start + rows.start, self.start + rows.end - 1);
        let (low, high) = (u32::MAX << (first & 31), u32::MAX >> (31 - (last & 31)));
        let n = match (first >> 5, last >> 5) {
            (a, b) if a == b => (kept[a] & low & high).count_ones(),
            (a, b) => {
                let middle: u32 = kept[a + 1..b].iter().map(|w| w.count_ones()).sum();
                (kept[a] & low).count_ones() + middle + (kept[b] & high).count_ones()
            }
        };
        u64::from(n)
    }

    /// Whether `rows` are all kept, so read in order without a bit a row: with no bits, or
    /// sixteen or more whose bits are all set. Fewer are walked by their bits unchecked, as
    /// [`all_present`] leaves them: a filtered scan of many groups has runs of a row or two,
    /// and counting each one's bits cost more than walking them.
    fn all_kept(&self, rows: Range<usize>) -> bool {
        self.kept.is_none()
            || rows.len() >= 16 && self.kept_count(rows.clone()) == rows.len() as u64
    }

    /// The kept rows of `rows`, in order, a set bit at a time.
    pub(crate) fn kept_rows(self, rows: Range<usize>) -> impl Iterator<Item = usize> + 'a {
        let start = self.start;
        let mut bits = self.kept.map(|kept| {
            let bits = KeptRows::new(kept, start + rows.start..start + rows.end);
            (kept, bits)
        });
        let mut all = rows;
        core::iter::from_fn(move || match &mut bits {
            Some((kept, bits)) => bits.next(kept).map(|row| row - start),
            None => all.next(),
        })
    }
}

/// The kept rows of a range, in order, by their selection bits: a pass over them costs what
/// the kept rows do, not every row. Each word is read when reached, so the bits need not stay
/// borrowed between rows.
#[derive(Clone)]
pub struct KeptRows {
    word: usize,
    bits: u32,
    end: usize,
}

impl KeptRows {
    pub fn new(kept: &[u32], rows: Range<usize>) -> Self {
        let word = rows.start >> 5;
        let bits = match rows.is_empty() {
            true => 0,
            false => kept[word] & (u32::MAX << (rows.start & 31)),
        };
        Self {
            word,
            bits,
            end: rows.end,
        }
    }

    pub fn next(&mut self, kept: &[u32]) -> Option<usize> {
        while self.bits == 0 {
            self.word += 1;
            if self.word << 5 >= self.end {
                return None;
            }
            self.bits = kept[self.word];
        }
        let row = (self.word << 5) + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        (row < self.end).then_some(row)
    }
}

/// A run's present values of one input, which its COUNTs and integer SUMs, MINs and MAXes share,
/// each adding its offset ([`crate::columns::Columns::update`]). Only what they [`Need`] is folded; the rest is left
/// at its start.
#[derive(Clone, Copy)]
pub(crate) struct Ints {
    pub count: u64,
    pub sum: i128,
    pub min: i64,
    pub max: i64,
}

/// What the aggregates sharing an input need of a run besides its count.
#[derive(Clone, Copy, Default)]
pub(crate) struct Need {
    sum: bool,
    min_max: bool,
}

impl Need {
    pub(crate) fn of(agg: Agg) -> Self {
        Self {
            sum: agg == Agg::SumInt,
            min_max: matches!(agg, Agg::MinInt | Agg::MaxInt),
        }
    }

    pub(crate) fn and(self, other: Self) -> Self {
        Self {
            sum: self.sum | other.sum,
            min_max: self.min_max | other.min_max,
        }
    }
}

/// The [`Ints`] of integer `input` over each of `runs`, with its group, into `folds`; `Mismatch`
/// for another input, which is only counted ([`count`]). The input is matched once for all the
/// runs, as [`by_width!`] matches a width once for all the rows.
// Not inlined: inlined into `Columns::update`, the folds ran about 10% slower on Apple silicon
// (Q2's scan update on full hits), though they executed fewer instructions.
#[inline(never)]
pub(crate) fn fold(
    input: Input,
    need: Need,
    runs: Runs,
    folds: &mut [(usize, Ints)],
) -> Result<(), AggError> {
    match input {
        Input::Int { values, present } => {
            let narrow = !matches!(values, IntRows::I64(_));
            by_width!(IntRows, values, |v| {
                fold_runs(runs, folds, |rows| {
                    fold_needed(need, narrow, runs, rows, present, v, |&v| i64::from(v))
                })
            })
        }
        Input::IntDict {
            ids,
            entries,
            present,
        } => {
            let narrow = !matches!(entries, IntEntries::Int64(_));
            by_width!(IntEntries, entries, |entry| {
                fold_runs(runs, folds, |rows| {
                    fold_needed(need, narrow, runs, rows, present, ids, |&id| {
                        entry(id as usize)
                    })
                })
            })
        }
        _ => return Err(AggError::Mismatch),
    }
    Ok(())
}

/// Each of `runs`' group and `fold` of its rows, into `folds`.
#[inline(always)]
fn fold_runs(runs: Runs, folds: &mut [(usize, Ints)], fold: impl Fn(Range<usize>) -> Ints) {
    for (out, (g, rows)) in folds.iter_mut().zip(runs.each()) {
        *out = (g, fold(rows));
    }
}

/// Add each of `runs`' count of kept rows, those `input` has a value for, to its group's of
/// `counts`, in one pass: an input only COUNTs read folds nothing else. `Overflow` past
/// [`MAX_COUNT`], that run's group unchanged and the runs before it counted.
#[inline(never)]
pub(crate) fn count(input: Input, runs: Runs, counts: &mut [u64]) -> Result<(), AggError> {
    let present = input.present();
    for (g, rows) in runs.each() {
        let n = counts[g]
            + match present {
                None => runs.kept_count(rows),
                Some(present) => present_count(runs, rows, present),
            };
        if n > MAX_COUNT {
            return Err(AggError::Overflow);
        }
        counts[g] = n;
    }
    Ok(())
}

/// How many of `rows` are kept and `present`.
pub(crate) fn present_count(runs: Runs, rows: Range<usize>, present: &[u8]) -> u64 {
    let n = match runs.all_kept(rows.clone()) {
        true => present[rows].iter().filter(|&&p| p != 0).count(),
        false => runs.kept_rows(rows).filter(|&r| present[r] != 0).count(),
    };
    n as u64
}

/// [`fold_ints`] of what `need` says, of a run's `rows`. Values `narrow`, of at most 32 bits,
/// sum within an `i64` over fewer than 2^32 rows, so their sum is an `i64` until the run's end.
fn fold_needed<T>(
    need: Need,
    narrow: bool,
    runs: Runs,
    rows: Range<usize>,
    present: &[u8],
    raw: &[T],
    value: impl Fn(&T) -> i64,
) -> Ints {
    let narrow = narrow && u32::try_from(rows.len()).is_ok();
    let (r, p) = (runs, present);
    match (need.sum, need.min_max, narrow) {
        (true, false, false) => fold_ints::<true, false, false, T>(r, rows, p, raw, value),
        (true, false, true) => fold_ints::<true, false, true, T>(r, rows, p, raw, value),
        (false, _, _) => fold_ints::<false, true, false, T>(r, rows, p, raw, value),
        (true, true, false) => fold_ints::<true, true, false, T>(r, rows, p, raw, value),
        (true, true, true) => fold_ints::<true, true, true, T>(r, rows, p, raw, value),
    }
}

/// No values yet: the start of every fold.
pub(crate) const NO_INTS: Ints = Ints {
    count: 0,
    sum: 0,
    min: i64::MAX,
    max: i64::MIN,
};

/// Whether sixteen or more rows are all `present`, as a column's without NULLs are: checked
/// sixteen rows at a time without a branch, so a run with NULLs stops at its first sixteen that
/// has one. A run of fewer rows is said not to be, unchecked: its rows cost no more tested as
/// they fold, and a keyed scan of many groups, whose runs are mostly of a row, would pay for a
/// check every row.
fn all_present(present: &[u8]) -> bool {
    let (chunks, rest) = present.as_chunks::<16>();
    present.len() >= 16
        && chunks
            .iter()
            .all(|chunk| chunk.iter().fold(true, |all, &p| all & (p != 0)))
        && rest.iter().all(|&p| p != 0)
}

/// The [`Ints`] of a run's `rows`, `present` and `value(&raw[i])` its row `i`'s: the count, the
/// sum if `SUM` (an `i64` one if `NARROW`), the least and greatest if `MIN_MAX`. A run whose
/// every row is kept is read in order, and if every row is present too, without testing a row.
fn fold_ints<const SUM: bool, const MIN_MAX: bool, const NARROW: bool, T>(
    runs: Runs,
    rows: Range<usize>,
    present: &[u8],
    raw: &[T],
    value: impl Fn(&T) -> i64,
) -> Ints {
    if !runs.all_kept(rows.clone()) {
        let kept = runs.kept_rows(rows).map(|r| (present[r] != 0, &raw[r]));
        return fold_kept::<SUM, MIN_MAX, NARROW, _>(kept, value);
    }
    let (present, raw) = (&present[rows.clone()], &raw[rows]);
    match all_present(present) {
        true => fold_kept::<SUM, MIN_MAX, NARROW, _>(raw.iter().map(|r| (true, r)), value),
        false => {
            let rows = present.iter().map(|&p| p != 0).zip(raw);
            fold_kept::<SUM, MIN_MAX, NARROW, _>(rows, value)
        }
    }
}

/// The count of `rows` that are kept, and the sum and the least and greatest of their values.
#[inline(always)]
fn fold_kept<const SUM: bool, const MIN_MAX: bool, const NARROW: bool, R>(
    rows: impl Iterator<Item = (bool, R)>,
    value: impl Fn(R) -> i64,
) -> Ints {
    let (mut f, mut narrow) = (NO_INTS, 0i64);
    // A batch has fewer than 2^64 rows, so its sum of `i64`s fits `i128`; `NARROW` ones, an
    // `i64` ([`fold_needed`]), which adds in vector lanes.
    for (keep, r) in rows {
        f.count += u64::from(keep);
        // A NULL's value is not read: a dictionary's id for it need not be an entry's.
        let v = if keep { value(r) } else { 0 };
        match (SUM, NARROW) {
            (true, true) => narrow += v,
            (true, false) => f.sum += i128::from(v),
            (false, _) => {}
        }
        if MIN_MAX {
            f.min = if keep { f.min.min(v) } else { f.min };
            f.max = if keep { f.max.max(v) } else { f.max };
        }
    }
    if NARROW {
        f.sum = i128::from(narrow);
    }
    f
}

/// Whether two inputs are the same slices, so the aggregates reading them share a fold.
pub(crate) fn same(a: Input, b: Input) -> bool {
    use core::ptr::eq;
    use Input::*;
    match (a, b) {
        (Rows, Rows) => true,
        (Present(p), Present(q)) => eq(p, q),
        (
            Int { values, present },
            Int {
                values: v,
                present: p,
            },
        ) => values.same(v) && eq(present, p),
        (
            Float { values, present },
            Float {
                values: v,
                present: p,
            },
        ) => values.same(v) && eq(present, p),
        (
            IntDict {
                ids,
                entries,
                present,
            },
            IntDict {
                ids: i,
                entries: e,
                present: p,
            },
        ) => eq(ids, i) && entries.same(e) && eq(present, p),
        (
            FloatDict {
                ids,
                entries,
                present,
            },
            FloatDict {
                ids: i,
                entries: e,
                present: p,
            },
        ) => eq(ids, i) && entries.same(e) && eq(present, p),
        _ => false,
    }
}

/// [`crate::columns::Columns::update`] of a float SUM, MIN or MAX at `at(group)` of `rows`, row
/// `i`'s value `value(i)`, read only where `present`, over `runs`: each run folds its kept rows
/// from the stored state in row order and writes it once, its count checked.
pub(crate) fn floats(
    agg: Agg,
    rows: &mut [u64],
    at: impl Fn(usize) -> Range<usize>,
    runs: Runs,
    present: &[u8],
    value: impl Fn(usize) -> f64,
) -> Result<(), AggError> {
    for (g, run) in runs.each() {
        let w = &mut rows[at(g)];
        let stored = (w[0] > 0).then_some(w[1]);
        let mut count = 0;
        let mut each = |i: usize| {
            let keep = present[i] != 0;
            count += u64::from(keep);
            keep.then(|| value(i))
        };
        let kept = runs.kept_rows(run);
        let bits = match agg {
            Agg::SumFloat => {
                // Adding -0.0 leaves every sum as it is, -0.0 included, so the first value
                // sets an empty one.
                let mut sum = stored.map_or(-0.0, f64::from_bits);
                for i in kept {
                    sum += each(i).unwrap_or(-0.0);
                }
                sum.to_bits()
            }
            Agg::MinFloat => kept.fold(stored.unwrap_or(u64::MAX), |m, i| {
                each(i).map_or(m, |v| m.min(float_key(v)))
            }),
            Agg::MaxFloat => kept.fold(stored.unwrap_or(0), |m, i| {
                each(i).map_or(m, |v| m.max(float_key(v)))
            }),
            Agg::Count
            | Agg::SumInt
            | Agg::MinInt
            | Agg::MaxInt
            | Agg::Sketch
            | Agg::MinText
            | Agg::MaxText
            | Agg::Codeviation => return Err(AggError::Mismatch),
        };
        if count > 0 {
            let total = w[0].checked_add(count).filter(|&c| c <= MAX_COUNT);
            w[0] = total.ok_or(AggError::Overflow)?;
            w[1] = bits;
        }
    }
    Ok(())
}

/// [`crate::columns::Columns::update`] of a [`Codeviation`] of `input`'s pairs, or of its numbers
/// each with itself, at `at(group)` of `rows`: each run folds its kept rows in row order.
pub(crate) fn codeviations(
    rows: &mut [u64],
    at: impl Fn(usize) -> Range<usize>,
    runs: Runs,
    input: Input,
) -> Result<(), AggError> {
    // One loop for every input: its values are read through `pair`.
    let mut fold = |present: &[u8], pair: &dyn Fn(usize) -> [f64; 2]| {
        for (g, run) in runs.each() {
            let w = &mut rows[at(g)];
            let kept = runs.kept_rows(run).filter(|&i| present[i] != 0);
            let state = kept.fold(Codeviation::of(w), |state, i| {
                state.and(Codeviation::one(pair(i)))
            });
            if state.count > MAX_COUNT {
                return Err(AggError::Overflow);
            }
            state.put(w);
        }
        Ok(())
    };
    use Input::*;
    match input {
        Int { values, present } => fold(present, &|i| [values.get(i) as f64; 2]),
        Float { values, present } => fold(present, &|i| [values.get(i); 2]),
        IntDict {
            ids,
            entries,
            present,
        } => fold(present, &|i| [entries.get(ids[i] as usize) as f64; 2]),
        FloatDict {
            ids,
            entries,
            present,
        } => fold(present, &|i| [entries.get(ids[i] as usize); 2]),
        Text { values, present } => fold(present, &|i| {
            [0, 1].map(|side| f64::from_le_bytes(fixed(values.get(i), side)))
        }),
        Rows | Present(_) | TextDict { .. } => Err(AggError::Mismatch),
    }
}

/// Row `i`'s value of `input` as a sketch hashes it, `None` when NULL: an integer as it is, a
/// float by its order key. `Mismatch` for an input with no values.
///
/// A NULL's value is not read: a dictionary's id for it need not be an entry's, and a chunk
/// NULL in every row has an empty dictionary.
pub(crate) fn sketched(input: Input, i: usize) -> Result<Option<i64>, AggError> {
    use Input::*;
    Ok(match input {
        Int { values, present } => (present[i] != 0).then(|| values.get(i)),
        IntDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| entries.get(ids[i] as usize)),
        Float { values, present } => (present[i] != 0).then(|| float_key(values.get(i)) as i64),
        FloatDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| float_key(entries.get(ids[i] as usize)) as i64),
        Rows | Present(_) | Text { .. } | TextDict { .. } => return Err(AggError::Mismatch),
    })
}

/// Row `i`'s text value of `input`, `None` when NULL, not read, as in [`sketched`]. `Mismatch`
/// for an input that is not text.
pub(crate) fn text_at<'a>(input: Input<'a>, i: usize) -> Result<Option<&'a [u8]>, AggError> {
    Ok(match input {
        Input::Text { values, present } => (present[i] != 0).then(|| values.get(i)),
        Input::TextDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| entries.get(ids[i] as usize)),
        _ => return Err(AggError::Mismatch),
    })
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
mod tests {
    use super::*;
    use crate::columns::{Columns, Layout};
    use crate::testutil::hll::Hll;
    use crate::testutil::{runs_of, Grouped, Rng, NO_GROUP};

    /// A combiner's update of `rows`, `rw` words each, by `groups`, a group a row
    /// ([`runs_of`]): loaded into columns at their widest, updated, and read back as rows.
    fn update(
        aggs: &[Agg],
        rows: &mut [u64],
        rw: usize,
        groups: &[u32],
        inputs: &[(Input, i8)],
    ) -> Result<(), AggError> {
        let mut c = Columns::of_rows(&Layout::new(aggs, &[]), rows, rw);
        let result = c.update(runs_of(groups).runs(), inputs);
        c.rows(rows, rw);
        result
    }

    /// [`update`]'s held states.
    fn update_held(
        aggs: &[Agg],
        rows: &mut [u64],
        rw: usize,
        arena: &mut Arena,
        groups: &[u32],
        inputs: &[(Input, i8)],
    ) -> Result<usize, AggError> {
        let mut c = Columns::of_rows(&Layout::new(aggs, &[]), rows, rw);
        let result = c.update_held(arena, runs_of(groups).runs(), inputs);
        c.rows(rows, rw);
        result
    }

    #[test]
    fn dictionary_entries_read_at_their_width() {
        let ints = IntEntries::Int32(&[0xFE, 0xFF, 0xFF, 0xFF, 7, 0, 0, 0]);
        assert_eq!([ints.get(0), ints.get(1)], [-2, 7]);
        assert_eq!(IntEntries::Bools(&[0, 1]).get(1), 1);
        let wide = i64::MIN.to_le_bytes();
        assert_eq!(IntEntries::Int64(&wide).get(0), i64::MIN);
        let floats = FloatEntries::Float(&1.5f32.to_le_bytes()).get(0);
        assert_eq!(floats, 1.5);
        let double = (-0.25f64).to_le_bytes();
        assert_eq!(FloatEntries::Double(&double).get(0), -0.25);
    }

    #[test]
    fn float_keys_equal_the_kernels() {
        let values = [
            f64::NEG_INFINITY,
            -1.5,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            2.5,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ];
        for v in values {
            let key = float_key(v);
            assert_eq!(key, wcol_predicate::float_key::float_key(v), "{v}");
            assert_eq!(
                key_to_f64(key).to_bits(),
                wcol_predicate::float_key::key_to_f64(key).to_bits(),
                "{v}"
            );
        }
    }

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

    /// The test model's sketch of `values`, encoded.
    fn model_sketch(values: impl IntoIterator<Item = i64>) -> (Hll, Vec<u8>) {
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
    fn sketches_merge_as_the_model_does() {
        let mut rng = Rng::new(11);
        // Empty, sparse and dense sketches, overlapping or not, and ranks up to the highest.
        let sizes = [0, 1, 40, 3_000, 5_461, 5_462, 20_000, 200_000];
        let mut arena = Arena::new(1 << 20).unwrap();
        for &a in &sizes {
            for &b in &sizes {
                let start = rng.below(100_000) as i64;
                let (mut model, ours) = model_sketch(0..a);
                let (theirs, other) = model_sketch(start..start + b);
                arena.clear();
                let mut row = vec![0; 2];
                let (first, bytes) = sketch_row(&[Agg::Sketch], &[a as u64 + 1], &[&ours]);
                merge_row(&[Agg::Sketch], &mut row, &mut arena, &first, &bytes).unwrap();
                let (src, bytes) = sketch_row(&[Agg::Sketch], &[b as u64 + 1], &[&other]);
                merge_row(&[Agg::Sketch], &mut row, &mut arena, &src, &bytes).unwrap();
                model.merge(&theirs);
                assert_eq!(
                    held_in(Kind::Sketch, &row, arena.bytes()),
                    encoded(&model),
                    "{a} and {b}"
                );
                assert_eq!(row[0], (a + b + 2) as u64);
            }
        }
    }

    /// `rows`' codeviation, each run of `cut` rows a partial of its own, merged in `order`.
    fn codeviation(rows: &[Option<[f64; 2]>], cut: usize, order: &mut Rng) -> Codeviation {
        let present: Vec<u8> = rows.iter().map(|row| u8::from(row.is_some())).collect();
        let mut offsets = vec![0];
        let mut bytes = Vec::new();
        for row in rows {
            row.iter()
                .flatten()
                .for_each(|x| bytes.extend(x.to_le_bytes()));
            offsets.push(bytes.len() as u32);
        }
        let mut partials: Vec<[u64; 4]> = (0..rows.len())
            .step_by(cut)
            .map(|at| {
                let end = rows.len().min(at + cut);
                let pairs = Input::Text {
                    values: TextRows {
                        starts: &offsets[at..=end],
                        lengths: None,
                        bytes: &bytes,
                    },
                    present: &present[at..end],
                };
                let mut state = [0; 4];
                let runs = Runs {
                    groups: &[0],
                    heads: &[0],
                    kept: None,
                    start: 0,
                    end: end - at,
                };
                codeviations(&mut state, |_| 0..4, runs, pairs).unwrap();
                state
            })
            .collect();
        while partials.len() > 1 {
            let taken = partials.swap_remove(order.below(partials.len() as u64) as usize);
            let into = order.below(partials.len() as u64) as usize;
            apply(Agg::Codeviation, &mut partials[into], &taken);
        }
        Codeviation::of(&partials[0])
    }

    /// Against integers' exact answer: the error is a rounding of the means, however the rows
    /// are split and in whatever order they merge.
    #[test]
    fn a_codeviation_is_exact_but_for_rounding_the_means_in_any_split_and_order() {
        let mut rng = Rng::new(61);
        for case in 0..600 {
            let rows = 1 + rng.below(90) as usize;
            let mut up_to = |bits: u64| {
                let bits = rng.below(bits);
                rng.below(1 << bits)
            };
            let (spread, mean) = (1 + up_to(20), [up_to(50) as i64, up_to(50) as i64]);
            let pairs: Vec<Option<[i64; 2]>> = (0..rows)
                .map(|_| {
                    let pair = mean.map(|mean| mean + rng.below(spread) as i64);
                    (rng.below(5) > 0).then_some(pair)
                })
                .collect();
            let floats: Vec<_> = (pairs.iter())
                .map(|pair| pair.map(|pair| pair.map(|x| x as f64)))
                .collect();
            let cut = 1 + rng.below(rows as u64) as usize;
            let state = codeviation(&floats, cut, &mut rng);
            let kept: Vec<[i128; 2]> = (pairs.iter().flatten())
                .map(|pair| pair.map(i128::from))
                .collect();
            let n = kept.len() as i128;
            assert_eq!(i128::from(state.count), n);
            let sum = |of: &dyn Fn(&[i128; 2]) -> i128| kept.iter().map(of).sum::<i128>();
            let products = n * sum(&|p| p[0] * p[1]) - sum(&|p| p[0]) * sum(&|p| p[1]);
            let exact = products as f64 / n.max(1) as f64;
            // A mean is off by a few of its last bits, and so is each deviation from it.
            let last = mean.map(|mean| (mean as f64 + spread as f64) * f64::EPSILON);
            let off = 4.0 * n as f64 * spread as f64 * (last[0] + last[1])
                + 1e-13 * spread as f64 * spread as f64 * n as f64;
            assert!(
                (state.sum - exact).abs() <= off,
                "case {case}: {} for {exact}, off by more than {off}",
                state.sum
            );
        }
    }

    #[test]
    fn a_codeviation_of_one_value_or_of_equal_ones_is_0_and_passes_infinities_on() {
        let mut rng = Rng::new(67);
        let mut of = |values: &[f64], cut: usize| {
            let rows: Vec<_> = values.iter().map(|&x| Some([x, x])).collect();
            codeviation(&rows, cut, &mut rng).sum
        };
        for x in [0.1, -7.0, 1e300, f64::NAN, f64::INFINITY] {
            assert_eq!(of(&[x], 1), 0.0, "{x}");
        }
        for cut in [1, 3, 1000] {
            assert_eq!(of(&[0.1; 1000], cut), 0.0);
            assert_eq!(of(&[1e200, -1e200, 1e200], cut), f64::INFINITY);
            for x in [f64::NAN, f64::INFINITY] {
                assert!(of(&[1.0, x, 2.0], cut).is_nan(), "{x}");
            }
        }
    }

    #[test]
    fn an_empty_sketch_state_takes_the_other_and_its_stale_slot_is_ignored() {
        let (_, sketch) = model_sketch(0..9_000);
        let aggs = [Agg::Sketch];
        let (full, bytes) = sketch_row(&aggs, &[9_000], &[&sketch]);
        // A stale slot reaching past any holder's bytes.
        let stale = [0, Slot::of(1 << 30..1 << 31).word()];
        let mut arena = Arena::new(1 << 16).unwrap();
        let mut row = stale;
        merge_row(&aggs, &mut row, &mut arena, &full, &bytes).unwrap();
        assert_eq!(
            (row[0], held_in(Kind::Sketch, &row, arena.bytes())),
            (9_000, &sketch[..])
        );
        let before = (row, arena.used());
        merge_row(&aggs, &mut row, &mut arena, &stale, &bytes).unwrap();
        assert_eq!((row, arena.used()), before);
        // An empty state's sketch is the empty sketch, and writing a count leaves the slot.
        assert_eq!(held_in(Kind::Sketch, &stale, &[]), sketch::EMPTY);
        write(Agg::Sketch, &mut row, State::Count(3)).unwrap();
        assert_eq!(row, [3, before.0[1]]);
    }

    #[test]
    fn a_full_arena_leaves_the_row_and_the_arena_unchanged() {
        let aggs = [Agg::Count, Agg::Sketch, Agg::Sketch];
        let (_, small) = model_sketch(0..3);
        let (_, dense) = model_sketch(0..20_000);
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
        copy_held(&aggs, &mut row, arena.bytes(), &mut bigger).unwrap();
        merge_row(&aggs, &mut row, &mut bigger, &src, &bytes).unwrap();
        for (_, span) in spans(&aggs).skip(1) {
            assert_eq!(
                held_in(Kind::Sketch, &row[span], bigger.bytes()),
                &dense[..]
            );
        }
    }

    #[test]
    fn a_sketch_beside_other_aggregates_merges_and_overflows_as_they_do() {
        let aggs = [Agg::Count, Agg::Sketch, Agg::SumInt];
        let (_, a) = model_sketch(0..10);
        let (_, b) = model_sketch(5..50);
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
        let (_, union) = model_sketch(0..50);
        let sketch = spans(&aggs).nth(1).unwrap().1;
        assert_eq!(
            held_in(Kind::Sketch, &dst[sketch], arena.bytes()),
            &union[..]
        );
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
        /// INT64 and DOUBLE entries, as their pages hold them.
        int_entries: Vec<u8>,
        float_entries: Vec<u8>,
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
            int_entries: ints.iter().rev().flat_map(|v| v.to_le_bytes()).collect(),
            float_entries: floats.iter().rev().flat_map(|v| v.to_le_bytes()).collect(),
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
                values: IntRows::I64(&raw.ints),
                present,
            },
            (0, true) => Input::Float {
                values: FloatRows::F64(&raw.floats),
                present,
            },
            (1, false) => Input::IntDict {
                ids: &raw.ids,
                entries: IntEntries::Int64(&raw.int_entries),
                present,
            },
            (1, true) => Input::FloatDict {
                ids: &raw.ids,
                entries: FloatEntries::Double(&raw.float_entries),
                present,
            },
            // A sketch of floats, or a COUNT of them.
            _ if agg == Agg::Sketch || agg == Agg::Count => Input::Float {
                values: FloatRows::F64(&raw.floats),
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
        // Rows of random aggregates over a few groups, some rows filtered out or all of them,
        // from a row within a word: every state, sketch and arena byte as the scan's one-row
        // partials merged would leave them, a row at a time. Runs may be of a row, or of one
        // group one after another; some batches hold more runs than an update takes at once.
        let mut rng = Rng::new(23);
        for case in 0..600 {
            let aggs: Vec<Agg> = (0..1 + rng.below(4))
                .map(|_| EVERY[rng.below(8) as usize])
                .collect();
            let (rw, n, groups) = (
                row_words(&aggs),
                1 + rng.below([150, 700][case % 2]) as usize,
                1 + rng.below(6),
            );
            // Aggregates of one column share its slices, and its fold where they can; some
            // columns have no NULL.
            let columns: Vec<(Raw, u64)> = (0..1 + rng.below(2))
                .map(|_| (raw(&mut rng, n), rng.next()))
                .map(|(mut raw, shape)| {
                    raw.present
                        .iter_mut()
                        .for_each(|p| *p |= u8::from(shape % 4 == 0));
                    (raw, shape)
                })
                .collect();
            let raws: Vec<&Raw> = aggs
                .iter()
                .map(|_| &columns[rng.below(columns.len() as u64) as usize].0)
                .collect();
            let inputs: Vec<(Input, i8)> = aggs
                .iter()
                .zip(&raws)
                .map(|(&agg, &raw)| {
                    let shape = columns
                        .iter()
                        .find(|(c, _)| core::ptr::eq(c, raw))
                        .unwrap()
                        .1;
                    (input(agg, raw, shape), rng.next() as i8)
                })
                .collect();
            // Rows in no order, in runs of a group with filtered rows among them, or keyless.
            // One row in `dropped` dropped, none for 0.
            let (mut group, dropped) = (0, [8, 0, 8, 2, 1][case % 5]);
            let ids: Vec<u32> = (0..n)
                .map(
                    |_| match (case % 3, dropped > 0 && rng.below(dropped) == 0) {
                        (_, true) => NO_GROUP,
                        (0, _) => rng.below(groups) as u32,
                        (1, _) => {
                            if rng.below(10) == 0 {
                                group = rng.below(groups) as u32;
                            }
                            group
                        }
                        _ => 0,
                    },
                )
                .collect();
            let (mut merged, mut updated) =
                (vec![0; groups as usize * rw], vec![0; groups as usize * rw]);
            let (mut merged_arena, mut updated_arena) =
                (Arena::new(1 << 20).unwrap(), Arena::new(1 << 20).unwrap());
            for (i, &id) in ids.iter().enumerate().filter(|&(_, &id)| id != NO_GROUP) {
                let (mut src, mut sketches) = (vec![0; rw], Vec::new());
                for (((agg, span), &(input, offset)), &raw) in spans(&aggs).zip(&inputs).zip(&raws)
                {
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
            let split = rng.below(4);
            let grouped = Grouped::at(&ids, rng.below(64) as usize, |_| rng.below(4) < split);
            let mut c = Columns::of_rows(&Layout::new(&aggs, &[]), &updated, rw);
            let applied = c.update_held(&mut updated_arena, grouped.runs(), &inputs);
            assert_eq!(applied, Ok(n), "case {case}");
            c.update(grouped.runs(), &inputs).unwrap();
            c.rows(&mut updated, rw);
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
            values: IntRows::I64(&values),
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
                    values: FloatRows::F64(&[0.5, 1.5, 2.5]),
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
            let result = update(&[agg], &mut rows, agg.words(), &ids, &[(input, 0)]);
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
    fn a_run_that_overflows_leaves_its_group_as_it_was() {
        // One run of three rows, a filtered row and a NULL among them: its sum, or its count,
        // only overflows once the run is folded.
        let ids = [4, NO_GROUP, 4, 4, 4];
        let values = [5, 1000, 7, 1000, 9];
        let present = [1, 1, 1, 0, 1];
        let int = Input::Int {
            values: IntRows::I64(&values),
            present: &present,
        };
        let (sum, count) = (
            State::Int {
                count: 1,
                value: i128::MAX - 20,
            },
            State::Count(MAX_COUNT - 2),
        );
        let sum_after = State::Int {
            count: 3,
            value: i128::MAX - 20 + 12,
        };
        for (agg, full, after) in [
            (Agg::SumInt, sum, sum_after),
            (Agg::Count, count, State::Count(MAX_COUNT)),
        ] {
            let w = agg.words();
            let mut rows = vec![0; 5 * w];
            write(agg, &mut rows[4 * w..], full).unwrap();
            let before = rows.clone();
            let result = update(&[agg], &mut rows, w, &ids, &[(int, 0)]);
            assert_eq!(result, Err(AggError::Overflow), "{agg:?}");
            assert_eq!(rows, before, "{agg:?}");
            // Without its last row the run fits.
            let mut ids = ids;
            ids[4] = NO_GROUP;
            update(&[agg], &mut rows, w, &ids, &[(int, 0)]).unwrap();
            assert_eq!(read(agg, &rows[4 * w..]), after, "{agg:?}");
        }
    }

    #[test]
    fn aggregates_of_one_column_and_its_offsets_share_one_fold() {
        // Q29's shape: SUM(c), SUM(c + 1), … SUM(c + 89), keyless, with MIN, MAX and COUNT of
        // c and COUNT(*) beside them.
        let mut rng = Rng::new(29);
        let n = 1000;
        let values: Vec<i64> = (0..n).map(|_| rng.below(4000) as i64 - 1000).collect();
        let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(9) != 0)).collect();
        let ids: Vec<u32> = (0..n)
            .map(|_| if rng.below(5) == 0 { NO_GROUP } else { 0 })
            .collect();
        let c = Input::Int {
            values: IntRows::I64(&values),
            present: &present,
        };
        let mut aggs = vec![Agg::SumInt; 90];
        let mut inputs: Vec<(Input, i8)> = (0..90).map(|k| (c, k as i8)).collect();
        aggs.extend([Agg::MinInt, Agg::MaxInt, Agg::Count, Agg::Count]);
        inputs.extend([(c, -3), (c, 4), (c, 0), (Input::Rows, 0)]);
        let rw = row_words(&aggs);
        let mut rows = vec![0; rw];
        update(&aggs, &mut rows, rw, &ids, &inputs).unwrap();
        let kept: Vec<i64> = (0..n)
            .filter(|&i| ids[i] != NO_GROUP && present[i] != 0)
            .map(|i| values[i])
            .collect();
        let count = kept.len() as u64;
        let sum: i128 = kept.iter().map(|&v| i128::from(v)).sum();
        let int = |value| State::Int { count, value };
        let (min, max) = (kept.iter().min().unwrap(), kept.iter().max().unwrap());
        let mut expect: Vec<State> = (0..90).map(|k| int(sum + k * i128::from(count))).collect();
        expect.extend([
            int(i128::from(*min) - 3),
            int(i128::from(*max) + 4),
            State::Count(count),
            State::Count(ids.iter().filter(|&&g| g != NO_GROUP).count() as u64),
        ]);
        let got: Vec<State> = spans(&aggs)
            .map(|(agg, span)| read(agg, &rows[span]))
            .collect();
        assert_eq!(got, expect);
    }

    /// A column at a narrower width updates as its values widened do: INT32 and booleans as
    /// `i64`, FLOAT as `f64`, sketches included, and a fold shared between aggregates of one
    /// input reads it once whatever its width.
    #[test]
    fn narrow_inputs_update_as_their_widened_values() {
        let mut rng = Rng::new(32);
        let n = 600;
        let int32: Vec<i32> = (0..n).map(|_| rng.next() as i32).collect();
        let bools: Vec<u8> = (0..n).map(|_| rng.below(2) as u8).collect();
        let specials = [f32::NAN, -0.0, 0.0, f32::INFINITY, f32::MIN_POSITIVE];
        let float32: Vec<f32> = (0..n)
            .map(|_| match rng.below(4) {
                0 => specials[rng.below(5) as usize],
                _ => rng.next() as i32 as f32 / 7.0,
            })
            .collect();
        let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(6) != 0)).collect();
        let groups: Vec<u32> = (0..n)
            .map(|_| match rng.below(7) {
                0 => NO_GROUP,
                g => (g as u32 + rng.below(2) as u32) / 3,
            })
            .collect();
        let int_cases: [(IntRows, Vec<i64>); 2] = [
            (
                IntRows::I32(&int32),
                int32.iter().map(|&v| v.into()).collect(),
            ),
            (
                IntRows::Bools(&bools),
                bools.iter().map(|&v| v.into()).collect(),
            ),
        ];
        let int_aggs = [
            Agg::SumInt,
            Agg::MinInt,
            Agg::MaxInt,
            Agg::Count,
            Agg::Sketch,
        ];
        for (narrow, wide) in &int_cases {
            let at = |values| Input::Int {
                values,
                present: &present,
            };
            let same = |aggs: &[Agg], offsets: &[i8]| {
                let rw = row_words(aggs);
                let rows = |input: Input| {
                    let inputs: Vec<_> = offsets.iter().map(|&k| (input, k)).collect();
                    let mut rows = vec![0; rw * 3];
                    let mut arena = Arena::new(1 << 16).unwrap();
                    update(aggs, &mut rows, rw, &groups, &inputs).unwrap();
                    let done = update_held(aggs, &mut rows, rw, &mut arena, &groups, &inputs);
                    assert_eq!(done.unwrap(), n);
                    (rows, arena.bytes().to_vec())
                };
                assert_eq!(rows(at(*narrow)), rows(at(IntRows::I64(wide))));
            };
            same(&int_aggs, &[0, 3, -2, 0, 0]);
        }
        let wide: Vec<f64> = float32.iter().map(|&v| v.into()).collect();
        let float_aggs = [Agg::SumFloat, Agg::MinFloat, Agg::MaxFloat, Agg::Sketch];
        let rw = row_words(&float_aggs);
        let rows = |values| {
            let input = Input::Float {
                values,
                present: &present,
            };
            let inputs: Vec<_> = [0, 1, -1, 0].iter().map(|&k| (input, k)).collect();
            let mut rows = vec![0; rw * 3];
            let mut arena = Arena::new(1 << 16).unwrap();
            update(&float_aggs, &mut rows, rw, &groups, &inputs).unwrap();
            let done = update_held(&float_aggs, &mut rows, rw, &mut arena, &groups, &inputs);
            assert_eq!(done.unwrap(), n);
            (rows, arena.bytes().to_vec())
        };
        assert_eq!(rows(FloatRows::F32(&float32)), rows(FloatRows::F64(&wide)));
    }

    /// Values of at most 32 bits sum in an `i64` a run: at their extremes, rows or dictionary
    /// entries, every row kept or not, their sums are those of the values widened.
    #[test]
    fn narrow_sums_are_their_widened_values_sums() {
        let n = 5000;
        let int32: Vec<i32> = (0..n).map(|i| [i32::MIN, i32::MAX, -1][i % 3]).collect();
        let wide: Vec<i64> = int32.iter().map(|&v| v.into()).collect();
        let ids: Vec<u32> = (0..n as u32).map(|i| i % 3).collect();
        let entries32: Vec<u8> = int32[..3].iter().flat_map(|v| v.to_le_bytes()).collect();
        let entries64: Vec<u8> = wide[..3].iter().flat_map(|v| v.to_le_bytes()).collect();
        let aggs = [Agg::SumInt, Agg::MinInt, Agg::Count];
        let rw = row_words(&aggs);
        let (all, ones) = (vec![0; n], vec![1; n]);
        let some: Vec<u32> = (0..n).map(|i| [0, NO_GROUP, 0, 0][i % 4]).collect();
        let nulls: Vec<u8> = (0..n).map(|i| u8::from(i % 5 != 0)).collect();
        for (groups, present) in [(&all, &ones), (&some, &ones), (&all, &nulls)] {
            let sums = |input: Input| {
                let mut rows = vec![0; rw];
                update(
                    &aggs,
                    &mut rows,
                    rw,
                    groups,
                    &[(input, 0), (input, 1), (input, 0)],
                )
                .unwrap();
                rows
            };
            let int = |values| Input::Int { values, present };
            let dict = |entries| Input::IntDict {
                ids: &ids,
                entries,
                present,
            };
            let want = sums(int(IntRows::I64(&wide)));
            assert_eq!(sums(int(IntRows::I32(&int32))), want);
            assert_eq!(sums(dict(IntEntries::Int32(&entries32))), want);
            assert_eq!(sums(dict(IntEntries::Int64(&entries64))), want);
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
            values: IntRows::I64(&values),
            present: &[1; 3],
        };
        let result = update_held(&aggs, &mut rows, rw, &mut arena, &[0, 1, 0], &[(int, 0)]);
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
            values: IntRows::I64(&values),
            present: &[1; 64],
        };
        let inputs = [(input, 0), (Input::Rows, 0), (input, 0)];
        let ids: Vec<u32> = (0..64).collect();
        let mut rows = vec![0; 64 * rw];
        let mut arena = Arena::new(100).unwrap();
        let n = update_held(&aggs, &mut rows, rw, &mut arena, &ids, &inputs).unwrap();
        assert!(0 < n && n < 64, "{n} rows");
        let used = arena.used();
        assert_eq!(rows[n * rw..], vec![0; (64 - n) * rw][..]);
        assert_eq!(
            update_held(&aggs, &mut rows, rw, &mut arena, &ids[n..n + 1], &inputs),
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

    /// A range's kept rows are its set selection bits, from a row within a word to one within
    /// another.
    #[test]
    fn kept_rows_are_a_ranges_set_bits() {
        let kept = [0b1001_0110, 0, 1 << 31 | 1];
        let rows = |range: Range<usize>| {
            let mut cursor = KeptRows::new(&kept, range);
            core::iter::from_fn(|| cursor.next(&kept)).collect::<Vec<_>>()
        };
        assert_eq!(rows(0..96), [1, 2, 4, 7, 64, 95]);
        assert_eq!(rows(2..65), [2, 4, 7, 64]);
        assert_eq!(rows(3..64), [4, 7]);
        assert_eq!(rows(8..95), [64]);
        assert_eq!(rows(40..40), Vec::<usize>::new());
    }

    /// Runs taken up to a row end there, the run it falls in cut short, and in chunks each end
    /// where the next begins: the runs and their kept rows as the whole's.
    #[test]
    fn runs_cut_and_chunked_keep_their_rows() {
        const X: u32 = NO_GROUP;
        let grouped = Grouped::at(&[X, 2, X, 2, 1, X, 1, 2, X, 0], 30, |_| false);
        let runs = grouped.runs();
        let rows = |runs: Runs| {
            let each = runs
                .each()
                .map(|(g, rows)| (g, runs.kept_rows(rows).collect()));
            each.collect::<Vec<(usize, Vec<usize>)>>()
        };
        let all = [(2, vec![1, 3]), (1, vec![4, 6]), (2, vec![7]), (0, vec![9])];
        assert_eq!(rows(runs), all);
        assert_eq!(rows(runs.upto(6)), [(2, vec![1, 3]), (1, vec![4])]);
        assert_eq!(rows(runs.upto(4)), [(2, vec![1, 3])]);
        assert!(rows(runs.upto(0)).is_empty());
        assert_eq!(runs.upto(6).kept_count(0..6), 3);
        let chunked: Vec<_> = runs.chunks(3).flat_map(rows).collect();
        assert_eq!(chunked, all);
    }

    #[test]
    fn inputs_of_the_wrong_type_are_rejected() {
        let mut rows = vec![0; 4];
        let floats = Input::Float {
            values: FloatRows::F64(&[1.0]),
            present: &[1],
        };
        let text = Input::Text {
            values: TextRows {
                starts: &[0],
                lengths: Some(&[1]),
                bytes: b"a",
            },
            present: &[1],
        };
        let texts = Input::TextDict {
            ids: &[0],
            entries: TextEntries {
                ends: &[1],
                bytes: b"a",
            },
            present: &[1],
        };
        // Nothing changes, not even an aggregate before the one whose input is wrong.
        let rows_then = |input| vec![(Input::Rows, 0), (input, 0)];
        let cases = [
            (vec![Agg::Count, Agg::SumInt], rows_then(floats)),
            (
                vec![Agg::Count, Agg::MinFloat],
                rows_then(Input::Present(&[1])),
            ),
            (vec![Agg::Count, Agg::MaxFloat], rows_then(Input::Rows)),
            (vec![Agg::Count], vec![]),
            // A COUNT of text is given its presence alone.
            (vec![Agg::Count], vec![(text, 0)]),
            (vec![Agg::Count], vec![(texts, 0)]),
        ];
        for (aggs, inputs) in cases {
            let rw = row_words(&aggs);
            let result = update(&aggs, &mut rows[..rw], rw, &[0], &inputs);
            assert_eq!(result, Err(AggError::Mismatch), "{aggs:?}");
            assert_eq!(rows, [0; 4]);
        }
        let mut arena = Arena::new(64).unwrap();
        for input in [Input::Rows, Input::Present(&[1])] {
            let (rows, inputs) = (&mut rows[..2], [(input, 0)]);
            let result = update_held(&[Agg::Sketch], rows, 2, &mut arena, &[0], &inputs);
            assert_eq!(result, Err(AggError::Mismatch));
        }
        assert_eq!(rows, [0; 4]);
    }

    #[test]
    fn floats_are_sketched_by_the_predicates_order_key() {
        use wcol_predicate::float_key::float_key as predicates;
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
            assert_eq!(float_key(v), predicates(v), "{v}");
        }
    }

    /// Plain text rows of `values`, packed end to end.
    fn text_rows(values: &[&[u8]]) -> (Vec<u32>, Vec<u8>) {
        let mut starts = vec![0];
        let mut bytes = Vec::new();
        for value in values {
            bytes.extend_from_slice(value);
            starts.push(bytes.len() as u32);
        }
        (starts, bytes)
    }

    /// Each group's text state in `rows` after [`update_held`], as (count, value) for each
    /// held aggregate: `None` for an empty one.
    fn texts_of(
        aggs: &[Agg],
        rows: &[u64],
        rw: usize,
        arena: &Arena,
    ) -> Vec<Vec<(u64, Option<Vec<u8>>)>> {
        rows.chunks(rw)
            .map(|row| {
                let spans = spans(aggs).filter(|(agg, _)| agg.held() == Some(Kind::Text));
                spans
                    .map(|(_, span)| {
                        let w = &row[span];
                        let value = (w[0] > 0)
                            .then(|| text::value(held_in(Kind::Text, w, arena.bytes())).to_vec());
                        (w[0], value)
                    })
                    .collect()
            })
            .collect()
    }

    #[test]
    fn text_min_and_max_keep_the_least_and_greatest_bytes_skipping_nulls() {
        let aggs = [Agg::MinText, Agg::Count, Agg::MaxText];
        let rw = row_words(&aggs);
        let values: [&[u8]; 7] = [b"b", b"", b"ab", "é".as_bytes(), b"Z", b"null", b"ab"];
        let (starts, bytes) = text_rows(&values);
        let present = [1, 1, 1, 1, 1, 0, 1];
        let input = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &present,
        };
        let inputs = [(input, 0), (Input::Rows, 0), (input, 0)];
        // Group 0 takes rows 0 to 2 and the NULL, group 1 the rest; group 2 only the NULL.
        let groups = [0, 0, 1, 1, 1, 2, 1];
        let mut rows = vec![0; 3 * rw];
        let mut arena = Arena::new(1 << 10).unwrap();
        let n = update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs).unwrap();
        assert_eq!(n, groups.len());
        let text = |v: &[u8]| Some(v.to_vec());
        assert_eq!(
            texts_of(&aggs, &rows, rw, &arena),
            [
                vec![(2, Some(Vec::new())), (2, text(b"b"))],
                vec![(4, text(b"Z")), (4, text("é".as_bytes()))],
                vec![(0, None), (0, None)],
            ]
        );
        // Their counts are the held states'; COUNT(*) is the other aggregates' update.
        assert_eq!(rows[2], 0);
    }

    #[test]
    fn dictionary_text_reads_as_its_plain_rows() {
        let aggs = [Agg::MaxText, Agg::MinText];
        let rw = row_words(&aggs);
        let ends = [2, 3, 3, 7];
        let entries = TextEntries {
            ends: &ends,
            bytes: b"hiaxyzw",
        };
        let ids = [3, 1, 0, 2, 1, 3];
        let present = [1, 1, 0, 1, 1, 1];
        let dict = Input::TextDict {
            ids: &ids,
            entries,
            present: &present,
        };
        let values: Vec<&[u8]> = ids.iter().map(|&id| entries.get(id as usize)).collect();
        let (starts, bytes) = text_rows(&values);
        let plain = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &present,
        };
        let groups = [0, 1, 0, 1, 0, 1];
        let held = |input| {
            let mut rows = vec![0; 2 * rw];
            let mut arena = Arena::new(1 << 10).unwrap();
            let inputs = [(input, 0), (input, 0)];
            update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs).unwrap();
            texts_of(&aggs, &rows, rw, &arena)
        };
        assert_eq!(held(dict), held(plain));
        assert_eq!(
            held(dict)[0],
            [(2, Some(b"xyzw".to_vec())), (2, Some(b"a".to_vec()))]
        );
    }

    #[test]
    fn a_null_reads_no_entry_of_an_empty_dictionary() {
        // The one row is NULL, its id 0, and the dictionary of a chunk NULL in every row empty.
        let (ids, present) = ([0], [0]);
        let ints = Input::IntDict {
            ids: &ids,
            entries: IntEntries::Int64(&[]),
            present: &present,
        };
        let floats = Input::FloatDict {
            ids: &ids,
            entries: FloatEntries::Double(&[]),
            present: &present,
        };
        let text = Input::TextDict {
            ids: &ids,
            entries: TextEntries {
                ends: &[],
                bytes: &[],
            },
            present: &present,
        };
        assert_eq!(sketched(ints, 0), Ok(None));
        assert_eq!(sketched(floats, 0), Ok(None));
        assert_eq!(text_at(text, 0), Ok(None));
    }

    #[test]
    fn a_text_value_past_its_bound_is_refused_never_cut() {
        let aggs = [Agg::MinText];
        let rw = row_words(&aggs);
        let longest = vec![b'a'; text::MAX_TEXT];
        let longer = vec![b'a'; text::MAX_TEXT + 1];
        let (starts, bytes) = text_rows(&[&longest, &longer]);
        let input = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &[1, 1],
        };
        let mut rows = vec![0; rw];
        let mut arena = Arena::new(1 << 16).unwrap();
        let result = update_held(&aggs, &mut rows, rw, &mut arena, &[0, 0], &[(input, 0)]);
        assert_eq!(result, Err(AggError::TooLong));
        assert_eq!(
            rows[0], 1,
            "the longest value is kept, the one past it refused"
        );
        assert_eq!(texts_of(&aggs, &rows, rw, &arena)[0], [(1, Some(longest))]);
    }

    #[test]
    fn text_stops_at_the_first_row_whose_values_do_not_fit_but_not_at_one_kept_in_place() {
        // An arena with room for three new values of a MIN: the fourth group's row does not
        // fit, and changes nothing; a lesser value of a group fits its slot and is kept.
        let aggs = [Agg::MinText];
        let rw = row_words(&aggs);
        let values: [&[u8]; 6] = [b"dddd", b"cccc", b"bbbb", b"aaaa", b"zz", b"ccc"];
        let (starts, bytes) = text_rows(&values);
        let input = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &[1; 6],
        };
        let inputs = [(input, 0)];
        let mut rows = vec![0; 4 * rw];
        let mut arena = Arena::new(3 * (arena::HEAD + 4)).unwrap();
        let groups = [0, 1, 2, 3];
        assert_eq!(
            update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs),
            Ok(3)
        );
        let used = arena.used();
        assert_eq!(rows[3 * rw..], [0, 0]);
        // Rows 4 and 5: a greater value of group 0 and a lesser one of group 1, neither new.
        let groups = [0, 1, 2, 3, 0, 1];
        let at_4 = &groups[4..];
        let shifted = Input::Text {
            values: TextRows {
                starts: &starts[4..],
                lengths: None,
                bytes: &bytes,
            },
            present: &[1; 2],
        };
        let n = update_held(&aggs, &mut rows, rw, &mut arena, at_4, &[(shifted, 0)]).unwrap();
        assert_eq!((n, arena.used()), (2, used));
        let text = |v: &[u8]| Some(v.to_vec());
        assert_eq!(
            texts_of(&aggs, &rows, rw, &arena),
            [
                vec![(2, text(b"dddd"))],
                vec![(2, text(b"ccc"))],
                vec![(1, text(b"bbbb"))],
                vec![(0, None)],
            ]
        );
    }

    /// `aggs`' row of `counts`, its held states `held` laid end to end, as a frame holds them,
    /// and their bytes. Every aggregate but a held one is a count.
    fn held_row(aggs: &[Agg], counts: &[u64], held: &[&[u8]]) -> (Vec<u64>, Vec<u8>) {
        let mut row = row(
            aggs,
            &counts.iter().map(|&c| State::Count(c)).collect::<Vec<_>>(),
        );
        let mut bytes = Vec::new();
        let mut held = held.iter();
        for (_, span) in held_spans(aggs).map(|(_, span)| ((), span)) {
            let state = held.next().unwrap();
            row[span.start + 1] = Slot::of(bytes.len()..bytes.len() + state.len()).word();
            bytes.extend_from_slice(state);
        }
        (row, bytes)
    }

    /// The text state of `value`.
    fn text_state(value: &[u8]) -> Vec<u8> {
        let mut state = vec![text::TEXT];
        state.extend_from_slice(&(value.len() as u32).to_le_bytes());
        state.extend_from_slice(value);
        state
    }

    #[test]
    fn text_states_merge_as_min_and_max_and_an_empty_one_is_skipped() {
        let aggs = [Agg::MinText, Agg::MaxText];
        let mut arena = Arena::new(1 << 10).unwrap();
        let mut dst = vec![0; row_words(&aggs)];
        for (count, min, max) in [
            (2, b"m".as_slice(), b"m".as_slice()),
            (3, b"b", b"y"),
            (1, b"c", b"z"),
        ] {
            let (src, bytes) = held_row(
                &aggs,
                &[count, count],
                &[&text_state(min), &text_state(max)],
            );
            merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
        }
        // An empty state, as a frame carries one, with a value that would win.
        let empty = text::EMPTY;
        let (src, bytes) = held_row(&aggs, &[0, 0], &[&empty, &empty]);
        merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
        let spans: Vec<_> = held_spans(&aggs).map(|(_, span)| span).collect();
        let value = |span: &Range<usize>| {
            text::value(held_in(Kind::Text, &dst[span.clone()], arena.bytes())).to_vec()
        };
        assert_eq!((dst[0], value(&spans[0])), (6, b"b".to_vec()));
        assert_eq!((dst[2], value(&spans[1])), (6, b"z".to_vec()));
    }

    /// Text MINs and MAXes over runs hold the least and greatest of each group's kept values,
    /// NULLs skipped, whether a run is of a row or of many, from a row within a word; with the
    /// arena full, they stop at the same kept row, within a run.
    #[test]
    fn text_states_over_runs_hold_what_a_row_at_a_time_does() {
        let aggs = [Agg::MinText, Agg::MaxText];
        let rw = row_words(&aggs);
        let (mut rng, mut stopped) = (Rng::new(5), 0);
        for case in 0..300 {
            let n = 1 + rng.below(300) as usize;
            let words: Vec<Vec<u8>> = (0..n)
                .map(|_| vec![b'a' + rng.below(4) as u8; rng.below(12) as usize])
                .collect();
            let words: Vec<&[u8]> = words.iter().map(Vec::as_slice).collect();
            let (starts, bytes) = text_rows(&words);
            let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(5) != 0)).collect();
            let input = Input::Text {
                values: TextRows {
                    starts: &starts,
                    lengths: None,
                    bytes: &bytes,
                },
                present: &present,
            };
            let (dropped, groups) = ([4, 4, 1][case % 3], 1 + rng.below(3));
            let ids: Vec<u32> = (0..n)
                .map(|_| match rng.below(dropped) {
                    0 => NO_GROUP,
                    _ => rng.below(groups) as u32,
                })
                .collect();
            let (start, room) = (rng.below(64) as usize, [1 << 16, 48][case % 2]);
            let held = |split: bool| {
                let grouped = Grouped::at(&ids, start, |_| split);
                let mut rows = vec![0; groups as usize * rw];
                let mut c = Columns::of_rows(&Layout::new(&aggs, &[]), &rows, rw);
                let mut arena = Arena::new(room).unwrap();
                let applied = c.update_held(&mut arena, grouped.runs(), &[(input, 0); 2]);
                c.rows(&mut rows, rw);
                (applied.unwrap(), texts_of(&aggs, &rows, rw, &arena))
            };
            let (applied, texts) = held(false);
            assert_eq!(held(true), (applied, texts.clone()), "case {case}");
            for (g, held) in texts.iter().enumerate() {
                let kept = (0..applied).filter(|&i| ids[i] == g as u32 && present[i] != 0);
                let kept: Vec<Vec<u8>> = kept.map(|i| words[i].to_vec()).collect();
                let n = kept.len() as u64;
                let (least, most) = (kept.iter().min().cloned(), kept.iter().max().cloned());
                assert_eq!(held[..], [(n, least), (n, most)], "case {case}: group {g}");
            }
            assert!(room < 1 << 16 || applied == n, "case {case}");
            stopped += usize::from(applied < n);
        }
        assert!(stopped > 10, "{stopped} cases stopped");
    }

    #[test]
    fn a_sketch_beside_a_text_min_takes_the_values_it_takes_alone() {
        let values: Vec<i64> = (0..200).map(|v| v % 70).collect();
        let ints = Input::Int {
            values: IntRows::I64(&values),
            present: &[1; 200],
        };
        let words: Vec<Vec<u8>> = values.iter().map(|v| v.to_string().into_bytes()).collect();
        let words: Vec<&[u8]> = words.iter().map(Vec::as_slice).collect();
        let (starts, bytes) = text_rows(&words);
        let texts = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &[1; 200],
        };
        let groups: Vec<u32> = (0..200).map(|i| i % 3).collect();
        let sketches = |aggs: &[Agg], inputs: &[(Input, i8)]| {
            let rw = row_words(aggs);
            let mut rows = vec![0; 3 * rw];
            let mut arena = Arena::new(1 << 16).unwrap();
            update_held(aggs, &mut rows, rw, &mut arena, &groups, inputs).unwrap();
            let sketch = spans(aggs).find(|(agg, _)| *agg == Agg::Sketch).unwrap().1;
            rows.chunks(rw)
                .map(|row| {
                    (
                        row[sketch.start],
                        held_in(Kind::Sketch, &row[sketch.clone()], arena.bytes()).to_vec(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let alone = sketches(&[Agg::Sketch], &[(ints, 0)]);
        let beside = sketches(&[Agg::MinText, Agg::Sketch], &[(texts, 0), (ints, 0)]);
        assert_eq!(alone, beside);
        assert!(alone
            .iter()
            .all(|(count, sketch)| *count > 60 && sketch.len() > sketch::EMPTY.len()));
    }
}
