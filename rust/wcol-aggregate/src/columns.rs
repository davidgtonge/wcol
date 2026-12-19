//! A table's aggregate states as columns: each aggregate's count, an integer SUM, MIN or MAX's
//! value, and a float or held state as the two words a row holds it in. Every group's value of
//! a column is at that column's one width. An integer column of a reducer's table opens at one
//! byte and widens, on its own, to the narrowest width that holds what it must take: widths
//! belong to columns, not to groups. Integer aggregates the plan proves count exactly
//! COUNT(*)'s rows share one count column ([`crate::schema::Proofs::counts_rows`]).
//!
//! A batch of partials merges a column at a time, each column's loop compiled for its width, so
//! a row pays no width check and no kernel exists for a combination of widths. A batch stops at
//! the first row some column cannot take at its width, every column then holding exactly the
//! rows before it ([`Merged::Stopped`]): the caller widens that column, or spills, and resumes
//! at that row, so each row applies once. A scan's combiner keeps its columns at their widest
//! and updates them from raw inputs ([`Columns::update`]).
//!
//! An integer state that has seen no values holds its operation's identity: 0 for a count or a
//! sum, and the width's greatest or least value for a MIN or MAX. So no column reads another to
//! know whether a state is empty, except a MIN or MAX column as it widens. A state is read out
//! as a row holds it ([`Columns::row`]): empty, every word zero, when its count is 0.

use core::ops::Range;

use crate::agg::{self, Agg, AggError, Input, MAX_COUNT, NO_GROUP};
use crate::arena::{self, Arena, Kind, HEAD};
use crate::bytes::le_u64;
use crate::raw;
use crate::sketch;
use crate::table::States;
use crate::text::MAX_TEXT;
use crate::{regrow, vec_with, ConfigError};

mod segment;

/// How a column's values combine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Count,
    Sum,
    Min,
    Max,
    /// A float or held state: two words a group, as a row holds them.
    Words(Agg),
}

impl Op {
    fn adds(self) -> bool {
        matches!(self, Op::Count | Op::Sum)
    }

    fn extreme(self) -> bool {
        matches!(self, Op::Min | Op::Max)
    }

    /// The bytes a group of a column of this kind can take, narrowest first: a count's widest
    /// holds [`MAX_COUNT`], a value's every `i128`, and a float state or sketch is two words.
    fn widths(self) -> &'static [u8] {
        match self {
            Op::Count => &[1, 2, 4, 8],
            Op::Sum | Op::Min | Op::Max => &[1, 2, 4, 8, 16],
            Op::Words(_) => &[16],
        }
    }
}

/// Where an aggregate's state is: its columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Count(usize),
    Int { count: usize, value: usize },
    Words(usize),
}

/// The widths a table's columns open at: a reducer's narrowest, which widen as values need,
/// or a combiner's widest, which never do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Widths {
    Narrowest,
    Widest,
}

/// Bytes a group of an `op` column takes at `widths`.
fn width(op: Op, widths: Widths) -> usize {
    let all = op.widths();
    usize::from(match widths {
        Widths::Narrowest => all[0],
        Widths::Widest => all[all.len() - 1],
    })
}

/// The bytes an `op` column needs to hold `v`; `None` past its widest. A count holds at most
/// [`MAX_COUNT`].
fn width_of(op: Op, v: i128) -> Option<usize> {
    let fits = |bytes: u8| match op {
        Op::Count if bytes == 8 => (0..=i128::from(MAX_COUNT)).contains(&v),
        Op::Count => (0..1 << (8 * bytes)).contains(&v),
        _ if bytes == 16 => true,
        _ => (-(1 << (8 * bytes - 1))..1 << (8 * bytes - 1)).contains(&v),
    };
    op.widths()
        .iter()
        .find(|&&b| fits(b))
        .map(|&b| usize::from(b))
}

/// A schema's state columns: what each holds, and where each aggregate's state is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Layout {
    aggs: Vec<Agg>,
    ops: Vec<Op>,
    /// The row word each column takes a partial's values from: its aggregate's first, or for
    /// the shared count, the first sharing aggregate's.
    feeds: Vec<usize>,
    places: Vec<Place>,
    /// Each aggregate's first word in a row.
    at: Vec<usize>,
    /// The aggregates whose count is the shared column, the first feeding it: empty unless two
    /// or more integer aggregates count exactly COUNT(*)'s rows.
    shared: Vec<usize>,
    /// The aggregates with a held state, in order: each one's index, column and kind, which
    /// [`Columns::update_held`] visits on every row.
    held: Vec<(usize, usize, Kind)>,
}

impl Layout {
    /// The columns of `aggs`, the integer ones `counts_rows` marks sharing a count when there
    /// are two or more: a float state or sketch keeps its count in its own words.
    pub(crate) fn new(aggs: &[Agg], counts_rows: &[bool]) -> Self {
        let integer = |agg| matches!(agg, Agg::Count | Agg::SumInt | Agg::MinInt | Agg::MaxInt);
        let sharing: Vec<usize> = (0..aggs.len())
            .filter(|&a| counts_rows.get(a) == Some(&true) && integer(aggs[a]))
            .collect();
        let shared = match sharing.len() {
            0 | 1 => Vec::new(),
            _ => sharing,
        };
        let at: Vec<usize> = agg::spans(aggs).map(|(_, span)| span.start).collect();
        let (mut ops, mut feeds, mut places) = (Vec::new(), Vec::new(), Vec::new());
        let mut push = |op, feed| {
            ops.push(op);
            feeds.push(feed);
            ops.len() - 1
        };
        let mut shared_count = None;
        for (a, &agg) in aggs.iter().enumerate() {
            if !integer(agg) {
                places.push(Place::Words(push(Op::Words(agg), at[a])));
                continue;
            }
            let count = match (shared.contains(&a), shared_count) {
                (true, Some(column)) => column,
                (true, None) => *shared_count.insert(push(Op::Count, at[a])),
                (false, _) => push(Op::Count, at[a]),
            };
            let op = match agg {
                Agg::Count => None,
                Agg::SumInt => Some(Op::Sum),
                Agg::MinInt => Some(Op::Min),
                _ => Some(Op::Max),
            };
            places.push(match op {
                None => Place::Count(count),
                Some(op) => Place::Int {
                    count,
                    value: push(op, at[a]),
                },
            });
        }
        let held = aggs.iter().zip(&places).enumerate();
        let held = held.filter_map(|(a, (agg, &place))| match (place, agg.held()) {
            (Place::Words(c), Some(kind)) => Some((a, c, kind)),
            _ => None,
        });
        Self {
            aggs: aggs.to_vec(),
            ops,
            feeds,
            held: held.collect(),
            places,
            at,
            shared,
        }
    }

    /// Bytes a group's states take with every column at `widths`.
    pub(crate) fn group_bytes(&self, widths: Widths) -> usize {
        self.ops.iter().map(|&op| width(op, widths)).sum()
    }

    /// Bytes a group of the widest column takes at `widths`: what growing the groups copies at
    /// most, a column at a time.
    pub(crate) fn largest(&self, widths: Widths) -> usize {
        let each = self.ops.iter().map(|&op| width(op, widths));
        each.max().unwrap_or(0)
    }

    /// Bytes a group of the widest column a widening copies: each column widens from at most
    /// the width below its widest. 0 without an integer column.
    pub(crate) fn widened_from(&self) -> usize {
        let from = self.ops.iter().map(|op| {
            let all = op.widths();
            all.len().checked_sub(2).map_or(0, |i| usize::from(all[i]))
        });
        from.max().unwrap_or(0)
    }

    /// Words a row of these states takes ([`agg::spans`]).
    pub(crate) fn row_words(&self) -> usize {
        agg::row_words(&self.aggs)
    }

    /// Bytes a table's copy of this layout and its list of columns allocate, whatever its
    /// groups: a clone allocates each list's length.
    pub(crate) fn heap_bytes(&self) -> usize {
        let column = size_of::<Op>() + size_of::<usize>() + size_of::<Store>();
        let agg = size_of::<Agg>() + size_of::<Place>() + size_of::<usize>();
        self.ops.len() * column
            + self.aggs.len() * agg
            + self.shared.len() * size_of::<usize>()
            + self.held.len() * size_of::<(usize, usize, Kind)>()
    }

    /// The aggregate column `c` takes a partial's values from: the one whose state starts at
    /// the word it feeds from.
    fn source(&self, c: usize) -> usize {
        self.at.partition_point(|&w| w < self.feeds[c])
    }

    /// Whether aggregate `a` adds to its count column: it has one of its own, or feeds the
    /// shared one.
    fn feeds_count(&self, a: usize) -> bool {
        let sharing = self.shared.iter().position(|&b| b == a);
        sharing.is_none_or(|p| p == 0)
    }
}

/// An integer type a column holds, read and written as `i128`.
trait Value: Copy + Ord {
    const ZERO: Self;
    const LEAST: Self;
    const GREATEST: Self;
    fn get(self) -> i128;
    fn fit(v: i128) -> Option<Self>;
    /// This value little-endian, over `out`, which is its width.
    fn put_le(self, out: &mut [u8]);

    /// What a state of `op` that has seen no values holds.
    fn identity(op: Op) -> Self {
        match op {
            Op::Min => Self::GREATEST,
            Op::Max => Self::LEAST,
            _ => Self::ZERO,
        }
    }
}

macro_rules! values {
    ($($t:ty),*) => {$(
        impl Value for $t {
            const ZERO: Self = 0;
            const LEAST: Self = <$t>::MIN;
            const GREATEST: Self = <$t>::MAX;
            #[inline]
            fn get(self) -> i128 {
                i128::from(self)
            }
            #[inline]
            fn fit(v: i128) -> Option<Self> {
                <$t>::try_from(v).ok()
            }
            #[inline]
            fn put_le(self, out: &mut [u8]) {
                out.copy_from_slice(&self.to_le_bytes());
            }
        }
    )*};
}

values!(u8, u16, u32, i8, i16, i32, i64, i128);

/// Only counts are `u64`, and none passes [`MAX_COUNT`]: partials carry counts as `i64`.
impl Value for u64 {
    const ZERO: Self = 0;
    const LEAST: Self = 0;
    const GREATEST: Self = MAX_COUNT;
    #[inline]
    fn get(self) -> i128 {
        i128::from(self)
    }
    #[inline]
    fn fit(v: i128) -> Option<Self> {
        (0..=i128::from(MAX_COUNT)).contains(&v).then_some(v as u64)
    }
    #[inline]
    fn put_le(self, out: &mut [u8]) {
        out.copy_from_slice(&self.to_le_bytes());
    }
}

/// One integer column's values, every group's at one width: unsigned for counts, signed for
/// SUM, MIN and MAX values.
#[derive(Debug)]
enum Values {
    U8(Vec<u8>),
    U16(Vec<u16>),
    U32(Vec<u32>),
    U64(Vec<u64>),
    I8(Vec<i8>),
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    I128(Vec<i128>),
}

/// `$body` with `$v` bound to the vector a [`Values`] holds: one match outside a loop, so the
/// loop is compiled for each width.
macro_rules! each {
    ($values:expr, $v:ident => $body:expr) => {
        match $values {
            Values::U8($v) => $body,
            Values::U16($v) => $body,
            Values::U32($v) => $body,
            Values::U64($v) => $body,
            Values::I8($v) => $body,
            Values::I16($v) => $body,
            Values::I32($v) => $body,
            Values::I64($v) => $body,
            Values::I128($v) => $body,
        }
    };
}

impl Values {
    /// An `op` column `width` bytes a group, with room for `groups`: a width it takes
    /// ([`Op::widths`]).
    fn new(op: Op, width: usize, groups: usize) -> Result<Self, ConfigError> {
        Ok(match (op, width) {
            (Op::Count, 1) => Values::U8(vec_with(groups)?),
            (Op::Count, 2) => Values::U16(vec_with(groups)?),
            (Op::Count, 4) => Values::U32(vec_with(groups)?),
            (Op::Count, 8) => Values::U64(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 1) => Values::I8(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 2) => Values::I16(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 4) => Values::I32(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 8) => Values::I64(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 16) => Values::I128(vec_with(groups)?),
            _ => unreachable!("an {op:?} column of {width} bytes a group"),
        })
    }

    /// This column's width, empty and with room for nothing.
    fn emptied(&self) -> Self {
        match self {
            Values::U8(_) => Values::U8(Vec::new()),
            Values::U16(_) => Values::U16(Vec::new()),
            Values::U32(_) => Values::U32(Vec::new()),
            Values::U64(_) => Values::U64(Vec::new()),
            Values::I8(_) => Values::I8(Vec::new()),
            Values::I16(_) => Values::I16(Vec::new()),
            Values::I32(_) => Values::I32(Vec::new()),
            Values::I64(_) => Values::I64(Vec::new()),
            Values::I128(_) => Values::I128(Vec::new()),
        }
    }

    fn width(&self) -> usize {
        each!(self, v => value_bytes(v))
    }

    fn get(&self, i: usize) -> i128 {
        each!(self, v => v[i].get())
    }

    /// These values `width` bytes wide, with room for `groups`: an empty MIN or MAX state, one
    /// `empty` says, at the new width's identity.
    fn widened(
        &self,
        op: Op,
        width: usize,
        groups: usize,
        empty: impl Fn(usize) -> bool,
    ) -> Result<Self, ConfigError> {
        let mut wider = Values::new(op, width, groups)?;
        let n = each!(self, v => v.len());
        each!(&mut wider, w => {
            for i in 0..n {
                w.push(match op {
                    Op::Min | Op::Max if empty(i) => Value::identity(op),
                    _ => Value::fit(self.get(i)).expect("a wider column holds every value"),
                });
            }
        });
        Ok(wider)
    }
}

/// Bytes a group of a column of `T` takes.
fn value_bytes<T>(_: &[T]) -> usize {
    size_of::<T>()
}

/// A column's storage.
#[derive(Debug)]
enum Store {
    Values(Values),
    /// Two words a group.
    Words(Vec<u64>),
}

impl Store {
    /// Bytes a group.
    fn width(&self) -> usize {
        match self {
            Store::Values(v) => v.width(),
            Store::Words(_) => 16,
        }
    }

    fn allocated(&self) -> usize {
        match self {
            Store::Values(v) => each!(v, v => v.capacity()) * v.width(),
            Store::Words(w) => w.capacity() * 8,
        }
    }

    fn int(&self, id: usize) -> i128 {
        match self {
            Store::Values(v) => v.get(id),
            Store::Words(w) => i128::from(w[2 * id]),
        }
    }
}

/// A column that must widen to hold `need` before the row a batch stopped at can apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Widen {
    pub column: usize,
    pub need: i128,
}

/// What a batch's merge applied: every row, or the rows before the first that needs `Stop`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Merged {
    All,
    Stopped(usize, Stop),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    Widen(Widen),
    /// The row's sketches need more of the arena than is left.
    Sketches,
}

/// Where [`Columns::put_rows`] puts states: rows of words, or a frame's bytes, which hold each
/// word little-endian.
pub(crate) trait Words {
    fn set(&mut self, at: usize, word: u64);
    fn get(&self, at: usize) -> u64;
}

impl Words for [u64] {
    #[inline]
    fn set(&mut self, at: usize, word: u64) {
        self[at] = word;
    }

    #[inline]
    fn get(&self, at: usize) -> u64 {
        self[at]
    }
}

impl Words for [u8] {
    #[inline]
    fn set(&mut self, at: usize, word: u64) {
        self[8 * at..8 * at + 8].copy_from_slice(&word.to_le_bytes());
    }

    #[inline]
    fn get(&self, at: usize) -> u64 {
        le_u64(self, 8 * at)
    }
}

/// Why a column stopped adding at a row: its total, which does not fit the column, or none
/// when it overflows `i128`.
struct Halt(usize, Option<i128>);

/// A batch's partial states, where the batch holds them: rows of words, as a table, a spill
/// run or a test lays them out ([`agg::spans`]); a States frame's rows in its payload, each word
/// little-endian; or a Raw frame's inputs from row `from` on, each row the states of its own
/// values alone. A merge reads them a column at a time ([`Feed`]), so none is copied first.
#[derive(Clone, Copy)]
pub(crate) enum Partials<'a> {
    Words(&'a [u64]),
    Frame(&'a [u8]),
    Raw {
        inputs: raw::Inputs<'a>,
        from: usize,
        /// A presence of every row present, at least as long as the batch: COUNT(*)'s, and a
        /// slot's that no NULL sent its own.
        all: &'a [u8],
    },
}

/// One aggregate's states in a batch, as [`Partials`] holds them: what a column's loop reads,
/// matched once a column by [`counts!`], [`ints!`] and [`floats!`].
#[derive(Clone, Copy)]
enum Feed<'a> {
    /// Rows of `rw` words, the state's at word `w` of each.
    Words {
        words: &'a [u64],
        rw: usize,
        w: usize,
    },
    /// The same, each word little-endian.
    Frame {
        bytes: &'a [u8],
        rw: usize,
        w: usize,
    },
    Raw {
        column: raw::Column<'a>,
        all: &'a [u8],
    },
}

impl<'a> Partials<'a> {
    /// Aggregate `a`'s states.
    fn feed(self, layout: &Layout, a: usize) -> Feed<'a> {
        let (rw, w) = (layout.row_words(), layout.at[a]);
        match self {
            Partials::Words(words) => Feed::Words { words, rw, w },
            Partials::Frame(bytes) => Feed::Frame { bytes, rw, w },
            Partials::Raw { inputs, from, all } => Feed::Raw {
                column: inputs.column(a, from),
                all,
            },
        }
    }
}

/// `$body` with `$it` bound to an iterator of a [`Feed`]'s counts on rows `$rows`, as `i128`s:
/// the feed is matched once, outside the loop the body runs, so each kind's loop is compiled for
/// it. A Raw row counts 1 when its value is present.
macro_rules! counts {
    ($feed:expr, $rows:expr, |$it:ident| $body:expr) => {{
        let rows: Range<usize> = $rows;
        match $feed {
            Feed::Words { words, rw, w } => {
                let rows = words[rows.start * rw..rows.end * rw].chunks_exact(rw);
                let $it = rows.map(move |row| i128::from(row[w]));
                $body
            }
            Feed::Frame { bytes, rw, w } => {
                let rows = bytes[8 * rw * rows.start..8 * rw * rows.end].chunks_exact(8 * rw);
                let $it = rows.map(move |row| i128::from(le_u64(row, 8 * w)));
                $body
            }
            Feed::Raw { column, all } => {
                let present = &column.present.unwrap_or(all)[rows];
                let $it = present.iter().map(|&p| i128::from(p != 0));
                $body
            }
        }
    }};
}

/// As [`counts!`], each row's integer value: `None` when its state is empty, or its Raw value
/// NULL. A Raw value adds its offset.
macro_rules! ints {
    ($feed:expr, $rows:expr, |$it:ident| $body:expr) => {{
        let rows: Range<usize> = $rows;
        match $feed {
            Feed::Words { words, rw, w } => {
                let rows = words[rows.start * rw..rows.end * rw].chunks_exact(rw);
                let $it = rows.map(move |row| (row[w] != 0).then(|| agg::int_at(&row[w..w + 3])));
                $body
            }
            Feed::Frame { bytes, rw, w } => {
                let rows = bytes[8 * rw * rows.start..8 * rw * rows.end].chunks_exact(8 * rw);
                let $it = rows.map(move |row| {
                    let word = |k: usize| le_u64(row, 8 * (w + k));
                    (word(0) != 0).then(|| agg::int_at(&[word(0), word(1), word(2)]))
                });
                $body
            }
            Feed::Raw { column, all } => {
                let present = &column.present.unwrap_or(all)[rows.clone()];
                let k = i128::from(column.offset);
                raw::ints!(column.values, rows, |v| {
                    let $it = v
                        .zip(present)
                        .map(move |(v, &p)| (p != 0).then(|| i128::from(v) + k));
                    $body
                })
            }
        }
    }};
}

/// As [`counts!`], each row's float state of `$agg`, its two words: a Raw value with its offset
/// as a SUM holds it, or a MIN or MAX its order key ([`agg::float_key`]).
macro_rules! floats {
    ($feed:expr, $agg:expr, $rows:expr, |$it:ident| $body:expr) => {{
        let rows: Range<usize> = $rows;
        match $feed {
            Feed::Words { words, rw, w } => {
                let rows = words[rows.start * rw..rows.end * rw].chunks_exact(rw);
                let $it = rows.map(move |row| [row[w], row[w + 1]]);
                $body
            }
            Feed::Frame { bytes, rw, w } => {
                let rows = bytes[8 * rw * rows.start..8 * rw * rows.end].chunks_exact(8 * rw);
                let $it = rows.map(move |row| [le_u64(row, 8 * w), le_u64(row, 8 * w + 8)]);
                $body
            }
            Feed::Raw { column, all } => {
                let present = &column.present.unwrap_or(all)[rows.clone()];
                let k = f64::from(column.offset);
                let state = |p: u8, bits: u64| if p != 0 { [1, bits] } else { [0, 0] };
                raw::floats!(column.values, rows, |v| match $agg {
                    Agg::SumFloat => {
                        let $it = v
                            .zip(present)
                            .map(move |(v, &p)| state(p, (v + k).to_bits()));
                        $body
                    }
                    _ => {
                        let keys = v.zip(present);
                        let $it = keys.map(move |(v, &p)| state(p, agg::float_key(v + k)));
                        $body
                    }
                })
            }
        }
    }};
}

/// As [`counts!`], what an adding column of `$op` adds from each row: a count its count, a
/// SUM its value, 0 when empty.
macro_rules! addends {
    ($op:expr, $feed:expr, $rows:expr, |$it:ident| $body:expr) => {
        match $op {
            Op::Count => counts!($feed, $rows, |$it| $body),
            _ => ints!($feed, $rows, |it| {
                let $it = it.map(|v| v.unwrap_or(0));
                $body
            }),
        }
    };
}

/// Set the groups from `first` on, each still empty, to `addends` in turn, stopping before the
/// first that `T` does not hold: a group a row starts takes its addend without reading the
/// group or adding.
fn set_rows<T: Value>(
    col: &mut [T],
    first: usize,
    addends: impl ExactSizeIterator<Item = i128>,
) -> Result<(), Halt> {
    let new = col[first..][..addends.len()].iter_mut();
    for (i, (at, v)) in new.zip(addends).enumerate() {
        *at = T::fit(v).ok_or(Halt(i, Some(v)))?;
    }
    Ok(())
}

/// Add each of `addends` into its group `ids[i]`, in row order, stopping before the first
/// whose total `T` does not hold.
fn add_rows<T: Value>(
    col: &mut [T],
    ids: &[u32],
    addends: impl Iterator<Item = i128>,
) -> Result<(), Halt> {
    for (i, (&id, v)) in ids.iter().zip(addends).enumerate() {
        let at = &mut col[id as usize];
        let total = at.get().checked_add(v).ok_or(Halt(i, None))?;
        *at = T::fit(total).ok_or(Halt(i, Some(total)))?;
    }
    Ok(())
}

/// Take back what [`set_rows`] and [`add_rows`] added of these rows, the last first, so every
/// state passes back through values it held.
fn take_back_rows<T: Value>(
    col: &mut [T],
    ids: &[u32],
    addends: impl DoubleEndedIterator<Item = i128> + ExactSizeIterator,
) {
    for (&id, v) in ids.iter().zip(addends).rev() {
        let at = &mut col[id as usize];
        *at = T::fit(at.get() - v).expect("a value the state held before");
    }
}

/// The first of `values` that `col`'s type does not hold, and that value.
fn first_unfit<T: Value>(
    _col: &[T],
    values: impl Iterator<Item = Option<i128>>,
) -> Option<(usize, i128)> {
    let mut unfit = values.enumerate().filter_map(|(i, v)| Some((i, v?)));
    unfit.find(|&(_, v)| T::fit(v).is_none())
}

/// Each of `values`, where present, into its group's least (`MIN`) or greatest:
/// [`first_unfit`] found none that `T` does not hold.
fn extreme_rows<T: Value, const MIN: bool>(
    col: &mut [T],
    ids: &[u32],
    values: impl Iterator<Item = Option<i128>>,
) {
    for (&id, v) in ids.iter().zip(values) {
        let Some(v) = v else { continue };
        let v = T::fit(v).expect("checked to fit");
        let at = &mut col[id as usize];
        *at = if MIN { (*at).min(v) } else { (*at).max(v) };
    }
}

/// Add the rows of column `c`'s feed into their groups `ids`, stopping before the first whose
/// total its width does not hold. The first `fresh` rows each start a group of their own,
/// `ids[0] + i`, still empty ([`set_rows`]); the rest add ([`add_rows`]). Each part is its own
/// loop: a rebuild's small blocks merge a few rows at a time, and set up only the loops they
/// need.
fn add_column(
    layout: &Layout,
    c: usize,
    v: &mut Values,
    (ids, fresh): (&[u32], usize),
    p: Partials,
) -> Result<(), Halt> {
    let (op, feed) = (layout.ops[c], p.feed(layout, layout.source(c)));
    if let Some(&first) = ids.first().filter(|_| fresh > 0) {
        let first = first as usize;
        addends!(
            op,
            feed,
            0..fresh,
            |it| each!(v, v => set_rows(v, first, it))
        )?;
    }
    let rest = &ids[fresh..];
    if rest.is_empty() {
        return Ok(());
    }
    addends!(
        op,
        feed,
        fresh..ids.len(),
        |it| each!(v, v => add_rows(v, rest, it))
    )
    .map_err(|Halt(i, total)| Halt(fresh + i, total))
}

/// Runs an update finds at once, which every input then folds before applying them: each
/// column's loop then runs over a chunk, and the runs and folds stay on the stack.
const CHUNK: usize = 256;

pub(crate) struct Columns {
    layout: Layout,
    stores: Vec<Store>,
}

impl Columns {
    /// Columns of `layout` at `widths`, with room for `groups`.
    pub(crate) fn new(layout: &Layout, groups: usize, widths: Widths) -> Result<Self, ConfigError> {
        let store = |op: Op| match op {
            Op::Words(_) => Ok(Store::Words(vec_with(
                groups.checked_mul(2).ok_or(ConfigError::TooLarge)?,
            )?)),
            _ => Ok(Store::Values(Values::new(op, width(op, widths), groups)?)),
        };
        let mut stores = vec_with(layout.ops.len())?;
        for &op in &layout.ops {
            stores.push(store(op)?);
        }
        Ok(Self {
            layout: layout.clone(),
            stores,
        })
    }

    /// Free every column's values, keeping its width.
    pub(crate) fn release(&mut self) {
        for store in &mut self.stores {
            *store = match store {
                Store::Values(v) => Store::Values(v.emptied()),
                Store::Words(_) => Store::Words(Vec::new()),
            };
        }
    }

    /// Bytes a group's states take at the columns' widths now.
    pub(crate) fn group_bytes(&self) -> usize {
        self.stores.iter().map(Store::width).sum()
    }

    /// Bytes a group of the widest column takes now.
    pub(crate) fn largest(&self) -> usize {
        self.stores.iter().map(Store::width).max().unwrap_or(0)
    }

    /// Bytes the columns allocated.
    pub(crate) fn allocated(&self) -> usize {
        self.stores.iter().map(Store::allocated).sum()
    }

    /// How many columns hold the states.
    #[cfg(test)]
    pub(crate) fn columns(&self) -> usize {
        self.stores.len()
    }

    /// Bytes column `c` allocated: what widening it holds beside its new values.
    pub(crate) fn column_bytes(&self, c: usize) -> usize {
        self.stores[c].allocated()
    }

    /// Bytes a group takes once `w` widens its column; `None` when no width holds its need.
    pub(crate) fn widened_bytes(&self, w: Widen) -> Option<usize> {
        let to = width_of(self.layout.ops[w.column], w.need)?;
        Some(self.group_bytes() - self.stores[w.column].width() + to)
    }

    /// Give the groups up to `len` empty states: each integer column its identity, words zero.
    pub(crate) fn extend(&mut self, len: usize) {
        for (store, &op) in self.stores.iter_mut().zip(&self.layout.ops) {
            match store {
                Store::Values(v) => each!(v, v => v.resize(len, Value::identity(op))),
                Store::Words(w) => w.resize(2 * len, 0),
            }
        }
    }

    pub(crate) fn truncate(&mut self, len: usize) {
        for store in &mut self.stores {
            match store {
                Store::Values(v) => each!(v, v => v.truncate(len)),
                Store::Words(w) => w.truncate(2 * len),
            }
        }
    }

    /// Room for `groups`, a column at a time.
    pub(crate) fn reserve(&mut self, groups: usize) -> Result<(), ConfigError> {
        for store in &mut self.stores {
            match store {
                Store::Values(v) => each!(v, v => regrow(v, groups)?),
                Store::Words(w) => regrow(w, groups.checked_mul(2).ok_or(ConfigError::TooLarge)?)?,
            }
        }
        Ok(())
    }

    /// Move group `ids[k]` to `k`, for each `k`; `ids` increase, so a group is read before it
    /// is written over. The caller truncates.
    pub(crate) fn retain(&mut self, ids: &[u32]) {
        for store in &mut self.stores {
            match store {
                Store::Values(v) => each!(v, v => {
                    for (kept, &id) in ids.iter().enumerate() {
                        v[kept] = v[id as usize];
                    }
                }),
                Store::Words(w) => {
                    for (kept, &id) in ids.iter().enumerate() {
                        w.copy_within(at_words(id as usize), 2 * kept);
                    }
                }
            }
        }
    }

    /// Group `id`'s states as a row of [`agg::spans`] holds them: an empty one all zeros.
    pub(crate) fn row(&self, id: usize, out: &mut [u64]) {
        // Ids are below `u32::MAX` ([`crate::table::bytes_for`]).
        self.put_rows(&[id as u32], 0, out);
    }

    /// Groups `ids`' states into `out` as rows of `rw` words, row `k` group `ids[k]`'s as
    /// [`Columns::row`] reads it: a column at a time, so each column's width is matched once and
    /// its loop does no more than copy.
    pub(crate) fn put_rows<W: Words + ?Sized>(&self, ids: &[u32], rw: usize, out: &mut W) {
        let s = &self.stores;
        for (&place, &w) in self.layout.places.iter().zip(&self.layout.at) {
            let (count, value) = match place {
                Place::Count(c) => (c, None),
                Place::Int { count, value } => (count, Some(value)),
                Place::Words(c) => {
                    let Store::Words(words) = &s[c] else { continue };
                    for (k, &id) in ids.iter().enumerate() {
                        let state = &words[at_words(id as usize)];
                        out.set(k * rw + w, state[0]);
                        out.set(k * rw + w + 1, state[1]);
                    }
                    continue;
                }
            };
            if let Store::Values(v) = &s[count] {
                each!(v, v => for (k, &id) in ids.iter().enumerate() {
                    out.set(k * rw + w, v[id as usize].get() as u64);
                });
            }
            // A state with no values is all zeros: its count, just put, says which.
            if let Some(Store::Values(v)) = value.map(|c| &s[c]) {
                each!(v, v => for (k, &id) in ids.iter().enumerate() {
                    let at = k * rw + w;
                    let x = match out.get(at) {
                        0 => 0,
                        _ => v[id as usize].get(),
                    };
                    // Its low word, then its high, as [`agg::set_int`] lays them.
                    out.set(at + 1, x as u64);
                    out.set(at + 2, (x >> 64) as u64);
                });
            }
        }
    }

    /// Column `c`'s values of groups `ids`, at its width, little-endian and end to end in `out`:
    /// a run block's region of the column ([`crate::run`]). An empty MIN or MAX state goes as
    /// 0, as [`Layout::put_state`] writes it.
    pub(crate) fn gather(&self, c: usize, ids: &[u32], out: &mut [u8]) {
        let count = match self.layout.ops[c] {
            Op::Min | Op::Max => self.layout.places.iter().find_map(|&place| match place {
                Place::Int { count, value } if value == c => Some(&self.stores[count]),
                _ => None,
            }),
            _ => None,
        };
        match (&self.stores[c], count) {
            (Store::Values(v), None) => each!(v, v => gather(v, ids, out)),
            (Store::Values(v), Some(count)) => each!(v, v => gather_seen(v, count, ids, out)),
            (Store::Words(w), _) => {
                for (to, &id) in out.chunks_exact_mut(16).zip(ids) {
                    let words = &w[at_words(id as usize)];
                    to[..8].copy_from_slice(&words[0].to_le_bytes());
                    to[8..].copy_from_slice(&words[1].to_le_bytes());
                }
            }
        }
    }

    /// The first `n` groups' counts in the state whose words start at `word`, in id order, each
    /// with its id: the column's width is matched once, not once a group. `word` starts an
    /// aggregate's state, as a rank's does ([`crate::Config::limit`]); any other is a bug.
    pub(crate) fn each_count(&self, word: usize, n: usize, mut f: impl FnMut(usize, u64)) {
        match self.counts(word) {
            Store::Values(v) => each!(v, v => {
                for (id, x) in v[..n].iter().enumerate() {
                    f(id, x.get() as u64);
                }
            }),
            Store::Words(w) => {
                for (id, x) in w[..2 * n].chunks_exact(2).enumerate() {
                    f(id, x[0]);
                }
            }
        }
    }

    /// The column holding the counts of the state whose words start at `word`.
    fn counts(&self, word: usize) -> &Store {
        let a = self.layout.at.iter().position(|&w| w == word);
        let a = a.expect("a word that starts an aggregate's state");
        let (Place::Count(c) | Place::Int { count: c, .. } | Place::Words(c)) =
            self.layout.places[a];
        &self.stores[c]
    }

    /// Words a row of these states takes.
    #[cfg(test)]
    pub(crate) fn row_words(&self) -> usize {
        self.layout.row_words()
    }

    /// Merge partial row `i` of `partials` into group `ids[i]`, for each `i`; their sketches
    /// are in `sketches`, the groups' in `arena`. Stops at the first row a column cannot take at
    /// its width, or whose sketches do not fit `arena`, every column then holding exactly the
    /// rows before it. The first `fresh` rows each start a group of their own, `ids[0] + i`,
    /// whose states are empty ([`Columns::extend`]): their counts and sums are set, not added.
    ///
    /// `Unproven` when aggregates sharing a count do not count alike, nothing applied; and
    /// `Overflow` when a row's count or sum would pass the widest, the rows before it applied
    /// and it and later rows not. Both are terminal.
    pub(crate) fn merge(
        &mut self,
        ids: &[u32],
        fresh: usize,
        partials: Partials,
        arena: &mut Arena,
        sketches: &[u8],
    ) -> Result<Merged, AggError> {
        let (layout, stores, p) = (&self.layout, &mut self.stores, partials);
        check_shared(layout, p, ids.len())?;
        let (mut end, mut stop, mut overflow) = (ids.len(), None, false);
        // A MIN or MAX holds one of its values, so whether each fits is known before any
        // column changes.
        for (c, store) in stores.iter().enumerate() {
            let Store::Values(v) = store else { continue };
            if !layout.ops[c].extreme() {
                continue;
            }
            let feed = p.feed(layout, layout.source(c));
            if let Some((i, need)) = ints!(feed, 0..end, |it| each!(v, v => first_unfit(v, it))) {
                (end, stop) = (i, Some(Stop::Widen(Widen { column: c, need })));
            }
        }
        // Counts and sums add up: each column takes what it can, and the columns before it
        // give back the rows past where it stopped.
        for c in 0..stores.len() {
            let op = layout.ops[c];
            let Store::Values(v) = &mut stores[c] else {
                continue;
            };
            if !op.adds() {
                continue;
            }
            let applying = (&ids[..end], fresh.min(end));
            if let Err(Halt(i, total)) = add_column(layout, c, v, applying, p) {
                take_back(layout, &mut stores[..c], ids, p, i..end);
                let widen = total.filter(|&need| width_of(op, need).is_some());
                overflow = widen.is_none();
                stop = widen.map(|need| Stop::Widen(Widen { column: c, need }));
                end = i;
            }
        }
        let applied = merge_words(layout, stores, ids, p, arena, sketches, end)?;
        if applied < end {
            take_back(layout, stores, ids, p, applied..end);
            (end, stop, overflow) = (applied, Some(Stop::Sketches), false);
        }
        for (c, store) in stores.iter_mut().enumerate() {
            let (Store::Values(v), op) = (store, layout.ops[c]) else {
                continue;
            };
            if !op.extreme() {
                continue;
            }
            let (ids, feed) = (&ids[..end], p.feed(layout, layout.source(c)));
            ints!(feed, 0..end, |it| match op {
                Op::Min => each!(v, v => extreme_rows::<_, true>(v, ids, it)),
                _ => each!(v, v => extreme_rows::<_, false>(v, ids, it)),
            })
        }
        Ok(match (overflow, stop) {
            (true, _) => return Err(AggError::Overflow),
            (false, None) => Merged::All,
            (false, Some(stop)) => Merged::Stopped(end, stop),
        })
    }

    /// Widen column `w.column` to the narrowest width that holds `w.need`, with room for
    /// `groups`. A MIN or MAX's empty states, those whose count is 0, take the new identity.
    /// The old values are held beside the new while they are copied; a column of no groups
    /// frees its old room first.
    pub(crate) fn widen(&mut self, w: Widen, groups: usize) -> Result<(), ConfigError> {
        let (c, op) = (w.column, self.layout.ops[w.column]);
        let to = width_of(op, w.need).ok_or(ConfigError::TooLarge)?;
        if let Store::Values(old) = &mut self.stores[c] {
            if each!(&*old, v => v.is_empty()) {
                *old = old.emptied();
            }
        }
        let count = self.layout.places.iter().find_map(|&place| match place {
            Place::Int { count, value } if value == c => Some(count),
            _ => None,
        });
        let Store::Values(old) = &self.stores[c] else {
            return Err(ConfigError::TooLarge);
        };
        let empty = |i| count.is_some_and(|n| self.stores[n].int(i) == 0);
        let wider = old.widened(op, to, groups, empty)?;
        self.stores[c] = Store::Values(wider);
        Ok(())
    }

    /// Live bytes of `len` groups' states, by the kind of aggregate each column is: a shared
    /// count is the first sharing aggregate's.
    pub(crate) fn kinds(&self, len: u64) -> States {
        let (layout, mut states) = (&self.layout, States::default());
        for (a, (&agg, &place)) in layout.aggs.iter().zip(&layout.places).enumerate() {
            let count = |c| layout.feeds_count(a).then_some(c);
            let columns = match place {
                Place::Count(c) => [count(c), None],
                Place::Int { count: c, value } => [count(c), Some(value)],
                Place::Words(c) => [Some(c), None],
            };
            let kind = match agg {
                Agg::Count => &mut states.count,
                Agg::SumInt => &mut states.sum_int,
                Agg::SumFloat => &mut states.sum_float,
                Agg::MinInt | Agg::MaxInt => &mut states.min_max_int,
                Agg::MinFloat | Agg::MaxFloat => &mut states.min_max_float,
                Agg::Sketch => &mut states.sketch,
                Agg::MinText | Agg::MaxText => &mut states.min_max_text,
            };
            *kind += len
                * columns
                    .iter()
                    .flatten()
                    .map(|&c| self.stores[c].width() as u64)
                    .sum::<u64>();
        }
        states
    }

    /// Insert row `i`'s value of `inputs[a]` into group `groups[i]`'s held state, for each
    /// aggregate `a` with one, in `arena`: a sketch takes the value, a text MIN or MAX keeps it
    /// when it is the least or greatest yet. [`Columns::update`]'s held states, which a scan's
    /// combiner applies first. A row's held states change all or none, so this returns how many
    /// leading rows were applied: fewer than all when the next row's states need more of
    /// `arena` than is left, nothing of that row changed. A sketch counts values as they are,
    /// without its offset.
    ///
    /// A text value takes at most its own bytes and a head, so only when that much may not fit
    /// is it first compared with the value it would replace: a row's text values are compared
    /// once, unless the arena is nearly full.
    ///
    /// `Overflow` past [`MAX_COUNT`], `TooLong` for a text value past [`MAX_TEXT`], and
    /// `Mismatch` for inputs that are not the aggregates'.
    pub(crate) fn update_held(
        &mut self,
        arena: &mut Arena,
        groups: &[u32],
        inputs: &[(Input, i8)],
    ) -> Result<usize, AggError> {
        let (layout, stores) = (&self.layout, &mut self.stores);
        agg::check_inputs(&layout.aggs, inputs)?;
        let held = || {
            let each = layout.held.iter();
            each.map(|&(a, c, kind)| (c, layout.aggs[a], kind, inputs[a].0))
        };
        for (i, &g) in groups.iter().enumerate() {
            if g == NO_GROUP {
                continue;
            }
            let at = at_words(g as usize);
            let (mut growth, mut most) = (0, 0);
            for (c, _, kind, input) in held() {
                let Store::Words(words) = &stores[c] else {
                    continue;
                };
                let w = &words[at.clone()];
                match kind {
                    Kind::Sketch => {
                        let Some(v) = agg::sketched(input, i)? else {
                            continue;
                        };
                        if w[0] == MAX_COUNT {
                            return Err(AggError::Overflow);
                        }
                        growth += sketch::growth(arena, agg::slot(w), &sketch::of_value(v));
                    }
                    Kind::Text => {
                        let Some(v) = agg::text_at(input, i)? else {
                            continue;
                        };
                        if v.len() > MAX_TEXT {
                            return Err(AggError::TooLong);
                        }
                        if w[0] == MAX_COUNT {
                            return Err(AggError::Overflow);
                        }
                        // Not compared yet: the most it may take.
                        most += HEAD + v.len();
                    }
                }
            }
            if growth + most > arena::room(arena) {
                for (c, agg, _, input) in held() {
                    let (Some(v), Store::Words(words)) = (text(agg, input, i)?, &stores[c]) else {
                        continue;
                    };
                    growth += agg::text_growth(agg, &words[at.clone()], arena, v);
                }
                if growth > arena::room(arena) {
                    return Ok(i);
                }
            }
            for (c, agg, kind, input) in held() {
                let Store::Words(words) = &mut stores[c] else {
                    continue;
                };
                let w = &mut words[at.clone()];
                match kind {
                    Kind::Sketch => {
                        let Some(v) = agg::sketched(input, i)? else {
                            continue;
                        };
                        let merged = sketch::merge(arena, agg::slot(w), &sketch::of_value(v));
                        w[1] = merged.expect("room for the row's sketches").word();
                        w[0] += 1;
                    }
                    Kind::Text => {
                        if let Some(v) = agg::text_at(input, i)? {
                            agg::keep_text(agg, w, arena, v);
                        }
                    }
                }
            }
        }
        Ok(groups.len())
    }

    /// Update every aggregate but held states ([`Columns::update_held`]) in group
    /// `groups[i]` with row `i`'s value of its input plus its offset, `inputs` one per
    /// aggregate: what merging each row's one-value partials in row order would leave. A
    /// scan's combiner's columns are at their widest, which hold every count up to
    /// [`MAX_COUNT`] and every `i128`.
    ///
    /// The batch's runs of a group's rows ([`agg::runs`]) are found once, a chunk at a time,
    /// and every input folds each chunk's runs in registers. COUNTs and integer SUMs, MINs and
    /// MAXes of the same input fold it once between them, and each column then applies the
    /// chunk's folds in a loop of its own. A float SUM adds in row order from the stored sum,
    /// so its bits are merging's.
    ///
    /// `Mismatch` as [`agg::check_inputs`], or for columns not at their widest; `Unproven` when
    /// an aggregate sharing a count has a NULL among the batch's kept rows; `Overflow` when a
    /// count would pass [`MAX_COUNT`] or an integer sum not fit, that state unchanged but the
    /// batch's earlier runs and other aggregates applied, so it is terminal.
    ///
    /// Never inlined: a batch's call is nothing to its loops, and in a function of their own
    /// their registers and layout do not shift with whatever else the scan inlines.
    #[inline(never)]
    pub(crate) fn update(
        &mut self,
        groups: &[u32],
        inputs: &[(Input, i8)],
    ) -> Result<(), AggError> {
        use Input::*;
        let (layout, stores) = (&self.layout, &mut self.stores);
        let aggs = &layout.aggs;
        agg::check_inputs(aggs, inputs)?;
        check_present(layout, groups, inputs)?;
        let integer = |agg| matches!(agg, Agg::Count | Agg::SumInt | Agg::MinInt | Agg::MaxInt);
        let shares = |b: usize, input| integer(aggs[b]) && agg::same(inputs[b].0, input);
        let mut found = agg::runs(groups);
        let mut chunk: [agg::Run; CHUNK] = core::array::from_fn(|_| (0, 0..0));
        let mut folds = [(0, agg::NO_INTS); CHUNK];
        loop {
            let mut n = 0;
            // `zip` asks for a run only while the chunk has room.
            for (at, run) in chunk.iter_mut().zip(found.by_ref()) {
                (*at, n) = (run, n + 1);
            }
            let runs = &chunk[..n];
            if runs.is_empty() {
                return Ok(());
            }
            for (a, (&agg, &(input, offset))) in aggs.iter().zip(inputs).enumerate() {
                match layout.places[a] {
                    Place::Words(_) if agg.held().is_some() => {}
                    Place::Words(c) => {
                        let Store::Words(rows) = &mut stores[c] else {
                            return Err(AggError::Mismatch);
                        };
                        // The input's width is matched once, so each width's loop reads its
                        // values directly.
                        let (k, at) = (f64::from(offset), at_words);
                        match input {
                            Float { values, present } => agg::by_width!(FloatRows, values, |v| {
                                let value = |i: usize| f64::from(v[i]) + k;
                                agg::floats(agg, rows, at, groups, runs, present, value)
                            })?,
                            FloatDict {
                                ids,
                                entries,
                                present,
                            } => agg::by_width!(FloatEntries, entries, |entry| {
                                let value = |i: usize| entry(ids[i] as usize) + k;
                                agg::floats(agg, rows, at, groups, runs, present, value)
                            })?,
                            _ => return Err(AggError::Mismatch),
                        }
                    }
                    // The first aggregate of an input folds it for every one.
                    _ if (0..a).any(|b| shares(b, input)) => {}
                    _ => {
                        let sharing = || (a..aggs.len()).filter(|&b| shares(b, input));
                        let need = sharing().fold(agg::Need::default(), |need, b| {
                            need.and(agg::Need::of(aggs[b]))
                        });
                        agg::fold(input, need, groups, runs, &mut folds[..n]);
                        for b in sharing() {
                            apply_folds(layout, stores, b, &folds[..n], inputs[b].1)?;
                        }
                    }
                }
            }
        }
    }

    /// Test-only: columns of `layout` at their widest holding `rows`, rows of `rw` words, as
    /// they are: sketch slots point where the rows' do.
    #[cfg(test)]
    pub(crate) fn of_rows(layout: &Layout, rows: &[u64], rw: usize) -> Self {
        let n = rows.len() / rw;
        let mut c = Columns::new(layout, n, Widths::Widest).expect("room");
        c.extend(n);
        for (a, &place) in layout.places.iter().enumerate() {
            for id in 0..n {
                let s = &rows[id * rw + layout.at[a]..];
                let (count, value) = match place {
                    Place::Words(w) => {
                        if let Store::Words(words) = &mut c.stores[w] {
                            words[at_words(id)].copy_from_slice(&s[..2]);
                        }
                        continue;
                    }
                    Place::Count(count) => (count, None),
                    Place::Int { count, value } => (count, Some(value)),
                };
                let (counts, values) = widest(&mut c.stores, count, value).expect("widest");
                if layout.feeds_count(a) {
                    counts[id] = s[0];
                }
                if let (Some(values), true) = (values, s[0] != 0) {
                    values[id] = agg::int_at(s);
                }
            }
        }
        c
    }

    /// Test-only: every group's states as rows of `rw` words.
    #[cfg(test)]
    pub(crate) fn rows(&self, rows: &mut [u64], rw: usize) {
        for (id, row) in rows.chunks_exact_mut(rw).enumerate() {
            self.row(id, row);
        }
    }
}

/// The values of groups `ids`, little-endian and end to end in `out`.
fn gather<T: Value>(v: &[T], ids: &[u32], out: &mut [u8]) {
    for (to, &id) in out.chunks_exact_mut(size_of::<T>()).zip(ids) {
        v[id as usize].put_le(to);
    }
}

/// As [`gather`], but 0 for each group `count` says has seen no values.
fn gather_seen<T: Value>(v: &[T], count: &Store, ids: &[u32], out: &mut [u8]) {
    for (to, &id) in out.chunks_exact_mut(size_of::<T>()).zip(ids) {
        let value = match count.int(id as usize) {
            0 => T::ZERO,
            _ => v[id as usize],
        };
        value.put_le(to);
    }
}

/// Row `i`'s value of `input` when `agg` is a text MIN or MAX: `None` for another aggregate,
/// or a NULL.
fn text<'a>(agg: Agg, input: Input<'a>, i: usize) -> Result<Option<&'a [u8]>, AggError> {
    match agg.held() {
        Some(Kind::Text) => agg::text_at(input, i),
        _ => Ok(None),
    }
}

fn at_words(g: usize) -> Range<usize> {
    2 * g..2 * g + 2
}

/// `Unproven` unless every aggregate sharing a count counts each of `n` rows as the first does.
fn check_shared(layout: &Layout, p: Partials, n: usize) -> Result<(), AggError> {
    let Some((&first, rest)) = layout.shared.split_first() else {
        return Ok(());
    };
    let first = p.feed(layout, first);
    let alike = |a: usize| counts!(p.feed(layout, a), 0..n, |it| counts_are(it, first, n));
    rest.iter()
        .all(|&a| alike(a))
        .then_some(())
        .ok_or(AggError::Unproven)
}

/// Whether `counts` are `feed`'s first `n`.
fn counts_are(counts: impl Iterator<Item = i128>, feed: Feed, n: usize) -> bool {
    counts!(feed, 0..n, |theirs| counts.eq(theirs))
}

/// Give back `rows` from every adding column of `stores`, the columns from the first.
fn take_back(layout: &Layout, stores: &mut [Store], ids: &[u32], p: Partials, rows: Range<usize>) {
    for (c, store) in stores.iter_mut().enumerate() {
        let (Store::Values(v), op) = (store, layout.ops[c]) else {
            continue;
        };
        if op.adds() {
            let (feed, ids) = (p.feed(layout, layout.source(c)), &ids[rows.clone()]);
            addends!(
                op,
                feed,
                rows.clone(),
                |it| each!(v, v => take_back_rows(v, ids, it))
            );
        }
    }
}

/// Merge the float and held states of rows up to `end`: how many rows, fewer than `end` when
/// the next row's held states need more of `arena` than is left.
///
/// Without a held state nothing takes the arena, so each float column merges on its own, its
/// loop compiled for where the batch holds it; with one, a row at a time, as
/// [`agg::merge_row`] merges a row, so that a row's held states all fit or none apply.
fn merge_words(
    layout: &Layout,
    stores: &mut [Store],
    ids: &[u32],
    p: Partials,
    arena: &mut Arena,
    sketches: &[u8],
    end: usize,
) -> Result<usize, AggError> {
    let words = || {
        let ops = layout.ops.iter().enumerate();
        ops.filter_map(|(c, &op)| match op {
            Op::Words(agg) => Some((c, agg, layout.source(c))),
            _ => None,
        })
    };
    if layout.held.is_empty() {
        for (c, agg, a) in words() {
            let Store::Words(d) = &mut stores[c] else {
                continue;
            };
            let ids = &ids[..end];
            floats!(p.feed(layout, a), agg, 0..end, |states| merge_floats(
                agg, d, ids, states
            ))?;
        }
        return Ok(end);
    }
    let rw = layout.row_words();
    match p {
        Partials::Words(rows) => {
            let state = |i: usize, w: usize| [rows[i * rw + w], rows[i * rw + w + 1]];
            merge_held(layout, stores, ids, (arena, sketches), end, state)
        }
        Partials::Frame(bytes) => {
            let word = |i: usize, w: usize| le_u64(bytes, 8 * (i * rw + w));
            let state = |i: usize, w: usize| [word(i, w), word(i, w + 1)];
            merge_held(layout, stores, ids, (arena, sketches), end, state)
        }
        // No schema with a held state sends Raw frames ([`raw::sends`]).
        Partials::Raw { .. } => Err(AggError::Mismatch),
    }
}

/// Merge each of `states` of a float aggregate into its group's, in `d`.
fn merge_floats(
    agg: Agg,
    d: &mut [u64],
    ids: &[u32],
    states: impl Iterator<Item = [u64; 2]>,
) -> Result<(), AggError> {
    for (&id, s) in ids.iter().zip(states) {
        let d = &mut d[at_words(id as usize)];
        agg::check(agg, d, &s)?;
        agg::apply(agg, d, &s);
    }
    Ok(())
}

/// [`merge_words`] a row at a time, row `i`'s state of the aggregate at word `w` `state(i, w)`.
fn merge_held(
    layout: &Layout,
    stores: &mut [Store],
    ids: &[u32],
    (arena, sketches): (&mut Arena, &[u8]),
    end: usize,
    state: impl Fn(usize, usize) -> [u64; 2],
) -> Result<usize, AggError> {
    let words = || {
        let ops = layout.ops.iter().zip(&layout.feeds).enumerate();
        ops.filter_map(|(c, (&op, &w))| match op {
            Op::Words(agg) => Some((c, agg, w)),
            _ => None,
        })
    };
    for (i, &id) in ids[..end].iter().enumerate() {
        let at = at_words(id as usize);
        let mut growth = 0;
        for (c, agg, w) in words() {
            let Store::Words(d) = &stores[c] else {
                continue;
            };
            let (d, s) = (&d[at.clone()], state(i, w));
            agg::check(agg, d, &s)?;
            growth += agg::held_growth(agg, d, arena, &s, sketches);
        }
        if growth > arena::room(arena) {
            return Ok(i);
        }
        for (c, agg, w) in words() {
            let Store::Words(d) = &mut stores[c] else {
                continue;
            };
            let (d, s) = (&mut d[at.clone()], state(i, w));
            match agg.held() {
                Some(_) => agg::apply_held(agg, d, arena, &s, sketches),
                None => agg::apply(agg, d, &s),
            }
        }
    }
    Ok(end)
}

/// `Unproven` unless each aggregate sharing a count has a value on every kept row.
fn check_present(layout: &Layout, groups: &[u32], inputs: &[(Input, i8)]) -> Result<(), AggError> {
    use Input::*;
    let kept_present = |present: &[u8]| {
        let rows = groups.iter().zip(present);
        rows.fold(true, |all, (&g, &p)| all & ((g == NO_GROUP) | (p != 0)))
    };
    let proven = layout.shared.iter().all(|&a| match inputs[a].0 {
        Rows => true,
        Present(present)
        | Int { present, .. }
        | Float { present, .. }
        | IntDict { present, .. }
        | FloatDict { present, .. }
        | Text { present, .. }
        | TextDict { present, .. } => kept_present(present),
    });
    proven.then_some(()).ok_or(AggError::Unproven)
}

/// Apply a chunk's `folds`, each a group and its run's fold, to aggregate `a`'s widest columns,
/// each value plus `offset`: a shared count only from the aggregate that feeds it. A state that
/// would overflow is left as it was.
fn apply_folds(
    layout: &Layout,
    stores: &mut [Store],
    a: usize,
    folds: &[(usize, agg::Ints)],
    offset: i8,
) -> Result<(), AggError> {
    let (count, value) = match layout.places[a] {
        Place::Count(c) => (c, None),
        Place::Int { count, value } => (count, Some(value)),
        Place::Words(_) => return Err(AggError::Mismatch),
    };
    let (agg, feeds, k) = (layout.aggs[a], layout.feeds_count(a), i128::from(offset));
    let (counts, mut values) = widest(stores, count, value)?;
    for &(g, f) in folds.iter().filter(|(_, f)| f.count > 0) {
        let n = match feeds {
            true => counts[g].checked_add(f.count).filter(|&n| n <= MAX_COUNT),
            false => Some(counts[g]),
        };
        let n = n.ok_or(AggError::Overflow)?;
        if let Some(values) = values.as_deref_mut() {
            let at = &mut values[g];
            *at = match agg {
                Agg::SumInt => at
                    .checked_add(f.sum + k * i128::from(f.count))
                    .ok_or(AggError::Overflow)?,
                Agg::MinInt => (*at).min(i128::from(f.min) + k),
                _ => (*at).max(i128::from(f.max) + k),
            };
        }
        counts[g] = n;
    }
    Ok(())
}

/// Count column `count` and value column `value` of `stores`, both at their widest: `Mismatch`
/// if not.
fn widest(
    stores: &mut [Store],
    count: usize,
    value: Option<usize>,
) -> Result<(&mut [u64], Option<&mut [i128]>), AggError> {
    let (counts, values) = match value {
        Some(v) if v > count => {
            let (low, high) = stores.split_at_mut(v);
            (&mut low[count], Some(&mut high[0]))
        }
        Some(v) => {
            let (low, high) = stores.split_at_mut(count);
            (&mut high[0], Some(&mut low[v]))
        }
        None => (&mut stores[count], None),
    };
    let Store::Values(Values::U64(counts)) = counts else {
        return Err(AggError::Mismatch);
    };
    let values = match values {
        Some(Store::Values(Values::I128(values))) => Some(&mut values[..]),
        Some(_) => return Err(AggError::Mismatch),
        None => None,
    };
    Ok((counts, values))
}

#[cfg(test)]
mod tests;
