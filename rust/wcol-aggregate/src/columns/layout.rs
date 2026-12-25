//! A schema's state columns: the kind of each ([`Op`]), the widths it takes, and where each
//! aggregate's state is among them ([`Layout`]).

use core::ops::Range;

use super::values::Store;
use crate::agg::{self, Agg, MAX_COUNT};
use crate::arena::Kind;

/// How a column's values combine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Op {
    Count,
    Sum,
    Min,
    Max,
    /// A float or held state: its words, as a row holds them.
    Words(Agg),
}

impl Op {
    pub(super) fn adds(self) -> bool {
        matches!(self, Op::Count | Op::Sum)
    }

    pub(super) fn extreme(self) -> bool {
        matches!(self, Op::Min | Op::Max)
    }

    /// The bytes a group of a column of this kind can take, narrowest first: a count's widest
    /// holds [`MAX_COUNT`], a value's every `i128`, and a float or held state is its words.
    pub(super) fn widths(self) -> &'static [u8] {
        match self {
            Op::Count => &[1, 2, 4, 8],
            Op::Sum | Op::Min | Op::Max => &[1, 2, 4, 8, 16],
            Op::Words(Agg::Codeviation) => &[32],
            Op::Words(_) => &[16],
        }
    }

    /// The words of a group's state in a column of states.
    pub(super) fn words(self) -> usize {
        usize::from(self.widths()[0]) / 8
    }

    /// Where group `g`'s are.
    pub(super) fn at(self, g: usize) -> Range<usize> {
        self.words() * g..self.words() * (g + 1)
    }
}

/// Where an aggregate's state is: its columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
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
pub(super) fn width(op: Op, widths: Widths) -> usize {
    let all = op.widths();
    usize::from(match widths {
        Widths::Narrowest => all[0],
        Widths::Widest => all[all.len() - 1],
    })
}

/// The bytes an `op` column needs to hold `v`; `None` past its widest. A count holds at most
/// [`MAX_COUNT`].
pub(super) fn width_of(op: Op, v: i128) -> Option<usize> {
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
    pub(super) aggs: Vec<Agg>,
    pub(super) ops: Vec<Op>,
    /// The row word each column takes a partial's values from: its aggregate's first, or for
    /// the shared count, the first sharing aggregate's.
    pub(super) feeds: Vec<usize>,
    pub(super) places: Vec<Place>,
    /// Each aggregate's first word in a row.
    pub(super) at: Vec<usize>,
    /// The aggregates whose count is the shared column, the first feeding it: empty unless two
    /// or more integer aggregates count exactly COUNT(*)'s rows.
    pub(super) shared: Vec<usize>,
    /// The aggregates with a held state, in order: each one's index, column and kind, which
    /// [`super::Columns::update_held`] visits on every row.
    pub(super) held: Vec<(usize, usize, Kind)>,
}

impl Layout {
    /// The columns of `aggs`, the integer ones `counts_rows` marks sharing a count when there
    /// are two or more: a float state or sketch keeps its count in its own words.
    pub(crate) fn new(aggs: &[Agg], counts_rows: &[bool]) -> Self {
        let sharing: Vec<usize> = (0..aggs.len())
            .filter(|&a| counts_rows.get(a) == Some(&true) && aggs[a].integer())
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
            let op = match agg {
                Agg::Count => None,
                Agg::SumInt => Some(Op::Sum),
                Agg::MinInt => Some(Op::Min),
                Agg::MaxInt => Some(Op::Max),
                Agg::SumFloat
                | Agg::MinFloat
                | Agg::MaxFloat
                | Agg::Sketch
                | Agg::MinText
                | Agg::MaxText
                | Agg::Codeviation => {
                    places.push(Place::Words(push(Op::Words(agg), at[a])));
                    continue;
                }
            };
            let count = match (shared.contains(&a), shared_count) {
                (true, Some(column)) => column,
                (true, None) => *shared_count.insert(push(Op::Count, at[a])),
                (false, _) => push(Op::Count, at[a]),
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

    /// Whether aggregate `a` adds to its count column: it has one of its own, or feeds the
    /// shared one.
    pub(super) fn feeds_count(&self, a: usize) -> bool {
        let sharing = self.shared.iter().position(|&b| b == a);
        sharing.is_none_or(|p| p == 0)
    }
}
