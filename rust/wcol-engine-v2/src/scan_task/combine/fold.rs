//! A combine without sketches folds each run of kept rows with equal keys, one after another,
//! into one partial, rather than one a row: rows of a clustered key (`UserID` in file order)
//! cost a partial a run. With no key, a build's kept rows are one run. Each distinct input is
//! folded once a run, in a loop over the build's runs, and each aggregate's state is derived
//! from its input's fold: `SUM(c)`, `SUM(c + 1)` … `SUM(c + 89)` read `c` once.
//!
//! A fold's states are those the combiner would have merged from the rows' partials. An
//! integer's offset is derived exactly: `SUM(c + k)` is `Σc + k·n`, `MIN(c + k)` is
//! `MIN(c) + k`. A float's offset is added to each value, as a row's partial adds it, and its
//! sum is added in row order: within a run, the rounding the rows' partials merged would
//! have. Across runs a run's sum joins the group's as one value, `acc + (x1 + … + xn)`
//! rather than `(acc + x1) + …`: another valid order, as scans' partials already are.
//!
//! A sketch folds no cheaper than the combiner merges it, so approx distinct keeps a partial
//! a row ([`Fold::of`] is `None`).

use std::ops::Range;

use wcol_engine::for_v2::query::{float_key, key_to_f64, SelectionMask};
use wcol_reducer_v2::agg::{self, Agg, State};

use super::{value, Built, Columns, Inputs, Value};

/// What a combine folds: each distinct input, and the aggregates each fold gives a state.
pub(super) struct Fold {
    inputs: Vec<Input>,
    /// COUNT(*)'s, given the fold of a run's rows.
    rows: Vec<Feed>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Input {
    column: u32,
    kind: Kind,
    /// An aggregate that reads it: where its column is placed.
    agg: usize,
    feeds: Vec<Feed>,
}

/// An aggregate a fold gives a state: its words in a partial, and its offset.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Feed {
    agg: Agg,
    span: Range<usize>,
    offset: i8,
}

/// What a fold of a column keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// How many values are present: COUNT(c).
    Present,
    /// Their count, sum, least and greatest; offsets are derived.
    Int,
    /// The same of each value plus `offset`, the least and greatest by [`float_key`].
    Float { offset: i8 },
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Folded {
    Present(u64),
    Int {
        n: u64,
        sum: i128,
        min: i64,
        max: i64,
    },
    Float {
        n: u64,
        sum: f64,
        min: u64,
        max: u64,
    },
}

impl Fold {
    /// The fold of a combine whose schema has `aggs`, reading `inputs`; `None` when it has
    /// sketches, and builds a partial a row.
    pub(super) fn of(aggs: &[Agg], inputs: &Inputs) -> Option<Self> {
        let mut found: Vec<Input> = Vec::new();
        let mut rows = Vec::new();
        for (a, ((agg, span), read)) in agg::spans(aggs).zip(&inputs.aggs).enumerate() {
            let kind = match agg {
                Agg::Sketch => return None,
                Agg::Count => Kind::Present,
                Agg::SumInt | Agg::MinInt | Agg::MaxInt => Kind::Int,
                Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => Kind::Float {
                    offset: read.offset,
                },
            };
            let feed = Feed {
                agg,
                span,
                offset: read.offset,
            };
            let Some(column) = read.column else {
                rows.push(feed);
                continue;
            };
            let same = |input: &&mut Input| input.column == column && input.kind == kind;
            match found.iter_mut().find(same) {
                Some(input) => input.feeds.push(feed),
                None => found.push(Input {
                    column,
                    kind,
                    agg: a,
                    feeds: vec![feed],
                }),
            }
        }
        Some(Self {
            inputs: found,
            rows,
        })
    }
}

/// Each of `built`'s partials' states, its words zero: the fold of its run, the rows
/// `selection` keeps from its first row to its end.
pub(super) fn states(
    fold: &Fold,
    built: &mut Built,
    columns: Columns<'_, '_>,
    selection: Option<&SelectionMask>,
) -> Result<(), String> {
    let (n, rw) = (built.rows, built.row_words);
    let runs = || built.from[..n].iter().zip(&built.ends[..n]);
    let kept = |(&from, &end): (&u32, &u32)| {
        (from as usize..end as usize).filter(move |&r| selection.is_none_or(|s| s.is_selected(r)))
    };
    if !fold.rows.is_empty() {
        for (run, words) in runs().zip(built.words.chunks_exact_mut(rw)) {
            let rows = Folded::Present(kept(run).count() as u64);
            put_states(words, &fold.rows, rows)?;
        }
    }
    for input in &fold.inputs {
        let column = columns
            .agg(input.agg)
            .ok_or("a folded aggregate reads no column")?;
        for (run, words) in runs().zip(built.words.chunks_exact_mut(rw)) {
            let values = kept(run)
                .map(|r| value(column, r))
                .filter(|v| *v != Value::Null);
            let folded = fold_values(input.kind, values)?;
            put_states(words, &input.feeds, folded)?;
        }
    }
    Ok(())
}

/// Write into `words`, a partial's, the states `feeds` take from its run's fold.
fn put_states(words: &mut [u64], feeds: &[Feed], folded: Folded) -> Result<(), String> {
    for feed in feeds {
        let state = derive(feed.agg, folded, feed.offset)?;
        // An empty state's words stay zero, as merging NULL rows' partials leaves them.
        let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
        if count > 0 {
            let agg = feed.agg;
            agg::write(agg, &mut words[feed.span.clone()], state)
                .map_err(|e| format!("a {agg:?} state: {e:?}"))?;
        }
    }
    Ok(())
}

/// The fold of a column's present values.
fn fold_values<'a>(kind: Kind, values: impl Iterator<Item = Value<'a>>) -> Result<Folded, String> {
    let wrong = |v: Value<'_>| Err(format!("a {kind:?} fold of {v:?}"));
    match kind {
        Kind::Present => Ok(Folded::Present(values.count() as u64)),
        Kind::Int => {
            let (mut n, mut sum, mut min, mut max) = (0, 0, i64::MAX, i64::MIN);
            for v in values {
                let Value::Int(v) = v else { return wrong(v) };
                (n, sum) = (n + 1, sum + i128::from(v));
                (min, max) = (min.min(v), max.max(v));
            }
            Ok(Folded::Int { n, sum, min, max })
        }
        Kind::Float { offset } => {
            let (mut n, mut sum, mut min, mut max) = (0, 0.0, u64::MAX, u64::MIN);
            for v in values {
                let Value::Float(v) = v else { return wrong(v) };
                let x = v + f64::from(offset);
                // The first value is the sum, as the combiner takes a group's first partial.
                sum = if n == 0 { x } else { sum + x };
                n += 1;
                (min, max) = (min.min(float_key(x)), max.max(float_key(x)));
            }
            Ok(Folded::Float { n, sum, min, max })
        }
    }
}

/// An aggregate's state from its input's fold (for COUNT(*), its rows'), with its offset. A
/// state of no values is empty, whatever its value.
fn derive(agg: Agg, folded: Folded, offset: i8) -> Result<State, String> {
    let int = |count, value| State::Int { count, value };
    let float = |count, value| State::Float { count, value };
    let k = i128::from(offset);
    match (agg, folded) {
        (Agg::Count, Folded::Present(n)) => Ok(State::Count(n)),
        (Agg::SumInt, Folded::Int { n, sum, .. }) => Ok(int(n, sum + k * i128::from(n))),
        (Agg::MinInt, Folded::Int { n, min, .. }) => Ok(int(n, i128::from(min) + k)),
        (Agg::MaxInt, Folded::Int { n, max, .. }) => Ok(int(n, i128::from(max) + k)),
        (Agg::SumFloat, Folded::Float { n, sum, .. }) => Ok(float(n, sum)),
        (Agg::MinFloat, Folded::Float { n, min, .. }) => Ok(float(n, key_to_f64(min))),
        (Agg::MaxFloat, Folded::Float { n, max, .. }) => Ok(float(n, key_to_f64(max))),
        (agg, folded) => Err(format!("a {agg:?} of {folded:?}")),
    }
}
