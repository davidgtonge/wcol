//! A combine with no key, no GROUP BY and no COUNT(DISTINCT): every kept row is in the one
//! group, so a build folds its rows into one partial rather than one a row. Each distinct
//! input is folded once, in a loop over its column, and each aggregate's state is derived
//! from its input's fold: `SUM(c)`, `SUM(c + 1)` … `SUM(c + 89)` read `c` once.
//!
//! A fold's states are those the combiner would have merged from the rows' partials. An
//! integer's offset is derived exactly: `SUM(c + k)` is `Σc + k·n`, `MIN(c + k)` is
//! `MIN(c) + k`. A float's offset is added to each value, as a row's partial adds it, and its
//! sum is added in row order: within a build, the rounding the rows' partials merged would
//! have. Across builds a build's sum joins the group's as one value, `acc + (x1 + … + xn)`
//! rather than `(acc + x1) + …`: another valid order, as scans' partials already are.
//!
//! A sketch folds no cheaper than the combiner merges it, so approx distinct keeps a partial
//! a row ([`Fold::of`] is `None`).

use std::ops::Range;

use wcol_engine::for_v2::query::{float_key, key_to_f64, SelectionMask};
use wcol_reducer_v2::agg::{self, Agg, State};
use wcol_reducer_v2::schema::{put_key, Schema};

use super::{value, Built, Columns, Inputs, Value};

/// What a keyless combine folds, and the scratch of each build's folds.
pub(super) struct Fold {
    inputs: Vec<Input>,
    /// Each aggregate's input and offset.
    uses: Vec<Use>,
    folded: Vec<Folded>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Input {
    column: u32,
    kind: Kind,
    /// An aggregate that reads it: where its column is placed.
    agg: usize,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Use {
    /// `None` for COUNT(*).
    input: Option<usize>,
    offset: i8,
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
    /// The fold of a combine whose schema has `aggs`, reading `inputs`; `None` when it has a
    /// key or sketches, and builds a partial a row.
    pub(super) fn of(aggs: &[Agg], inputs: &Inputs) -> Option<Self> {
        if !inputs.keys.is_empty() {
            return None;
        }
        let mut found: Vec<Input> = Vec::new();
        let mut uses = Vec::with_capacity(aggs.len());
        for (a, (&agg, read)) in aggs.iter().zip(&inputs.aggs).enumerate() {
            let kind = match agg {
                Agg::Sketch => return None,
                Agg::Count => Kind::Present,
                Agg::SumInt | Agg::MinInt | Agg::MaxInt => Kind::Int,
                Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => Kind::Float {
                    offset: read.offset,
                },
            };
            let input = read.column.map(|column| {
                let same = |input: &Input| input.column == column && input.kind == kind;
                found.iter().position(same).unwrap_or_else(|| {
                    found.push(Input {
                        column,
                        kind,
                        agg: a,
                    });
                    found.len() - 1
                })
            });
            uses.push(Use {
                input,
                offset: read.offset,
            });
        }
        Some(Self {
            folded: vec![Folded::Present(0); found.len()],
            inputs: found,
            uses,
        })
    }
}

/// Fold the rows `selection` keeps in `rows` into `built`'s one partial, or none when it keeps
/// none. Returns `rows.end`: a fold takes every row.
pub(super) fn build(
    fold: &mut Fold,
    built: &mut Built,
    schema: &Schema,
    columns: Columns<'_, '_>,
    selection: Option<&SelectionMask>,
    rows: Range<usize>,
) -> Result<usize, String> {
    let kept = |r: &usize| selection.is_none_or(|s| s.is_selected(*r));
    (built.rows, built.key_len, built.sketch_len) = (0, 0, 0);
    let n = rows.clone().filter(kept).count() as u64;
    if n == 0 {
        return Ok(rows.end);
    }
    for (input, folded) in fold.inputs.iter().zip(&mut fold.folded) {
        let column = columns
            .agg(input.agg)
            .ok_or("a folded aggregate reads no column")?;
        let values = rows
            .clone()
            .filter(kept)
            .map(|r| value(column, r))
            .filter(|v| *v != Value::Null);
        *folded = fold_values(input.kind, values)?;
    }
    let len = put_key(schema, &[], &mut built.keys).map_err(|e| format!("an empty key: {e:?}"))?;
    let words = &mut built.words[..built.row_words];
    for ((agg, span), u) in agg::spans(schema.aggs()).zip(&fold.uses) {
        let state = derive(agg, u.input.map(|i| fold.folded[i]), n, u.offset)?;
        let w = &mut words[span];
        w.fill(0);
        // An empty state's words stay zero, as merging NULL rows' partials leaves them.
        let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
        if count > 0 {
            agg::write(agg, w, state).map_err(|e| format!("a {agg:?} state: {e:?}"))?;
        }
    }
    built.key_len = len;
    built.key_offsets[1] = len as u32;
    built.from[0] = rows.start as u32;
    built.rows = 1;
    Ok(rows.end)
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

/// An aggregate's state from its input's fold (none for COUNT(*), of `rows` kept rows), with
/// its offset. A state of no values is empty, whatever its value.
fn derive(agg: Agg, folded: Option<Folded>, rows: u64, offset: i8) -> Result<State, String> {
    let int = |count, value| State::Int { count, value };
    let float = |count, value| State::Float { count, value };
    let k = i128::from(offset);
    match (agg, folded) {
        (Agg::Count, None) => Ok(State::Count(rows)),
        (Agg::Count, Some(Folded::Present(n))) => Ok(State::Count(n)),
        (Agg::SumInt, Some(Folded::Int { n, sum, .. })) => Ok(int(n, sum + k * i128::from(n))),
        (Agg::MinInt, Some(Folded::Int { n, min, .. })) => Ok(int(n, i128::from(min) + k)),
        (Agg::MaxInt, Some(Folded::Int { n, max, .. })) => Ok(int(n, i128::from(max) + k)),
        (Agg::SumFloat, Some(Folded::Float { n, sum, .. })) => Ok(float(n, sum)),
        (Agg::MinFloat, Some(Folded::Float { n, min, .. })) => Ok(float(n, key_to_f64(min))),
        (Agg::MaxFloat, Some(Folded::Float { n, max, .. })) => Ok(float(n, key_to_f64(max))),
        (agg, folded) => Err(format!("a {agg:?} of {folded:?}")),
    }
}
