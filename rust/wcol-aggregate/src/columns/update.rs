//! Updating the columns from a scan's raw inputs: held states a row at a time
//! ([`Columns::update_held`]), every other a chunk of runs at a time ([`Columns::update`]).

use super::layout::{Layout, Place};
use super::values::{Store, Values};
use super::Columns;
use crate::agg::{self, Agg, AggError, Input, Runs, CHUNK, MAX_COUNT};
use crate::arena::{self, Arena, Kind, HEAD};
use crate::sketch;

impl Columns {
    /// Insert each kept row's value of `inputs[a]` into its run's group's held state, for each
    /// aggregate `a` with one, in `arena`: a sketch takes the value, a text MIN or MAX keeps it
    /// when it is the least or greatest yet. [`Columns::update`]'s held states, which a scan's
    /// combiner applies first. A row's held states change all or none, so this returns how many
    /// leading rows were applied: fewer than all when the next kept row's states need more of
    /// `arena` than is left, nothing of that row changed. A sketch counts values as they are,
    /// without its offset.
    ///
    /// A text value takes at most its own bytes and a head, so only when that much may not fit
    /// is it first compared with the value it would replace: a row's text values are compared
    /// once, unless the arena is nearly full.
    ///
    /// `Overflow` past [`MAX_COUNT`], `TooLong` for a text value past `max_text`, and
    /// `Mismatch` for inputs that are not the aggregates', or a held state's column of another
    /// kind.
    // Called once a batch, and kept out of its caller, so the loop over rows has the registers:
    // inlined, a query of sketches took 1.76% more instructions (A3, on arm64, 2026-12-27).
    #[inline(never)]
    pub(crate) fn update_held(
        &mut self,
        arena: &mut Arena,
        runs: Runs,
        inputs: &[(Input, i8)],
        max_text: usize,
    ) -> Result<usize, AggError> {
        let (layout, stores) = (&self.layout, &mut self.stores);
        agg::check_inputs(&layout.aggs, inputs)?;
        let held = || {
            let each = layout.held.iter();
            each.map(|&(a, c, kind)| (c, layout.aggs[a], kind, inputs[a].0))
        };
        let kept = runs
            .each()
            .flat_map(|(g, rows)| runs.kept_rows(rows).map(move |i| (i, g)));
        for (i, g) in kept {
            let at = 2 * g..2 * g + 2;
            let (mut growth, mut most) = (0, 0);
            for (c, _, kind, input) in held() {
                let Store::Words(words) = &stores[c] else {
                    return Err(AggError::Mismatch);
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
                        if v.len() > max_text {
                            return Err(AggError::TooLong(max_text));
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
                    let Some(v) = text(agg, input, i)? else {
                        continue;
                    };
                    let Store::Words(words) = &stores[c] else {
                        return Err(AggError::Mismatch);
                    };
                    growth += agg::text_growth(agg, &words[at.clone()], arena, v);
                }
                if growth > arena::room(arena) {
                    return Ok(i);
                }
            }
            for (c, agg, kind, input) in held() {
                let Store::Words(words) = &mut stores[c] else {
                    return Err(AggError::Mismatch);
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
        Ok(runs.len())
    }

    /// Update every aggregate but held states ([`Columns::update_held`]) in each of `runs`'
    /// group with its kept rows' values of its input plus its offset, `inputs` one per
    /// aggregate: what merging each kept row's one-value partials in row order would leave. A
    /// scan's combiner's columns are at their widest, which hold every count up to
    /// [`MAX_COUNT`] and every `i128`.
    ///
    /// The runs go a chunk at a time, few groups' short ones listed by group
    /// ([`agg::Listing`]), and every input folds each chunk's runs in registers.
    /// COUNTs and integer SUMs, MINs and MAXes of the same input fold it once between them, and
    /// each column then applies the chunk's folds in a loop of its own; an input only COUNTs
    /// read adds each run's count to theirs in one pass ([`agg::count`]). A float SUM adds in
    /// row order from the stored sum, so its bits are merging's.
    ///
    /// `Mismatch` as [`agg::check_inputs`], or for columns not at their widest; `Unproven` when
    /// an aggregate sharing a count has a NULL among the batch's kept rows; `Overflow` when a
    /// count would pass [`MAX_COUNT`] or an integer sum not fit, that state unchanged but the
    /// batch's earlier runs and other aggregates applied, so it is terminal.
    // Never inlined: a batch's call is nothing to its loops, and in a function of their own
    // their registers and layout do not shift with whatever else the scan inlines. Inlined, a
    // change to the scan's keying alone gave Q2 2.35% more instructions (2026-12-15).
    #[inline(never)]
    pub(crate) fn update(&mut self, runs: Runs, inputs: &[(Input, i8)]) -> Result<(), AggError> {
        use Input::*;
        let (layout, stores) = (&self.layout, &mut self.stores);
        let aggs = &layout.aggs;
        agg::check_inputs(aggs, inputs)?;
        check_present(layout, runs, inputs)?;
        let shares = |b: usize, input| aggs[b].integer() && agg::same(inputs[b].0, input);
        let mut folds = [(0, agg::NO_INTS); CHUNK];
        // Listing rows costs what one input's folds save, so it takes two.
        let reads = |a: usize| aggs[a] != Agg::Count && aggs[a].held().is_none();
        let reads_first =
            |&a: &usize| reads(a) && !(0..a).any(|b| reads(b) && shares(b, inputs[a].0));
        let inputs_read = (0..aggs.len()).filter(reads_first).count();
        let mut listing = (inputs_read > 1).then(agg::Listing::new);
        for runs in runs.chunks(CHUNK) {
            let listed = listing.as_mut().and_then(|listing| listing.of(runs));
            let runs = listed.unwrap_or(runs);
            let folds = &mut folds[..runs.groups.len()];
            for (a, (&agg, &(input, offset))) in aggs.iter().zip(inputs).enumerate() {
                let floats = |rows: &mut [u64], value: &dyn Fn(usize) -> f64, present| {
                    let k = f64::from(offset);
                    agg::floats(
                        agg,
                        rows,
                        |g| 2 * g..2 * g + 2,
                        runs,
                        present,
                        |i| value(i) + k,
                    )
                };
                let sharing = || (a..aggs.len()).filter(|&b| shares(b, input));
                match layout.places[a] {
                    Place::Words(_) if agg.held().is_some() => {}
                    Place::Words(c) => {
                        let Store::Words(rows) = &mut stores[c] else {
                            return Err(AggError::Mismatch);
                        };
                        match input {
                            _ if agg == Agg::Codeviation => {
                                agg::codeviations(rows, |g| layout.ops[c].at(g), runs, input)?
                            }
                            Float { values, present } => agg::by_width!(FloatRows, values, |v| {
                                floats(rows, &|i| f64::from(v[i]), present)
                            })?,
                            FloatDict {
                                ids,
                                entries,
                                present,
                            } => floats(rows, &|i| entries.get(ids[i] as usize), present)?,
                            _ => return Err(AggError::Mismatch),
                        }
                    }
                    // The first aggregate of an input folds it for every one.
                    _ if (0..a).any(|b| shares(b, input)) => {}
                    _ if sharing().all(|b| aggs[b] == Agg::Count) => {
                        for b in sharing().filter(|&b| layout.feeds_count(b)) {
                            let Place::Count(c) = layout.places[b] else {
                                return Err(AggError::Mismatch);
                            };
                            agg::count(input, runs, widest(stores, c, None)?.0)?;
                        }
                    }
                    _ => {
                        let need = sharing().fold(agg::Need::default(), |need, b| {
                            need.and(agg::Need::of(aggs[b]))
                        });
                        agg::fold(input, need, runs, folds)?;
                        for b in sharing() {
                            apply_folds(layout, stores, b, folds, inputs[b].1)?;
                        }
                    }
                }
            }
        }
        Ok(())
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

/// `Unproven` unless each aggregate sharing a count has a value on every kept row.
fn check_present(layout: &Layout, runs: Runs, inputs: &[(Input, i8)]) -> Result<(), AggError> {
    let rows = 0..runs.len();
    let proven = layout.shared.iter().all(|&a| {
        inputs[a].0.present().is_none_or(|present| {
            agg::all_present(present)
                || agg::present_count(runs, rows.clone(), present) == runs.kept_count(rows.clone())
        })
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
    let (feeds, k) = (layout.feeds_count(a), i128::from(offset));
    let columns = widest(stores, count, value)?;
    // Chosen once: each has a loop of its own.
    match layout.aggs[a] {
        Agg::Count => apply_each(columns, feeds, folds, |at, _| Some(at)),
        Agg::SumInt => apply_each(columns, feeds, folds, |at, f| {
            at.checked_add(f.sum + k * i128::from(f.count))
        }),
        Agg::MinInt => apply_each(columns, feeds, folds, |at, f| {
            Some(at.min(i128::from(f.min) + k))
        }),
        Agg::MaxInt => apply_each(columns, feeds, folds, |at, f| {
            Some(at.max(i128::from(f.max) + k))
        }),
        Agg::SumFloat
        | Agg::MinFloat
        | Agg::MaxFloat
        | Agg::Sketch
        | Agg::MinText
        | Agg::MaxText
        | Agg::Codeviation => Err(AggError::Mismatch),
    }
}

/// Apply `folds` to a count column, when `feeds`, and a value column, when there is one, each
/// value as `apply` gives it: none is an overflow.
fn apply_each(
    (counts, mut values): (&mut [u64], Option<&mut [i128]>),
    feeds: bool,
    folds: &[(usize, agg::Ints)],
    apply: impl Fn(i128, agg::Ints) -> Option<i128>,
) -> Result<(), AggError> {
    for &(g, f) in folds.iter().filter(|(_, f)| f.count > 0) {
        let n = match feeds {
            true => counts[g].checked_add(f.count).filter(|&n| n <= MAX_COUNT),
            false => Some(counts[g]),
        };
        let n = n.ok_or(AggError::Overflow)?;
        if let Some(values) = values.as_deref_mut() {
            values[g] = apply(values[g], f).ok_or(AggError::Overflow)?;
        }
        counts[g] = n;
    }
    Ok(())
}

/// Count column `count` and value column `value` of `stores`, both at their widest: `Mismatch`
/// if not.
pub(super) fn widest(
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
