//! Updating groups' states from raw input: each run of a group's rows folded, and written once.

use core::ops::Range;

use super::input::fixed;
use super::{
    by_width, float_key, Agg, AggError, Codeviation, Input, IntEntries, IntRows, Kept, Runs,
    MAX_COUNT,
};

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
// (Q2's scan update on full hits, 2026-12-17), though they executed fewer instructions.
#[inline(never)]
pub(crate) fn fold(
    input: Input,
    need: Need,
    runs: Runs,
    folds: &mut [(usize, Ints)],
) -> Result<(), AggError> {
    // A listed run's rows lie apart, so whether they are present is found at once for every run's.
    let all = match (runs.kept, input.present()) {
        (Kept::Listed { from, to, .. }, Some(present)) => all_present(&present[from..to]),
        _ => false,
    };
    match input {
        Input::Int { values, present } => {
            let narrow = !matches!(values, IntRows::I64(_));
            by_width!(IntRows, values, |v| {
                let raw = v;
                let values = Values { present, all, raw };
                fold_values((need, narrow), runs, values, |&v| i64::from(v), folds)
            })
        }
        Input::IntDict {
            ids,
            entries,
            present,
        } => {
            let narrow = !matches!(entries, IntEntries::Int64(_));
            by_width!(IntEntries, entries, |entry| {
                let raw = ids;
                let values = Values { present, all, raw };
                fold_values(
                    (need, narrow),
                    runs,
                    values,
                    |&id| entry(id as usize),
                    folds,
                )
            })
        }
        _ => return Err(AggError::Mismatch),
    }
    Ok(())
}

/// The [`Ints`] of `values` over each of `runs`, of listed rows or not, which is settled once
/// for them all: a run may be a row.
#[inline(always)]
fn fold_values<T: Copy>(
    needed: (Need, bool),
    runs: Runs,
    values: Values<T>,
    value: impl Fn(&T) -> i64,
    folds: &mut [(usize, Ints)],
) {
    match runs.kept {
        Kept::Listed { .. } => fold_runs(runs, folds, |rows| {
            fold_needed::<true, T>(needed, runs, rows, values, &value)
        }),
        Kept::All | Kept::Bits(_) => fold_runs(runs, folds, |rows| {
            fold_needed::<false, T>(needed, runs, rows, values, &value)
        }),
    }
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
// Not inlined, as [`fold`]: inlined, a GROUP BY that counts took up to 0.62% more instructions
// (Q32 with shared streams, and Q31 0.55%, on arm64, 2026-12-27).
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

/// An integer input's rows: whether each is `present`, and a listing's are `all`, and what its
/// value is read from, its own or its dictionary id. Taken apart before a run's rows are read
/// ([`fold_ints`]).
#[derive(Clone, Copy)]
struct Values<'a, T> {
    present: &'a [u8],
    all: bool,
    raw: &'a [T],
}

/// [`fold_ints`] of what `need` says, of a run's `rows`. Values `narrow`, of at most 32 bits,
/// sum within an `i64` over fewer than 2^32 rows, so their sum is an `i64` until the run's end.
fn fold_needed<const LISTED: bool, T>(
    (need, narrow): (Need, bool),
    runs: Runs,
    rows: Range<usize>,
    values: Values<T>,
    value: impl Fn(&T) -> i64,
) -> Ints {
    let narrow = narrow && u32::try_from(rows.len()).is_ok();
    let (r, v) = (runs, values);
    match (need.sum, need.min_max, narrow) {
        (true, false, false) => fold_ints::<true, false, false, LISTED, T>(r, rows, v, value),
        (true, false, true) => fold_ints::<true, false, true, LISTED, T>(r, rows, v, value),
        (false, _, _) => fold_ints::<false, true, false, LISTED, T>(r, rows, v, value),
        (true, true, false) => fold_ints::<true, true, false, LISTED, T>(r, rows, v, value),
        (true, true, true) => fold_ints::<true, true, true, LISTED, T>(r, rows, v, value),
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
pub(crate) fn all_present(present: &[u8]) -> bool {
    let (chunks, rest) = present.as_chunks::<16>();
    present.len() >= 16
        && chunks
            .iter()
            .all(|chunk| chunk.iter().fold(true, |all, &p| all & (p != 0)))
        && rest.iter().all(|&p| p != 0)
}

/// The [`Ints`] of a run's `rows` of `values`, `value(&raw[i])` its row `i`'s: the count, the
/// sum if `SUM` (an `i64` one if `NARROW`), the least and greatest if `MIN_MAX`. A run whose
/// every row is kept is read in order, and if every row is present too, without testing a row.
fn fold_ints<const SUM: bool, const MIN_MAX: bool, const NARROW: bool, const LISTED: bool, T>(
    runs: Runs,
    rows: Range<usize>,
    values: Values<T>,
    value: impl Fn(&T) -> i64,
) -> Ints {
    let Values { present, all, raw } = values;
    if let (true, Kept::Listed { rows: listed, .. }) = (LISTED, runs.kept) {
        let rows = listed[rows].iter().map(|&r| r as usize);
        let rows = rows.map(|r| (all || present[r] != 0, &raw[r]));
        return fold_kept::<SUM, MIN_MAX, NARROW, _>(rows, value);
    }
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
