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

use core::ops::Range;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    Count,
    SumInt,
    SumFloat,
    MinInt,
    MaxInt,
    MinFloat,
    MaxFloat,
}

impl Agg {
    /// Words this aggregate occupies in a row: its count, then an `i128` (low word first), an
    /// `f64` sum's bits or a float min/max's [`float_key`].
    pub const fn words(self) -> usize {
        match self {
            Agg::Count => 1,
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => 2,
            Agg::SumInt | Agg::MinInt | Agg::MaxInt => 3,
        }
    }
}

/// The largest count a state may hold. Partials carry counts as `i64`, so a count past this
/// would merge here and then be unreadable by the next reducer.
pub const MAX_COUNT: u64 = i64::MAX as u64;

pub fn row_words(aggs: &[Agg]) -> usize {
    aggs.iter().map(|agg| agg.words()).sum()
}

/// One aggregate's state, as the boundary reads and writes it. Empty when `count` is zero.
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
}

/// Merge the partial state `src` into `dst`, both rows laid out for `aggs`. Either every
/// aggregate is merged or, on error, `dst` is unchanged.
pub fn merge_row(aggs: &[Agg], dst: &mut [u64], src: &[u64]) -> Result<(), AggError> {
    debug_assert!(dst.len() == row_words(aggs) && src.len() == dst.len());
    for (agg, span) in spans(aggs) {
        check(agg, &dst[span.clone()], &src[span])?;
    }
    for (agg, span) in spans(aggs) {
        apply(agg, &mut dst[span.clone()], &src[span]);
    }
    Ok(())
}

/// The state in `w`, one aggregate's words of a row (its span from [`spans`]).
pub fn read(agg: Agg, w: &[u64]) -> State {
    match agg {
        Agg::Count => State::Count(w[0]),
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

/// Set the state in `w`, one aggregate's words of a row (its span from [`spans`]).
pub fn write(agg: Agg, w: &mut [u64], state: State) -> Result<(), AggError> {
    let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
    if count > MAX_COUNT {
        return Err(AggError::Overflow);
    }
    match (agg, state) {
        (Agg::Count, State::Count(count)) => w[0] = count,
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
pub fn spans(aggs: &[Agg]) -> impl Iterator<Item = (Agg, Range<usize>)> + '_ {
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
        Agg::Count => {}
        Agg::SumInt => set_int(d, int_at(d) + int_at(s)),
        Agg::MinInt => set_int(d, int_at(d).min(int_at(s))),
        Agg::MaxInt => set_int(d, int_at(d).max(int_at(s))),
        Agg::SumFloat => d[1] = (f64::from_bits(d[1]) + f64::from_bits(s[1])).to_bits(),
        Agg::MinFloat => d[1] = d[1].min(s[1]),
        Agg::MaxFloat => d[1] = d[1].max(s[1]),
    }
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
        let mut x = seed | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x % 2000) as i64 - 1000
            })
            .collect()
    }

    #[test]
    fn merging_single_values_matches_a_direct_computation() {
        for seed in 0..10 {
            let vs = values(seed, 50);
            let mut acc = vec![0; row_words(&ALL)];
            for &v in &vs {
                let src = row(&ALL, &ALL.map(|agg| one(agg, v)));
                merge_row(&ALL, &mut acc, &src).unwrap();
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
                merge_row(&ALL, &mut acc, r).unwrap();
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
        merge_row(&ALL, &mut into_garbage, &full).unwrap();
        assert_eq!(into_garbage, full);
        let mut from_garbage = full.clone();
        merge_row(&ALL, &mut from_garbage, &garbage).unwrap();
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
        assert_eq!(merge_row(&aggs, &mut dst, &src), Err(AggError::Overflow));
        assert_eq!(dst, before);

        let aggs = [Agg::SumInt, Agg::Count];
        let mut dst = row(&aggs, &[one(Agg::SumInt, 1), State::Count(MAX_COUNT)]);
        let before = dst.clone();
        let src = row(&aggs, &[one(Agg::SumInt, 1), State::Count(1)]);
        assert_eq!(merge_row(&aggs, &mut dst, &src), Err(AggError::Overflow));
        assert_eq!(dst, before);
    }

    #[test]
    fn counts_stop_at_the_wire_range() {
        let aggs = [Agg::Count];
        let mut dst = row(&aggs, &[State::Count(MAX_COUNT - 1)]);
        merge_row(&aggs, &mut dst, &row(&aggs, &[State::Count(1)])).unwrap();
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
        merge_row(&aggs, &mut dst, &row(&aggs, &[at(-1)])).unwrap();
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
            merge_row(&aggs, &mut acc, &row(&aggs, &[at(v), at(v)])).unwrap();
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
        merge_row(
            &aggs,
            &mut only_nan,
            &row(&aggs, &[at(f64::NAN), at(f64::NAN)]),
        )
        .unwrap();
        assert!(
            matches!(read_at(&aggs, &only_nan, 0), State::Float { value, .. } if value.is_nan())
        );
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
}
