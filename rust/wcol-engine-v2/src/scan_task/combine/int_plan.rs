//! Compile keyless integer aggregates onto shared [`IntStats`] per column.

use std::collections::BTreeMap;

use wcol_reducer_v2::agg::{write, Agg, AggError, State, NO_GROUP};
use wcol_reducer_v2::int_fold::{
    fold_int_dict, fold_ints, fold_ints_present, fold_ints_selected, kept_count, IntStats,
};

use wcol_engine::for_v2::stream::{DictEntries, WcolColumn};

use super::{AggInput, Columns, Failed};

/// One output, derived after its column is folded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Output {
    CountStar,
    Count(u32),
    Sum { column: u32, offset: i8 },
    Min { column: u32, offset: i8 },
    Max { column: u32, offset: i8 },
}

/// Keyless integer aggregates of the same columns, folded once then derived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FoldPlan {
    columns: Vec<u32>,
    outputs: Vec<Output>,
}

/// `None` unless every aggregate is a keyless integer COUNT / SUM / MIN / MAX.
pub(super) fn compile(
    key_parts: usize,
    aggs: &[(Agg, i8)],
    inputs: &[AggInput],
) -> Option<FoldPlan> {
    if key_parts != 0 || aggs.len() != inputs.len() {
        return None;
    }
    let mut columns = Vec::new();
    let mut outputs = Vec::with_capacity(aggs.len());
    for (&(agg, offset), input) in aggs.iter().zip(inputs) {
        let output = match (agg, input.column) {
            (Agg::Count, None) => Output::CountStar,
            (Agg::Count, Some(column)) => Output::Count(column),
            (Agg::SumInt, Some(column)) => Output::Sum { column, offset },
            (Agg::MinInt, Some(column)) => Output::Min { column, offset },
            (Agg::MaxInt, Some(column)) => Output::Max { column, offset },
            _ => return None,
        };
        if let Some(column) = input.column {
            if matches!(agg, Agg::SumInt | Agg::MinInt | Agg::MaxInt) && !columns.contains(&column)
            {
                columns.push(column);
            }
        }
        outputs.push(output);
    }
    Some(FoldPlan { columns, outputs })
}

impl FoldPlan {
    /// Fold each integer column of `groups` once, write derived states into `row`.
    pub(super) fn fill(
        &self,
        aggs: &[(Agg, i8)],
        inputs: &[AggInput],
        columns: Columns<'_, '_>,
        groups: &[u32],
        row: &mut [u64],
    ) -> Result<(), Failed> {
        row.fill(0);
        let n_star = kept_count(groups);
        let mut stats = BTreeMap::new();
        for &column in &self.columns {
            let view = column_view(columns, inputs, column)
                .ok_or_else(|| Failed::Input(format!("column {column} was not decoded")))?;
            let mut state = IntStats::default();
            fold_column(view, groups, &mut state).map_err(Failed::Combiner)?;
            stats.insert(column, state);
        }
        let mut present_counts = BTreeMap::new();
        for output in &self.outputs {
            if let Output::Count(column) = output {
                if present_counts.contains_key(column) {
                    continue;
                }
                let count = match stats.get(column) {
                    Some(state) => state.count,
                    None => {
                        let view = column_view(columns, inputs, *column).ok_or_else(|| {
                            Failed::Input(format!("column {column} was not decoded"))
                        })?;
                        count_present(view, groups)
                    }
                };
                present_counts.insert(*column, count);
            }
        }
        for (i, (&(agg, _), output)) in aggs.iter().zip(&self.outputs).enumerate() {
            let state = derived(output, n_star, &stats, &present_counts)?;
            let span = span(aggs, i);
            write(agg, &mut row[span], state)
                .map_err(|e| Failed::Combiner(wcol_reducer_v2::combine::CombineError::Agg(e)))?;
        }
        Ok(())
    }
}

fn derived(
    output: &Output,
    n_star: u64,
    stats: &BTreeMap<u32, IntStats>,
    present_counts: &BTreeMap<u32, u64>,
) -> Result<State, Failed> {
    use wcol_reducer_v2::combine::CombineError;
    let stats_of = |column| {
        stats
            .get(column)
            .ok_or(Failed::Combiner(CombineError::Internal("a folded column")))
    };
    let state = match *output {
        Output::CountStar => State::Count(n_star),
        Output::Count(column) => State::Count(
            *present_counts
                .get(&column)
                .ok_or(Failed::Combiner(CombineError::Internal("a counted column")))?,
        ),
        Output::Sum { column, offset } => sum_state(stats_of(&column)?, offset)?,
        Output::Min { column, offset } => min_max_state(stats_of(&column)?, offset, true)?,
        Output::Max { column, offset } => min_max_state(stats_of(&column)?, offset, false)?,
    };
    Ok(state)
}

fn sum_state(
    stats: &IntStats,
    offset: i8,
) -> Result<State, wcol_reducer_v2::combine::CombineError> {
    if stats.count == 0 {
        return Ok(State::Int { count: 0, value: 0 });
    }
    let add = i128::from(offset)
        .checked_mul(i128::from(stats.count))
        .ok_or(wcol_reducer_v2::combine::CombineError::Agg(
            AggError::Overflow,
        ))?;
    let value = stats
        .sum
        .checked_add(add)
        .ok_or(wcol_reducer_v2::combine::CombineError::Agg(
            AggError::Overflow,
        ))?;
    Ok(State::Int {
        count: stats.count,
        value,
    })
}

fn min_max_state(
    stats: &IntStats,
    offset: i8,
    min: bool,
) -> Result<State, wcol_reducer_v2::combine::CombineError> {
    if stats.count == 0 {
        return Ok(State::Int { count: 0, value: 0 });
    }
    let base = if min { stats.min } else { stats.max };
    Ok(State::Int {
        count: stats.count,
        value: i128::from(base) + i128::from(offset),
    })
}

fn span(aggs: &[(Agg, i8)], index: usize) -> std::ops::Range<usize> {
    let start: usize = aggs[..index].iter().map(|(agg, _)| agg.words()).sum();
    start..start + aggs[index].0.words()
}

fn column_view<'c>(
    columns: Columns<'_, 'c>,
    inputs: &[AggInput],
    column: u32,
) -> Option<&'c WcolColumn<'c>> {
    let i = inputs
        .iter()
        .position(|input| input.column == Some(column))?;
    columns.agg(i)
}

fn count_present(column: &WcolColumn<'_>, groups: &[u32]) -> u64 {
    let nulls = match *column {
        WcolColumn::I64 { nulls, .. }
        | WcolColumn::F64 { nulls, .. }
        | WcolColumn::DictId { nulls, .. }
        | WcolColumn::Utf8 { nulls, .. } => nulls,
    };
    groups
        .iter()
        .zip(&nulls[..groups.len()])
        .filter(|(&g, &p)| g != NO_GROUP && p != 0)
        .count() as u64
}

fn fold_column(
    column: &WcolColumn<'_>,
    groups: &[u32],
    state: &mut IntStats,
) -> Result<(), wcol_reducer_v2::combine::CombineError> {
    use wcol_reducer_v2::combine::CombineError;
    match *column {
        WcolColumn::I64 { values, nulls, .. } => {
            let values = &values[..groups.len()];
            let present = &nulls[..groups.len()];
            if groups.iter().all(|&g| g != NO_GROUP) {
                if present.iter().all(|&p| p != 0) {
                    fold_ints(values, state)
                } else {
                    fold_ints_present(values, present, state)
                }
            } else {
                fold_ints_selected(values, present, groups, state)
            }
            .map_err(CombineError::Agg)
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let DictEntries::Int(entries) = &dictionary.entries else {
                return Err(CombineError::Internal("an integer dictionary"));
            };
            fold_int_dict(
                &ids[..groups.len()],
                entries,
                &nulls[..groups.len()],
                groups,
                state,
            )
            .map_err(CombineError::Agg)
        }
        _ => Err(CombineError::Internal("an integer column")),
    }
}

#[cfg(test)]
mod tests {
    use super::super::AggInput;
    use super::*;

    fn agg_input(column: u32, offset: i8) -> AggInput {
        AggInput {
            column: Some(column),
            offset,
        }
    }

    #[test]
    fn ninety_offset_sums_share_one_column() {
        let aggs: Vec<(Agg, i8)> = (0..90).map(|k| (Agg::SumInt, k as i8)).collect();
        let inputs: Vec<AggInput> = (0..90)
            .map(|k| AggInput {
                column: Some(0),
                offset: k as i8,
            })
            .collect();
        let plan = compile(0, &aggs, &inputs).unwrap();
        assert_eq!(plan.columns, [0]);
        assert_eq!(plan.outputs.len(), 90);
    }

    #[test]
    fn grouped_or_float_stays_on_the_row_path() {
        let aggs = [(Agg::SumInt, 0)];
        let inputs = [agg_input(0, 0)];
        assert!(compile(1, &aggs, &inputs).is_none());
        assert!(compile(0, &[(Agg::SumFloat, 0)], &inputs).is_none());
        assert!(compile(0, &[(Agg::Sketch, 0)], &inputs).is_none());
    }

    #[test]
    fn count_star_and_min_compile() {
        let aggs = [(Agg::Count, 0), (Agg::MinInt, 10), (Agg::Count, 0)];
        let inputs = [
            AggInput {
                column: None,
                offset: 0,
            },
            AggInput {
                column: Some(0),
                offset: 10,
            },
            AggInput {
                column: Some(0),
                offset: 0,
            },
        ];
        let plan = compile(0, &aggs, &inputs).unwrap();
        assert_eq!(plan.columns, [0]);
        assert_eq!(
            plan.outputs,
            [
                Output::CountStar,
                Output::Min {
                    column: 0,
                    offset: 10
                },
                Output::Count(0)
            ]
        );
    }

    #[test]
    fn derived_sum_is_sum_plus_offset_times_count() {
        let stats = IntStats {
            sum: 10,
            count: 4,
            min: 1,
            max: 5,
        };
        let map = BTreeMap::from([(0, stats)]);
        let counts = BTreeMap::from([(0, 4u64)]);
        assert_eq!(
            derived(
                &Output::Sum {
                    column: 0,
                    offset: 2
                },
                4,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 4,
                value: 18
            }
        );
        assert_eq!(
            derived(
                &Output::Min {
                    column: 0,
                    offset: 10
                },
                4,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 4,
                value: 11
            }
        );
        assert_eq!(
            derived(&Output::CountStar, 7, &map, &counts).unwrap(),
            State::Count(7)
        );
        assert_eq!(
            derived(&Output::Count(0), 7, &map, &counts).unwrap(),
            State::Count(4)
        );
    }

    #[test]
    fn empty_stats_yield_empty_sum() {
        let map = BTreeMap::from([(0, IntStats::default())]);
        let counts = BTreeMap::new();
        assert_eq!(
            derived(
                &Output::Sum {
                    column: 0,
                    offset: 3
                },
                5,
                &map,
                &counts
            )
            .unwrap(),
            State::Int { count: 0, value: 0 }
        );
    }

    /// `x + k` is added in `i128`, so `i64::MAX + 1` does not wrap.
    #[test]
    fn offset_that_overflows_i64_is_kept_in_i128() {
        let stats = IntStats {
            sum: i128::from(i64::MAX) + i128::from(i64::MAX),
            count: 2,
            min: i64::MIN,
            max: i64::MAX,
        };
        let map = BTreeMap::from([(0, stats)]);
        let counts = BTreeMap::from([(0, 2u64)]);
        assert_eq!(
            derived(
                &Output::Sum {
                    column: 0,
                    offset: 1
                },
                2,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 2,
                value: i128::from(i64::MAX) * 2 + 2
            }
        );
        assert_eq!(
            derived(
                &Output::Min {
                    column: 0,
                    offset: -1
                },
                2,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 2,
                value: i128::from(i64::MIN) - 1
            }
        );
        assert_eq!(
            derived(
                &Output::Max {
                    column: 0,
                    offset: 1
                },
                2,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 2,
                value: i128::from(i64::MAX) + 1
            }
        );
        assert_eq!(
            derived(
                &Output::Sum {
                    column: 0,
                    offset: -128
                },
                2,
                &map,
                &counts
            )
            .unwrap(),
            State::Int {
                count: 2,
                value: i128::from(i64::MAX) * 2 - 256
            }
        );
    }

    /// Two derived partials merged are the fold of the concatenated inputs.
    #[test]
    fn derived_partials_merge_like_one_fold() {
        use wcol_reducer_v2::agg::{merge_row, write};
        use wcol_reducer_v2::sketch::Arena;

        let left = IntStats {
            sum: 10,
            count: 2,
            min: 3,
            max: 7,
        };
        let right = IntStats {
            sum: 6,
            count: 3,
            min: -4,
            max: 8,
        };
        let both = IntStats {
            sum: 16,
            count: 5,
            min: -4,
            max: 8,
        };
        let aggs = [Agg::SumInt, Agg::MinInt, Agg::MaxInt, Agg::Count];
        let outputs = [
            Output::Sum {
                column: 0,
                offset: -3,
            },
            Output::Min {
                column: 0,
                offset: 10,
            },
            Output::Max {
                column: 0,
                offset: -2,
            },
            Output::CountStar,
        ];
        let row_of = |stats: IntStats, n_star: u64| {
            let map = BTreeMap::from([(0, stats)]);
            let counts = BTreeMap::from([(0, stats.count)]);
            let mut row = vec![0u64; aggs.iter().map(|a| a.words()).sum()];
            let mut at = 0;
            for (i, output) in outputs.iter().enumerate() {
                let state = derived(output, n_star, &map, &counts).unwrap();
                let n = aggs[i].words();
                write(aggs[i], &mut row[at..at + n], state).unwrap();
                at += n;
            }
            row
        };
        let mut merged = row_of(left, 2);
        let src = row_of(right, 3);
        let mut arena = Arena::new(0).unwrap();
        merge_row(&aggs, &mut merged, &mut arena, &src, &[]).unwrap();
        assert_eq!(merged, row_of(both, 5));
    }
}
