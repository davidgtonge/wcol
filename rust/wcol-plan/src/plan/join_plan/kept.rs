//! The part of a table's rows a filter is taken to keep, to tell by which side of a join is the
//! smaller. An estimate, never proof: nothing may be sized by it.

use std::collections::BTreeMap;

use crate::plan::physical_plan::{IntRange, ParquetMetadataCatalog};
use crate::plan::sql_parser::FILTER_KEEPS;
use wcol_predicate::{CmpOp, Literal, Predicate};

/// The part of its rows a conjunction keeps, its columns' integers taken to be spread evenly over
/// the range the footers give, and each column to be independent of the others.
pub(super) fn kept_part(filter: &[Predicate], metadata: &ParquetMetadataCatalog) -> f64 {
    let range = |column: u32| metadata.leaf(column)?.int_range;
    let mut within: BTreeMap<u32, IntRange> = BTreeMap::new();
    let mut part = 1.0;
    for predicate in filter {
        match bounds(predicate).and_then(|(column, bounds)| Some((column, bounds, range(column)?)))
        {
            Some((column, (low, high), whole)) => {
                let kept = within.entry(column).or_insert(whole);
                *kept = (kept.0.max(low), kept.1.min(high));
            }
            None => part *= listed_or_guessed(predicate, range),
        }
    }
    within.iter().fold(part, |part, (&column, &kept)| {
        part * range(column).map_or(1.0, |whole| width(kept) / width(whole))
    })
}

/// The column a comparison keeps one run of integers of, and that run.
fn bounds(predicate: &Predicate) -> Option<(u32, IntRange)> {
    let Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    } = *predicate
    else {
        return None;
    };
    let run = match op {
        CmpOp::Eq => (value, value),
        CmpOp::Lt => (i64::MIN, value.saturating_sub(1)),
        CmpOp::LtEq => (i64::MIN, value),
        CmpOp::Gt => (value.saturating_add(1), i64::MAX),
        CmpOp::GtEq => (value, i64::MAX),
        CmpOp::NotEq => return None,
    };
    Some((column, run))
}

/// The part of the rows kept by a predicate that is no run of integers.
fn listed_or_guessed(predicate: &Predicate, range: impl Fn(u32) -> Option<IntRange>) -> f64 {
    match predicate {
        // Each drops the rows of a few values, and is taken to keep them all.
        Predicate::Compare {
            op: CmpOp::NotEq, ..
        }
        | Predicate::In { negated: true, .. }
        | Predicate::Like { negated: true, .. }
        | Predicate::Regex { negated: true, .. }
        | Predicate::IsNull { negated: true, .. } => 1.0,
        Predicate::In { column, values, .. } => range(*column).map_or(FILTER_KEEPS, |whole| {
            (values.len() as f64 / width(whole)).min(1.0)
        }),
        Predicate::Compare { .. }
        | Predicate::Like { .. }
        | Predicate::IsNull { .. }
        | Predicate::Regex { .. }
        | Predicate::Or(_) => FILTER_KEEPS,
    }
}

/// How many integers a range holds: none where its end is before its start.
fn width((low, high): IntRange) -> f64 {
    (high as f64 - low as f64 + 1.0).max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::physical_plan::LeafStats;

    /// Column 0 holds the integers 1 to 100; nothing is known of column 1's values.
    fn part(filter: &[Predicate]) -> f64 {
        let known = LeafStats {
            int_range: Some((1, 100)),
            ..LeafStats::default()
        };
        let metadata = ParquetMetadataCatalog {
            leaves: vec![known, LeafStats::default()],
            ..ParquetMetadataCatalog::default()
        };
        kept_part(filter, &metadata)
    }

    fn compare(column: u32, op: CmpOp, value: i64) -> Predicate {
        Predicate::Compare {
            column,
            op,
            value: Literal::Int(value),
        }
    }

    fn listed(column: u32, values: i64, negated: bool) -> Predicate {
        Predicate::In {
            column,
            values: (1..=values).map(Literal::Int).collect(),
            negated,
        }
    }

    #[test]
    fn a_run_of_integers_keeps_its_part_of_the_range() {
        assert_eq!(part(&[]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::Eq, 7)]), 0.01);
        assert_eq!(part(&[compare(0, CmpOp::Gt, 0)]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::Gt, 100)]), 0.0);
        // Two bounds of one column are one run, not two filters.
        let run = [compare(0, CmpOp::GtEq, 41), compare(0, CmpOp::Lt, 51)];
        assert_eq!(part(&run), 0.1);
    }

    #[test]
    fn a_list_keeps_a_value_each_and_what_is_left_out_keeps_the_rest() {
        assert_eq!(part(&[listed(0, 20, false)]), 0.2);
        assert_eq!(part(&[listed(0, 200, false)]), 1.0);
        assert_eq!(part(&[listed(0, 20, true)]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::NotEq, 7)]), 1.0);
        let like = |negated| Predicate::Like {
            column: 1,
            pattern: "%a%".into(),
            negated,
        };
        assert_eq!(part(&[like(true)]), 1.0);
        assert_eq!(part(&[like(false)]), FILTER_KEEPS);
    }

    #[test]
    fn a_column_of_unknown_values_is_guessed() {
        assert_eq!(part(&[compare(1, CmpOp::Eq, 7)]), FILTER_KEEPS);
        assert_eq!(part(&[listed(1, 2, false)]), FILTER_KEEPS);
        let both = [compare(0, CmpOp::LtEq, 50), compare(1, CmpOp::Gt, 7)];
        assert_eq!(part(&both), 0.5 * FILTER_KEEPS);
    }
}
