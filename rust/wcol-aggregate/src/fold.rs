//! COUNT(DISTINCT): folding (group, value) pairs into their groups.
//!
//! Each pair contributes to its group: 1 to each COUNT(DISTINCT) when its value is present,
//! else 0, and its other aggregates as they are. Merging the contributions of a group's pairs
//! with [`crate::agg::merge_row`] gives the group. A pair's COUNT(DISTINCT) state is never
//! read: its key says all it counts, so a combiner whose every aggregate is a COUNT(DISTINCT)
//! updates no state ([`crate::Combiner::update`]).
//!
//! A pair must be complete before it contributes: the same pair in two spill runs is one value,
//! but its two records would contribute twice. So only a final pass folds.

use crate::schema::{Schema, COUNT_DISTINCT};

/// Turn `row`, the state of a pair whose value is `present` (not NULL), into its contribution
/// to its group, in place.
pub(crate) fn contribute(schema: &Schema, present: bool, row: &mut [u64]) {
    let spans = crate::agg::spans(schema.aggs());
    for (spec, (_, span)) in schema.specs().iter().zip(spans) {
        if spec.kind == COUNT_DISTINCT {
            // A count's state is its one word.
            row[span.start] = u64::from(present);
        }
    }
}

/// Whether every aggregate of `schema` is a COUNT(DISTINCT): its row is a count a word, and a
/// group's row its pairs whose value is present, counted in each word, with nothing to merge.
pub(crate) fn counts_only(schema: &Schema) -> bool {
    schema
        .specs()
        .iter()
        .all(|spec| spec.kind == COUNT_DISTINCT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::{merge_row, Agg};
    use crate::pack::CANONICAL;
    use crate::schema::AggSpec;

    /// GROUP BY an int: COUNT(DISTINCT) of an int, COUNT(*) and SUM.
    fn schema() -> Schema {
        let spec = |kind, column, agg| AggSpec { kind, column, agg };
        let specs = vec![
            spec(COUNT_DISTINCT, 3, Agg::Count),
            spec(0, u32::MAX, Agg::Count),
            spec(2, 4, Agg::SumInt),
        ];
        Schema::new(2, 0, 0, specs).unwrap()
    }

    /// The key of the pair (`group`, `value`), with `None` for NULL, as `schema()`'s tables
    /// store it.
    fn pair(group: i64, value: Option<i64>) -> Vec<u8> {
        let mut key = 0u32.to_be_bytes().to_vec();
        key.extend(group.to_be_bytes());
        key.extend(u32::from(value.is_none()).to_be_bytes());
        key.extend(value.unwrap_or(0).to_be_bytes());
        let packing = schema().packing().clone();
        let mut stored = vec![0; packing.stored_len(&CANONICAL, &key)];
        packing.store(&CANONICAL, &key, &mut stored);
        stored
    }

    /// A pair's row: `values` non-NULL values over `rows` rows, summing to `sum`.
    fn row(values: u64, rows: u64, sum: i64) -> Vec<u64> {
        vec![values, rows, rows, sum as u64, (sum >> 63) as u64]
    }

    #[test]
    fn a_group_counts_its_present_values_and_merges_the_rest() {
        let s = schema();
        let pairs = [
            (pair(5, Some(1)), row(2, 2, 10)),
            (pair(5, Some(2)), row(1, 3, 20)),
            // Its count is not read: its value is present, so it counts.
            (pair(5, Some(3)), row(0, 1, 30)),
            (pair(5, None), row(0, 4, 40)),
        ];
        let mut group = None::<Vec<u64>>;
        for (key, mut row) in pairs {
            let (at, present) = s.pair_group(&key).unwrap();
            assert_eq!(
                &key[..at],
                &pair(5, None)[..at],
                "the group's key is a prefix"
            );
            contribute(&s, present, &mut row);
            match &mut group {
                Some(group) => {
                    let mut none = crate::arena::Arena::new(0).unwrap();
                    merge_row(s.aggs(), group, &mut none, &row, &[]).unwrap()
                }
                None => group = Some(row),
            }
        }
        assert_eq!(
            group,
            Some(row(3, 10, 100)),
            "three values, every row and the whole sum"
        );
    }

    #[test]
    fn a_contribution_of_a_contribution_is_unchanged() {
        let s = schema();
        let mut once = row(3, 3, 9);
        contribute(&s, true, &mut once);
        let mut twice = once.clone();
        contribute(&s, true, &mut twice);
        assert_eq!((once[0], twice), (1, once.clone()));
    }

    #[test]
    fn an_ungrouped_pair_is_its_value_alone() {
        let specs = vec![AggSpec {
            kind: COUNT_DISTINCT,
            column: 0,
            agg: Agg::Count,
        }];
        let s = Schema::new(1, 0, 0b1, specs).unwrap();
        let mut key = 0u32.to_be_bytes().to_vec();
        key.extend(2u32.to_be_bytes());
        key.extend(b"ab");
        assert_eq!(s.pair_group(&key), Some((0, true)));
        let mut row = vec![4];
        contribute(&s, true, &mut row);
        assert_eq!(row, [1]);
    }
}
