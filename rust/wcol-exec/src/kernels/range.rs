//! Range-partition row batches by sampled global sort boundaries.

use std::cmp::Ordering;

use crate::kernels::sort::cmp_sort_presence;
use crate::program::types::{SortKey, SortTarget};
use wcol_data::error::WcolResult;
use wcol_data::{Entry, OwnedWcolBatch, WcolBatch, WcolColumn};
use wcol_predicate::Literal;

/// Range shuffle parameters: composite sort keys and interior split points.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RangePartitionPlan {
    pub(crate) keys: Vec<SortKey>,
    pub(crate) partitions: u32,
    /// One component per sort key. `None` is a NULL boundary.
    pub(crate) splits: Vec<Vec<Option<Literal>>>,
}

impl RangePartitionPlan {
    pub(crate) fn new(
        keys: Vec<SortKey>,
        partitions: u32,
        splits: Vec<Vec<Option<Literal>>>,
    ) -> WcolResult<Self> {
        if keys.is_empty() {
            return Err("range partition requires sort keys".into());
        }
        if partitions < 2 {
            return Err("range partition requires at least two partitions".into());
        }
        let expected = (partitions - 1) as usize;
        if splits.len() != expected {
            return Err(format!(
                "range partition expected {expected} split keys, got {}",
                splits.len()
            )
            .into());
        }
        for (index, split) in splits.iter().enumerate() {
            if split.len() != keys.len() {
                return Err(format!(
                    "range partition split {index} has {} components, sort keys {}",
                    split.len(),
                    keys.len()
                )
                .into());
            }
        }
        for index in 1..splits.len() {
            let (left, right) = (&splits[index - 1], &splits[index]);
            if compare_composite(&keys, left, right, Option::as_ref) != Ordering::Less {
                return Err("range partition splits are not strictly increasing".into());
            }
        }
        Ok(Self {
            keys,
            partitions,
            splits,
        })
    }
}

/// One batch per partition. Empty partitions are empty batches. Each row's keys are compared
/// where they lie: partitioning allocates nothing a row. A batch of one partition's rows is that
/// one's as it is, so that rows nearly all of one range cost no copy.
pub(crate) fn split_owned_batch(
    plan: &RangePartitionPlan,
    batch: OwnedWcolBatch,
) -> WcolResult<Vec<OwnedWcolBatch>> {
    let mut staging = vec![Vec::new(); plan.partitions as usize];
    if batch.row_count() > 0 {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let keys = key_columns(&view, &plan.keys)?;
        for row in 0..view.row_count {
            staging[partition_for_row(&keys, row, plan)?].push(row);
        }
        let has_all = |rows: &Vec<usize>| rows.len() == batch.row_count();
        if let Some(only) = staging.iter().position(has_all) {
            let mut parts: Vec<_> = staging.iter().map(|_| OwnedWcolBatch::empty()).collect();
            parts[only] = batch;
            return Ok(parts);
        }
    }
    split_rows(&batch, staging)
}

/// `batch`'s rows as one batch a part, each of the rows `parts` lists for it. Empty parts are
/// empty batches: an empty batch may have no columns at all.
pub(crate) fn split_rows(
    batch: &OwnedWcolBatch,
    parts: Vec<Vec<usize>>,
) -> WcolResult<Vec<OwnedWcolBatch>> {
    if parts.iter().all(Vec::is_empty) {
        return Ok(parts.iter().map(|_| OwnedWcolBatch::empty()).collect());
    }
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    parts
        .into_iter()
        .map(|indices| {
            let mut part = OwnedWcolBatch::empty();
            if !indices.is_empty() {
                part.refill_from(&view, &indices)?;
            }
            Ok(part)
        })
        .collect()
}

/// Each sort key's column in `view`, in key order.
fn key_columns<'v>(view: &WcolBatch<'v>, keys: &[SortKey]) -> WcolResult<Vec<&'v WcolColumn<'v>>> {
    keys.iter()
        .map(|key| {
            let SortTarget::Column(column) = key.target else {
                return Err("range partition sort keys must be scan columns".into());
            };
            view.columns
                .iter()
                .find(|col| col.column() == column)
                .ok_or_else(|| format!("range partition column {column} was not decoded").into())
        })
        .collect()
}

/// The partition of `row`: the first whose upper split sorts after it, else the last. The
/// splits strictly increase, so a binary search finds it.
fn partition_for_row(
    keys: &[&WcolColumn<'_>],
    row: usize,
    plan: &RangePartitionPlan,
) -> Result<usize, &'static str> {
    let (mut first, mut end) = (0, plan.splits.len());
    while first < end {
        let middle = first.midpoint(end);
        match cmp_row_split(keys, row, &plan.keys, &plan.splits[middle])? {
            Ordering::Less => end = middle,
            Ordering::Equal | Ordering::Greater => first = middle + 1,
        }
    }
    Ok(first)
}

/// `row`'s keys against `split`'s, as [`compare_composite`] orders two keys.
fn cmp_row_split(
    columns: &[&WcolColumn<'_>],
    row: usize,
    keys: &[SortKey],
    split: &[Option<Literal>],
) -> Result<Ordering, &'static str> {
    for ((column, key), bound) in columns.iter().zip(keys).zip(split) {
        let value = column.entry(row)?;
        let values = match (value, bound) {
            (Some(value), Some(bound)) => cmp_literal(value, bound)?,
            _ => Ordering::Equal,
        };
        let ordering = cmp_sort_presence(value.is_some(), bound.is_some(), key.order, || values);
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

/// A key's value against a split's, text by its bytes, as the sort compares it. The planner
/// takes a column's splits from its own statistics, so they are of its type.
fn cmp_literal(value: Entry<'_>, bound: &Literal) -> Result<Ordering, &'static str> {
    Ok(match (value, bound) {
        (Entry::Int(value), Literal::Int(_)) => Literal::Int(value).cmp_value(bound),
        (Entry::Float(value), Literal::Float(_)) => Literal::float(value).cmp_value(bound),
        (Entry::Bytes(bytes), Literal::Text(text)) => bytes.cmp(text.as_bytes()),
        (Entry::Int(_) | Entry::Float(_) | Entry::Bytes(_), _) => {
            return Err("a range partition split is not of its key's type")
        }
    })
}

/// Two composite keys in `keys`' order, as the sort orders rows: split points, and the
/// planner's footer samples it picks them from. `value` reads a component; `None` is a NULL,
/// as is a component past a key's end.
pub fn compare_composite<T>(
    keys: &[SortKey],
    left: &[T],
    right: &[T],
    value: impl Fn(&T) -> Option<&Literal>,
) -> Ordering {
    for (index, key) in keys.iter().enumerate() {
        let left = left.get(index).and_then(&value);
        let right = right.get(index).and_then(&value);
        let ordering = cmp_sort_presence(left.is_some(), right.is_some(), key.order, || {
            match (left, right) {
                (Some(left), Some(right)) => left.cmp_value(right),
                _ => Ordering::Equal,
            }
        });
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::types::{KeyOrder, SortKey, SortTarget};
    use wcol_data::error::ErrorClass;
    use wcol_data::IntValues;
    use wcol_data::OwnedColumn;

    mod sort_order;

    fn key(descending: bool, nulls_first: bool) -> SortKey {
        SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder {
                descending,
                nulls_first,
            },
        }
    }

    fn i64_batch(values: &[Option<i64>]) -> OwnedWcolBatch {
        let mut data = Vec::new();
        let mut present = Vec::new();
        for value in values {
            match value {
                Some(v) => {
                    data.push(*v);
                    present.push(1);
                }
                None => {
                    data.push(0);
                    present.push(0);
                }
            }
        }
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, data, present)]).unwrap()
    }

    #[test]
    fn descending_nulls_last_does_not_pull_nulls_forward() {
        let plan =
            RangePartitionPlan::new(vec![key(true, false)], 2, vec![vec![Some(Literal::Int(5))]])
                .unwrap();
        let batch = i64_batch(&[Some(10), Some(1), None]);
        let parts = split_owned_batch(&plan, batch.clone()).unwrap();
        assert_eq!(parts[0].row_count(), 1);
        assert_eq!(parts[1].row_count(), 2);
        let mut cols = Vec::new();
        let high = parts[0].view_with(&mut cols);
        match &high.columns[0] {
            WcolColumn::I64 { values, .. } => assert_eq!(*values, IntValues::I64(&[10])),
            _ => panic!("expected i64"),
        }
    }

    /// However many splits there are, a row goes to the first partition whose split is past it: a
    /// row equal to a split to the one after it, and one past them all to the last.
    #[test]
    fn a_row_goes_to_the_first_partition_whose_split_is_past_it() {
        let rows: Vec<Option<i64>> = (-1..40).map(Some).chain([None]).collect();
        let batch = i64_batch(&rows);
        for descending in [false, true] {
            for splits in 1..=9_i64 {
                let mut bounds: Vec<i64> = (1..=splits).map(|split| split * 4).collect();
                if descending {
                    bounds.reverse();
                }
                let literals = bounds.iter().map(|&bound| vec![Some(Literal::Int(bound))]);
                let plan = RangePartitionPlan::new(
                    vec![key(descending, true)],
                    splits as u32 + 1,
                    literals.collect(),
                )
                .unwrap();
                let past =
                    |row: i64, bound: i64| if descending { row > bound } else { row < bound };
                let mut expected = vec![0; bounds.len() + 1];
                for row in &rows {
                    // A NULL sorts first.
                    let partition = row.map_or(0, |row| {
                        let first = bounds.iter().position(|&bound| past(row, bound));
                        first.unwrap_or(bounds.len())
                    });
                    expected[partition] += 1;
                }
                let parts = split_owned_batch(&plan, batch.clone()).unwrap();
                let found: Vec<usize> = parts.iter().map(OwnedWcolBatch::row_count).collect();
                assert_eq!(found, expected, "{splits} splits, descending: {descending}");
            }
        }
    }

    /// The rows of a batch all in one partition are there as they came, the others empty.
    #[test]
    fn a_batch_of_one_partitions_rows_stays_whole() {
        let split = vec![vec![Some(Literal::Int(5))]];
        let plan = RangePartitionPlan::new(vec![key(false, false)], 2, split).unwrap();
        for (rows, only) in [([4, 1, 2], 0), ([7, 5, 6], 1)] {
            let parts = split_owned_batch(&plan, i64_batch(&rows.map(Some))).unwrap();
            assert_eq!((parts.len(), parts[1 - only].row_count()), (2, 0));
            let mut columns = Vec::new();
            match &parts[only].view_with(&mut columns).columns[0] {
                WcolColumn::I64 { values, .. } => assert_eq!(*values, IntValues::I64(&rows)),
                _ => panic!("expected i64"),
            }
        }
    }

    /// A split of another type than its key's is the planner's bug: no row has a place by it.
    #[test]
    fn a_split_of_another_type_than_its_key_is_a_bug() {
        let text = OwnedColumn::utf8(0, vec![0, 1], b"a".to_vec(), vec![1]);
        let text = OwnedWcolBatch::of_columns(vec![text]).unwrap();
        let int = i64_batch(&[Some(1)]);
        let float = Literal::float(1.5);
        for (batch, split) in [
            (&text, Literal::Int(5)),
            (&text, float.clone()),
            (&int, Literal::Text("a".into())),
            (&int, float),
        ] {
            let plan = RangePartitionPlan::new(vec![key(false, false)], 2, vec![vec![Some(split)]]);
            let error = split_owned_batch(&plan.unwrap(), batch.clone())
                .err()
                .unwrap();
            assert_eq!(error.class(), ErrorClass::Bug);
            assert_eq!(
                error.as_str(),
                "a range partition split is not of its key's type"
            );
        }
    }

    #[test]
    fn rejects_split_arity_and_order() {
        let err = RangePartitionPlan::new(
            vec![key(false, false), key(false, false)],
            2,
            vec![vec![Some(Literal::Int(1))]],
        )
        .unwrap_err();
        assert!(err.as_str().contains("components"));
        let err = RangePartitionPlan::new(
            vec![key(false, false)],
            3,
            vec![vec![Some(Literal::Int(5))], vec![Some(Literal::Int(5))]],
        )
        .unwrap_err();
        assert!(err.as_str().contains("strictly increasing"));
    }
}
