//! Range-partition row batches by sampled global sort boundaries.

use std::cmp::Ordering;

use crate::kernels::sort::cmp_sort_presence;
use crate::program::types::{SortKey, SortTarget};
use wcol_data::{utf8_span, Entry, OwnedWcolBatch, WcolBatch, WcolColumn};
use wcol_predicate::Literal;

/// Range shuffle parameters: composite sort keys and interior split points.
#[derive(Clone, Debug, PartialEq)]
pub struct RangePartitionPlan {
    pub keys: Vec<SortKey>,
    pub partitions: u32,
    /// One component per sort key. `None` is a NULL boundary.
    pub splits: Vec<Vec<Option<Literal>>>,
}

impl RangePartitionPlan {
    pub fn new(
        keys: Vec<SortKey>,
        partitions: u32,
        splits: Vec<Vec<Option<Literal>>>,
    ) -> Result<Self, String> {
        if keys.is_empty() {
            return Err("range partition requires sort keys".to_string());
        }
        if partitions < 2 {
            return Err("range partition requires at least two partitions".to_string());
        }
        let expected = (partitions - 1) as usize;
        if splits.len() != expected {
            return Err(format!(
                "range partition expected {expected} split keys, got {}",
                splits.len()
            ));
        }
        for (index, split) in splits.iter().enumerate() {
            if split.len() != keys.len() {
                return Err(format!(
                    "range partition split {index} has {} components, sort keys {}",
                    split.len(),
                    keys.len()
                ));
            }
        }
        for index in 1..splits.len() {
            let (left, right) = (&splits[index - 1], &splits[index]);
            if compare_composite(&keys, left, right, Option::as_ref) != Ordering::Less {
                return Err("range partition splits are not strictly increasing".to_string());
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
/// where they lie: partitioning allocates nothing a row.
pub fn split_owned_batch(
    plan: &RangePartitionPlan,
    batch: &OwnedWcolBatch,
) -> Result<Vec<OwnedWcolBatch>, String> {
    let mut staging = vec![Vec::new(); plan.partitions as usize];
    if batch.row_count() > 0 {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let keys = key_columns(&view, &plan.keys)?;
        let mask = batch.effective_selection_mask();
        for row in (0..view.row_count).filter(|&row| mask.is_selected(row)) {
            staging[partition_for_row(&keys, row, plan)?].push(row);
        }
    }
    split_rows(batch, staging)
}

/// `batch`'s rows as one batch a part, each of the rows `parts` lists for it. Empty parts are
/// empty batches: an empty batch may have no columns at all.
pub fn split_rows(
    batch: &OwnedWcolBatch,
    parts: Vec<Vec<usize>>,
) -> Result<Vec<OwnedWcolBatch>, String> {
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
fn key_columns<'v>(
    view: &WcolBatch<'v>,
    keys: &[SortKey],
) -> Result<Vec<&'v WcolColumn<'v>>, String> {
    keys.iter()
        .map(|key| {
            let SortTarget::Column(column) = key.target else {
                return Err("range partition sort keys must be scan columns".to_string());
            };
            view.columns
                .iter()
                .find(|col| col.column() == column)
                .ok_or_else(|| format!("range partition column {column} was not decoded"))
        })
        .collect()
}

/// The partition of `row`: the first whose upper split sorts after it, else the last.
fn partition_for_row(
    keys: &[&WcolColumn<'_>],
    row: usize,
    plan: &RangePartitionPlan,
) -> Result<usize, String> {
    for (index, split) in plan.splits.iter().enumerate() {
        if cmp_row_split(keys, row, &plan.keys, split)? == Ordering::Less {
            return Ok(index);
        }
    }
    Ok(plan.splits.len())
}

/// `row`'s keys against `split`'s, as [`compare_composite`] orders two keys.
fn cmp_row_split(
    columns: &[&WcolColumn<'_>],
    row: usize,
    keys: &[SortKey],
    split: &[Option<Literal>],
) -> Result<Ordering, String> {
    for ((column, key), bound) in columns.iter().zip(keys).zip(split) {
        let cell = key_cell(column, row)?;
        let ordering = cmp_sort_presence(
            cell.is_some(),
            bound.is_some(),
            key.nulls_first,
            key.descending,
            || match (cell, bound) {
                (Some(cell), Some(bound)) => cell.cmp_literal(bound),
                _ => Ordering::Equal,
            },
        );
        if ordering != Ordering::Equal {
            return Ok(ordering);
        }
    }
    Ok(Ordering::Equal)
}

/// A key's value in one row, where it lies.
#[derive(Clone, Copy)]
enum KeyCell<'a> {
    Int(i64),
    Float(f64),
    /// Text, compared by its bytes, as the sort compares it.
    Bytes(&'a [u8]),
}

impl KeyCell<'_> {
    fn cmp_literal(self, bound: &Literal) -> Ordering {
        match (self, bound) {
            (Self::Int(value), _) => Literal::Int(value).cmp_value(bound),
            (Self::Float(value), _) => Literal::float(value).cmp_value(bound),
            (Self::Bytes(bytes), Literal::Text(text)) => bytes.cmp(text.as_bytes()),
            (Self::Bytes(_), _) => Ordering::Equal,
        }
    }
}

/// `col`'s value at `row`, or `None` for a null.
fn key_cell<'a>(col: &WcolColumn<'a>, row: usize) -> Result<Option<KeyCell<'a>>, String> {
    if col.nulls()[row] == 0 {
        return Ok(None);
    }
    Ok(Some(match *col {
        WcolColumn::I64 { values, .. } => KeyCell::Int(values.get(row)),
        WcolColumn::F64 { values, .. } => KeyCell::Float(values.get(row)),
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => KeyCell::Bytes(utf8_span(offsets, lengths, bytes, row)),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => match dictionary.as_entries().get(ids[row] as usize) {
            Some(Entry::Int(value)) => KeyCell::Int(value),
            Some(Entry::Float(value)) => KeyCell::Float(value),
            Some(Entry::Bytes(bytes)) => KeyCell::Bytes(bytes),
            None => return Err("dictionary index out of range".to_string()),
        },
    }))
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
        let ordering = cmp_sort_presence(
            left.is_some(),
            right.is_some(),
            key.nulls_first,
            key.descending,
            || match (left, right) {
                (Some(left), Some(right)) => left.cmp_value(right),
                _ => Ordering::Equal,
            },
        );
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::types::{SortKey, SortTarget};
    use wcol_data::IntValues;

    fn key(descending: bool, nulls_first: bool) -> SortKey {
        SortKey {
            target: SortTarget::Column(0),
            descending,
            nulls_first,
        }
    }

    fn i64_batch(values: &[Option<i64>]) -> OwnedWcolBatch {
        let mut batch = OwnedWcolBatch::empty();
        let mut data = Vec::new();
        let mut nulls = Vec::new();
        for value in values {
            match value {
                Some(v) => {
                    data.push(*v);
                    nulls.push(1);
                }
                None => {
                    data.push(0);
                    nulls.push(0);
                }
            }
        }
        batch.push_i64_column(0, data, nulls);
        batch.set_row_count(values.len()).unwrap();
        batch
    }

    #[test]
    fn descending_nulls_last_does_not_pull_nulls_forward() {
        let plan =
            RangePartitionPlan::new(vec![key(true, false)], 2, vec![vec![Some(Literal::Int(5))]])
                .unwrap();
        let batch = i64_batch(&[Some(10), Some(1), None]);
        let parts = split_owned_batch(&plan, &batch).unwrap();
        assert_eq!(parts[0].row_count(), 1);
        assert_eq!(parts[1].row_count(), 2);
        let mut cols = Vec::new();
        let high = parts[0].view_with(&mut cols);
        match &high.columns[0] {
            WcolColumn::I64 { values, .. } => assert_eq!(*values, IntValues::I64(&[10])),
            _ => panic!("expected i64"),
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
        assert!(err.contains("components"));
        let err = RangePartitionPlan::new(
            vec![key(false, false)],
            3,
            vec![vec![Some(Literal::Int(5))], vec![Some(Literal::Int(5))]],
        )
        .unwrap_err();
        assert!(err.contains("strictly increasing"));
    }
}

#[cfg(test)]
#[path = "range_sort_order.rs"]
mod range_sort_order;
