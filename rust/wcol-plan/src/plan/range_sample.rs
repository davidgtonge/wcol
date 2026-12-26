//! Merge bounded composite-key samples from scan nodes into range split points.

use crate::plan::physical_plan::{ParquetMetadataCatalog, PlaceError};
use wcol_data::catalog::PhysicalType;
use wcol_exec::kernels::range::compare_composite;
use wcol_exec::program::types::{SortKey, SortTarget};
use wcol_predicate::Literal;

/// Footer samples drawn per sort key.
const SAMPLE_SIZE: usize = 8192;

/// Why a sort's boundaries were not planned: WCOL refuses the query.
fn failed(why: impl Into<String>) -> PlaceError {
    PlaceError::RangeSort(why.into())
}

/// A sort the planner asked boundaries of that it should not have: its bug.
fn broken(why: &'static str) -> PlaceError {
    PlaceError::RangeSortInvariant(why)
}

/// Range split points from footer min/max samples: `partitions - 1` interior keys in sort
/// order (see [`boundaries_from_samples`]).
pub fn boundaries_from_catalog(
    keys: &[SortKey],
    partitions: u32,
    metadata: &ParquetMetadataCatalog,
) -> Result<Vec<Vec<Literal>>, PlaceError> {
    boundaries_from_samples(
        keys,
        partitions,
        footer_composite_samples(keys, metadata, SAMPLE_SIZE)?,
    )
}

/// Sort sampled key rows and pick `partitions - 1` interior split keys from them.
fn boundaries_from_samples(
    keys: &[SortKey],
    partitions: u32,
    mut samples: Vec<Vec<Literal>>,
) -> Result<Vec<Vec<Literal>>, PlaceError> {
    if partitions < 2 {
        return Err(broken("range sort requires at least two partitions"));
    }
    if samples.is_empty() {
        return Err(failed("sort-key sample is empty"));
    }
    samples.sort_by(|left, right| compare_composite(keys, left, right, |value| Some(value)));
    let splits_needed = (partitions - 1) as usize;
    let mut splits = Vec::with_capacity(splits_needed);
    for index in 1..=splits_needed {
        let rank = index * samples.len() / (partitions as usize);
        let pick = rank.min(samples.len().saturating_sub(1));
        splits.push(samples[pick].clone());
    }
    Ok(splits)
}

/// Approximate sort-key rows from footer min/max statistics (int, float, text).
fn footer_composite_samples(
    keys: &[SortKey],
    metadata: &ParquetMetadataCatalog,
    sample_size: usize,
) -> Result<Vec<Vec<Literal>>, PlaceError> {
    let mut rows = Vec::with_capacity(sample_size);
    for rank in 0..sample_size {
        let t = (rank + 1) as f64 / (sample_size as f64 + 1.0);
        let mut composite = Vec::with_capacity(keys.len());
        for key in keys {
            composite.push(scalar_at_quantile(key, t, metadata)?);
        }
        rows.push(composite);
    }
    Ok(rows)
}

fn scalar_at_quantile(
    key: &SortKey,
    t: f64,
    metadata: &ParquetMetadataCatalog,
) -> Result<Literal, PlaceError> {
    let SortTarget::Column(column) = key.target else {
        return Err(broken("range sort keys must be scan columns"));
    };
    let column = column as usize;
    let physical = metadata.leaf_physical.get(column).copied().flatten();

    if let (Some(min), Some(max)) = (
        metadata.leaf_min_i64.get(column).and_then(|v| *v),
        metadata.leaf_max_i64.get(column).and_then(|v| *v),
    ) {
        if max >= min {
            // The span of a column covering all of i64 needs u64; with t < 1 the offset stays
            // within it, so the sample lands in min..=max.
            let span = max.abs_diff(min);
            let offset = ((span as f64 * t) as u64).min(span);
            return Ok(Literal::Int(min.saturating_add_unsigned(offset)));
        }
    }

    if let Some(float @ (PhysicalType::Float | PhysicalType::Double)) = physical {
        if let (Some(min_b), Some(max_b)) = (
            metadata.leaf_min_bytes.get(column).and_then(|v| v.as_ref()),
            metadata.leaf_max_bytes.get(column).and_then(|v| v.as_ref()),
        ) {
            let min_f = decode_float(float, min_b)?;
            let max_f = decode_float(float, max_b)?;
            if max_f >= min_f {
                return Ok(Literal::float(min_f + (max_f - min_f) * t));
            }
        }
    }

    if physical.is_some_and(PhysicalType::is_bytes) {
        if let (Some(min_b), Some(max_b)) = (
            metadata.leaf_min_bytes.get(column).and_then(|v| v.as_ref()),
            metadata.leaf_max_bytes.get(column).and_then(|v| v.as_ref()),
        ) {
            return Ok(Literal::Text(interpolate_bytes(min_b, max_b, t)));
        }
        return Ok(Literal::Text(text_quantile_from_ndv(column, t, metadata)));
    }

    Err(failed(format!(
        "footer has no usable statistics for sort column {column} (physical={})",
        physical.map_or("unknown", PhysicalType::name)
    )))
}

fn decode_float(physical: PhysicalType, bytes: &[u8]) -> Result<f64, PlaceError> {
    let value = match physical {
        PhysicalType::Float => bytes
            .first_chunk()
            .map(|bytes| f32::from_le_bytes(*bytes) as f64),
        PhysicalType::Double => bytes.first_chunk().map(|bytes| f64::from_le_bytes(*bytes)),
        _ => None,
    };
    value.ok_or_else(|| failed("float column stat has unexpected encoding"))
}

fn interpolate_bytes(min: &[u8], max: &[u8], t: f64) -> String {
    if min == max {
        return String::from_utf8_lossy(min).into_owned();
    }
    let len = min.len().max(max.len());
    let mut out = Vec::with_capacity(len);
    for index in 0..len {
        let a = *min.get(index).unwrap_or(&0);
        let b = *max.get(index).unwrap_or(&0xff);
        let value = a as f64 + (b as f64 - a as f64) * t;
        out.push(value.round().clamp(0.0, 255.0) as u8);
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Deterministic lexicographic placeholders when the footer has no byte min/max.
fn text_quantile_from_ndv(column: usize, t: f64, metadata: &ParquetMetadataCatalog) -> String {
    let ndv = metadata
        .leaf_distinct_upper
        .get(column)
        .and_then(|v| *v)
        .unwrap_or(256)
        .max(2);
    let rank = ((t * ndv as f64).floor() as u64).min(ndv - 1);
    format!("wcol/q/{rank:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_exec::program::types::{KeyOrder, SortTarget};

    fn catalog_int(min: i64, max: i64) -> ParquetMetadataCatalog {
        ParquetMetadataCatalog {
            row_id: None,
            tables: Vec::new(),
            leaf_physical: vec![Some(PhysicalType::Int64)],
            leaf_distinct_upper: vec![None],
            leaf_dictionary_bytes: Vec::new(),
            leaf_min_i64: vec![Some(min)],
            leaf_max_i64: vec![Some(max)],
            leaf_min_bytes: vec![None],
            leaf_max_bytes: vec![None],
        }
    }

    /// One partition is no range sort: the planner asked for what it should not have, and no
    /// request is to blame.
    #[test]
    fn a_sort_of_fewer_than_two_partitions_is_the_planners_bug() {
        let error = boundaries_from_samples(&[], 1, vec![Vec::new()]).unwrap_err();
        let error = wcol_data::error::WcolError::from(error);
        assert_eq!(error.class(), wcol_data::error::ErrorClass::Bug);
        assert_eq!(
            error.as_str(),
            "range sort boundary planning failed: range sort requires at least two partitions"
        );
    }

    #[test]
    fn approximate_splits_follow_sort_order() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let samples = vec![
            vec![Literal::Int(10)],
            vec![Literal::Int(30)],
            vec![Literal::Int(20)],
        ];
        let splits = boundaries_from_samples(&keys, 2, samples).unwrap();
        assert_eq!(splits.len(), 1);
        assert_eq!(splits[0][0], Literal::Int(20));
    }

    #[test]
    fn footer_int_samples_feed_boundaries_from_samples() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let splits = boundaries_from_catalog(&keys, 3, &catalog_int(0, 100)).unwrap();
        assert_eq!(splits.len(), 2);
        assert_eq!(splits[0][0], Literal::Int(33));
        assert_eq!(splits[1][0], Literal::Int(66));
    }

    #[test]
    fn a_column_spanning_all_of_i64_splits_evenly() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let splits = boundaries_from_catalog(&keys, 4, &catalog_int(i64::MIN, i64::MAX)).unwrap();
        assert_eq!(splits.len(), 3);
        for (quarter, split) in (1..).zip(&splits) {
            let expected = i64::MIN as i128 + quarter * (1 << 62);
            let Literal::Int(value) = split[0] else {
                panic!("int split expected, got {split:?}")
            };
            assert!(
                (value as i128 - expected).abs() < 1 << 52,
                "{value} vs {expected}"
            );
        }
    }

    #[test]
    fn text_bounds_use_lexicographic_footer_bytes() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let metadata = ParquetMetadataCatalog {
            row_id: None,
            tables: Vec::new(),
            leaf_physical: vec![Some(PhysicalType::ByteArray)],
            leaf_distinct_upper: vec![Some(100)],
            leaf_dictionary_bytes: Vec::new(),
            leaf_min_i64: vec![None],
            leaf_max_i64: vec![None],
            leaf_min_bytes: vec![Some(b"a".to_vec())],
            leaf_max_bytes: vec![Some(b"z".to_vec())],
        };
        let samples = footer_composite_samples(&keys, &metadata, 3).unwrap();
        assert_eq!(samples.len(), 3);
        assert!(match (&samples[0][0], &samples[2][0]) {
            (Literal::Text(a), Literal::Text(b)) => a.as_bytes() < b.as_bytes(),
            _ => false,
        });
        let splits = boundaries_from_samples(&keys, 2, samples).unwrap();
        assert_eq!(splits.len(), 1);
    }
}
