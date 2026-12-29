//! Merge bounded composite-key samples from scan nodes into range split points.

use crate::plan::physical_plan::{LeafStats, ParquetMetadataCatalog, PlaceError};
use std::cmp::Ordering;
use wcol_data::catalog::PhysicalType;
use wcol_exec::kernels::range::compare_composite;
use wcol_exec::program::types::{SortKey, SortTarget};
use wcol_parquet::footer_plan::{Bounds, SplitHint};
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

/// Rows of `keys` spread evenly between their footer bounds, as far as the first number that has
/// none: a DOUBLE of a file WCOL wrote, or most computed ones. `None` where the first key is one.
pub fn samples_from_catalog(
    keys: &[SortKey],
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<Vec<Vec<Literal>>>, PlaceError> {
    footer_composite_samples(keys, metadata, SAMPLE_SIZE)
}

/// Sort sampled key rows and pick the interior split keys of `partitions` from them, each past the
/// one before and the first past the first sample: a key of few values has fewer, as rows with
/// one key all go to one partition, and a key of one value has none.
pub fn boundaries_from_samples(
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
    let mut last = 0;
    let mut splits = Vec::new();
    for at in 1..partitions as usize {
        // Rounded up, it is past the last sample of the value before, where there are as many
        // values as partitions.
        let pick = (at * samples.len()).div_ceil(partitions as usize);
        let pick = pick.min(samples.len() - 1);
        let order = compare_composite(keys, &samples[last], &samples[pick], |value| Some(value));
        if order != Ordering::Equal {
            splits.push(samples[pick].clone());
            last = pick;
        }
    }
    Ok(splits)
}

/// Approximate sort-key rows from footer min/max statistics (int, float, text).
fn footer_composite_samples(
    keys: &[SortKey],
    metadata: &ParquetMetadataCatalog,
    sample_size: usize,
) -> Result<Option<Vec<Vec<Literal>>>, PlaceError> {
    let mut rows = Vec::with_capacity(sample_size);
    for rank in 0..sample_size {
        let t = (rank + 1) as f64 / (sample_size as f64 + 1.0);
        let mut composite = Vec::with_capacity(keys.len());
        for key in keys {
            let Some(value) = scalar_at_quantile(key, t, metadata)? else {
                break;
            };
            composite.push(value);
        }
        if composite.is_empty() {
            return Ok(None);
        }
        rows.push(composite);
    }
    Ok(Some(rows))
}

fn scalar_at_quantile(
    key: &SortKey,
    t: f64,
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<Literal>, PlaceError> {
    let SortTarget::Column(column) = key.target else {
        return Err(broken("range sort keys must be scan columns"));
    };
    let unknown = LeafStats::default();
    let leaf = metadata.leaf(column).unwrap_or(&unknown);
    if let Some((min, max)) = leaf.int_range {
        // Each value has an even share of the samples, the greatest too. The span of a column
        // covering all of i64 needs u64, which its rounding may pass.
        let span = max.abs_diff(min);
        let offset = (((span as f64 + 1.0) * t) as u64).min(span);
        return Ok(Some(Literal::Int(min.saturating_add_unsigned(offset))));
    }
    let text = leaf.physical.is_some_and(PhysicalType::is_bytes);
    Ok(match &leaf.split_hint {
        SplitHint::Float(Bounds {
            min: Some(min),
            max: Some(max),
        }) if max >= min => Some(Literal::float(min + (max - min) * t)),
        SplitHint::Bytes(Bounds {
            min: Some(min),
            max: Some(max),
        }) => Some(Literal::Text(interpolate_bytes(min, max, t))),
        _ => text.then(|| Literal::Text(text_quantile_from_ndv(leaf, t))),
    })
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

/// The text at `t` of a column whose footer has no bounds, as a file WCOL wrote has none: made
/// up, so that the points are in order, and nowhere near the column's values. Nearly every row
/// may then go to one partition: all of ClickBench's URLs do. The answer is right, but one worker
/// sorts it all.
///
/// They stay because the other way is one root, which is no faster, and which on Workers must
/// hold in one isolate what two share where the points do part the rows, as they do ClickBench's
/// titles, 40 to 60. Bounds in the footer would not help: points spread evenly between them part
/// its URLs 5 to 95. Only a sample of the column's values would.
fn text_quantile_from_ndv(leaf: &LeafStats, t: f64) -> String {
    let ndv = leaf.distinct_upper.unwrap_or(256).max(2);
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
            objects: Vec::new(),
            leaves: vec![LeafStats {
                int_range: Some((min, max)),
                ..LeafStats::of(PhysicalType::Int64)
            }],
        }
    }

    fn boundaries(
        keys: &[SortKey],
        partitions: u32,
        metadata: &ParquetMetadataCatalog,
    ) -> Vec<Vec<Literal>> {
        let samples = samples_from_catalog(keys, metadata).unwrap().unwrap();
        boundaries_from_samples(keys, partitions, samples).unwrap()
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
        assert_eq!(splits[0][0], Literal::Int(30));
    }

    #[test]
    fn footer_int_samples_feed_boundaries_from_samples() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let splits = boundaries(&keys, 3, &catalog_int(0, 100));
        assert_eq!(splits.len(), 2);
        assert_eq!(splits[0][0], Literal::Int(33));
        assert_eq!(splits[1][0], Literal::Int(67));
    }

    /// A key of fewer values than partitions gives fewer, each split past the one before.
    #[test]
    fn a_key_of_few_values_has_a_partition_for_each() {
        let key = |order| {
            [SortKey {
                target: SortTarget::Column(0),
                order,
            }]
        };
        let splits = |max, order| boundaries(&key(order), 8, &catalog_int(5, max)).concat();
        let ints = |values: &[i64]| values.iter().copied().map(Literal::Int).collect::<Vec<_>>();
        let (up, down) = (KeyOrder::ASCENDING, KeyOrder::DESCENDING);
        assert_eq!(splits(5, up), []);
        assert_eq!(splits(6, up), ints(&[6]));
        assert_eq!(splits(6, down), ints(&[5]));
        assert_eq!(splits(7, up), ints(&[6, 7]));
        assert_eq!(splits(7, down), ints(&[6, 5]));
        for partitions in 2..=64 {
            let values = 5..=4 + i64::from(partitions);
            let bounds = catalog_int(*values.start(), *values.end());
            let each = |order| boundaries(&key(order), partitions, &bounds).concat();
            assert_eq!(each(up), ints(&values.clone().skip(1).collect::<Vec<_>>()));
            assert_eq!(each(down), ints(&values.rev().skip(1).collect::<Vec<_>>()));
        }
    }

    #[test]
    fn a_column_spanning_all_of_i64_splits_evenly() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let splits = boundaries(&keys, 4, &catalog_int(i64::MIN, i64::MAX));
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
    fn a_float_splits_between_its_bounds_and_not_without_both() {
        let keys = [SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let samples = |min, max| {
            let metadata = ParquetMetadataCatalog {
                leaves: vec![LeafStats {
                    split_hint: SplitHint::Float(Bounds { min, max }),
                    ..LeafStats::of(PhysicalType::Double)
                }],
                ..Default::default()
            };
            footer_composite_samples(&keys, &metadata, 3).unwrap()
        };
        let quarters = [-1.0, 0.0, 1.0].map(|at| vec![Literal::float(at)]);
        assert_eq!(samples(Some(-2.0), Some(2.0)), Some(quarters.to_vec()));
        assert_eq!(samples(Some(-2.0), None), None);
    }

    /// A key without bounds, and those after it, are in no split: rows alike in the keys before it
    /// go to one partition, whose sort has them all.
    #[test]
    fn a_key_without_bounds_ends_the_splits() {
        let double = LeafStats::of(PhysicalType::Double);
        let mut metadata = catalog_int(1, 4);
        metadata
            .leaves
            .extend([double, LeafStats::of(PhysicalType::ByteArray)]);
        let keys = [0, 1, 2].map(|column| SortKey {
            target: SortTarget::Column(column),
            order: KeyOrder::ASCENDING,
        });
        let halves = vec![vec![Literal::Int(3)]];
        assert_eq!(boundaries(&keys, 2, &metadata), halves);
        assert_eq!(samples_from_catalog(&keys[1..], &metadata), Ok(None));
    }

    #[test]
    fn text_bounds_use_lexicographic_footer_bytes() {
        let keys = vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }];
        let metadata = ParquetMetadataCatalog {
            row_id: None,
            objects: Vec::new(),
            leaves: vec![LeafStats {
                distinct_upper: Some(100),
                split_hint: SplitHint::Bytes(Bounds {
                    min: Some(b"a".to_vec()),
                    max: Some(b"z".to_vec()),
                }),
                ..LeafStats::of(PhysicalType::ByteArray)
            }],
        };
        let samples = footer_composite_samples(&keys, &metadata, 3)
            .unwrap()
            .unwrap();
        assert_eq!(samples.len(), 3);
        assert!(match (&samples[0][0], &samples[2][0]) {
            (Literal::Text(a), Literal::Text(b)) => a.as_bytes() < b.as_bytes(),
            _ => false,
        });
        let splits = boundaries_from_samples(&keys, 2, samples).unwrap();
        assert_eq!(splits.len(), 1);
    }
}
