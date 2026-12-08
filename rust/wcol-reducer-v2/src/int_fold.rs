//! Shared integer sufficient statistics. No SQL expressions, offsets, frames, or combiner.
//!
//! `SUM(x + k)` and `MIN(x + k)` are derived from [`IntStats`] by the caller. Mixed encodings
//! update the same state through different kernels.

use crate::agg::{AggError, MAX_COUNT, NO_GROUP};

/// Sufficient statistics of a stream of present integer values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IntStats {
    pub sum: i128,
    pub count: u64,
    pub min: i64,
    pub max: i64,
}

impl IntStats {
    /// Add one present value.
    #[inline]
    pub fn add(&mut self, value: i64) -> Result<(), AggError> {
        if self.count == MAX_COUNT {
            return Err(AggError::Overflow);
        }
        self.sum = self
            .sum
            .checked_add(i128::from(value))
            .ok_or(AggError::Overflow)?;
        if self.count == 0 {
            self.min = value;
            self.max = value;
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.count += 1;
        Ok(())
    }
}

/// Dense, non-null integers.
pub fn fold_ints(values: &[i64], state: &mut IntStats) -> Result<(), AggError> {
    for &value in values {
        state.add(value)?;
    }
    Ok(())
}

/// Integers with a present flag: `0` is NULL and is skipped.
pub fn fold_ints_present(
    values: &[i64],
    present: &[u8],
    state: &mut IntStats,
) -> Result<(), AggError> {
    debug_assert_eq!(values.len(), present.len());
    for (&value, &p) in values.iter().zip(present) {
        if p != 0 {
            state.add(value)?;
        }
    }
    Ok(())
}

/// Integers of rows that belong to a group: [`NO_GROUP`] and NULLs are skipped.
pub fn fold_ints_selected(
    values: &[i64],
    present: &[u8],
    groups: &[u32],
    state: &mut IntStats,
) -> Result<(), AggError> {
    debug_assert_eq!(values.len(), present.len());
    debug_assert_eq!(values.len(), groups.len());
    for ((&value, &p), &g) in values.iter().zip(present).zip(groups) {
        if g != NO_GROUP && p != 0 {
            state.add(value)?;
        }
    }
    Ok(())
}

/// Dictionary ids of grouped rows: present ids look up `entries`.
pub fn fold_int_dict(
    ids: &[u32],
    entries: &[i64],
    present: &[u8],
    groups: &[u32],
    state: &mut IntStats,
) -> Result<(), AggError> {
    debug_assert_eq!(ids.len(), present.len());
    debug_assert_eq!(ids.len(), groups.len());
    for ((&id, &p), &g) in ids.iter().zip(present).zip(groups) {
        if g != NO_GROUP && p != 0 {
            let value = *entries.get(id as usize).ok_or(AggError::Mismatch)?;
            state.add(value)?;
        }
    }
    Ok(())
}

/// How many of `groups` are kept.
pub fn kept_count(groups: &[u32]) -> u64 {
    groups.iter().filter(|&&g| g != NO_GROUP).count() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fold_ints_sums_and_tracks_min_max() {
        let mut state = IntStats::default();
        fold_ints(&[3, -1, 10], &mut state).unwrap();
        assert_eq!(
            state,
            IntStats {
                sum: 12,
                count: 3,
                min: -1,
                max: 10,
            }
        );
    }

    #[test]
    fn nulls_and_dropped_rows_are_skipped() {
        let mut present = IntStats::default();
        fold_ints_present(&[1, 2, 3], &[1, 0, 1], &mut present).unwrap();
        assert_eq!(present.count, 2);
        assert_eq!(present.sum, 4);
        let mut selected = IntStats::default();
        fold_ints_selected(&[1, 2, 3], &[1, 1, 1], &[0, NO_GROUP, 0], &mut selected).unwrap();
        assert_eq!(selected.count, 2);
        assert_eq!(selected.sum, 4);
    }

    #[test]
    fn empty_input_stays_empty() {
        let mut state = IntStats::default();
        fold_ints(&[], &mut state).unwrap();
        fold_ints_present(&[], &[], &mut state).unwrap();
        assert_eq!(state, IntStats::default());
    }

    #[test]
    fn dictionary_ids_look_up_entries() {
        let mut state = IntStats::default();
        fold_int_dict(&[1, 0, 1], &[10, 20], &[1, 1, 0], &[0, 0, 0], &mut state).unwrap();
        assert_eq!(state.sum, 30);
        assert_eq!(state.count, 2);
        assert_eq!(state.min, 10);
        assert_eq!(state.max, 20);
    }

    #[test]
    fn kept_count_skips_no_group() {
        assert_eq!(kept_count(&[0, NO_GROUP, 0]), 2);
        assert_eq!(kept_count(&[]), 0);
    }
}
