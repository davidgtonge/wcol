//! One-row partials from a raw observation, without a group table.
//!
//! [`encode_one`] writes the same aggregate layout [`crate::agg::write`] does, for a single
//! input row: COUNT is 1 when the value is present, SUM/MIN/MAX hold that value and a valid
//! count. The reducer cannot tell the partial from a locally aggregated one-row group.
//! Sketches are not encoded here; those queries stay on the local path.

use crate::agg::{self, Agg, AggError, Input, State};

/// Write the one-row partial of `inputs[row]` into `dest`, laid out for `aggs`. `dest` is one
/// schema row of [`agg::row_words`] words. Null inputs leave their aggregate empty.
pub fn encode_one(
    aggs: &[Agg],
    inputs: &[(Input<'_>, i8)],
    row: usize,
    dest: &mut [u64],
) -> Result<(), AggError> {
    if dest.len() != agg::row_words(aggs) || inputs.len() != aggs.len() {
        return Err(AggError::Mismatch);
    }
    dest.fill(0);
    for ((agg, span), &(input, offset)) in agg::spans(aggs).zip(inputs) {
        encode_agg(agg, input, row, offset, &mut dest[span])?;
    }
    Ok(())
}

fn encode_agg(
    agg: Agg,
    input: Input<'_>,
    row: usize,
    offset: i8,
    dest: &mut [u64],
) -> Result<(), AggError> {
    match agg {
        Agg::Sketch => Err(AggError::Mismatch),
        Agg::Count => {
            let n = match input {
                Input::Rows => 1,
                Input::Present(p)
                | Input::Int { present: p, .. }
                | Input::Float { present: p, .. }
                | Input::IntDict { present: p, .. }
                | Input::FloatDict { present: p, .. } => u64::from(p[row] != 0),
            };
            agg::write(agg, dest, State::Count(n))
        }
        Agg::SumInt | Agg::MinInt | Agg::MaxInt => match int_value(input, row)? {
            None => Ok(()),
            Some(v) => agg::write(
                agg,
                dest,
                State::Int {
                    count: 1,
                    value: i128::from(v) + i128::from(offset),
                },
            ),
        },
        Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => match float_value(input, row)? {
            None => Ok(()),
            Some(v) => agg::write(
                agg,
                dest,
                State::Float {
                    count: 1,
                    value: v + f64::from(offset),
                },
            ),
        },
    }
}

fn int_value(input: Input<'_>, row: usize) -> Result<Option<i64>, AggError> {
    match input {
        Input::Int { values, present } => Ok((present[row] != 0).then(|| values.get(row))),
        Input::IntDict {
            ids,
            entries,
            present,
        } => Ok((present[row] != 0).then(|| entries.get(ids[row] as usize))),
        _ => Err(AggError::Mismatch),
    }
}

fn float_value(input: Input<'_>, row: usize) -> Result<Option<f64>, AggError> {
    match input {
        Input::Float { values, present } => Ok((present[row] != 0).then(|| values.get(row))),
        Input::FloatDict {
            ids,
            entries,
            present,
        } => Ok((present[row] != 0).then(|| entries.get(ids[row] as usize))),
        _ => Err(AggError::Mismatch),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::{self, FloatRows, IntRows};
    use crate::columns::{Columns, Layout};

    fn present(n: usize) -> Vec<u8> {
        vec![1; n]
    }

    /// `encode_one` of each row, merged, matches `update` of those rows into one group.
    fn merged_equals_update(aggs: &[Agg], inputs: &[(Input<'_>, i8)], n: usize) {
        let rw = agg::row_words(aggs);
        let mut encoded = vec![0u64; rw];
        let mut encoded_table = vec![0u64; rw];
        let mut arena = crate::sketch::Arena::new(1).unwrap();
        for i in 0..n {
            encode_one(aggs, inputs, i, &mut encoded).unwrap();
            agg::merge_row(aggs, &mut encoded_table, &mut arena, &encoded, &[]).unwrap();
        }
        let mut updated = vec![0u64; rw];
        let mut columns = Columns::of_rows(&Layout::new(aggs, &[]), &updated, rw);
        columns.update(&vec![0u32; n], inputs).unwrap();
        columns.rows(&mut updated, rw);
        assert_eq!(encoded_table, updated, "{aggs:?}");
    }

    #[test]
    fn count_star_is_one() {
        let mut dest = [0u64; 1];
        encode_one(&[Agg::Count], &[(Input::Rows, 0)], 0, &mut dest).unwrap();
        assert_eq!(dest, [1]);
    }

    #[test]
    fn count_skips_nulls() {
        let present = [1u8, 0, 1];
        let mut dest = [0u64; 1];
        encode_one(
            &[Agg::Count],
            &[(Input::Present(&present), 0)],
            1,
            &mut dest,
        )
        .unwrap();
        assert_eq!(dest, [0]);
        encode_one(
            &[Agg::Count],
            &[(Input::Present(&present), 0)],
            0,
            &mut dest,
        )
        .unwrap();
        assert_eq!(dest, [1]);
    }

    #[test]
    fn sum_min_max_hold_the_value_and_a_valid_count() {
        let values = [7i64, -3, 4];
        let present = present(3);
        let inputs = [(
            Input::Int {
                values: IntRows::I64(&values),
                present: &present,
            },
            2i8,
        )];
        let mut dest = [0u64; 3];
        encode_one(&[Agg::SumInt], &inputs, 0, &mut dest).unwrap();
        assert_eq!(
            agg::read(Agg::SumInt, &dest),
            State::Int { count: 1, value: 9 }
        );
        encode_one(&[Agg::MinInt], &inputs, 1, &mut dest).unwrap();
        assert_eq!(
            agg::read(Agg::MinInt, &dest),
            State::Int {
                count: 1,
                value: -1
            }
        );
        encode_one(&[Agg::MaxInt], &inputs, 2, &mut dest).unwrap();
        assert_eq!(
            agg::read(Agg::MaxInt, &dest),
            State::Int { count: 1, value: 6 }
        );
    }

    #[test]
    fn null_sum_is_empty() {
        let values = [9i64];
        let present = [0u8];
        let mut dest = [7u64, 7, 7];
        encode_one(
            &[Agg::SumInt],
            &[(
                Input::Int {
                    values: IntRows::I64(&values),
                    present: &present,
                },
                0,
            )],
            0,
            &mut dest,
        )
        .unwrap();
        assert_eq!(dest[0], 0);
    }

    #[test]
    fn dictionary_entries_are_looked_up() {
        let ids = [1u32, 0];
        // INT32 entries 10 and 20, as their page holds them.
        let entries: Vec<u8> = [10i32, 20].iter().flat_map(|v| v.to_le_bytes()).collect();
        let present = present(2);
        let mut dest = [0u64; 3];
        encode_one(
            &[Agg::SumInt],
            &[(
                Input::IntDict {
                    ids: &ids,
                    entries: agg::IntEntries::Int32(&entries),
                    present: &present,
                },
                0,
            )],
            0,
            &mut dest,
        )
        .unwrap();
        assert_eq!(
            agg::read(Agg::SumInt, &dest),
            State::Int {
                count: 1,
                value: 20
            }
        );
    }

    #[test]
    fn sketches_are_refused() {
        let mut dest = [0u64; 2];
        assert_eq!(
            encode_one(&[Agg::Sketch], &[(Input::Rows, 0)], 0, &mut dest),
            Err(AggError::Mismatch)
        );
    }

    #[test]
    fn one_row_partials_merge_to_what_update_accumulates() {
        let values = [1i64, 2, 3, 4];
        let present = [1u8, 0, 1, 1];
        let floats = [1.0, 2.0, 3.0, 4.0];
        let ints = Input::Int {
            values: IntRows::I64(&values),
            present: &present,
        };
        let fs = Input::Float {
            values: FloatRows::F64(&floats),
            present: &present,
        };
        merged_equals_update(
            &[Agg::Count, Agg::SumInt, Agg::MinFloat],
            &[(Input::Rows, 0), (ints, 3), (fs, -1)],
            4,
        );
        merged_equals_update(&[Agg::Count], &[(Input::Present(&present), 0)], 4);
    }
}
