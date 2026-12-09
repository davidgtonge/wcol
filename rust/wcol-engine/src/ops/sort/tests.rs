use super::RowSortKey;
use super::*;
use crate::exec::operator::{Operator, OperatorIo, WcolStreamItem};
use crate::ops::query::float_key::float_key;
use crate::ops::topk::TopKOp;
use std::sync::Arc;

fn i64_batch(ids: &[i64], keys: &[Option<i64>]) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, ids.to_vec(), vec![1; ids.len()]);
    let mut values = Vec::new();
    let mut nulls = Vec::new();
    for key in keys {
        match key {
            Some(v) => {
                values.push(*v);
                nulls.push(1);
            }
            None => {
                values.push(0);
                nulls.push(0);
            }
        }
    }
    batch.push_i64_column(1, values, nulls);
    batch.set_row_count(ids.len()).unwrap();
    batch
}

fn utf8_batch(ids: &[i64], keys: &[Option<&[u8]>]) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, ids.to_vec(), vec![1; ids.len()]);
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    let mut nulls = Vec::new();
    for key in keys {
        match key {
            Some(value) => {
                bytes.extend_from_slice(value);
                nulls.push(1);
            }
            None => nulls.push(0),
        }
        offsets.push(bytes.len() as u32);
    }
    batch.push_utf8_column(1, offsets, bytes, nulls);
    batch.set_row_count(ids.len()).unwrap();
    batch
}

fn ids_of(batch: &OwnedWcolBatch) -> Vec<i64> {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    match view.columns[0] {
        WcolColumn::I64 { values, .. } => values.to_vec(),
        _ => panic!("id"),
    }
}

fn reference_order<T: Ord>(keys: &[Option<T>], desc: bool, nulls_first: bool) -> Vec<usize> {
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by(|&a, &b| match (&keys[a], &keys[b]) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            let ord = x.cmp(y);
            if desc {
                ord.reverse()
            } else {
                ord
            }
        }
    });
    order
}

#[test]
fn integer_and_string_order_matches_a_reference_sort() {
    let ints = [
        Some(3i64),
        None,
        Some(-1),
        Some(3),
        Some(i64::MIN),
        None,
        Some(0),
    ];
    for desc in [false, true] {
        for nulls_first in [false, true] {
            let batch = i64_batch(&[0, 1, 2, 3, 4, 5, 6], &ints);
            let sorted = sort_rows(
                &[batch],
                &[RowSortKey {
                    column: 1,
                    descending: desc,
                    nulls_first,
                }],
            )
            .unwrap();
            let expect: Vec<i64> = reference_order(&ints, desc, nulls_first)
                .into_iter()
                .map(|row| row as i64)
                .collect();
            assert_eq!(
                ids_of(&sorted),
                expect,
                "desc={desc} nulls_first={nulls_first}"
            );
        }
    }
    let texts: Vec<Option<&[u8]>> = vec![
        Some(b"b"),
        Some("é".as_bytes()),
        None,
        Some(b""),
        Some(b"a"),
        Some("你好".as_bytes()),
        Some(b"b"),
    ];
    for desc in [false, true] {
        for nulls_first in [false, true] {
            let batch = utf8_batch(&[0, 1, 2, 3, 4, 5, 6], &texts);
            let sorted = sort_rows(
                &[batch],
                &[RowSortKey {
                    column: 1,
                    descending: desc,
                    nulls_first,
                }],
            )
            .unwrap();
            let expect: Vec<i64> = reference_order(&texts, desc, nulls_first)
                .into_iter()
                .map(|row| row as i64)
                .collect();
            assert_eq!(
                ids_of(&sorted),
                expect,
                "text desc={desc} nulls_first={nulls_first}"
            );
        }
    }
}

#[test]
fn dictionary_ids_sort_as_their_values_across_scopes() {
    let mut left = OwnedWcolBatch::empty();
    left.set_scope(1);
    left.push_i64_column(0, vec![0, 1], vec![1, 1]);
    left.push_dict_id_column(
        1,
        vec![0, 1],
        vec![1, 1],
        crate::stream::DictionaryValues {
            scope: 1,
            column: 1,
            entries: crate::stream::DictEntries::Bytes {
                offsets: Arc::from(vec![0, 1, 2]),
                bytes: Arc::from(b"ba".to_vec()),
            },
        },
    );
    left.set_row_count(2).unwrap();
    let mut right = OwnedWcolBatch::empty();
    right.set_scope(2);
    right.push_i64_column(0, vec![2], vec![1]);
    right.push_dict_id_column(
        1,
        vec![0],
        vec![1],
        crate::stream::DictionaryValues {
            scope: 2,
            column: 1,
            entries: crate::stream::DictEntries::Bytes {
                offsets: Arc::from(vec![0, 1]),
                bytes: Arc::from(b"a".to_vec()),
            },
        },
    );
    right.set_row_count(1).unwrap();
    let sorted = sort_rows(
        &[left, right],
        &[RowSortKey {
            column: 1,
            descending: false,
            nulls_first: false,
        }],
    )
    .unwrap();
    // values are "b", "a", "a" so ids 1 then 2 then 0 (stable between the two "a"?
    // left row 1 is "a" (id 1), right row is "a". Input order: row0 "b", row1 "a", row2 "a".
    assert_eq!(ids_of(&sorted), vec![1, 2, 0]);
}

#[test]
fn float_nan_and_signed_zero_follow_float_key() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![0, 1, 2, 3], vec![1; 4]);
    batch.push_f64_column(1, vec![-0.0, f64::NAN, 1.0, 0.0], vec![1, 1, 1, 1]);
    batch.set_row_count(4).unwrap();
    let sorted = sort_row_batches(
        &[batch],
        &[RowSortKey {
            column: 1,
            descending: false,
            nulls_first: false,
        }],
    )
    .unwrap();
    let got = ids_of(&sorted);
    assert_eq!(float_key(-0.0), float_key(0.0));
    assert_eq!(&got[..2], &[0, 3]);
    assert_eq!(got[3], 1);
}

#[test]
fn sort_budget_trips_before_the_rows_are_kept() {
    let batch = i64_batch(&[1, 2, 3, 4], &[Some(1), Some(2), Some(3), Some(4)]);
    let mut op = SortOp::with_budget(
        vec![RowSortKey {
            column: 1,
            descending: false,
            nulls_first: false,
        }],
        8,
    );
    let mut slot = Some(WcolStreamItem::from_row_batch(batch));
    let mut output = None;
    let mut written = 0usize;
    let err = op
        .poll(&mut OperatorIo {
            input: None,
            input_slot: Some(&mut slot),
            input_eof: false,
            output: &mut output,
            host_bytes: None,
            output_port: None,
            bytes_written: &mut written,
        })
        .unwrap_err();
    assert!(err.contains(SORT_TOO_LARGE), "{err}");
}

#[test]
fn topk_matches_sort_then_limit_for_every_n() {
    let keys = [Some(5i64), None, Some(1), Some(5), Some(-2), Some(1), None];
    let batch = i64_batch(&[0, 1, 2, 3, 4, 5, 6], &keys);
    let sorted = sort_rows(
        std::slice::from_ref(&batch),
        &[RowSortKey {
            column: 1,
            descending: true,
            nulls_first: false,
        }],
    )
    .unwrap();
    let sorted_ids = ids_of(&sorted);
    for n in 0..=keys.len() {
        let top = TopKOp::take(
            vec![RowSortKey {
                column: 1,
                descending: true,
                nulls_first: false,
            }],
            n,
            std::slice::from_ref(&batch),
        )
        .unwrap();
        assert_eq!(ids_of(&top), sorted_ids[..n]);
    }
}

#[test]
fn sums_past_i64_sort_as_integers_across_reducer_batches() {
    let big = i128::from(i64::MAX) * 3;
    let past: Vec<u8> = big.to_string().into_bytes();
    let negative: Vec<u8> = (-big).to_string().into_bytes();
    // One reducer's sums fit i64; another's outgrew it and are decimal text.
    let batches = [
        i64_batch(&[0, 1], &[Some(9), Some(-5)]),
        utf8_batch(&[2, 3, 4], &[Some(&past), None, Some(&negative)]),
        i64_batch(&[5], &[Some(10)]),
    ];
    let key = RowSortKey {
        column: 1,
        descending: false,
        nulls_first: false,
    };
    let sorted = sort_rows(&batches, &[key]).unwrap();
    assert_eq!(ids_of(&sorted), vec![4, 1, 0, 5, 2, 3]);
    let mut buf = Vec::new();
    let view = sorted.view_with(&mut buf);
    let WcolColumn::Utf8 {
        lengths: None,
        offsets,
        bytes,
        ..
    } = view.columns[1]
    else {
        panic!("a sum past i64 stays exact text");
    };
    assert_eq!(&bytes[offsets[3] as usize..offsets[4] as usize], b"10");

    // A single batch of text sums sorts numerically too once one is past i64...
    let text = [utf8_batch(
        &[0, 1, 2],
        &[Some(b"9"), Some(&past), Some(b"10")],
    )];
    assert_eq!(ids_of(&sort_rows(&text, &[key]).unwrap()), vec![0, 2, 1]);
    // ...but ordinary text, digits or not, keeps byte order.
    let text = [utf8_batch(
        &[0, 1, 2],
        &[Some(b"9"), Some(b"010"), Some(b"10")],
    )];
    assert_eq!(ids_of(&sort_rows(&text, &[key]).unwrap()), vec![1, 2, 0]);
}

/// Column `slot` of `batch`, text, null as `None`.
fn texts_of(batch: &OwnedWcolBatch, slot: usize) -> Vec<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = &view.columns[slot]
    else {
        panic!("text");
    };
    (0..view.row_count)
        .map(|row| (nulls[row] != 0).then(|| utf8_span(offsets, *lengths, bytes, row).to_vec()))
        .collect()
}

#[test]
fn rows_by_id_joins_column_groups_in_the_given_order() {
    // Group (id, 1) over two batches, its text plain; group (id, 2) in one, its text a
    // dictionary's, and its last row, a repeat of id 1, not selected.
    let first = utf8_batch(&[2, 1], &[Some(b"two"), Some(b"one")]);
    let second = utf8_batch(&[3], &[None]);
    let mut other = OwnedWcolBatch::empty();
    other.push_i64_column(0, vec![3, 1, 2, 1], vec![1; 4]);
    other.push_dict_id_column(
        2,
        vec![0, 1, 0, 1],
        vec![1; 4],
        crate::stream::DictionaryValues {
            scope: 0,
            column: 2,
            entries: crate::stream::DictEntries::Bytes {
                offsets: Arc::from(vec![0, 1, 2]),
                bytes: Arc::from(b"xy".to_vec()),
            },
        },
    );
    other.set_row_count(4).unwrap();
    let mut mask = SelectionMask::with_rows(4);
    (0..3).for_each(|row| mask.set_selected(row, true));
    other.set_selection_mask(mask);
    let joined = rows_by_id(&[first.clone(), other, second], 0, &[3, 1, 2]).unwrap();
    assert_eq!(ids_of(&joined), vec![3, 1, 2]);
    let text = |value: &[u8]| Some(value.to_vec());
    assert_eq!(texts_of(&joined, 1), vec![None, text(b"one"), text(b"two")]);
    assert_eq!(
        texts_of(&joined, 2),
        vec![text(b"x"), text(b"y"), text(b"x")]
    );

    let error = |batches: &[OwnedWcolBatch], ids: &[i64]| match rows_by_id(batches, 0, ids) {
        Ok(_) => panic!("{ids:?} joined"),
        Err(error) => error,
    };
    assert_eq!(
        error(std::slice::from_ref(&first), &[5]),
        "row 5 was not read back"
    );
    assert_eq!(
        error(&[first.clone(), first.clone()], &[1]),
        "row 2 was read back twice"
    );
    assert_eq!(error(&[], &[1]), "none of 1 rows were read back");
    assert_eq!(rows_by_id(&[], 0, &[]).unwrap().row_count(), 0);
}
