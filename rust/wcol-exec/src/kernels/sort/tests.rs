use super::RowSortKey;
use super::*;
use std::collections::HashSet;
use std::sync::Arc;
use wcol_data::error::ErrorClass;
use wcol_data::float_key::float_key;
use wcol_data::utf8_span;
use wcol_data::OwnedColumn;

fn i64_batch(ids: &[i64], keys: &[Option<i64>]) -> OwnedWcolBatch {
    let mut columns = vec![OwnedColumn::i64(0, ids.to_vec(), vec![1; ids.len()])];
    let mut values = Vec::new();
    let mut present = Vec::new();
    for key in keys {
        match key {
            Some(v) => {
                values.push(*v);
                present.push(1);
            }
            None => {
                values.push(0);
                present.push(0);
            }
        }
    }
    columns.push(OwnedColumn::i64(1, values, present));
    OwnedWcolBatch::of_columns(columns).unwrap()
}

fn utf8_batch(ids: &[i64], keys: &[Option<&[u8]>]) -> OwnedWcolBatch {
    let mut columns = vec![OwnedColumn::i64(0, ids.to_vec(), vec![1; ids.len()])];
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    let mut present = Vec::new();
    for key in keys {
        match key {
            Some(value) => {
                bytes.extend_from_slice(value);
                present.push(1);
            }
            None => present.push(0),
        }
        offsets.push(bytes.len() as u32);
    }
    columns.push(OwnedColumn::utf8(1, offsets, bytes, present));
    OwnedWcolBatch::of_columns(columns).unwrap()
}

fn ids_of(batch: &OwnedWcolBatch) -> Vec<i64> {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    match view.columns[0] {
        WcolColumn::I64 { values, .. } => values.iter().collect(),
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
                    order: KeyOrder {
                        descending: desc,
                        nulls_first,
                    },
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
                    order: KeyOrder {
                        descending: desc,
                        nulls_first,
                    },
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

/// Rows tied on some keys and not on others, on all of them too: they go by each key in turn, as
/// where whole rows are compared, and those tied on all stay as they came.
#[test]
fn rows_sort_by_each_key_in_turn() {
    let rows = 500;
    let values = |of: i64| (0..rows).map(move |row: i64| (row * row * 7 + row * 13) % 1009 % of);
    let whole = vec![1; rows as usize];
    let gaps: Vec<u8> = values(3).map(|value| u8::from(value != 0)).collect();
    let text = |value: i64| ["", "a", "ab", "b"][value as usize].as_bytes();
    let (mut offsets, mut bytes) = (vec![0], Vec::new());
    for value in values(4) {
        bytes.extend_from_slice(text(value));
        offsets.push(bytes.len() as u32);
    }
    let floats = values(5).map(|value| [0.0, -0.0, f64::NAN, -1.5, 2.0][value as usize]);
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, values(6).map(|value| value - 3).collect(), whole.clone()),
        OwnedColumn::i64(1, values(7).collect(), gaps),
        OwnedColumn::f64(2, floats.collect(), whole.clone()),
        OwnedColumn::utf8(3, offsets, bytes, whole),
    ])
    .unwrap();
    let columns = GatheredRows::gather(vec![batch], &[]).unwrap().columns;
    for places in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 0, 3, 2]] {
        for bits in 0..16_usize {
            let keys: Vec<(usize, RowSortKey)> = (places.iter().enumerate())
                .map(|(at, &column)| {
                    let order = KeyOrder {
                        descending: bits >> at & 1 != 0,
                        nulls_first: bits >> (3 - at) & 1 != 0,
                    };
                    (column as usize, RowSortKey { column, order })
                })
                .collect();
            for keys in [&keys[..2], &keys[..]] {
                let mut order: Vec<usize> = (0..rows as usize).rev().collect();
                let mut expect = order.clone();
                order_rows(&mut order, &columns, keys);
                expect.sort_by(|&a, &b| cmp_rows(&columns, keys, a, b));
                assert_eq!(order, expect, "{keys:?}");
            }
        }
    }
}

#[test]
fn dictionary_ids_sort_as_their_values_across_scopes() {
    let mut left = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, vec![0, 1], vec![1, 1]),
        OwnedColumn::dict_id(
            1,
            vec![0, 1],
            vec![1, 1],
            wcol_data::DictEntries::Bytes {
                ends: Arc::from(vec![1, 2]),
                bytes: Arc::from(b"ba".to_vec()),
            },
        ),
    ])
    .unwrap();
    left.set_scope(1);
    let mut right = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, vec![2], vec![1]),
        OwnedColumn::dict_id(
            1,
            vec![0],
            vec![1],
            wcol_data::DictEntries::Bytes {
                ends: Arc::from(vec![1]),
                bytes: Arc::from(b"a".to_vec()),
            },
        ),
    ])
    .unwrap();
    right.set_scope(2);
    let sorted = sort_rows(
        &[left, right],
        &[RowSortKey {
            column: 1,
            order: KeyOrder::ASCENDING,
        }],
    )
    .unwrap();
    // values are "b", "a", "a" so ids 1 then 2 then 0 (stable between the two "a"?
    // left row 1 is "a" (id 1), right row is "a". Input order: row0 "b", row1 "a", row2 "a".
    assert_eq!(ids_of(&sorted), vec![1, 2, 0]);
}

#[test]
fn float_nan_and_signed_zero_follow_float_key() {
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, vec![0, 1, 2, 3], vec![1; 4]),
        OwnedColumn::f64(1, vec![-0.0, f64::NAN, 1.0, 0.0], vec![1, 1, 1, 1]),
    ])
    .unwrap();
    let sorted = sort_rows(
        &[batch],
        &[RowSortKey {
            column: 1,
            order: KeyOrder::ASCENDING,
        }],
    )
    .unwrap();
    let got = ids_of(&sorted);
    assert_eq!(float_key(-0.0), float_key(0.0));
    assert_eq!(&got[..2], &[0, 3]);
    assert_eq!(got[3], 1);
}

/// `batches`' rows by column 1, the plan's integer sum, as one batch.
fn sorted_by_sum(batches: &[OwnedWcolBatch]) -> OwnedWcolBatch {
    let mut rows = GatheredRows::gather(batches.to_vec(), &[1]).unwrap();
    rows.sort(&[RowSortKey {
        column: 1,
        order: KeyOrder::ASCENDING,
    }])
    .unwrap();
    rows.next_batch(usize::MAX).unwrap().unwrap()
}

#[test]
fn sums_past_i64_sort_as_integers_across_tasks_batches() {
    let big = i128::from(i64::MAX) * 3;
    let past: Vec<u8> = big.to_string().into_bytes();
    let negative: Vec<u8> = (-big).to_string().into_bytes();
    // One task's sums fit i64; another's outgrew it and are decimal text.
    let batches = [
        i64_batch(&[0, 1], &[Some(9), Some(-5)]),
        utf8_batch(&[2, 3, 4], &[Some(&past), None, Some(&negative)]),
        i64_batch(&[5], &[Some(10)]),
    ];
    let sorted = sorted_by_sum(&batches);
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

    // A single batch of text sums sorts numerically too.
    let text = [utf8_batch(
        &[0, 1, 2],
        &[Some(b"9"), Some(&past), Some(b"10")],
    )];
    assert_eq!(ids_of(&sorted_by_sum(&text)), vec![0, 2, 1]);
    // Sums that all fit `i64` after all are integers again.
    let fit = [
        utf8_batch(&[0, 1], &[Some(b"9"), Some(b"-10")]),
        i64_batch(&[2], &[Some(7)]),
    ];
    let sorted = sorted_by_sum(&fit);
    assert_eq!(ids_of(&sorted), vec![1, 2, 0]);
    let mut buf = Vec::new();
    assert!(matches!(
        sorted.view_with(&mut buf).columns[1],
        WcolColumn::I64 { .. }
    ));
}

/// Only the plan says a column is a sum: one that is integers in one batch and text in another
/// without its word is no column, and a sum's text is an integer's.
#[test]
fn a_column_of_two_types_is_an_error_unless_the_plan_says_it_is_a_sum() {
    let key = RowSortKey {
        column: 1,
        order: KeyOrder::ASCENDING,
    };
    let mixed = [
        i64_batch(&[0], &[Some(9)]),
        utf8_batch(&[1], &[Some(b"10")]),
    ];
    let err = sort_rows(&mixed, &[key]).err().unwrap();
    assert_eq!(
        (err.class(), err.as_str()),
        (ErrorClass::Bug, "sort column changed type")
    );
    let text = [utf8_batch(&[0, 1], &[Some(b"9"), Some(b"010")])];
    let err = GatheredRows::gather(text.to_vec(), &[1]).err().unwrap();
    assert_eq!(
        (err.class(), err.as_str()),
        (ErrorClass::Bug, "sort column changed type")
    );
}

/// Column `slot` of `batch`, text, null as `None`.
fn texts_of(batch: &OwnedWcolBatch, slot: usize) -> Vec<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    let view = batch.view_with(&mut buf);
    let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        present,
        ..
    } = &view.columns[slot]
    else {
        panic!("text");
    };
    (0..view.row_count)
        .map(|row| (present[row] != 0).then(|| utf8_span(offsets, *lengths, bytes, row).to_vec()))
        .collect()
}

/// The rows `ids` names of `batches`, joined by column 0, as one batch.
fn rows_by_id(batches: &[OwnedWcolBatch], ids: &[i64]) -> WcolResult<OwnedWcolBatch> {
    let mut rows = GatheredRows::by_id(batches.to_vec(), 0, ids)?;
    Ok(rows.next_batch(usize::MAX)?.unwrap_or_default())
}

#[test]
fn rows_by_id_joins_column_groups_in_the_given_order() {
    // Group (id, 1) over two batches, its text plain; group (id, 2) in one, its text a
    // dictionary's.
    let first = utf8_batch(&[2, 1], &[Some(b"two"), Some(b"one")]);
    let second = utf8_batch(&[3], &[None]);
    let other = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, vec![3, 1, 2], vec![1; 3]),
        OwnedColumn::dict_id(
            2,
            vec![0, 1, 0],
            vec![1; 3],
            wcol_data::DictEntries::Bytes {
                ends: Arc::from(vec![1, 2]),
                bytes: Arc::from(b"xy".to_vec()),
            },
        ),
    ])
    .unwrap();
    let joined = rows_by_id(&[first.clone(), other, second], &[3, 1, 2]).unwrap();
    assert_eq!(ids_of(&joined), vec![3, 1, 2]);
    let text = |value: &[u8]| Some(value.to_vec());
    assert_eq!(texts_of(&joined, 1), vec![None, text(b"one"), text(b"two")]);
    assert_eq!(
        texts_of(&joined, 2),
        vec![text(b"x"), text(b"y"), text(b"x")]
    );

    let error = |batches: &[OwnedWcolBatch], ids: &[i64]| match rows_by_id(batches, ids) {
        Ok(_) => panic!("{ids:?} joined"),
        Err(error) => error.to_string(),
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
    assert_eq!(rows_by_id(&[], &[]).unwrap().row_count(), 0);
}

/// Sorted rows leave in batches of at most the bytes asked for, at least a row each, and a
/// column with a sum past `i64` is text in every one of them.
#[test]
fn sorted_rows_leave_a_batch_at_a_time() {
    let past = (i128::from(i64::MAX) + 1).to_string();
    let batches = [
        i64_batch(&[0, 1, 2], &[Some(7), Some(5), None]),
        utf8_batch(&[3, 4], &[Some(past.as_bytes()), Some(b"6")]),
    ];
    let mut rows = GatheredRows::gather(batches.to_vec(), &[1]).unwrap();
    rows.sort(&[RowSortKey {
        column: 1,
        order: KeyOrder::ASCENDING,
    }])
    .unwrap();
    // A row takes 9 bytes of id and 17 of sum.
    let (mut ids, mut sums) = (Vec::new(), Vec::new());
    let mut sizes = Vec::new();
    while let Some(batch) = rows.next_batch(2 * (9 + 17)).unwrap() {
        sizes.push(batch.row_count());
        ids.extend(ids_of(&batch));
        sums.extend(texts_of(&batch, 1));
    }
    assert_eq!((sizes, ids), (vec![2, 2, 1], vec![1, 4, 0, 3, 2]));
    let text = |value: &str| Some(value.as_bytes().to_vec());
    assert_eq!(sums, [text("5"), text("6"), text("7"), text(&past), None]);

    let texts = [utf8_batch(
        &[0, 1, 2],
        &[Some(b"a long text"), Some(b"b"), Some(b"c")],
    )];
    let mut rows = GatheredRows::gather(texts.to_vec(), &[]).unwrap();
    let mut sizes = Vec::new();
    while let Some(batch) = rows.next_batch(2 * (9 + 5 + 1)).unwrap() {
        sizes.push(batch.row_count());
    }
    assert_eq!(sizes, [1, 2], "the long text leaves no room for another");
    let mut rows = GatheredRows::gather(texts.to_vec(), &[]).unwrap();
    assert_eq!(rows.next_batch(1).unwrap().unwrap().row_count(), 1);
}

/// Rows a window takes for one partition hash alike, whatever lies under a NULL and whichever
/// zero or NaN a float is, and other rows do not.
#[test]
fn rows_alike_on_their_columns_hash_alike() {
    let nan = f64::from_bits(f64::NAN.to_bits() | 1);
    let floats = [0.0, -0.0, f64::NAN, nan, 1.5, 7.0, 0.0];
    let present = [1, 1, 1, 1, 1, 0, 0];
    let mut batch = i64_batch(&[1; 7], &[Some(5); 7]);
    let texts: Vec<&[u8]> = vec![b"a", b"a", b"", b"", b"b", b"", b""];
    let offsets = texts.iter().scan(0, |end, text| {
        *end += text.len() as u32;
        Some(*end)
    });
    let offsets = std::iter::once(0).chain(offsets).collect();
    let more = vec![
        OwnedColumn::f64(9, floats.to_vec(), present.to_vec()),
        OwnedColumn::utf8(10, offsets, texts.concat(), present.to_vec()),
    ];
    batch
        .append_columns(OwnedWcolBatch::of_columns(more).unwrap())
        .unwrap();
    let rows = GatheredRows::gather(vec![batch], &[]).unwrap();
    for columns in [&[9][..], &[10], &[9, 10], &[10, 9]] {
        let hashes = rows.hashes(columns).unwrap();
        let groups = [hashes[0], hashes[2], hashes[4], hashes[5]];
        let alike = [0, 0, 1, 1, 2, 3, 3].map(|group: usize| groups[group]);
        assert_eq!(hashes, alike, "{columns:?}");
        assert_eq!(
            groups.iter().collect::<HashSet<_>>().len(),
            4,
            "{columns:?}"
        );
    }
    assert!(rows.hashes(&[11]).is_err(), "a column no row has");
}

/// Text past the 4 GiB a column's offsets reach is WCOL's limit on valid rows, refused and
/// not a bug: every offset a sort's rows or an aggregate's text gains is made by `text_end`.
#[test]
fn text_past_4_gib_is_refused() {
    let most = u32::MAX as usize;
    assert_eq!(text_end(most, "fits"), Ok(u32::MAX));
    for what in [
        "sort string offset overflow",
        "aggregate text exceeds 4 GiB",
    ] {
        let refused = text_end(most + 1, what).unwrap_err();
        assert_eq!(
            (refused.class(), refused.as_str()),
            (ErrorClass::Refused, what)
        );
    }
    // A megabyte row, named 4097 times: its copy is refused before it is made.
    let mut column = plain_col(0, Resolved::Bytes);
    push_bytes(&mut column, &vec![b'a'; 1 << 20], 1).unwrap();
    let order = vec![0; 4097];
    let refused = ordered(&[], &column, &order).err().unwrap();
    assert_eq!(refused.class(), ErrorClass::Refused);
    // A column of another type than its rows' is still a broken invariant.
    let mut numbers = plain_col(0, Resolved::I64);
    let bug = push_bytes(&mut numbers, b"a", 1).unwrap_err();
    assert_eq!(bug.class(), ErrorClass::Bug);
}

/// A table's text is text whatever it spells: digits order as bytes, as DuckDB orders a
/// VARCHAR, though one of them is past `i64`.
#[test]
fn text_that_spells_integers_sorts_as_bytes() {
    let ids: &[Option<&[u8]>] = &[Some(b"9"), Some(b"10"), Some(b"99999999999999999999")];
    let key = RowSortKey {
        column: 1,
        order: KeyOrder::ASCENDING,
    };
    let sorted = sort_rows(&[utf8_batch(&[0, 1, 2], ids)], &[key]).unwrap();
    assert_eq!(ids_of(&sorted), vec![1, 0, 2]);
}
