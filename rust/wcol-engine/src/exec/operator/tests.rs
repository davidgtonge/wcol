//! Lent items read and copy like owned ones.

use std::sync::Arc;

use super::*;
use crate::exec::runtime::wcol_stream::drive_operator;
use crate::ir::{CatalogColumn, ColumnKind};
use crate::ops::sort::RowSortKey;
use crate::ops::{FilterOp, LimitOp, ProjectOp, SortOp, TopKOp};
use crate::program::types::{CmpOp, Compare, Literal, Predicate};
use crate::stream::{DictEntries, DictionaryValues};

fn dictionary() -> DictionaryValues {
    DictionaryValues {
        scope: 7,
        column: 2,
        entries: DictEntries::Bytes {
            offsets: Arc::new(vec![0, 1, 3, 6]),
            bytes: Arc::new(b"abbccc".to_vec()),
        },
    }
}

/// Five rows of every column kind, with NULLs.
fn sample(dictionary: &DictionaryValues) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.set_scope(7);
    batch.push_i64_column(0, vec![1, 5, 2, 7, 3], vec![1; 5]);
    batch.push_f64_column(1, vec![0.5, 1.5, 0.0, 3.5, 4.5], vec![1, 1, 0, 1, 1]);
    batch.push_dict_id_column(
        2,
        vec![0, 2, 1, 0, 2],
        vec![1, 1, 1, 0, 1],
        dictionary.clone(),
    );
    batch.push_utf8_column(
        3,
        vec![0, 1, 3, 3, 6, 7],
        b"xyyzzzw".to_vec(),
        vec![1, 1, 0, 1, 1],
    );
    batch.set_row_count(5).unwrap();
    batch
}

fn mask(rows: usize, selected: &[usize]) -> SelectionMask {
    let mut mask = SelectionMask::with_rows(rows);
    for &row in selected {
        mask.set_selected(row, true);
    }
    mask
}

fn assert_same_rows(got: &OwnedWcolBatch, want: &OwnedWcolBatch) {
    let (mut a, mut b) = (Vec::new(), Vec::new());
    let (got_view, want_view) = (got.view_with(&mut a), want.view_with(&mut b));
    assert_eq!(got_view, want_view);
    assert_eq!(got.selection_mask(), want.selection_mask());
}

/// The caches tell dictionaries apart by pointer, so a copy must share column 2's.
fn assert_shares(batch: &OwnedWcolBatch, dictionary: &DictionaryValues) {
    let mut columns = Vec::new();
    let WcolColumn::DictId {
        dictionary: got, ..
    } = batch.view_with(&mut columns).columns[2]
    else {
        panic!("column 2 is dictionary ids");
    };
    let (DictEntries::Bytes { offsets: a, .. }, DictEntries::Bytes { offsets: b, .. }) =
        (&got.entries, &dictionary.entries)
    else {
        panic!("byte-array dictionary");
    };
    assert!(Arc::ptr_eq(a, b));
}

#[test]
fn into_owned_copies_a_lent_items_selected_rows() {
    let dictionary = dictionary();
    let batch = sample(&dictionary);
    let mut columns = Vec::new();
    let rows = batch.view_with(&mut columns);

    let lent = WcolStreamItem::Lent {
        rows,
        selection: Some(mask(5, &[1, 3, 4])),
    };
    let mut want = OwnedWcolBatch::empty();
    want.set_scope(7);
    want.push_i64_column(0, vec![5, 7, 3], vec![1; 3]);
    want.push_f64_column(1, vec![1.5, 3.5, 4.5], vec![1; 3]);
    want.push_dict_id_column(2, vec![2, 0, 2], vec![1, 0, 1], dictionary.clone());
    want.push_utf8_column(3, vec![0, 2, 5, 6], b"yyzzzw".to_vec(), vec![1; 3]);
    want.set_row_count(3).unwrap();
    let got = lent.into_owned().unwrap();
    assert_same_rows(&got, &want);
    assert_shares(&got, &dictionary);

    let all = WcolStreamItem::Lent {
        rows,
        selection: None,
    };
    let all = all.into_owned().unwrap();
    assert_same_rows(&all, &batch);
    assert_shares(&all, &dictionary);

    let none = WcolStreamItem::Lent {
        rows,
        selection: Some(mask(5, &[])),
    };
    let none = none.into_owned().unwrap();
    assert_eq!(none.row_count(), 0);
    let mut none_columns = Vec::new();
    assert_eq!(none.view_with(&mut none_columns).columns.len(), 4);
}

fn filter() -> Box<dyn Operator> {
    let catalog = [CatalogColumn {
        name: "a".into(),
        kind: ColumnKind::Number,
        physical: 0,
        type_length: 0,
        max_def: 0,
        max_rep: 0,
    }];
    let predicate = Predicate::Compare(Compare {
        column: 0,
        op: CmpOp::Gt,
        value: Literal::Int(2),
    });
    Box::new(FilterOp::from_predicates(&[predicate], &catalog).unwrap())
}

fn by_first(descending: bool) -> Vec<RowSortKey> {
    vec![RowSortKey {
        column: 0,
        descending,
        nulls_first: false,
    }]
}

type Chain = Vec<Box<dyn Operator>>;

/// Each keeper and reader after a filter, as a row fragment runs them, and the first column
/// of the rows it gives. The filter passes rows 1, 3 and 4: 5, 7 and 3.
fn chains() -> Vec<(Chain, Vec<i64>)> {
    vec![
        (vec![filter()], vec![5, 7, 3]),
        (
            vec![
                filter(),
                Box::new(ProjectOp::from_columns(vec![3, 0, 2]).unwrap()),
            ],
            vec![5, 7, 3],
        ),
        (vec![filter(), Box::new(LimitOp::new(1, Some(1)))], vec![7]),
        (
            vec![filter(), Box::new(SortOp::with_keys(by_first(true)))],
            vec![7, 5, 3],
        ),
        (
            vec![filter(), Box::new(TopKOp::new(by_first(false), 2))],
            vec![3, 5],
        ),
    ]
}

fn run(chain: &mut [Box<dyn Operator>], item: WcolStreamItem<'_>) -> Vec<OwnedWcolBatch> {
    let mut items = vec![item];
    for op in chain {
        items = drive_operator(op.as_mut(), items, true).unwrap();
    }
    items
        .into_iter()
        .map(|item| item.into_owned().unwrap())
        .collect()
}

#[test]
fn lent_and_owned_items_give_the_same_rows() {
    let dictionary = dictionary();
    let batch = sample(&dictionary);
    let mut columns = Vec::new();
    let rows = batch.view_with(&mut columns);
    for (k, ((mut owned_chain, first), (mut lent_chain, _))) in
        chains().into_iter().zip(chains()).enumerate()
    {
        let owned = run(
            &mut owned_chain,
            WcolStreamItem::from_row_batch(sample(&dictionary)),
        );
        let lent = run(
            &mut lent_chain,
            WcolStreamItem::Lent {
                rows,
                selection: None,
            },
        );
        assert_eq!(owned.len(), 1, "chain {k}");
        assert_eq!(lent.len(), 1, "chain {k}");
        let mut owned_rows = Vec::new();
        let mut lent_rows = Vec::new();
        let (want, got) = (&owned[0], &lent[0]);
        // A lent item's copy is compacted; an owned item keeps its mask. Compare the rows the
        // two select.
        let want =
            OwnedWcolBatch::from_view(&want.view_with(&mut owned_rows), want.selection_mask())
                .unwrap();
        let got = OwnedWcolBatch::from_view(&got.view_with(&mut lent_rows), got.selection_mask())
            .unwrap();
        assert_same_rows(&got, &want);
        let mut columns = Vec::new();
        let (values, _) = got.view_with(&mut columns).slot_i64(0).unwrap();
        assert_eq!(values, first, "chain {k}");
    }
}
