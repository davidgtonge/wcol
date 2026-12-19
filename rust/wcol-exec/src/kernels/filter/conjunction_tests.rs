use super::*;
use wcol_data::catalog::ColumnKind;
use wcol_data::{IntValues, OwnedWcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

fn selected_rows(mask: &SelectionMask) -> Vec<usize> {
    (0..mask.rows())
        .filter(|&row| mask.is_selected(row))
        .collect()
}

fn text_col(name: &str) -> CatalogColumn {
    CatalogColumn {
        name: name.into(),
        kind: ColumnKind::Text,
        physical: 6,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

fn utf8(values: &[&str]) -> (Vec<u32>, Vec<u8>, Vec<u8>) {
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for value in values {
        bytes.extend(value.as_bytes());
        offsets.push(bytes.len() as u32);
    }
    (offsets, bytes, vec![1; values.len()])
}

#[test]
fn conjunction_keeps_rows_that_survive_the_cheaper_compare() {
    let catalog = vec![text_col("Title"), text_col("URL"), text_col("SearchPhrase")];
    let mut filter = BatchFilter::from_predicates(
        &[
            Predicate::Like {
                column: 0,
                pattern: "%Google%".into(),
                negated: false,
            },
            Predicate::Like {
                column: 1,
                pattern: "%.google.%".into(),
                negated: true,
            },
            Predicate::Compare {
                column: 2,
                op: CmpOp::NotEq,
                value: Literal::Text(String::new()),
            },
        ],
        &catalog,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        filter.filters[0],
        Filter {
            pred: wcol_predicate::CompiledPredicate::Text(wcol_predicate::TextPred::Empty(false)),
            ..
        }
    ));
    let (title_off, title_bytes, title_nulls) =
        utf8(&["Google", "Google", "Other", "Google", "Google"]);
    let (url_off, url_bytes, url_nulls) = utf8(&[
        "http://example.com",
        "http://www.google.com/a",
        "http://example.com",
        "http://example.com",
        "http://example.com",
    ]);
    let (phrase_off, phrase_bytes, phrase_nulls) = utf8(&["hi", "hi", "hi", "", "hi"]);
    let mut batch = OwnedWcolBatch::empty();
    batch.push_utf8_column(0, title_off, title_bytes, title_nulls);
    batch.push_utf8_column(1, url_off, url_bytes, url_nulls);
    batch.push_utf8_column(2, phrase_off, phrase_bytes, phrase_nulls);
    batch.set_row_count(5).unwrap();
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    let selected = filter.selection(&view).unwrap();
    let hits = selected_rows(&selected);
    assert_eq!(hits, vec![0, 4]);
}

#[test]
fn and_words_keeps_already_cleared_bits() {
    let catalog = vec![text_col("Title")];
    let mut filter = BatchFilter::from_predicates(
        &[Predicate::Compare {
            column: 0,
            op: CmpOp::Eq,
            value: Literal::Text("Google".into()),
        }],
        &catalog,
    )
    .unwrap()
    .unwrap();
    let (off, bytes, nulls) = utf8(&["Google", "Other", "Google"]);
    let mut batch = OwnedWcolBatch::empty();
    batch.push_utf8_column(0, off, bytes, nulls);
    batch.set_row_count(3).unwrap();
    let mut columns = Vec::new();
    let view = batch.view_with(&mut columns);
    let fused = vec![0b001u32];
    let selected = filter.and_words(&view, &fused).unwrap();
    let hits = selected_rows(&selected);
    assert_eq!(hits, vec![0]);
}

/// Each row group brings a new dictionary: a filter must test the dictionary it is given, not
/// a table cached for another row group's.
#[test]
fn each_row_groups_dictionary_is_tested_afresh() {
    use wcol_data::{DictEntries, DictionaryValues};
    let number = CatalogColumn {
        name: "d".into(),
        kind: ColumnKind::Number,
        physical: 1,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    let mut filter = BatchFilter::from_predicates(
        &[Predicate::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: Literal::Int(3),
        }],
        &[number],
    )
    .unwrap()
    .unwrap();
    for scope in 0..64u32 {
        // Even row groups hold small values, odd ones large: the same ids pass or fail.
        let base = if scope % 2 == 0 { 0 } else { 46 };
        let entries = DictEntries::int64(&(base..base + 4).collect::<Vec<i64>>());
        let mut batch = OwnedWcolBatch::empty();
        batch.push_dict_id_column(
            0,
            vec![0, 1, 2, 3],
            vec![1; 4],
            DictionaryValues {
                scope,
                column: 0,
                entries,
            },
        );
        batch.set_row_count(4).unwrap();
        let mut columns = Vec::new();
        let selected = filter.selection(&batch.view_with(&mut columns)).unwrap();
        let hits = selected_rows(&selected);
        let want: Vec<usize> = if base == 0 { vec![0, 1, 2] } else { vec![] };
        assert_eq!(hits, want, "row group {scope}");
    }
}

/// A number filter keeps the same rows whatever width its column comes at: booleans, whose
/// two values are each tested once, INT32 and INT64. A NULL is never kept, negated or not.
#[test]
fn number_filters_keep_the_same_rows_at_every_width() {
    let catalog = [CatalogColumn {
        name: "n".into(),
        kind: ColumnKind::Number,
        physical: 2,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }];
    let bools = [1u8, 0, 1, 0, 1];
    let (int32, int64) = (bools.map(i32::from), bools.map(i64::from));
    let nulls = [1u8, 1, 0, 1, 1];
    let compare = |op, value| Predicate::Compare {
        column: 0,
        op,
        value: Literal::Int(value),
    };
    let cases = [
        (compare(CmpOp::Eq, 1), vec![0, 4]),
        (compare(CmpOp::NotEq, 1), vec![1, 3]),
        (
            Predicate::In {
                column: 0,
                values: vec![Literal::Int(0)],
                negated: true,
            },
            vec![0, 4],
        ),
    ];
    for (predicate, kept) in cases {
        let widths = [
            IntValues::Bools(&bools),
            IntValues::I32(&int32),
            IntValues::I64(&int64),
        ];
        for values in widths {
            let mut filter =
                BatchFilter::from_predicates(std::slice::from_ref(&predicate), &catalog)
                    .unwrap()
                    .unwrap();
            let columns = [WcolColumn::I64 {
                column: 0,
                values,
                nulls: &nulls,
            }];
            let batch = WcolBatch {
                row_count: bools.len(),
                dict_scope: 0,
                columns: &columns,
            };
            let selected = filter.selection(&batch).unwrap();
            assert_eq!(
                selected_rows(&selected),
                kept,
                "{predicate:?} on {values:?}"
            );
        }
    }
}
