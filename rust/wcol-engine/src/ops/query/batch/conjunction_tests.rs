use super::*;
use crate::ir::{CmpOp, ColumnKind, Predicate, Scalar};
use crate::stream::OwnedWcolBatch;

fn text_col(name: &str) -> CatalogColumn {
    CatalogColumn {
        name: name.into(),
        kind: ColumnKind::Text,
        physical: 6,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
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
                op: CmpOp::Ne,
                value: Scalar::Text(String::new()),
            },
        ],
        &catalog,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        filter.filters[0],
        filter::PredColumnFilter {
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
    let mut hits = Vec::new();
    mask::for_each_set(selection_words(&selected).as_ref(), |row| hits.push(row));
    assert_eq!(hits, vec![0, 4]);
}

#[test]
fn and_words_keeps_already_cleared_bits() {
    let catalog = vec![text_col("Title")];
    let mut filter = BatchFilter::from_predicates(
        &[Predicate::Compare {
            column: 0,
            op: CmpOp::Eq,
            value: Scalar::Text("Google".into()),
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
    let mut hits = Vec::new();
    mask::for_each_set(selection_words(&selected).as_ref(), |row| hits.push(row));
    assert_eq!(hits, vec![0]);
}

/// Each row group brings a new dictionary, and a freed one's allocation is often the next
/// one's: a filter must test the dictionary it is given, not a table cached for one that lay
/// at the same address.
#[test]
fn a_new_dictionary_at_a_freed_ones_address_is_tested_afresh() {
    use crate::stream::{DictEntries, DictionaryValues};
    let number = CatalogColumn {
        name: "d".into(),
        kind: ColumnKind::Number,
        physical: 1,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    };
    let mut filter = BatchFilter::from_predicates(
        &[Predicate::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: Scalar::Int(3),
        }],
        &[number],
    )
    .unwrap()
    .unwrap();
    for scope in 0..64u32 {
        // Even row groups hold small values, odd ones large: the same ids pass or fail.
        let base = if scope % 2 == 0 { 0 } else { 46 };
        let entries = Arc::new((base..base + 4).collect::<Vec<i64>>());
        let mut batch = OwnedWcolBatch::empty();
        batch.push_dict_id_column(
            0,
            vec![0, 1, 2, 3],
            vec![1; 4],
            DictionaryValues {
                scope,
                column: 0,
                entries: DictEntries::Int(entries),
            },
        );
        batch.set_row_count(4).unwrap();
        let mut columns = Vec::new();
        let selected = filter.selection(&batch.view_with(&mut columns)).unwrap();
        let mut hits = Vec::new();
        mask::for_each_set(selection_words(&selected).as_ref(), |row| hits.push(row));
        let want: Vec<usize> = if base == 0 { vec![0, 1, 2] } else { vec![] };
        assert_eq!(hits, want, "row group {scope}");
    }
}
