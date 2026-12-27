use super::*;
use crate::testutil::heap::heap_of;
use wcol_data::catalog::{ColumnKind, PhysicalType};
use wcol_data::{DictEntries, IntValues, OwnedWcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

fn selected_rows(mask: &[u32]) -> Vec<usize> {
    let mut rows = Vec::new();
    wcol_data::mask::for_each_set(mask, |row| rows.push(row));
    rows
}

/// The rows of `batch` that `selected` keeps (all without) and `filter` does.
fn select(
    filter: &mut BatchFilter,
    batch: &WcolBatch<'_>,
    selected: Option<&[u32]>,
) -> WcolResult<Vec<usize>> {
    let mut mask = Vec::new();
    mark_selected(&mut mask, selected, batch.row_count);
    filter.retain(batch, &mut mask)?;
    Ok(selected_rows(&mask))
}

fn text_col(name: &str) -> CatalogColumn {
    CatalogColumn {
        name: name.into(),
        kind: ColumnKind::Text,
        physical: PhysicalType::ByteArray,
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
        8,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        filter.filters[0],
        Filter {
            pred: wcol_predicate::CompiledPredicate::Text(wcol_predicate::TextPred::Ne(_)),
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
    let hits = select(&mut filter, &view, None).unwrap();
    assert_eq!(hits, vec![0, 4]);
}

#[test]
fn select_keeps_already_cleared_bits() {
    let catalog = vec![text_col("Title")];
    let mut filter = BatchFilter::from_predicates(
        &[Predicate::Compare {
            column: 0,
            op: CmpOp::Eq,
            value: Literal::Text("Google".into()),
        }],
        &catalog,
        8,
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
    let hits = select(&mut filter, &view, Some(&fused)).unwrap();
    assert_eq!(hits, vec![0]);
}

/// Each row group brings a new dictionary: a filter must test the dictionary it is given, not
/// a table cached for another row group's.
#[test]
fn each_row_groups_dictionary_is_tested_afresh() {
    let number = CatalogColumn {
        name: "d".into(),
        kind: ColumnKind::Number,
        physical: PhysicalType::Int32,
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
        4,
    )
    .unwrap()
    .unwrap();
    for scope in 0..64u32 {
        // Even row groups hold small values, odd ones large: the same ids pass or fail.
        let base = if scope % 2 == 0 { 0 } else { 46 };
        let entries = DictEntries::int64(&(base..base + 4).collect::<Vec<i64>>());
        let mut batch = OwnedWcolBatch::empty();
        batch.set_scope(scope);
        batch.push_dict_id_column(0, vec![0, 1, 2, 3], vec![1; 4], entries);
        batch.set_row_count(4).unwrap();
        let mut columns = Vec::new();
        let hits = select(&mut filter, &batch.view_with(&mut columns), None).unwrap();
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
        physical: PhysicalType::Int64,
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
                BatchFilter::from_predicates(std::slice::from_ref(&predicate), &catalog, 5)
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
            assert_eq!(
                select(&mut filter, &batch, None).unwrap(),
                kept,
                "{predicate:?} on {values:?}"
            );
        }
    }
}

fn number_col(name: &str) -> CatalogColumn {
    CatalogColumn {
        kind: ColumnKind::Number,
        physical: PhysicalType::Int64,
        ..text_col(name)
    }
}

/// The rows `filter` keeps of a batch of `numbers` and `texts` (`None` a NULL), columns 0
/// and 1, of those `selected` keeps.
fn kept(
    filter: &mut BatchFilter,
    numbers: &[Option<i64>],
    texts: &[Option<&str>],
    selected: Option<&[u32]>,
) -> Vec<usize> {
    let (offsets, bytes, _) = utf8(&texts.iter().map(|t| t.unwrap_or("")).collect::<Vec<_>>());
    let mut batch = OwnedWcolBatch::empty();
    let values = numbers.iter().map(|n| n.unwrap_or(0)).collect();
    let present = numbers.iter().map(|n| u8::from(n.is_some())).collect();
    batch.push_i64_column(0, values, present);
    let present = texts.iter().map(|t| u8::from(t.is_some())).collect();
    batch.push_utf8_column(1, offsets, bytes, present);
    batch.set_row_count(numbers.len()).unwrap();
    let mut columns = Vec::new();
    select(filter, &batch.view_with(&mut columns), selected).unwrap()
}

fn or_filter(branches: Vec<Vec<Predicate>>) -> BatchFilter {
    let catalog = [number_col("n"), text_col("t")];
    BatchFilter::from_predicates(&[Predicate::Or(branches)], &catalog, 8)
        .unwrap()
        .unwrap()
}

fn number(op: CmpOp, value: i64) -> Predicate {
    Predicate::Compare {
        column: 0,
        op,
        value: Literal::Int(value),
    }
}

fn text(op: CmpOp, value: &str) -> Predicate {
    Predicate::Compare {
        column: 1,
        op,
        value: Literal::Text(value.into()),
    }
}

/// An OR keeps a row where a branch holds: NULL OR TRUE is TRUE, but NULL OR FALSE is NULL,
/// and the row is dropped. Its negation by De Morgan's laws drops the rows NULL on either side
/// of the AND it negates.
#[test]
fn an_or_keeps_the_rows_a_branch_holds_on() {
    let numbers = [Some(1), None, None, Some(2), None, Some(2), Some(1)];
    let texts = [Some("y"), Some("x"), Some("y"), None, None, Some("x"), None];
    let mut either = or_filter(vec![vec![number(CmpOp::Eq, 1)], vec![text(CmpOp::Eq, "x")]]);
    assert_eq!(kept(&mut either, &numbers, &texts, None), [0, 1, 5, 6]);
    let mut neither = or_filter(vec![
        vec![number(CmpOp::NotEq, 1)],
        vec![text(CmpOp::NotEq, "x")],
    ]);
    assert_eq!(kept(&mut neither, &numbers, &texts, None), [0, 2, 3, 5]);
}

/// An OR's floor holds what the OR takes, whatever its branches: they test one after another, so
/// two masks serve them all, and the floor has no third to spare.
#[test]
fn an_or_takes_two_masks_within_its_floor() {
    const ROWS: usize = 4096;
    let (values, nulls): (Vec<i64>, _) = ((0..ROWS as i64).collect(), vec![1; ROWS]);
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        nulls: &nulls,
    }];
    let batch = WcolBatch {
        row_count: ROWS,
        dict_scope: 0,
        columns: &columns,
    };
    for branches in [2, 3, 5] {
        let or: Vec<_> = (0..branches)
            .map(|value| vec![number(CmpOp::Eq, value)])
            .collect();
        let predicates = [Predicate::Or(or)];
        let mut mask = Vec::new();
        mark_selected(&mut mask, None, ROWS);
        let (mut filter, opened) = heap_of(|| {
            BatchFilter::from_predicates(&predicates, &[number_col("n")], ROWS)
                .unwrap()
                .unwrap()
        });
        let ((), grown) = heap_of(|| filter.retain(&batch, &mut mask).unwrap());
        assert_eq!(selected_rows(&mask).len(), branches as usize);
        assert_eq!(grown.peak, 0, "{branches} branches allocate as they run");
        // Its numbers have no dictionary.
        let floor = BatchFilter::bytes_for(&predicates, ROWS, 0);
        let held = size_of::<BatchFilter>() + opened.live;
        assert!(held <= floor, "{branches} branches hold {held} of {floor}");
        assert!(
            floor - held < mask_bytes(ROWS),
            "{branches} branches hold {held} of {floor}"
        );
    }
}

/// A branch is a conjunction and may hold an OR of its own; an OR beside other predicates
/// tests only the rows they keep, and the rows selected before it.
#[test]
fn an_or_nests_under_an_and() {
    let numbers = [Some(1), Some(5), Some(7), Some(9), Some(12)];
    let texts = [Some("a"), Some("b"), Some("a"), Some("c"), Some("a")];
    let inner = Predicate::Or(vec![vec![text(CmpOp::Eq, "a")], vec![text(CmpOp::Eq, "c")]]);
    let predicates = [
        number(CmpOp::Lt, 10),
        Predicate::Or(vec![
            vec![number(CmpOp::Eq, 1)],
            vec![number(CmpOp::Gt, 4), inner],
        ]),
    ];
    let catalog = [number_col("n"), text_col("t")];
    let mut filter = BatchFilter::from_predicates(&predicates, &catalog, 8)
        .unwrap()
        .unwrap();
    assert_eq!(kept(&mut filter, &numbers, &texts, None), [0, 2, 3]);
    assert_eq!(kept(&mut filter, &numbers, &texts, Some(&[0b11010])), [3]);
}

/// A branch left untested, as the branches before it kept every row, holds an older batch's
/// rows: they are not the OR's.
#[test]
fn a_branch_left_untested_keeps_no_row() {
    let mut filter = or_filter(vec![
        vec![number(CmpOp::Lt, 10)],
        vec![number(CmpOp::Gt, 100)],
    ]);
    let texts = [Some("t"); 3];
    let numbers = [Some(50), Some(60), Some(200)];
    assert_eq!(kept(&mut filter, &numbers, &texts, None), [2]);
    let numbers = [Some(1), Some(2), Some(300)];
    assert_eq!(kept(&mut filter, &numbers, &texts, Some(&[0b011])), [0, 1]);
}

fn regex(pattern: &str, negated: bool) -> Predicate {
    Predicate::Regex {
        column: 1,
        pattern: pattern.into(),
        negated,
    }
}

/// A regular expression keeps the rows whose text has a match, or negated those with none; a
/// NULL is in neither. It runs after the other predicates, on the rows they keep, and in an
/// OR's branch.
#[test]
fn a_regex_keeps_the_rows_it_matches_and_no_null() {
    let catalog = [number_col("n"), text_col("t")];
    let numbers = [Some(1), Some(2), Some(3), Some(4), Some(5)];
    let texts = [
        Some("google.ru"),
        Some("Google.com"),
        None,
        Some(""),
        Some("ya.ru"),
    ];
    let filter = |predicates: &[Predicate]| {
        BatchFilter::from_predicates(predicates, &catalog, 8)
            .unwrap()
            .unwrap()
    };
    let found = regex(r"(?i)google\.(com|ru)", false);
    assert_eq!(
        kept(
            &mut filter(std::slice::from_ref(&found)),
            &numbers,
            &texts,
            None
        ),
        [0, 1]
    );
    let missing = regex(r"(?i)google\.(com|ru)", true);
    assert_eq!(
        kept(&mut filter(&[missing]), &numbers, &texts, None),
        [3, 4]
    );
    let both = [number(CmpOp::Gt, 1), found.clone()];
    assert_eq!(kept(&mut filter(&both), &numbers, &texts, None), [1]);
    let either = Predicate::Or(vec![vec![found], vec![number(CmpOp::Eq, 4)]]);
    assert_eq!(
        kept(&mut filter(&[either]), &numbers, &texts, None),
        [0, 1, 3]
    );
    assert!(BatchFilter::from_predicates(&[regex("(", false)], &catalog, 8).is_err());
    let on_number = Predicate::Regex {
        column: 0,
        pattern: "1".into(),
        negated: false,
    };
    assert!(BatchFilter::from_predicates(&[on_number], &catalog, 8).is_err());
}

/// A dictionary's entries are each tested once for the rows that have them, NULL rows kept
/// by none, and another dictionary tested afresh: one of another scope at the same column number,
/// one renumbered onto that number, or the first again, each of as many entries.
#[test]
fn a_regex_tests_a_dictionarys_entries() {
    let catalog = [text_col("t")];
    let predicate = Predicate::Regex {
        column: 0,
        pattern: "^(?:a.*)$".into(),
        negated: true,
    };
    let mut filter = BatchFilter::from_predicates(&[predicate], &catalog, 8)
        .unwrap()
        .unwrap();
    for (scope, column, entries, want) in [
        (0, 0, ["apple", "banana"], vec![1, 3]),
        (1, 0, ["cherry", "avocado"], vec![0, 2]),
        (2, 4, ["apricot", "date"], vec![1, 3]),
        (3, 4, ["elder", "almond"], vec![0, 2]),
        (0, 0, ["apple", "banana"], vec![1, 3]),
    ] {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_dict_id_column(
            column,
            vec![0, 1, 0, 1, 1],
            vec![1, 1, 1, 1, 0],
            DictEntries::byte_arrays(&entries),
        );
        batch.set_row_count(5).unwrap();
        batch.renumber(scope, |_| Some(0)).unwrap();
        let mut columns = Vec::new();
        let hits = select(&mut filter, &batch.view_with(&mut columns), None).unwrap();
        assert_eq!(hits, want, "dictionary {scope}");
    }
}
