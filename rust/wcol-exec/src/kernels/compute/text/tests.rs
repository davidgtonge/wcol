use super::*;
use wcol_data::catalog::ColumnKind;
use wcol_data::{DictRef, IntValues};
use wcol_predicate::{CmpOp, Literal};

use crate::kernels::compute::{Computing, Kind};
use crate::program::compute::{ColumnExpr, Computed};

fn text_column(
    column: u32,
    offsets: &'static [u32],
    bytes: &'static [u8],
    nulls: &'static [u8],
) -> WcolColumn<'static> {
    WcolColumn::Utf8 {
        column,
        offsets,
        lengths: None,
        bytes,
        nulls,
    }
}

fn strings(column: &WcolColumn<'_>) -> Vec<Option<String>> {
    let string = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    match *column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => (0..nulls.len())
            .map(|row| (nulls[row] != 0).then(|| string(utf8_span(offsets, lengths, bytes, row))))
            .collect(),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => (0..nulls.len())
            .map(|row| {
                let entries = dictionary.as_entries();
                (nulls[row] != 0).then(|| string(entries.bytes(ids[row] as usize).unwrap()))
            })
            .collect(),
        ref other => panic!("{other:?}"),
    }
}

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("Referer", ColumnKind::Text, 6),
        column("SearchEngineID", ColumnKind::Number, 1),
    ]
}

/// `CASE WHEN SearchEngineID = 0 THEN Referer ELSE otherwise END`.
fn case(otherwise: Option<&str>) -> Computed {
    Computed {
        id: 11,
        expr: ColumnExpr::Case {
            when: vec![Predicate::Compare {
                column: 1,
                op: CmpOp::Eq,
                value: Literal::Int(0),
            }],
            then: 0,
            otherwise: otherwise.map(String::from),
        },
    }
}

/// Plain rows: a `CASE` writes the rows a filter keeps, and keeps NULLs.
#[test]
fn a_case_writes_plain_rows() {
    const BYTES: &[u8] = b"http://www.a.com/xhttps://b.org/y/zno-hosthttp://c.net/";
    let referer = text_column(0, &[0, 18, 35, 35, 42, 55], BYTES, &[1, 1, 0, 1, 1]);
    let engines = WcolColumn::I64 {
        column: 1,
        values: IntValues::I32(&[0, 3, 0, 0, 0]),
        nulls: &[1, 1, 1, 0, 1],
    };
    let columns = [referer, engines];
    let batch = WcolBatch {
        row_count: 5,
        dict_scope: 0,
        columns: &columns,
    };
    let exprs = [
        case(Some("-")),
        Computed {
            id: 12,
            ..case(None)
        },
    ];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 2, 8).unwrap();
    let got = |computing: &mut Computing| {
        computing
            .with(&batch, |lent| {
                Ok(lent.columns[2..].iter().map(strings).collect::<Vec<_>>())
            })
            .unwrap()
    };
    computing.fill(&batch, None).unwrap();
    let s = |text: &str| Some(text.to_string());
    let (a, c) = (s("http://www.a.com/x"), s("http://c.net/"));
    // Row 1's engine is 3, row 3's NULL: neither holds. Row 2 holds, and its referrer is NULL.
    assert_eq!(
        got(&mut computing),
        [
            vec![a.clone(), s("-"), None, s("-"), c.clone()],
            vec![a, None, None, None, c.clone()],
        ]
    );
    // Rows the filter drops take the `ELSE`.
    computing.fill(&batch, Some(&[0b10000])).unwrap();
    let kept = got(&mut computing);
    assert_eq!(kept[0], [s("-"), s("-"), s("-"), s("-"), c]);
}

/// A dictionary column's `CASE` keeps a dictionary: the input's entries and its `ELSE` after
/// them, derived once a dictionary, and each row's id in it.
#[test]
fn a_case_derives_a_dictionary_once() {
    let words = DictionaryValues {
        scope: 4,
        column: 0,
        entries: DictEntries::byte_arrays(&[
            &b"http://www.a.com/x"[..],
            b"https://a.com/y",
            b"plain",
        ]),
    };
    let referer = WcolColumn::DictId {
        column: 0,
        ids: &[1, 0, 2, 2],
        nulls: &[1, 1, 1, 0],
        dictionary: DictRef::Shared(&words),
    };
    let engines = WcolColumn::I64 {
        column: 1,
        values: IntValues::I32(&[0, 1, 0, 0]),
        nulls: &[1; 4],
    };
    let columns = [referer, engines];
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 4,
        columns: &columns,
    };
    let exprs = [case(Some(""))];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 2, 4).unwrap();
    let derived = |computing: &mut Computing| {
        computing
            .with(&batch, |lent| match lent.columns[2] {
                WcolColumn::DictId {
                    dictionary, ids, ..
                } => Ok((
                    dictionary.id(),
                    ids.to_vec(),
                    dictionary.as_entries().bytes(0).unwrap().as_ptr(),
                    strings(&lent.columns[2]),
                )),
                ref other => panic!("{other:?}"),
            })
            .unwrap()
    };
    computing.fill(&batch, None).unwrap();
    let (id, ids, first, got) = derived(&mut computing);
    let s = |text: &str| Some(text.to_string());
    assert_eq!(got, [s("https://a.com/y"), s(""), s("plain"), None]);
    assert_eq!((id, ids), ((4, 11, 4), vec![1, 3, 2, 2]));
    // The next batch of the same dictionary keeps the derived one.
    computing.fill(&batch, None).unwrap();
    assert_eq!(derived(&mut computing).2, first);
}

/// A text expression reads columns the scan reads, and text.
#[test]
fn a_text_expression_reads_read_text() {
    let catalog = catalog();
    assert!(Computing::open(&[case(None)], &catalog, |id| id == 0, 4).is_err());
    let length = Computed {
        id: 9,
        expr: ColumnExpr::ByteLength { text: 0 },
    };
    let over_computed = Computed {
        id: 10,
        expr: ColumnExpr::Case {
            when: Vec::new(),
            then: 9,
            otherwise: None,
        },
    };
    assert!(Computing::open(&[length, over_computed], &catalog, |id| id < 2, 4).is_err());
    let numbers = WcolColumn::I64 {
        column: 1,
        values: IntValues::I32(&[0]),
        nulls: &[1],
    };
    let columns = [text_column(0, &[0, 0], b"", &[1]), numbers];
    let batch = WcolBatch {
        row_count: 1,
        dict_scope: 0,
        columns: &columns,
    };
    let on_numbers = Computed {
        id: 10,
        expr: ColumnExpr::Case {
            when: Vec::new(),
            then: 1,
            otherwise: None,
        },
    };
    let mut computing = Computing::open(&[on_numbers], &catalog, |id| id < 2, 4).unwrap();
    assert!(computing.fill(&batch, None).is_err());
}

/// A batch's text takes no more than its column's bound: its chosen rows, at most
/// `text_bytes`, and the `ELSE` on the others; the room taken once a batch is that and no more.
#[test]
fn a_batch_of_text_takes_its_bound() {
    const BYTES: &[u8] = b"http://www.a.com/xhttps://b.org/y/z";
    let columns = [
        text_column(0, &[0, 18, 35], BYTES, &[1, 1]),
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I32(&[0, 1]),
            nulls: &[1, 1],
        },
    ];
    let batch = WcolBatch {
        row_count: 2,
        dict_scope: 0,
        columns: &columns,
    };
    let exprs = [case(Some("-"))];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 2, 2).unwrap();
    computing.fill(&batch, None).unwrap();
    let Kind::Text(text) = &computing.columns[0].kind else {
        panic!("a text column")
    };
    assert_eq!(text.bytes.capacity(), 18 + 1);
    let bound = Computing::bytes_for(&exprs, 2, 0, BYTES.len());
    assert!(bound >= BYTES.len() + 2 + 3 * 4 + 2, "{bound}");
}
