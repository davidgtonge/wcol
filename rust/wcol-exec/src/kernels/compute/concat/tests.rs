use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical, PhysicalType};
use wcol_data::{DictEntries, DictRef, DictionaryValues, FloatValues, IntValues};

use super::*;
use crate::kernels::compute::tests::{limits, strings, text_column, Rng};
use crate::kernels::compute::Computing;
use crate::program::compute::{ColumnExpr, Computed, Value};

/// A text column 0, an INT32 column 1, a text column 2 of dictionary ids and an INT64 one 3.
fn catalog() -> Vec<CatalogColumn> {
    let column = |kind, physical| CatalogColumn {
        name: String::new(),
        kind,
        physical,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column(ColumnKind::Text, PhysicalType::ByteArray),
        column(ColumnKind::Number, PhysicalType::Int32),
        column(ColumnKind::Text, PhysicalType::ByteArray),
        column(ColumnKind::Number, PhysicalType::Int64),
    ]
}

/// Each row's parts back to back, an integer's digits as DuckDB writes them; NULL where any
/// part is, or the filter drops the row.
#[test]
fn parts_join_as_duckdb_writes_them() {
    let words = DictionaryValues {
        scope: 0,
        column: 2,
        entries: DictEntries::byte_arrays(&[&b"x"[..], b"\xc3\xa9t\xc3\xa9"]),
    };
    let columns = [
        text_column(0, &[0, 2, 2, 5, 8, 8], b"abcdefgh", &[1, 1, 1, 0, 1]),
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I32(&[0, -7, i32::MAX, 5, i32::MIN]),
            nulls: &[1, 1, 1, 1, 1],
        },
        WcolColumn::DictId {
            column: 2,
            ids: &[1, 0, 1, 9, 0],
            nulls: &[1, 1, 1, 0, 1],
            dictionary: DictRef::Shared(&words),
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&[i64::MIN, 10, 0, 0, -1]),
            nulls: &[1, 1, 0, 1, 1],
        },
    ];
    let batch = WcolBatch {
        row_count: 5,
        dict_scope: 0,
        columns: &columns,
    };
    let exprs = [
        Computed {
            id: 4,
            expr: ColumnExpr::Constant(Value::Text("/".into())),
        },
        Computed {
            id: 5,
            expr: ColumnExpr::Concat {
                parts: vec![0, 4, 1, 4, 2, 3],
            },
        },
        Computed {
            id: 6,
            expr: ColumnExpr::Concat { parts: vec![1] },
        },
    ];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 4, limits(5)).unwrap();
    let mut got = |selected: Option<&[u32]>| {
        computing.fill(&batch, selected).unwrap();
        (computing.with(&batch, |lent| {
            Ok([5, 6].map(|at| strings(&lent.columns[at])))
        }))
        .unwrap()
    };
    let s = |text: &str| Some(text.to_string());
    let [joined, digits] = got(None);
    assert_eq!(
        joined,
        [
            s("ab/0/été-9223372036854775808"),
            s("/-7/x10"),
            None,
            None,
            s("/-2147483648/x-1"),
        ]
    );
    assert_eq!(
        digits,
        [s("0"), s("-7"), s("2147483647"), s("5"), s("-2147483648")]
    );
    let [joined, digits] = got(Some(&[0b10010]));
    assert_eq!(
        joined,
        [None, s("/-7/x10"), None, None, s("/-2147483648/x-1")]
    );
    assert_eq!(digits, [None, s("-7"), None, None, s("-2147483648")]);
}

/// Two floats, plain or a dictionary's, are the 16 bytes a codeviation reads, NULL where either
/// is.
#[test]
fn a_pair_of_floats_joins_by_its_bytes() {
    let entries = [0f64, 0.1].map(f64::to_le_bytes).concat();
    let doubles = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::Double(entries.into()),
    };
    let columns = [
        WcolColumn::F64 {
            column: 0,
            values: FloatValues::F32(&[1.5, -0.0, 3.0]),
            nulls: &[1, 1, 0],
        },
        WcolColumn::DictId {
            column: 1,
            ids: &[1, 0, 1],
            nulls: &[1, 1, 1],
            dictionary: DictRef::Shared(&doubles),
        },
    ];
    let batch = WcolBatch {
        row_count: 3,
        dict_scope: 0,
        columns: &columns,
    };
    let pair = Computed {
        id: 4,
        expr: ColumnExpr::Concat { parts: vec![0, 1] },
    };
    let mut computing = Computing::open(&[pair], &catalog(), |id| id < 4, limits(3)).unwrap();
    computing.fill(&batch, None).unwrap();
    let written = computing.with(&batch, |lent| {
        let WcolColumn::Utf8 { bytes, nulls, .. } = lent.columns[2] else {
            panic!("pairs are text");
        };
        Ok((bytes[..32].to_vec(), nulls.to_vec()))
    });
    let pairs = [1.5, 0.1, -0.0, 0.0].map(f64::to_le_bytes).concat();
    assert_eq!(written.unwrap(), (pairs, vec![1, 1, 0]));
}

/// An integer's digits are Rust's, which DuckDB's are too.
#[test]
fn an_integer_writes_its_decimal_digits() {
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let edges = [0, 9, 10, -1, -10, i64::MIN, i64::MAX];
    let random = (0..1000).map(|_| (rng.below(u64::MAX) as i64) >> rng.below(64));
    for value in edges.into_iter().chain(random) {
        let mut buffer = [0; DIGITS];
        assert_eq!(decimal(value, &mut buffer), value.to_string().as_bytes());
    }
}

/// A batch's text takes no more than its bound, and past it the scan fails.
#[test]
fn a_batch_past_its_bound_fails() {
    let columns = [text_column(0, &[0, 3, 6], b"abcdef", &[1, 1])];
    let batch = WcolBatch {
        row_count: 2,
        dict_scope: 0,
        columns: &columns,
    };
    let mut concat = Concat::new(&[0, 0], 2, 12);
    let mut nulls = [0; 2];
    concat.compute(9, &batch, None, &mut nulls).unwrap();
    assert_eq!(concat.bytes.capacity(), 12);
    let mut concat = Concat::new(&[0, 0, 0], 2, 12);
    let failed = concat.compute(9, &batch, None, &mut nulls).unwrap_err();
    assert!(failed.as_str().contains("18 bytes"), "{failed}");
}
