use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType};
use wcol_data::{DictEntries, DictRef};
use wcol_predicate::CmpOp;

use super::*;
use crate::kernels::compute::tests::{limits, text_column};
use crate::kernels::compute::Computing;
use crate::program::compute::{ColumnExpr, Computed};

/// `expr` of text columns 0 and 1 on each row: none where it is NULL.
fn truths(columns: &[WcolColumn<'_>; 2], expr: ColumnExpr, selected: &[u32]) -> Vec<Option<i64>> {
    let text = CatalogColumn {
        name: String::new(),
        physical: PhysicalType::ByteArray,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    let catalog = [text.clone(), text];
    let rows = columns[0].present().len();
    let batch = WcolBatch::new(rows, 0, columns).unwrap();
    let computed = [Computed { id: 2, expr }];
    let mut computing = Computing::open(&computed, &catalog, |id| id < 2, limits(rows)).unwrap();
    computing.fill(&batch, Some(selected)).unwrap();
    let truths = computing.with(&batch, |lent| match lent.columns[2] {
        WcolColumn::I64 {
            values, present, ..
        } => Ok((values.iter().zip(present))
            .map(|(value, &present)| (present != 0).then_some(value))
            .collect()),
        other => panic!("{other:?}"),
    });
    truths.unwrap()
}

/// Texts compare by their bytes, plain or a dictionary's; NULL where either is, or the filter
/// drops the row, whatever span or id it holds.
#[test]
fn texts_compare_by_their_bytes() {
    let words = DictEntries::byte_arrays(&[&b"ab"[..], b"", b"\xc3\xa9"]);
    // 'ab', '', 'abc', 'z', NULL and a row whose span runs backwards.
    let columns = [
        text_column(0, &[0, 2, 2, 5, 6, 90, 3], b"ababcz", &[1, 1, 1, 1, 0, 1]),
        WcolColumn::DictId {
            column: 1,
            ids: &[0, 1, 0, 2, 0, 9],
            present: &[1, 1, 1, 1, 1, 1],
            dictionary: DictRef::Shared(&words),
        },
    ];
    let run = |op, selected: &[u32]| {
        let (left, right) = (0, 1);
        truths(&columns, ColumnExpr::Compare { op, left, right }, selected)
    };
    let first_five = [0b01_1111];
    let of = |values: [i64; 4]| -> Vec<Option<i64>> {
        (values.into_iter().map(Some)).chain([None, None]).collect()
    };
    assert_eq!(run(CmpOp::Eq, &first_five), of([1, 1, 0, 0]));
    assert_eq!(run(CmpOp::NotEq, &first_five), of([0, 0, 1, 1]));
    assert_eq!(run(CmpOp::Lt, &first_five), of([0, 0, 0, 1]));
    assert_eq!(run(CmpOp::GtEq, &first_five), of([1, 1, 1, 0]));
    assert_eq!(
        run(CmpOp::Gt, &[0b00_0100]),
        [None, None, Some(1), None, None, None]
    );
}

/// Each row's text is matched with its own pattern, either of them plain or a dictionary's; NULL
/// where either is, or the filter drops the row, whatever span or id it holds.
#[test]
fn a_text_is_matched_with_its_rows_pattern() {
    // '', '', 'é', 'abcabd', 'abc', NULL, 'x', and a row whose span runs backwards.
    let texts = text_column(
        0,
        &[0, 0, 0, 2, 8, 11, 11, 90, 3],
        b"\xc3\xa9abcabdabcx",
        &[1, 1, 1, 1, 1, 0, 1, 1],
    );
    let words = DictEntries::byte_arrays(&[&b""[..], b"%%", b"_", b"%a%b_%", b"abc%_", b"x"]);
    // '', '%%', '_', '%a%b_%', 'abc%_', 'x', NULL, and an id past the dictionary.
    let patterns = WcolColumn::DictId {
        column: 1,
        ids: &[0, 1, 2, 3, 4, 5, 0, 9],
        present: &[1, 1, 1, 1, 1, 1, 0, 1],
        dictionary: DictRef::Shared(&words),
    };
    let like = |text, pattern, selected| {
        truths(
            &[texts, patterns],
            ColumnExpr::Like { text, pattern },
            &[selected],
        )
    };
    let (yes, no) = (Some(1), Some(0));
    assert_eq!(
        like(0, 1, 0b0111_1111),
        [yes, yes, yes, yes, no, None, None, None]
    );
    assert_eq!(
        like(0, 1, 0b0001_0100),
        [None, None, yes, None, no, None, None, None]
    );
    // The patterns as texts, of the texts as patterns.
    assert_eq!(
        like(1, 0, 0b0111_1111),
        [yes, no, no, no, no, None, None, None]
    );
}
