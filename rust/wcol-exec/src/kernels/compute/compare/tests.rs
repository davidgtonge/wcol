use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical, PhysicalType};
use wcol_data::{DictEntries, DictRef, DictionaryValues};
use wcol_predicate::CmpOp;

use super::*;
use crate::kernels::compute::tests::{limits, text_column};
use crate::kernels::compute::Computing;
use crate::program::compute::{ColumnExpr, Computed};

/// Texts compare by their bytes, plain or a dictionary's; NULL where either is, or the filter
/// drops the row, whatever span or id it holds.
#[test]
fn texts_compare_by_their_bytes() {
    let text = CatalogColumn {
        name: String::new(),
        kind: ColumnKind::Text,
        physical: PhysicalType::ByteArray,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    let catalog = [text.clone(), text];
    let words = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::byte_arrays(&[&b"ab"[..], b"", b"\xc3\xa9"]),
    };
    // 'ab', '', 'abc', 'z', NULL and a row whose span runs backwards.
    let columns = [
        text_column(0, &[0, 2, 2, 5, 6, 90, 3], b"ababcz", &[1, 1, 1, 1, 0, 1]),
        WcolColumn::DictId {
            column: 1,
            ids: &[0, 1, 0, 2, 0, 9],
            nulls: &[1, 1, 1, 1, 1, 1],
            dictionary: DictRef::Shared(&words),
        },
    ];
    let batch = WcolBatch {
        row_count: 6,
        dict_scope: 0,
        columns: &columns,
    };
    let run = |op, selected: &[u32]| -> Vec<Option<i64>> {
        let expr = ColumnExpr::Compare {
            op,
            left: 0,
            right: 1,
        };
        let computed = [Computed { id: 2, expr }];
        let mut computing = Computing::open(&computed, &catalog, |id| id < 2, limits(6)).unwrap();
        computing.fill(&batch, Some(selected)).unwrap();
        let rows = computing.with(&batch, |lent| match lent.columns[2] {
            WcolColumn::I64 { values, nulls, .. } => Ok((values.iter().zip(nulls))
                .map(|(value, &present)| (present != 0).then_some(value))
                .collect()),
            other => panic!("{other:?}"),
        });
        rows.unwrap()
    };
    let first_five = [0b01_1111];
    let truths = |values: [i64; 4]| -> Vec<Option<i64>> {
        (values.into_iter().map(Some)).chain([None, None]).collect()
    };
    assert_eq!(run(CmpOp::Eq, &first_five), truths([1, 1, 0, 0]));
    assert_eq!(run(CmpOp::NotEq, &first_five), truths([0, 0, 1, 1]));
    assert_eq!(run(CmpOp::Lt, &first_five), truths([0, 0, 0, 1]));
    assert_eq!(run(CmpOp::GtEq, &first_five), truths([1, 1, 1, 0]));
    assert_eq!(
        run(CmpOp::Gt, &[0b00_0100]),
        [None, None, Some(1), None, None, None]
    );
}
