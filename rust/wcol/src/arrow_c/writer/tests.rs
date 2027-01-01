use wcol_data::{FloatVec, IntVec};

use super::*;

/// Three rows, the second NULL.
const NULLS: [u8; 3] = [1, 0, 1];

fn integers(values: &[i64]) -> OwnedData {
    OwnedData::I64(IntVec::I64(values.to_vec()))
}

fn text(offsets: &[u32]) -> OwnedData {
    OwnedData::Utf8 {
        offsets: offsets.to_vec(),
        bytes: b"abc".to_vec(),
    }
}

/// A batch of `rows` rows with a column of each of `data`, all with [`NULLS`], as an array whose
/// columns are to be of `types`.
fn array(rows: usize, data: Vec<OwnedData>, types: &[ResultType]) -> WcolResult<ArrowArray> {
    let named = |ty: &ResultType| Column {
        name: "c".into(),
        ty: *ty,
    };
    let column = |data| OwnedColumn {
        column: 0,
        present: NULLS.to_vec(),
        data,
    };
    let columns = data.into_iter().map(column).collect();
    let types: Vec<Column> = types.iter().map(named).collect();
    ArrowArray::of_batch(&types, Batch::new(rows, columns))
}

/// Who reads an array takes its lengths on trust, and anyone can make a [`Batch`]: one whose
/// columns are not as long as it says is refused, not read past.
#[test]
fn a_batch_whose_lengths_do_not_agree_is_refused() {
    use ResultType::{Float64, Int64, Text};
    let floats = |values: &[f64]| OwnedData::F64(FloatVec::F64(values.to_vec()));
    let whole = || vec![integers(&[1, 0, 3]), text(&[0, 1, 1, 3])];
    assert!(array(3, whole(), &[Int64, Text]).is_ok());

    for (rows, data, types) in [
        (4, whole(), &[Int64, Text][..]),
        (3, whole(), &[Int64]),
        (3, whole(), &[Int64, Text, Text]),
        (3, vec![integers(&[1])], &[Int64]),
        (3, vec![floats(&[1.0, 2.0])], &[Float64]),
        (3, vec![text(&[0, 1])], &[Text]),
        (3, vec![text(&[])], &[Text]),
    ] {
        let lens: Vec<String> = types.iter().map(|ty| format!("{ty:?}")).collect();
        assert!(array(rows, data, types).is_err(), "{rows} rows of {lens:?}");
    }
}
