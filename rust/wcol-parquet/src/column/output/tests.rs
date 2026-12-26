use super::*;
use wcol_data::{FloatValues, IntValues};

/// An output holding `present` rows, as a batch cut short leaves it.
fn holding(physical: Physical, ids: IdRoom, present: &[u8]) -> Output {
    let mut out = Output::new(physical, 8, ids).unwrap();
    out.present[..present.len()].copy_from_slice(present);
    out.rows = present.len();
    out
}

/// Numbers are held at their physical width, a boolean a byte, and their room is what
/// that width takes: nothing is widened before the rows leave the scan.
#[test]
fn numbers_are_held_at_their_physical_width() {
    let width = |view: &WcolColumn<'_>| match *view {
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        } => 1,
        WcolColumn::I64 {
            values: IntValues::I32(_),
            ..
        }
        | WcolColumn::F64 {
            values: FloatValues::F32(_),
            ..
        } => 4,
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => 8,
        other => panic!("{other:?}"),
    };
    for physical in [
        Physical::Boolean,
        Physical::Int32,
        Physical::Int64,
        Physical::Float,
        Physical::Double,
    ] {
        let out = holding(physical, IdRoom::None, &[1, 0, 1]);
        let held = width(&out.view(0, out.rows(), &[], None, None));
        let room = Output::bytes_for(physical, 8, IdRoom::None);
        assert_eq!(room, 8 + 8 * held, "{physical:?}");
    }
}

#[test]
fn keep_from_moves_numbers_from_a_middle_row() {
    let mut out = holding(Physical::Int64, IdRoom::None, &[1, 0, 1, 1, 0]);
    let Values::Ints(IntVec::I64(v)) = &mut out.values else {
        unreachable!()
    };
    v[..5].copy_from_slice(&[10, 0, 30, 40, 0]);
    out.keep_from(2, &mut []);
    assert_eq!(
        out.view(0, out.rows(), &[], None, None),
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&[30, 40, 0]),
            nulls: &[1, 1, 0]
        }
    );

    let mut out = holding(Physical::Double, IdRoom::None, &[1, 1, 0]);
    let Values::Floats(FloatVec::F64(v)) = &mut out.values else {
        unreachable!()
    };
    v[..3].copy_from_slice(&[1.5, 2.5, 0.0]);
    out.keep_from(1, &mut []);
    assert_eq!(
        out.view(0, out.rows(), &[], None, None),
        WcolColumn::F64 {
            column: 0,
            values: FloatValues::F64(&[2.5, 0.0]),
            nulls: &[1, 0]
        }
    );
}

#[test]
fn keep_from_moves_ids_from_a_middle_row() {
    let mut out = holding(Physical::Int32, IdRoom::Rows, &[1, 1, 0, 1]);
    out.mode = Mode::Ids;
    out.ids[..4].copy_from_slice(&[1, 2, 0, 3]);
    out.keep_from(1, &mut []);
    let dictionary = Entries::Int32(&[]);
    assert_eq!(
        out.view(
            0,
            out.rows(),
            &[],
            None,
            Some(DictRef::Lent {
                scope: 0,
                column: 0,
                entries: dictionary,
            })
        ),
        WcolColumn::DictId {
            column: 0,
            ids: &[2, 0, 3],
            nulls: &[1, 0, 1],
            dictionary: DictRef::Lent {
                scope: 0,
                column: 0,
                entries: dictionary,
            },
        }
    );
}

#[test]
fn keep_from_moves_byte_arrays_and_rebases_their_offsets() {
    let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1, 1]);
    let mut strings = *b"abcdefghij";
    let Values::Bytes {
        offsets,
        layout: Layout::Packed { used },
        ..
    } = &mut out.values
    else {
        unreachable!()
    };
    // "ab", NULL, "cdef", "ghi"; the last byte is not the column's.
    offsets[..5].copy_from_slice(&[0, 2, 2, 6, 9]);
    *used = 9;
    out.keep_from(1, &mut strings);
    assert_eq!(
        out.view(0, out.rows(), &strings, None, None),
        WcolColumn::Utf8 {
            column: 0,
            offsets: &[0, 0, 4, 7],
            lengths: None,
            bytes: b"cdefghi",
            nulls: &[0, 1, 1]
        }
    );
    let Values::Bytes {
        layout: Layout::Packed { used },
        ..
    } = out.values
    else {
        unreachable!()
    };
    assert_eq!(used, 7);
}

#[test]
fn a_lent_view_is_starts_and_lengths_into_the_page() {
    let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1]);
    let Values::Bytes {
        offsets,
        lengths,
        layout,
    } = &mut out.values
    else {
        unreachable!()
    };
    *layout = Layout::Lent;
    offsets[..3].copy_from_slice(&[4, 0, 7]);
    lengths[..3].copy_from_slice(&[2, 0, 3]);
    let page = b"xxxxabxxxdef";
    assert_eq!(
        out.view(0, out.rows(), &[], Some(page), None),
        WcolColumn::Utf8 {
            column: 0,
            offsets: &[4, 0, 7],
            lengths: Some(&[2, 0, 3]),
            bytes: page,
            nulls: &[1, 0, 1]
        }
    );
}

#[test]
fn keep_from_keeps_leftover_lent_rows_in_their_page() {
    let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1]);
    let Values::Bytes {
        offsets,
        lengths,
        layout,
    } = &mut out.values
    else {
        unreachable!()
    };
    *layout = Layout::Lent;
    offsets[..3].copy_from_slice(&[4, 0, 7]);
    lengths[..3].copy_from_slice(&[2, 0, 3]);
    out.keep_from(1, &mut []);
    let page = b"xxxxabxxxdef";
    assert_eq!(
        out.view(0, out.rows(), &[], Some(page), None),
        WcolColumn::Utf8 {
            column: 0,
            offsets: &[0, 7],
            lengths: Some(&[0, 3]),
            bytes: page,
            nulls: &[0, 1]
        }
    );
    // Taking the rest gives the page back to packing, from offset 0.
    out.keep_from(2, &mut []);
    assert!(!out.is_lent_bytes());
    assert_eq!(
        out.view(0, 0, &[], None, None),
        WcolColumn::Utf8 {
            column: 0,
            offsets: &[0],
            lengths: None,
            bytes: b"",
            nulls: &[]
        }
    );
}

#[test]
fn keep_from_the_last_row_empties_the_output() {
    let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 1]);
    let mut strings = *b"abc";
    let Values::Bytes {
        offsets,
        layout: Layout::Packed { used },
        ..
    } = &mut out.values
    else {
        unreachable!()
    };
    offsets[..3].copy_from_slice(&[0, 1, 3]);
    *used = 3;
    out.keep_from(2, &mut strings);
    assert_eq!(out.rows(), 0);
    assert_eq!(
        out.view(0, 0, &strings, None, None),
        WcolColumn::Utf8 {
            column: 0,
            offsets: &[0],
            lengths: None,
            bytes: b"",
            nulls: &[]
        }
    );
}

#[test]
#[should_panic(expected = "3 rows of 2")]
fn view_refuses_rows_past_the_output() {
    let out = holding(Physical::Int64, IdRoom::None, &[1, 1]);
    let _ = out.view(0, 3, &[], None, None);
}
