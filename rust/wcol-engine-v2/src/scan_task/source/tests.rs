use super::*;
use wcol_scanner_v2::column::Problem;

#[test]
fn row_groups_at_hand_are_given_before_another_unit_is_claimed() {
    assert_eq!(answer(4, 6, More::Claimable), Answer::Give(4));
    assert_eq!(answer(4, 2, More::Claiming), Answer::Give(2));
    assert_eq!(answer(1, 3, More::Nothing), Answer::Give(1));
    assert_eq!(answer(4, 0, More::Claimable), Answer::Claim);
    assert_eq!(answer(4, 0, More::Claiming), Answer::Hold);
    assert_eq!(answer(4, 0, More::Nothing), Answer::NoMore);
}

#[test]
fn a_claiming_scan_knows_its_units_by_footer_index() {
    let units = [
        ClaimUnit {
            id: 7,
            row_groups: vec![7, 9],
        },
        ClaimUnit {
            id: 3,
            row_groups: vec![3],
        },
    ];
    let claims = Claims::new(&units, &[3, 7, 9]).unwrap();
    assert_eq!(
        claims.units,
        BTreeMap::from([(3, vec![0]), (7, vec![1, 2])])
    );
    assert_eq!(more(Some(&claims)), More::Claimable);
    assert_eq!(more(None), More::Nothing);
    let unplanned = Claims::new(&units, &[3, 7]).err().unwrap();
    assert!(unplanned.contains("row group 9"), "{unplanned}");
}

#[test]
fn reads_in_flight_have_tickets_apart_from_claims() {
    assert_eq!(read_ticket(Op(0)), READ_TICKETS.start);
    assert_eq!(read_ticket(Op(5)), READ_TICKETS.start + 5);
    let span = u64::from(READ_TICKETS.end - READ_TICKETS.start);
    assert_eq!(read_ticket(Op(span + 1)), READ_TICKETS.start + 1);
    for op in [0, span - 1, span] {
        let ticket = read_ticket(Op(op));
        assert!(READ_TICKETS.contains(&ticket) && !CLAIM_TICKETS.contains(&ticket));
    }
}

#[test]
fn filter_mask_slots_are_not_lent() {
    use wcol_scanner_v2::ColumnRole;
    assert!(lent_slot(&[], 0));
    assert!(!lent_slot(&[ColumnRole::FilterMask], 0));
    assert!(lent_slot(&[ColumnRole::Both], 0));
    assert!(lent_slot(&[ColumnRole::Materialize], 0));
}

#[test]
fn dictionaries_are_widened_as_the_engine_holds_them() {
    fn le<const N: usize>(values: impl IntoIterator<Item = [u8; N]>) -> Vec<u8> {
        values.into_iter().flatten().collect()
    }
    let int32 = dictionary_entries(Entries::Int32(&le([
        (-2i32).to_le_bytes(),
        7i32.to_le_bytes(),
    ])));
    assert_eq!(int32.0, DictEntries::Int(Arc::new(vec![-2, 7])));
    assert_eq!(int32.1, 16);
    assert_eq!(
        dictionary_entries(Entries::Bools(&[1, 0])),
        (DictEntries::Int(Arc::new(vec![1, 0])), 16)
    );
    assert_eq!(
        dictionary_entries(Entries::Int64(&le([
            i64::MIN.to_le_bytes(),
            3i64.to_le_bytes()
        ]))),
        (DictEntries::Int(Arc::new(vec![i64::MIN, 3])), 16)
    );
    assert_eq!(
        dictionary_entries(Entries::Float(&le([
            1.5f32.to_le_bytes(),
            (-0.25f32).to_le_bytes()
        ]))),
        (DictEntries::Float(Arc::new(vec![1.5, -0.25])), 16)
    );
    assert_eq!(
        dictionary_entries(Entries::Double(&le([0.1f64.to_le_bytes()]))),
        (DictEntries::Float(Arc::new(vec![0.1])), 8)
    );
    // Scanner v2 keeps each entry's end; the engine its offsets, from 0.
    assert_eq!(
        dictionary_entries(Entries::Bytes(&[2, 2, 5], b"abcde")),
        (
            DictEntries::Bytes {
                offsets: Arc::new(vec![0, 2, 2, 5]),
                bytes: Arc::new(b"abcde".to_vec()),
            },
            16 + 5
        )
    );
}

/// A dictionary that fills the scanner's room, charged as the scanner charges it, takes no
/// more than `dictionary_copy_bytes` once the engine has copied it, whatever its type; and the
/// types that do not grow are not charged twice over.
#[test]
fn the_dictionary_copy_charge_covers_each_type_as_the_engine_holds_it() {
    use wcol_scanner_v2::codec::Codec;
    use wcol_scanner_v2::encoding::{Encoding, Physical};
    use wcol_scanner_v2::footer::{self, Footer};
    let footer_of = |physical| {
        let column = footer::Column {
            name: "c".into(),
            layout: Ok(footer::Layout {
                physical,
                optional: false,
            }),
        };
        let chunk = footer::Chunk {
            start: 4,
            len: 10,
            uncompressed: 10,
            dictionary: None,
            codec: Ok(Codec::Uncompressed),
            encodings: Some(Encoding::Dictionary.codes()),
        };
        Footer::new(vec![column], vec![1], vec![chunk]).unwrap()
    };
    let n = 1000;
    let (four, eight) = (vec![0u8; 4 * n], vec![0u8; 8 * n]);
    let bools = vec![1u8; n];
    let ends = |width: u32| (1..=n as u32).map(|i| i * width).collect::<Vec<u32>>();
    let (one, sixteen, empty) = (ends(1), ends(16), vec![0u32; n]);
    let bytes = vec![b'x'; 16 * n];
    // Each type's entries, and the scanner's charge: the larger of `4n` and the PLAIN page,
    // which holds a 4-byte length before each byte array.
    let cases = [
        (Physical::Boolean, Entries::Bools(&bools), 4 * n, 2),
        (Physical::Int32, Entries::Int32(&four), 4 * n, 2),
        (Physical::Float, Entries::Float(&four), 4 * n, 2),
        (Physical::Int64, Entries::Int64(&eight), 8 * n, 1),
        (Physical::Double, Entries::Double(&eight), 8 * n, 1),
        (
            Physical::ByteArray,
            Entries::Bytes(&one, &bytes[..n]),
            5 * n,
            1,
        ),
        (Physical::ByteArray, Entries::Bytes(&empty, &[]), 4 * n, 1),
        (
            Physical::FixedLenByteArray(1),
            Entries::Bytes(&one, &bytes[..n]),
            4 * n,
            2,
        ),
        (
            Physical::FixedLenByteArray(16),
            Entries::Bytes(&sixteen, &bytes),
            16 * n,
            2,
        ),
    ];
    for (physical, entries, charge, growth) in cases {
        let (_, copied) = dictionary_entries(entries);
        let charged = dictionary_copy_bytes(&footer_of(physical), charge);
        assert!(
            copied as usize <= charged,
            "{physical:?}: {copied} > {charged}"
        );
        assert!(charged < (growth + 1) * charge, "{physical:?}: {charged}");
    }
}

#[test]
fn columns_are_lent_as_they_are_under_their_catalog_ids() {
    let present = [1, 0, 1];
    let int = Column::Int64 {
        values: &[4, 0, 6],
        present: &present,
    };
    assert_eq!(
        column_view(int, 9, None),
        Ok(WcolColumn::I64 {
            column: 9,
            values: &[4, 0, 6],
            nulls: &present
        })
    );
    let double = Column::Double {
        values: &[0.5, 0.0, 2.0],
        present: &present,
    };
    assert_eq!(
        column_view(double, 1, None),
        Ok(WcolColumn::F64 {
            column: 1,
            values: &[0.5, 0.0, 2.0],
            nulls: &present
        })
    );
    let bytes = Column::Bytes {
        lengths: None,
        offsets: &[0, 1, 1, 3],
        bytes: b"abc",
        present: &present,
    };
    assert_eq!(
        column_view(bytes, 2, None),
        Ok(WcolColumn::Utf8 {
            lengths: None,
            column: 2,
            offsets: &[0, 1, 1, 3],
            bytes: b"abc",
            nulls: &present
        })
    );
    let lent = Column::Bytes {
        lengths: Some(&[2, 0, 3]),
        offsets: &[4, 0, 7],
        bytes: b"xxxxabxxxdef",
        present: &present,
    };
    assert_eq!(
        column_view(lent, 2, None),
        Ok(WcolColumn::Utf8 {
            lengths: Some(&[2, 0, 3]),
            column: 2,
            offsets: &[4, 0, 7],
            bytes: b"xxxxabxxxdef",
            nulls: &present
        })
    );
    let dictionary = DictionaryValues {
        scope: 4,
        column: 3,
        entries: DictEntries::Int(Arc::new(vec![10, 20])),
    };
    let ids = Column::Ids {
        ids: &[1, 0, 0],
        present: &present,
        dictionary: Entries::Int64(&[]),
    };
    assert_eq!(
        column_view(ids, 3, Some(&dictionary)),
        Ok(WcolColumn::DictId {
            column: 3,
            ids: &[1, 0, 0],
            nulls: &present,
            dictionary: &dictionary
        })
    );
    assert!(column_view(ids, 3, None).is_err());
}

#[test]
fn row_ids_go_on_through_a_row_group_from_its_rows_lent() {
    let mut ids = RowIds {
        column: 5,
        ids: vec![0; 4],
        present: vec![1; 4],
    };
    fill_row_ids(&mut ids, 2, 7, 100, 3).unwrap();
    let id = |row| {
        row_id(RowPosition {
            source: 2,
            row_group: 7,
            row,
        })
        .unwrap()
    };
    assert_eq!(ids.ids[..3], [id(100), id(101), id(102)]);
    assert!(
        fill_row_ids(&mut ids, 2, 7, 0, 5).is_err(),
        "past the batch"
    );
}

#[test]
fn errors_name_the_catalog_column_and_the_file_row_group() {
    let names = ["EventTime".to_string(), "URL".to_string()];
    let error = Error::Column(ColumnError {
        column: 1,
        row_group: 1,
        problem: Problem::HeaderTooLarge,
    });
    assert_eq!(
        describe(error, &names, &[40, 41]),
        "scanner v2: column URL in row group 41: HeaderTooLarge"
    );
}
