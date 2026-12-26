use super::lending::lent_slot;
use super::room::room_for;
use super::*;
use crate::program::row_id::{row_id, RowPosition};
use crate::program::types::CLAIM_TICKETS;
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::fixtures::{catalog, two_row_groups};
use crate::tasks::scan::program::scanner::ScannerSettings;
use crate::tasks::scan::program::{ScanInput, ScanOutput, ScanSource};
use wcol_data::error::ErrorClass;
use wcol_data::{DictEntries, Entries};
use wcol_parquet::arena::TooLarge;
use wcol_parquet::column::Problem;

fn at(source: u16, row_group: u32) -> RowGroupAt {
    RowGroupAt { source, row_group }
}

#[test]
fn row_ids_name_rows_of_the_scans_own_row_groups() {
    let id = |source, row_group, row| {
        row_id(RowPosition {
            source,
            row_group,
            row,
        })
        .unwrap()
    };
    // The scan reads row groups 7 and 2 of object 1 and 7 of object 0, in that order.
    let scanned = [at(1, 7), at(1, 2), at(0, 7)];
    let ids = vec![
        id(1, 2, 40),
        id(1, 7, 3),
        id(1, 2, 5),
        id(0, 7, 1),
        id(1, 3, 0),
        id(1, 2, 40),
        -1,
    ];
    assert_eq!(rows_named(ids, &scanned), [vec![3], vec![5, 40], vec![1]]);
    assert_eq!(rows_named(vec![], &scanned), vec![Vec::<u64>::new(); 3]);
}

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
fn units_are_of_one_object() {
    assert_eq!(of_one_object(&[at(1, 3), at(1, 7)]), Ok(vec![3, 7]));
    assert!(of_one_object(&[at(0, 3), at(0, 7), at(1, 9)]).is_err());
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
    use wcol_parquet::ColumnRole;
    assert!(lent_slot(&[], 0));
    assert!(!lent_slot(&[ColumnRole::FilterMask], 0));
    assert!(lent_slot(&[ColumnRole::Both], 0));
    assert!(lent_slot(&[ColumnRole::Materialize], 0));
}

#[test]
fn dictionaries_are_copied_at_their_width() {
    let int32: Vec<u8> = [-2i32, 7].iter().flat_map(|v| v.to_le_bytes()).collect();
    let cases = [
        Entries::Bools(&[1, 0]),
        Entries::Int32(&int32),
        Entries::Double(&[0; 8]),
        Entries::Bytes(&[2, 2, 5], b"abcde"),
    ];
    for entries in cases {
        let copy = DictEntries::copy(entries);
        assert_eq!(copy.as_entries(), entries);
    }
    assert_eq!(DictEntries::copy(Entries::Int32(&int32)).byte_len(), 8);
    assert_eq!(
        DictEntries::copy(Entries::Bytes(&[2, 2, 5], b"abcde")).byte_len(),
        12 + 5
    );
}

/// A dictionary that fills the scanner's room, charged as the scanner charges it, takes no
/// more than `Dictionaries::copy_bytes` once copied, whatever its type; and
/// only fixed-length arrays, whose copy adds their ends, are charged twice over.
#[test]
fn the_dictionary_copy_charge_covers_each_type_as_its_copy_holds_it() {
    use wcol_parquet::codec::Codec;
    use wcol_parquet::encoding::{Encoding, Physical};
    use wcol_parquet::footer;
    use wcol_parquet::footer::Footer;
    let footer_of = |physical| {
        let column = footer::Leaf::flat("c", physical, false);
        let chunk = footer::Chunk {
            start: 4,
            len: 10,
            uncompressed: 10,
            dictionary: None,
            codec: Codec::Uncompressed.code(),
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
        (Physical::Boolean, Entries::Bools(&bools), 4 * n, 1),
        (Physical::Int32, Entries::Int32(&four), 4 * n, 1),
        (Physical::Float, Entries::Float(&four), 4 * n, 1),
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
        let copied = DictEntries::copy(entries).byte_len();
        let charged = Dictionaries::Copied.copy_bytes(&footer_of(physical), charge);
        assert!(copied <= charged, "{physical:?}: {copied} > {charged}");
        assert!(charged < (growth + 1) * charge, "{physical:?}: {charged}");
    }
}

#[test]
fn errors_name_the_catalog_column_and_the_file_row_group() {
    let names = ["EventTime".to_string(), "URL".to_string()];
    let error = Error::Column(ColumnError {
        column: 1,
        row_group: 1,
        problem: Problem::HeaderTooLarge,
    });
    let described = describe(error, &names, &[at(0, 40), at(0, 41)]);
    assert_eq!(
        described.as_str(),
        "scanner: column URL in row group 41: HeaderTooLarge"
    );
    // Past the scan's buffers: WCOL's limit on a valid file.
    assert_eq!(described.class(), ErrorClass::Refused);
    let invalid = Error::Column(ColumnError {
        column: 0,
        row_group: 0,
        problem: Problem::Rows,
    });
    assert_eq!(
        describe(invalid, &names, &[at(0, 40)]).class(),
        ErrorClass::BadInput
    );
}

/// Row groups 0..3 of planned columns 0 and 1, column 1's footer bounds 10..=19, none, and
/// 30..=39: a bound on it passes over a row group only where its bounds leave no row. Until
/// the first bound, the scan fills the scanner's room to one row group.
#[test]
fn a_bound_passes_over_the_row_groups_its_column_bounds_exclude() {
    let chunk = |column, int_range| IngestGroupChunk {
        column,
        offset: 0,
        codec: 0,
        length: 0,
        dict_encoded: false,
        uncompressed: 0,
        encodings: None,
        dictionary_bytes: None,
        int_range,
    };
    let groups: Vec<IngestGroup> = [Some((10, 19)), None, Some((30, 39))]
        .into_iter()
        .enumerate()
        .map(|(g, range)| IngestGroup {
            source: 0,
            row_group: g as u32,
            rows: 10,
            chunks: vec![chunk(4, None), chunk(7, range)],
            deleted: Default::default(),
        })
        .collect();
    let mut skipping = Skipping::new(&groups, &[4, 7], 8);
    let at_most = |value| Predicate::Compare {
        column: 1,
        op: wcol_predicate::CmpOp::LtEq,
        value: wcol_predicate::Literal::Int(value),
    };
    let excluded =
        |skipping: &Skipping| -> Vec<usize> { (0..3).filter(|&g| skipping.excludes(g)).collect() };
    let none: Vec<usize> = Vec::new();
    assert_eq!(excluded(&skipping), none, "no bound yet");
    assert_eq!(
        (skipping.room(8), skipping.room(7)),
        (1, 0),
        "one row group queued until the first bound"
    );
    skipping.bound = Some(at_most(35));
    skipping.awaiting = false;
    assert_eq!(skipping.room(7), 7);
    assert_eq!(excluded(&skipping), none);
    skipping.bound = Some(at_most(25));
    assert_eq!(excluded(&skipping), vec![2]);
    skipping.bound = Some(at_most(9));
    assert_eq!(
        excluded(&skipping),
        vec![0, 2],
        "a row group without bounds is read"
    );
    skipping.bound = Some(Predicate::Compare {
        column: 0,
        op: wcol_predicate::CmpOp::LtEq,
        value: wcol_predicate::Literal::Int(0),
    });
    assert_eq!(excluded(&skipping), none, "column 0 has no bounds");
    assert_eq!(
        skipping_bytes(&groups, 2),
        3 * 2 * size_of::<Option<(i64, i64)>>()
    );
    let unbounded_groups: Vec<IngestGroup> = groups
        .iter()
        .map(|group| IngestGroup {
            chunks: vec![chunk(4, None)],
            ..group.clone()
        })
        .collect();
    let unbounded = Skipping::new(&unbounded_groups, &[4], 8);
    assert!(unbounded.ranges.is_empty() && unbounded.room(7) == 7);
    assert_eq!(skipping_bytes(&unbounded_groups, 1), 0);
}

/// A page's room doubles at least, holds the refused page beside the others, and stops at the
/// footer's bound; a dictionary's grows by what it lacks; nothing else asks for room.
#[test]
fn a_scan_asks_for_room_up_to_its_footers_bound() {
    let budgets = |page_bytes, dictionary_bytes| Budgets {
        page_bytes,
        dictionary_bytes,
        string_bytes: 7,
    };
    let (now, bound) = (budgets(100, 50), budgets(450, 80));
    let page = |page, held| {
        Problem::PageTooLarge(TooLarge {
            page,
            held,
            arena: 100,
        })
    };
    let dictionary = |needs| Problem::DictionaryTooLarge { needs, free: 10 };
    for (problem, wanted) in [
        (page(30, 90), Some(budgets(200, 50))),
        (page(300, 90), Some(budgets(390, 50))),
        (page(360, 90), Some(budgets(450, 50))),
        (page(361, 90), None),
        (dictionary(40), Some(budgets(100, 80))),
        (dictionary(41), None),
        (Problem::Rows, None),
    ] {
        assert_eq!(room_for(problem, now, bound), wanted, "{problem:?}");
    }
    let near = budgets(150, 80);
    assert_eq!(room_for(page(30, 90), now, near), Some(budgets(150, 50)));
}

/// A scan whose groups are no footer fails to open as its cause says: a chunk too far into a
/// valid file is refused, and a row group missing a column the others read is its planner's bug.
#[test]
fn a_scan_that_cannot_open_keeps_its_footers_class() {
    let open = |groups: Vec<IngestGroup>| {
        let parquet = RowGroups {
            groups,
            scan: ScannerSettings::default(),
        };
        let program = ScanProgram {
            batch_rows: 512,
            catalog: catalog(),
            source: ScanSource {
                input: ScanInput::Parquet(parquet.clone()),
                claim_units: Vec::new(),
            },
            computed: Vec::new(),
            filter: Vec::new(),
            output: ScanOutput::Combine(Vec::new()),
        };
        ParquetScan::open(&program, &parquet, Dictionaries::Lent)
            .err()
            .unwrap()
    };
    let mut far = two_row_groups();
    far[1].chunks[0].offset = 1 << 47;
    let error = open(far);
    assert_eq!(error.class(), ErrorClass::Refused);
    assert_eq!(
        error.as_str(),
        "scanner: column 2 of row group 3 ends past 128 TiB of its file"
    );

    let mut missing = two_row_groups();
    missing[1].chunks.retain(|chunk| chunk.column != 0);
    let error = open(missing);
    assert_eq!(error.class(), ErrorClass::Bug);
    assert_eq!(
        error.as_str(),
        "scanner: row group 3 does not read column 0, which others do"
    );
}
