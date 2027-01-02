use super::lending::lent_slot;
use super::room::room_for;
use super::*;
use crate::program::types::CLAIM_TICKETS;
use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use crate::tasks::scan::program::scanner::fixtures::{catalog, two_row_groups};
use crate::tasks::scan::program::scanner::ScannerSettings;
use crate::tasks::scan::program::{ScanInput, ScanOutput, ScanSource};
use std::num::NonZeroU64;
use wcol_data::error::ErrorClass;
use wcol_data::{DictEntries, Entries};
use wcol_parquet::footer::PageRanges;
use wcol_parquet::TooLarge;

#[test]
fn row_groups_at_hand_are_given_before_another_unit_is_claimed() {
    assert_eq!(answer(4, 6, More::Claimable), Answer::Give(4));
    assert_eq!(answer(4, 2, More::Claiming(1)), Answer::Give(2));
    assert_eq!(answer(1, 3, More::Nothing), Answer::Give(1));
    assert_eq!(answer(4, 0, More::Claimable), Answer::Claim);
    assert_eq!(answer(4, 0, More::Claiming(1)), Answer::Hold);
    assert_eq!(answer(4, 0, More::Nothing), Answer::NoMore);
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
fn columns_read_for_their_predicates_alone_are_not_lent() {
    use wcol_parquet::ColumnRole;
    assert!(lent_slot(&[], 0));
    assert!(!lent_slot(&[ColumnRole::FilterOnly], 0));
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
    use wcol_parquet::footer;
    use wcol_parquet::footer::Footer;
    use wcol_parquet::{Codec, Encoding, Physical};
    let footer_of = |physical| {
        let column = footer::Leaf::flat("c", physical, false);
        let chunk = footer::Chunk {
            start: 4,
            len: 10,
            uncompressed: NonZeroU64::new(10),
            dictionary: None,
            codec: Codec::Uncompressed.code(),
            encodings: Some(Encoding::Dictionary.codes()),
            page_ranges: PageRanges::Believed,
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
        uncompressed: None,
        encodings: None,
        page_ranges: PageRanges::Believed,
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
            constants: Default::default(),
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
    skipping.give(at_most(35));
    assert_eq!(skipping.room(7), 7);
    assert_eq!(excluded(&skipping), none);
    skipping.give(at_most(25));
    assert_eq!(excluded(&skipping), vec![2]);
    skipping.give(at_most(9));
    assert_eq!(
        excluded(&skipping),
        vec![0, 2],
        "a row group without bounds is read"
    );
    skipping.give(Predicate::Compare {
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
/// footer's bound; a dictionary's grows by what it lacks.
#[test]
fn a_scan_asks_for_room_up_to_its_footers_bound() {
    let budgets = |page_bytes, dictionary_bytes| Budgets {
        page_bytes,
        dictionary_bytes,
        string_bytes: 7,
    };
    let (now, bound) = (budgets(100, 50), budgets(450, 80));
    let page = |page, held| {
        Shortage::Page(TooLarge {
            page,
            held,
            arena: 100,
        })
    };
    let dictionary = |needs| Shortage::Dictionary { needs, free: 10 };
    for (shortage, wanted) in [
        (page(30, 90), Some(budgets(200, 50))),
        (page(300, 90), Some(budgets(390, 50))),
        (page(360, 90), Some(budgets(450, 50))),
        (page(361, 90), None),
        (dictionary(40), Some(budgets(100, 80))),
        (dictionary(41), None),
        (Shortage::Ids { needs: 40 }, Some(now)),
    ] {
        assert_eq!(room_for(shortage, now, bound), wanted, "{shortage:?}");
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
        ParquetScan::open(&program, &parquet, Dictionaries::Lent, Fusion::default())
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

/// A page of 100 INT64 values, of 800 bytes, in a file of only that.
fn one_page_file() -> Vec<u8> {
    // Its header: a V1 data page of 800 bytes, stored as they are, and of 100 PLAIN values.
    let header = [
        0x15, 0x00, 0x15, 0xc0, 0x0c, 0x15, 0xc0, 0x0c, 0x2c, 0x15, 0xc8, 0x01, 0x15, 0x00, 0x15,
        0x06, 0x15, 0x06, 0x00, 0x00,
    ];
    let values = (0..100i64).flat_map(i64::to_le_bytes);
    b"PAR1"
        .iter()
        .copied()
        .chain(header)
        .chain(values)
        .collect()
}

/// A scan of [`one_page_file`] with room for pages of 100 bytes, whose footer says that its chunk
/// decompresses to `size`.
fn short_of_room(file: &[u8], size: u64) -> ParquetScan {
    let parquet = RowGroups {
        groups: vec![IngestGroup {
            source: 0,
            row_group: 0,
            rows: 100,
            chunks: vec![IngestGroupChunk {
                column: 0,
                offset: 4,
                codec: 0,
                length: file.len() as u32 - 4,
                uncompressed: NonZeroU64::new(size),
                encodings: Some(1),
                page_ranges: PageRanges::Believed,
                dictionary_bytes: None,
                int_range: None,
            }],
            deleted: Default::default(),
            constants: Default::default(),
        }],
        scan: ScannerSettings {
            page_bytes: 100,
            window: 1,
            reads: 1,
            read_bytes: 1 << 10,
            ..ScannerSettings::default()
        },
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
    ParquetScan::open(&program, &parquet, Dictionaries::Lent, Fusion::default()).unwrap()
}

/// The rows of `scan`'s next batch, or `None` where it waits for room instead.
fn next_rows(scan: &mut ParquetScan, file: &[u8]) -> WcolResult<Option<usize>> {
    for _ in 0..100 {
        let mut views = Vec::new();
        let (ticket, at, len) = match scan.next(&mut views)? {
            Next::Read {
                ticket,
                offset,
                length,
                ..
            } => (ticket, offset as usize, length as usize),
            Next::Stepped => continue,
            Next::Grow => return Ok(None),
            Next::Rows(batch, _) => return Ok(Some(batch.row_count)),
            other => panic!("{other:?}"),
        };
        scan.room(ticket)?.copy_from_slice(&file[at..][..len]);
        scan.landed(ticket, len)?;
    }
    panic!("the scan goes on for ever");
}

/// A page past its room waits for the host's answer, however often the scan is stepped: with the
/// room, its rows come. Refused it, the scan ends, and says what it lacked. So it does past the
/// footer's bound, where there is none to ask for: that is the file's fault, whose page is larger
/// than its footer says.
#[test]
fn a_scan_with_no_room_for_a_page_ends_and_does_not_ask_for_ever() {
    let file = one_page_file();
    let lacks = "column 'id' in row group 0, page at byte 4 of the file: it needs 800 bytes, and \
                 the scan has 100 for pages, 0 of them in use";

    let mut granted = short_of_room(&file, 820);
    assert_eq!(next_rows(&mut granted, &file), Ok(None));
    assert_eq!(next_rows(&mut granted, &file), Ok(None), "until answered");
    granted.grown(Grant::Granted).unwrap();
    assert_eq!(next_rows(&mut granted, &file), Ok(Some(100)));

    let mut refused = short_of_room(&file, 820);
    assert_eq!(next_rows(&mut refused, &file), Ok(None));
    let error = refused.grown(Grant::Refused).unwrap_err();
    assert_eq!(error.class(), ErrorClass::Refused);
    assert!(error.as_str().contains(lacks), "{error}");

    let mut past_bound = short_of_room(&file, 400);
    for _ in 0..2 {
        let error = next_rows(&mut past_bound, &file).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput);
        assert_eq!(error.source_index(), Some(0));
        assert_eq!(
            error.as_str(),
            format!("{lacks}: more than the file's footer says its pages and dictionaries take")
        );
    }
    assert!(past_bound.growth().is_none(), "there is none to ask for");
}

/// A file of none of its columns, whose rows all have the same: the scan reads nothing of it.
#[test]
fn a_scan_makes_the_rows_of_columns_its_files_lack() {
    use wcol_data::WcolColumn;
    let (id, url) = (7i64.to_le_bytes(), b"/a");
    let group = |row_group, constants| IngestGroup {
        source: 0,
        row_group,
        rows: 700,
        chunks: [0, 2].map(IngestGroupChunk::absent).into(),
        deleted: Default::default(),
        constants,
    };
    let value = |bytes: &[u8]| Some(bytes.into());
    let told = [(0, value(&id)), (2, value(url))].into();
    // `url` is NULL in the second, and `id` cannot be.
    let parquet = RowGroups {
        groups: vec![group(0, told), group(1, [(0, value(&id))].into())],
        scan: ScannerSettings {
            page_bytes: 1 << 10,
            dictionary_bytes: 1 << 10,
            string_bytes: 1 << 10,
            window: 2,
            reads: 2,
            read_bytes: 1 << 10,
            ..ScannerSettings::default()
        },
    };
    let open = |parquet: &RowGroups| {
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
        ParquetScan::open(&program, parquet, Dictionaries::Lent, Fusion::default())
    };
    let mut scan = open(&parquet).unwrap();
    let (mut rows, mut nulls) = (0, 0);
    loop {
        let mut views = Vec::new();
        let batch = match scan.next(&mut views).unwrap() {
            Next::Stepped => continue,
            Next::Rows(batch, _) => batch,
            Next::Done => break,
            other => panic!("{other:?}"),
        };
        rows += batch.row_count;
        for column in batch.columns {
            let present = column.present();
            if present.contains(&0) {
                assert!(column.column() == 2 && present.iter().all(|&byte| byte == 0));
                nulls += present.len();
                continue;
            }
            let WcolColumn::DictId {
                ids, dictionary, ..
            } = column
            else {
                panic!("{column:?}");
            };
            assert!(ids.iter().all(|&id| id == 0));
            let entries = match column.column() {
                0 => Entries::Int64(&id),
                _ => Entries::Bytes(&[2], url),
            };
            assert_eq!(dictionary.as_entries(), entries);
        }
    }
    assert_eq!((rows, nulls), (1400, 700));

    // One that its table cannot tell is not taken for NULL.
    let untold = RowGroups {
        groups: vec![group(0, [(0, value(&id)), (2, None)].into())],
        ..parquet.clone()
    };
    let error = open(&untold).err().unwrap();
    assert_eq!(error.class(), ErrorClass::Bug);
}
