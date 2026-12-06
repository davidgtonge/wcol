use super::*;
use crate::ir::ColumnKind;
use crate::program::types::{DecodeGroup, FetchPiece, LogicalRead, NodeId};
use crate::program::FragmentTail;
use wcol_scanner_v2::encoding::Physical;

const SNAPPY: i32 = 1;
const ZSTD: i32 = 6;

pub(crate) fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical, max_def| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def,
        max_rep: 0,
    };
    vec![
        column("id", ColumnKind::Number, 2, 0),
        column("score", ColumnKind::Number, 5, 1),
        column("url", ColumnKind::Text, 6, 1),
    ]
}

fn read(id: u32, row_group: u32, column: u32, offset: u64, length: u64) -> LogicalRead {
    LogicalRead {
        id,
        scan: 0,
        node: NodeId(0),
        object_id: "t".into(),
        row_group,
        column,
        offset,
        length,
        dictionary: false,
        codec: SNAPPY,
        // The same on each of a chunk's reads.
        uncompressed: u64::from(row_group) * 1000 + u64::from(column),
        encodings: Some(1),
        // `url`'s chunks begin with a dictionary page of 100 bytes.
        dictionary_bytes: (column == 2).then_some(100),
        fetch_id: 0,
        pieces: vec![FetchPiece {
            fetch_id: 0,
            fetch_offset: offset,
            read_offset: 0,
            length,
        }],
    }
}

fn group(row_group: u32, rows: u64, reads: &[&LogicalRead]) -> DecodeGroup {
    DecodeGroup {
        object_id: "t".into(),
        row_group,
        rows,
        columns: reads.iter().map(|read| read.column).collect(),
        reads: reads.iter().map(|read| read.id).collect(),
    }
}

fn fragment(decode: Vec<DecodeGroup>, logical_reads: Vec<LogicalRead>) -> NodeFragment {
    NodeFragment {
        node: NodeId(0),
        decode,
        logical_reads,
        fetches: Vec::new(),
        steps: Vec::new(),
        output_op: 0,
        tail: FragmentTail::default(),
        fetch_depth: 8,
        source: 0,
        row_id: None,
        scan: Scan::Engine,
        claim_units: Vec::new(),
        own_units: Vec::new(),
    }
}

/// Row groups 5 then 3 (decode order), each reading `url` as a dictionary read and a data read,
/// and `id`, in that order.
pub(crate) fn two_row_groups() -> NodeFragment {
    let dictionary = |id, row_group, offset| LogicalRead {
        dictionary: true,
        ..read(id, row_group, 2, offset, 100)
    };
    let reads = vec![
        dictionary(0, 5, 5000),
        read(1, 5, 2, 5100, 900),
        read(2, 5, 0, 4000, 800),
        dictionary(3, 3, 3000),
        read(4, 3, 2, 3100, 700),
        read(5, 3, 0, 2000, 600),
    ];
    let decode = vec![
        group(5, 50, &[&reads[0], &reads[1], &reads[2]]),
        group(3, 30, &[&reads[3], &reads[4], &reads[5]]),
    ];
    fragment(decode, reads)
}

fn reads() -> Reads {
    Reads {
        window: 8,
        read_bytes: 2 << 20,
        gap_bytes: 128 << 10,
    }
}

#[test]
fn the_footer_holds_the_fragments_chunks_in_its_decode_order() {
    let footer = fragment_footer(&two_row_groups(), &catalog()).unwrap();
    assert_eq!(footer.columns, [0, 2]);
    assert_eq!(footer.row_groups, [5, 3]);
    assert_eq!(footer.footer.rows(), 80);
    let chunk = |start, len, uncompressed, dictionary| Chunk {
        start,
        len,
        uncompressed,
        dictionary,
        codec: Ok(Codec::Snappy),
        encodings: Some(1),
    };
    // A chunk spans its dictionary and data reads.
    assert_eq!(footer.footer.chunk(0, 0), chunk(4000, 800, 5000, None));
    assert_eq!(
        footer.footer.chunk(0, 1),
        chunk(5000, 1000, 5002, Some(100))
    );
    assert_eq!(footer.footer.chunk(1, 0), chunk(2000, 600, 3000, None));
    assert_eq!(footer.footer.chunk(1, 1), chunk(3000, 800, 3002, Some(100)));
    let column = |column| footer.footer.column_type(0, column).unwrap().physical;
    assert_eq!(column(0), Physical::Int64);
    assert_eq!(column(1), Physical::ByteArray);
}

#[test]
fn the_footer_says_which_columns_and_chunks_scanner_v2_cannot_scan() {
    let mut nested = catalog();
    nested[2].max_rep = 1;
    let footer = fragment_footer(&two_row_groups(), &nested).unwrap();
    assert_eq!(footer.footer.column_type(0, 1), Err(Unsupported::Nested));

    let mut fragment = two_row_groups();
    for read in &mut fragment.logical_reads {
        read.codec = ZSTD;
    }
    let footer = fragment_footer(&fragment, &catalog()).unwrap();
    assert_eq!(
        footer.footer.column_type(1, 0),
        Err(Unsupported::Codec(ZSTD))
    );
}

#[test]
fn fragments_without_a_footer_are_errors() {
    let mut missing = two_row_groups();
    missing.decode[1].reads.retain(|&read| read != 5);
    assert_eq!(
        fragment_footer(&missing, &catalog()).err(),
        Some(ScanV2Error::MissingChunk {
            row_group: 3,
            column: 0
        })
    );

    let mut unknown = two_row_groups();
    unknown.logical_reads[2].column = 9;
    unknown.logical_reads[5].column = 9;
    assert_eq!(
        fragment_footer(&unknown, &catalog()).err(),
        Some(ScanV2Error::UnknownColumn(9))
    );

    // A chunk's reads disagreeing on any of its footer fields.
    let splits: [fn(&mut LogicalRead); 4] = [
        |read| read.codec = ZSTD,
        |read| read.uncompressed += 1,
        |read| read.encodings = None,
        |read| read.dictionary_bytes = Some(99),
    ];
    for split in splits {
        let mut fragment = two_row_groups();
        split(&mut fragment.logical_reads[1]);
        assert!(matches!(
            fragment_footer(&fragment, &catalog()),
            Err(ScanV2Error::Fragment(FragmentError::SplitChunk { read: 1 }))
        ));
    }
}

#[test]
fn a_sized_scan_is_the_footers_budgets_and_the_planners_reads() {
    // The limit leaves this small scan room for everything the footer bounds.
    let footer = fragment_footer(&two_row_groups(), &catalog()).unwrap();
    let scan = size_scan(&footer, reads(), 1024, SCAN_BYTES_LIMIT).unwrap();
    let columns = [0, 1];
    let budgets = footer_budgets(&footer.footer, &columns).unwrap();
    assert_eq!(
        scan,
        ScanV2 {
            page_bytes: budgets.page_bytes as u64,
            dictionary_bytes: budgets.dictionary_bytes as u64,
            string_bytes: budgets.string_bytes as u64,
            window: 8,
            read_bytes: 2 << 20,
            gap_bytes: 128 << 10,
        }
    );
    let config = scan_config(&scan, 2, 1024);
    assert_eq!(config.columns, columns);
    assert_eq!(
        (config.window, config.ahead, config.queued_row_groups),
        (8, 7, 8)
    );
    assert_eq!(config.header_bytes, HEADER_BYTES);
}

#[test]
fn a_scan_holds_the_scanner_the_engines_dictionaries_and_its_row_ids() {
    let mut footer = fragment_footer(&two_row_groups(), &catalog()).unwrap();
    let scan = size_scan(&footer, reads(), 1024, SCAN_BYTES_LIMIT).unwrap();
    let scanner = bytes_for(&footer.footer, &scan_config(&scan, 2, 1024)).unwrap();
    let dictionaries = 2 * scan.dictionary_bytes as usize;
    assert!(dictionaries > 0);
    assert_eq!(
        scan_bytes(&footer, &scan, 1024).unwrap(),
        scanner + dictionaries
    );
    footer.row_id = Some(3);
    assert_eq!(
        scan_bytes(&footer, &scan, 1024).unwrap(),
        scanner + dictionaries + 1024 * 9
    );
}

#[test]
fn pages_and_dictionaries_share_what_the_limit_leaves() {
    let footer = fragment_footer(&two_row_groups(), &catalog()).unwrap();
    let sized = |limit| size_scan(&footer, reads(), 1024, limit);
    let full = sized(SCAN_BYTES_LIMIT).unwrap();
    let bytes = |scan: &ScanV2| scan_bytes(&footer, scan, 1024).unwrap();
    let fixed = ScanV2 {
        page_bytes: 0,
        dictionary_bytes: 0,
        ..full
    };
    let charge = |dictionary_bytes: u64| {
        bytes(&ScanV2 {
            dictionary_bytes,
            ..fixed
        }) - bytes(&fixed)
    };
    let (pages, dictionaries) = (full.page_bytes as usize, full.dictionary_bytes);
    assert!(pages > 2 && dictionaries > 2);
    let mut both_short = 0;
    for limit in bytes(&fixed) + 1..=bytes(&full) + 1 {
        let scan = sized(limit).unwrap();
        // Only the pages and dictionaries change, each up to its bound, and the scan fits.
        assert_eq!(
            ScanV2 {
                page_bytes: 0,
                dictionary_bytes: 0,
                ..scan
            },
            fixed
        );
        assert!(scan.page_bytes as usize <= pages && scan.dictionary_bytes <= dictionaries);
        assert!(bytes(&scan) <= limit);
        if limit >= bytes(&full) {
            assert_eq!(scan, full);
            continue;
        }
        // The pages get at least half the room, or their bound.
        let room = limit - bytes(&fixed);
        let page_share = pages.min(room / 2);
        assert!(scan.page_bytes as usize >= page_share);
        // The dictionaries get the most the rest holds, or their bound.
        let next = scan.dictionary_bytes + 1;
        assert!(scan.dictionary_bytes == dictionaries || charge(next) > room - page_share);
        // And the pages what the dictionaries leave: nothing is left over below a bound.
        assert!(scan.page_bytes as usize == pages || bytes(&scan) == limit);
        both_short +=
            usize::from(scan.page_bytes < full.page_bytes && scan.dictionary_bytes < dictionaries);
    }
    assert!(both_short > 0, "some limits hold neither bound");
    // A limit that leaves no room for pages or dictionaries is an error.
    let too_large = |limit| ScanV2Error::TooLarge {
        bytes: bytes(&fixed),
        limit,
    };
    let before = bytes(&fixed);
    assert_eq!(sized(before), Err(too_large(before)));
    assert_eq!(sized(before - 1), Err(too_large(before - 1)));
}

#[test]
fn a_scan_that_scanner_v2_cannot_run_is_an_error() {
    let mut zstd = two_row_groups();
    zstd.logical_reads[4].codec = ZSTD;
    zstd.logical_reads[3].codec = ZSTD;
    let footer = fragment_footer(&zstd, &catalog()).unwrap();
    assert!(matches!(
        size_scan(&footer, reads(), 1024, SCAN_BYTES_LIMIT),
        Err(ScanV2Error::Scanner(Error::Unsupported {
            column: 1,
            row_group: Some(1),
            why: Unsupported::Codec(ZSTD),
        }))
    ));
}
