use super::fixtures::{catalog, two_row_groups};
use super::*;
use std::num::NonZeroU64;
use wcol_parquet::codec::Codec;
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer::{PageRanges, Unsupported};

/// LZ4_RAW: a codec no build decodes.
const LZ4_RAW: i32 = 7;

fn reads() -> Reads {
    Reads {
        window: 8,
        read_bytes: 2 << 20,
        gap_bytes: 128 << 10,
        buffers: 1,
    }
}

/// Each source has addresses of its own, and a chunk too far into a file has none.
#[test]
fn a_scan_reads_its_files_as_one_address_space() {
    for (source, offset) in [(0, 4), (1, 4), (65_534, (1 << 40) + 7)] {
        let at = address(source, offset, 100).unwrap();
        assert_eq!(source_offset(at), (source, offset));
        assert!(at < address(source + 1, 0, 0).unwrap());
    }
    assert_eq!(address(0, (1 << 47) - 100, 100), None);
    assert_eq!(address(0, u64::MAX, 1), None);
    let mut groups = two_row_groups();
    groups[1].chunks[0].offset = 1 << 47;
    assert!(matches!(
        groups_footer(&groups, None, &catalog()),
        Err(Unscannable::TooFar { row_group: 3, .. })
    ));
}

#[test]
fn the_footer_holds_the_scans_chunks_in_its_decode_order() {
    let footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    assert_eq!(footer.columns, [0, 2]);
    let at = |row_group| RowGroupAt {
        source: 7,
        row_group,
    };
    assert_eq!(footer.row_groups, [at(5), at(3)]);
    assert_eq!(footer.footer.rows(), 80);
    let chunk = |start, len, uncompressed, dictionary| Chunk {
        start: address(7, start, len).unwrap(),
        len,
        uncompressed: NonZeroU64::new(uncompressed),
        dictionary,
        codec: Codec::Snappy.code(),
        encodings: Some(1),
        page_ranges: PageRanges::Believed,
    };
    // A chunk spans its dictionary and data reads.
    assert_eq!(*footer.footer.chunk(0, 0), chunk(4000, 800, 5000, None));
    assert_eq!(
        *footer.footer.chunk(0, 1),
        chunk(5000, 1000, 5002, Some(100))
    );
    assert_eq!(*footer.footer.chunk(1, 0), chunk(2000, 600, 3000, None));
    assert_eq!(
        *footer.footer.chunk(1, 1),
        chunk(3000, 800, 3002, Some(100))
    );
    let column = |column| footer.footer.column_type(0, column).unwrap().physical;
    assert_eq!(column(0), Physical::Int64);
    assert_eq!(column(1), Physical::ByteArray);
}

#[test]
fn the_footer_says_which_columns_and_chunks_the_scanner_cannot_scan() {
    let mut nested = catalog();
    nested[2].max_rep = 1;
    let footer = groups_footer(&two_row_groups(), None, &nested).unwrap();
    assert_eq!(footer.footer.column_type(0, 1), Err(Unsupported::Nested));

    let mut groups = two_row_groups();
    for chunk in groups.iter_mut().flat_map(|group| &mut group.chunks) {
        chunk.codec = LZ4_RAW;
    }
    let footer = groups_footer(&groups, None, &catalog()).unwrap();
    assert_eq!(
        footer.footer.column_type(1, 0),
        Err(Unsupported::Codec(LZ4_RAW))
    );
}

#[test]
fn groups_without_a_footer_are_errors() {
    let mut missing = two_row_groups();
    missing[1].chunks.retain(|chunk| chunk.column != 0);
    assert_eq!(
        groups_footer(&missing, None, &catalog()).err(),
        Some(Unscannable::MissingChunk {
            row_group: 3,
            column: 0
        })
    );

    let mut unknown = two_row_groups();
    for group in &mut unknown {
        group.chunks[1].column = 9;
    }
    assert_eq!(
        groups_footer(&unknown, None, &catalog()).err(),
        Some(Unscannable::UnknownColumn(9))
    );
}

/// Groups that make no footer are their planner's bug, said in the footer's own words.
#[test]
fn groups_that_are_no_footer_say_why_in_words() {
    let chunk = FooterError::Chunk {
        row_group: 1,
        column: 2,
    };
    let failed = WcolError::from(Unscannable::Footer(chunk));
    assert_eq!(failed.class(), ErrorClass::Bug);
    assert_eq!(
        failed.as_str(),
        "scanner: the scan's footer: the chunk of column 2 in row group 1 has an offset, size, \
         codec or type that is missing or wrong, or lies outside the file's data"
    );
}

#[test]
fn a_sized_scan_is_the_footers_budgets_and_the_reads_its_chunks_need() {
    // The limit leaves this small scan room for everything the footer bounds.
    let footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    let scan = size_scan(&footer, reads(), 1024, Dictionaries::Lent, SCAN_BYTES_LIMIT);
    let scan = scan.unwrap();
    let columns = [0, 1];
    let budgets = footer_budgets(&footer.footer, &columns).unwrap();
    assert_eq!(
        scan,
        ScannerSettings {
            page_bytes: budgets.page_bytes as u64,
            dictionary_bytes: budgets.dictionary_bytes as u64,
            string_bytes: budgets.string_bytes as u64,
            // Each row group's chunks are one run within the gap (4000..6000 and 2000..3800):
            // a read each, not the planner's eight of 2 MiB.
            window: 2,
            read_bytes: 2000,
            gap_bytes: 128 << 10,
            reads: 2,
        }
    );
    let config = scan_config(&scan, 2, 1024);
    assert_eq!(config.columns, columns);
    assert_eq!(
        (config.window, config.ahead, config.queued_row_groups),
        (2, 1, 2)
    );
    assert_eq!(config.header_bytes, HEADER_BYTES);
}

/// A scan that asks for more buffers than its window holds reads gets the same bytes split
/// between them: a buffer for each of its columns and its reads ahead.
#[test]
fn a_scan_splits_its_window_into_the_buffers_it_asks_for() {
    let footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    let sized = |buffers| {
        let reads = Reads { buffers, ..reads() };
        let scan = size_scan(&footer, reads, 1024, Dictionaries::Lent, SCAN_BYTES_LIMIT).unwrap();
        let config = scan_config(&scan, 2, 1024);
        (
            scan.window,
            scan.read_bytes,
            config.ahead,
            config.queued_row_groups,
        )
    };
    // Two reads of 2000 bytes, as two buffers or as four of 1000; either reads one ahead and
    // queues two row groups.
    assert_eq!(sized(2), (2, 2000, 1, 2));
    assert_eq!(sized(4), (4, 1000, 1, 2));
}

#[test]
fn a_scan_holds_the_scanner_its_dictionary_copy_if_it_makes_one_and_its_row_ids() {
    let mut footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    let scan = size_scan(
        &footer,
        reads(),
        1024,
        Dictionaries::Copied,
        SCAN_BYTES_LIMIT,
    );
    let scan = scan.unwrap();
    let bytes = |footer: &ScanFooter, held| scan_bytes(footer, &scan, 1024, held).unwrap();
    let scanner = bytes_for(&footer.footer, &scan_config(&scan, 2, 1024)).unwrap();
    // `url`, the one column with a dictionary, holds byte arrays, which a copy holds as the
    // scanner charged them, in two `Arc` blocks.
    let arc = 2 * size_of::<usize>() + size_of::<Vec<u8>>();
    let dictionaries = scan.dictionary_bytes as usize + 2 * arc;
    assert!(scan.dictionary_bytes > 0);
    assert_eq!(
        Dictionaries::Copied.copy_bytes(&footer.footer, scan.dictionary_bytes as usize),
        dictionaries
    );
    assert_eq!(bytes(&footer, Dictionaries::Copied), scanner + dictionaries);
    assert_eq!(bytes(&footer, Dictionaries::Lent), scanner);
    footer.row_id = Some(3);
    assert_eq!(
        bytes(&footer, Dictionaries::Copied),
        scanner + dictionaries + 1024 * 9
    );
    assert_eq!(bytes(&footer, Dictionaries::Lent), scanner + 1024 * 9);
}

#[test]
fn a_scan_that_lends_its_dictionaries_gives_them_the_room_a_copy_takes() {
    let footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    let sized = |held, limit| size_scan(&footer, reads(), 1024, held, limit).unwrap();
    let bytes = |held, scan: &ScannerSettings| scan_bytes(&footer, scan, 1024, held);
    let full = sized(Dictionaries::Copied, SCAN_BYTES_LIMIT);
    let fixed = bytes(
        Dictionaries::Lent,
        &ScannerSettings {
            dictionary_bytes: 0,
            ..full
        },
    );
    let mut more = 0;
    for limit in fixed.unwrap() + 1..=bytes(Dictionaries::Copied, &full).unwrap() {
        let (lent, copied) = (
            sized(Dictionaries::Lent, limit),
            sized(Dictionaries::Copied, limit),
        );
        assert!(bytes(Dictionaries::Lent, &lent).unwrap() <= limit);
        assert!(lent.dictionary_bytes >= copied.dictionary_bytes);
        assert!(lent.page_bytes >= copied.page_bytes);
        more += usize::from(lent.dictionary_bytes > copied.dictionary_bytes);
    }
    assert!(
        more > 0,
        "some limits give a lent scan's dictionaries more room"
    );
}

/// Under a limit too small for the footer's bounds, the read window gives up buffers before
/// the pages and dictionaries are cut; where a buffer fewer is not enough, they share the rest.
#[test]
fn pages_and_dictionaries_share_what_the_limit_leaves() {
    for held in [Dictionaries::Lent, Dictionaries::Copied] {
        share_what_the_limit_leaves(held);
    }
}

fn share_what_the_limit_leaves(held: Dictionaries) {
    let footer = groups_footer(&two_row_groups(), None, &catalog()).unwrap();
    let sized = |limit| size_scan(&footer, reads(), 1024, held, limit);
    let full = sized(SCAN_BYTES_LIMIT).unwrap();
    let bytes = |scan: &ScannerSettings| scan_bytes(&footer, scan, 1024, held).unwrap();
    // The scan reads its two row groups a buffer each, so it can give one up.
    assert_eq!(full.window, 2);
    let fewer = ScannerSettings { window: 1, ..full };
    // Its columns are smaller than a writer's page, so what they likely need is their bounds:
    // where one buffer leaves those short, the scan keeps one.
    let fixed = ScannerSettings {
        page_bytes: 0,
        dictionary_bytes: 0,
        ..fewer
    };
    let charge = |dictionary_bytes: u64| {
        bytes(&ScannerSettings {
            dictionary_bytes,
            ..fixed
        }) - bytes(&fixed)
    };
    let (pages, dictionaries) = (full.page_bytes as usize, full.dictionary_bytes);
    assert!(pages > 2 && dictionaries > 2);
    let (mut both_short, mut one_buffer) = (0, 0);
    for limit in bytes(&fixed) + 1..=bytes(&full) + 1 {
        let scan = sized(limit).unwrap();
        assert!(bytes(&scan) <= limit);
        if limit >= bytes(&full) {
            assert_eq!(scan, full);
            continue;
        }
        // Where a buffer fewer leaves the pages and dictionaries their bounds, they keep them.
        if limit >= bytes(&fewer) {
            assert_eq!(scan, fewer);
            one_buffer += 1;
            continue;
        }
        // Otherwise only the pages and dictionaries change, each up to its bound.
        assert_eq!(
            ScannerSettings {
                page_bytes: 0,
                dictionary_bytes: 0,
                ..scan
            },
            fixed
        );
        assert!(scan.page_bytes as usize <= pages && scan.dictionary_bytes <= dictionaries);
        // The room holds less than both bounds, so they share it in proportion to them: the
        // pages get at least their share.
        let room = limit - bytes(&fixed);
        let page_share = room * pages / (pages + charge(dictionaries));
        assert!(scan.page_bytes as usize >= page_share);
        // The dictionaries get the most the rest holds.
        assert!(charge(scan.dictionary_bytes + 1) > room - page_share);
        // And the pages what the dictionaries leave: nothing is left over below a bound.
        assert!(scan.page_bytes as usize == pages || bytes(&scan) == limit);
        both_short +=
            usize::from(scan.page_bytes < full.page_bytes && scan.dictionary_bytes < dictionaries);
    }
    assert!(both_short > 0, "some limits hold neither bound");
    assert!(
        one_buffer > 0,
        "some limits hold both bounds in a buffer fewer"
    );
    // A limit that leaves no room for pages or dictionaries is an error.
    let too_large = |limit| Unscannable::TooLarge {
        bytes: bytes(&fixed),
        limit,
    };
    let before = bytes(&fixed);
    assert_eq!(sized(before), Err(too_large(before)));
    assert_eq!(sized(before - 1), Err(too_large(before - 1)));
}

/// A footer bounds a dictionary by what its page could decompress to. However much room a
/// scan has, it reserves its dictionaries only what they likely need, and its pages their bound.
#[test]
fn a_scan_reserves_its_dictionaries_what_they_likely_need() {
    let mut groups = two_row_groups();
    for (at, chunk) in groups
        .iter_mut()
        .flat_map(|group| &mut group.chunks)
        .enumerate()
    {
        chunk.offset = (at as u64 + 1) * (64 << 20);
        chunk.length = 32 << 20;
        chunk.uncompressed = NonZeroU64::new(64 << 20);
        chunk.dictionary_bytes = chunk.dictionary_bytes.map(|_| 16 << 20);
    }
    let footer = groups_footer(&groups, None, &catalog()).unwrap();
    let scan = size_scan(&footer, reads(), 1024, Dictionaries::Lent, usize::MAX).unwrap();
    let bounds = bounds(&footer, reads()).unwrap();
    let page = LIKELY_PAGE_BYTES as u64;
    assert!(bounds.dictionary_bytes > page);
    assert_eq!(
        (scan.page_bytes, scan.dictionary_bytes),
        (bounds.page_bytes, page)
    );
}

/// A footer that gives a chunk no size leaves its pages all but unbound. The scan reserves them
/// what they likely need, within any limit, and may grow to the bound.
#[test]
fn a_scan_of_a_chunk_of_no_size_reserves_its_pages_what_they_likely_need() {
    let mut groups = two_row_groups();
    for (at, chunk) in groups
        .iter_mut()
        .flat_map(|group| &mut group.chunks)
        .enumerate()
    {
        chunk.offset = (at as u64 + 1) * (64 << 20);
        chunk.length = 32 << 20;
        chunk.uncompressed = NonZeroU64::new(64 << 20);
    }
    groups[1].chunks[0].uncompressed = None;
    let footer = groups_footer(&groups, None, &catalog()).unwrap();
    let sized = |limit| size_scan(&footer, reads(), 1024, Dictionaries::Lent, limit);
    let scan = sized(usize::MAX).unwrap();
    // `url`'s and `id`'s pages.
    let likely = 2 * LIKELY_PAGE_BYTES as u64;
    assert_eq!(scan.page_bytes, likely);
    // What 32 MiB of Snappy can hold, and `id`'s chunk.
    let bounds = bounds(&footer, reads()).unwrap();
    assert_eq!(
        bounds.page_bytes,
        ((32u64 << 20) * 64).div_ceil(3) + (64 << 20)
    );
    let bytes = |scan: &ScannerSettings| scan_bytes(&footer, scan, 1024, Dictionaries::Lent);
    let whole = bytes(&scan).unwrap();
    for limit in (whole / 4..whole).step_by(256 << 10) {
        match sized(limit) {
            Ok(scan) => assert!(bytes(&scan).unwrap() <= limit),
            Err(error) => assert!(matches!(error, Unscannable::TooLarge { .. })),
        }
    }
}

/// A footer bounds a page by its whole chunk, far past what a writer puts in one. Under a
/// limit short of the bounds, a scan keeps as many read buffers as leave its pages and
/// dictionaries what they likely need, and the pages give up their half of the room before
/// the dictionaries go short of theirs.
#[test]
fn a_squeezed_scan_keeps_what_its_dictionaries_likely_need() {
    let mut groups = two_row_groups();
    for (at, chunk) in groups
        .iter_mut()
        .flat_map(|group| &mut group.chunks)
        .enumerate()
    {
        chunk.offset = (at as u64 + 1) * (64 << 20);
        chunk.length = 32 << 20;
        chunk.uncompressed = NonZeroU64::new(64 << 20);
        // A dictionary page this large could decompress to the whole chunk.
        chunk.dictionary_bytes = chunk.dictionary_bytes.map(|_| 16 << 20);
    }
    let footer = groups_footer(&groups, None, &catalog()).unwrap();
    let held = Dictionaries::Lent;
    let sized = |limit| size_scan(&footer, reads(), 1024, held, limit).unwrap();
    let bytes = |scan: &ScannerSettings| scan_bytes(&footer, scan, 1024, held).unwrap();
    let bounds = bounds(&footer, reads()).unwrap();
    let likely = likely(&footer, bounds).unwrap();
    // `url`'s and `id`'s pages, and `url`'s dictionary, at most a likely page each.
    let page = LIKELY_PAGE_BYTES as u64;
    assert_eq!(
        (likely.page_bytes, likely.dictionary_bytes),
        (2 * page, page)
    );
    let at = |scan: ScannerSettings, window| ScannerSettings { window, ..scan };
    let most = bounds.window;
    assert!(most > 1);
    let (mut over_half, mut short) = (0, 0);
    for limit in (bytes(&at(likely, 1)) - page as usize..bytes(&at(likely, most)) + page as usize)
        .step_by(64 << 10)
    {
        let scan = sized(limit);
        assert!(bytes(&scan) <= limit);
        let window = (1..=most)
            .rev()
            .find(|&window| bytes(&at(likely, window)) <= limit)
            .unwrap_or(1);
        assert_eq!(scan.window, window);
        let fixed = ScannerSettings {
            page_bytes: 0,
            dictionary_bytes: 0,
            ..at(bounds, window)
        };
        let room = (limit - bytes(&fixed)) as u64;
        let charge = |dictionary_bytes| {
            (bytes(&ScannerSettings {
                dictionary_bytes,
                ..fixed
            }) - bytes(&fixed)) as u64
        };
        if room >= likely.page_bytes + charge(likely.dictionary_bytes) {
            // Each gets at least its likely need, though the pages' half is less.
            assert!(scan.dictionary_bytes >= likely.dictionary_bytes);
            assert!(scan.page_bytes >= likely.page_bytes);
            over_half += u64::from(charge(likely.dictionary_bytes) > room / 2);
        } else {
            // Short of both, they share the room in proportion to them.
            short += 1;
            let both = likely.page_bytes + charge(likely.dictionary_bytes);
            assert!(scan.page_bytes >= room * likely.page_bytes / both);
            assert!(charge(scan.dictionary_bytes + 1) > room - room * likely.page_bytes / both);
        }
    }
    assert!(
        over_half > 0,
        "some limits give the dictionaries more than half the room"
    );
    assert!(short > 0, "some limits leave less than both likely needs");
}

#[test]
fn a_scan_that_scanner_v2_cannot_run_is_an_error() {
    let mut lz4 = two_row_groups();
    lz4[1].chunks[0].codec = LZ4_RAW;
    let footer = groups_footer(&lz4, None, &catalog()).unwrap();
    let error = Error::Unsupported {
        column: 1,
        row_group: Some(1),
        why: Unsupported::Codec(LZ4_RAW),
    };
    assert_eq!(
        size_scan(&footer, reads(), 1024, Dictionaries::Lent, SCAN_BYTES_LIMIT),
        Err(footer.unscannable(error))
    );
}

/// A scanner's error names the column, by its catalog name, the row group in the file and where
/// in it the page starts, and says what is wrong in words. Only what the scanner does not scan of
/// a valid file is refused; memory may be there another time; a chunk that is wrong is the
/// file's; and its settings are the task's, so a bug.
#[test]
fn a_scanner_s_error_says_what_is_wrong_and_where() {
    use wcol_parquet::column::{ColumnError, Problem};
    use wcol_parquet::{Malformed, Setting};
    let names = ["EventTime".to_string(), "URL".to_string()];
    let row_groups = [40, 41].map(|row_group| RowGroupAt {
        source: 3,
        row_group,
    });
    let column = |problem| {
        Error::Column(ColumnError {
            column: 1,
            row_group: 1,
            page: 3 << OFFSET_BITS | 48_211,
            problem,
        })
    };
    let unsupported = |row_group, why| Error::Unsupported {
        column: 0,
        row_group,
        why,
    };
    let cases = [
        (
            unsupported(Some(0), Unsupported::Codec(LZ4_RAW)),
            ErrorClass::Refused,
            "column 'EventTime' in row group 40: it is compressed with LZ4, which WCOL does not \
             read",
        ),
        (
            unsupported(None, Unsupported::Nested),
            ErrorClass::Refused,
            "column 'EventTime': it is nested, and WCOL reads flat columns",
        ),
        (
            column(Problem::HeaderTooLarge),
            ErrorClass::Refused,
            "column 'URL' in row group 41, page at byte 48211 of the file: its header \
             is longer than the scan has room for",
        ),
        (
            column(Malformed::Encoding(9).into()),
            ErrorClass::Refused,
            "column 'URL' in row group 41, page at byte 48211 of the file: it is encoded as \
             BYTE_STREAM_SPLIT, which WCOL does not read for this column's type",
        ),
        (
            column(Malformed::DictionaryId(7).into()),
            ErrorClass::BadInput,
            "column 'URL' in row group 41, page at byte 48211 of the file: it uses \
             entry 7 of a dictionary that has fewer",
        ),
        (
            Error::OutOfMemory,
            ErrorClass::Retryable,
            "there is not enough memory to read the file",
        ),
        (
            Error::Config(Setting::Window),
            ErrorClass::Bug,
            "scanner: Config(Window)",
        ),
        (Error::RowGroups, ErrorClass::Bug, "scanner: RowGroups"),
    ];
    for (error, class, text) in cases {
        let described = describe(error, &names, &row_groups);
        assert_eq!((described.class(), described.as_str()), (class, text));
        assert_eq!(described.source(), text.contains("row group").then_some(3));
        let unscannable = WcolError::from(Unscannable::Scanner(described.clone()));
        assert_eq!(unscannable, described);
    }
}
