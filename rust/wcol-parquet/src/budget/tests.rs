use super::*;
use std::num::NonZeroU64;

fn regions(bytes: usize, shares: &[Option<u64>]) -> Vec<Range<usize>> {
    let mut regions = Vec::with_capacity(shares.len());
    split(bytes, shares.iter().copied(), &mut regions);
    regions
}

#[test]
fn the_string_buffer_splits_among_the_columns_that_claim_it() {
    let split = regions(10, &[Some(1), None, Some(3), Some(1)]);
    assert_eq!(split, [0..2, 2..2, 2..8, 8..10]);
    assert_eq!(regions(10, &[None, Some(0), None]), [0..0, 0..0, 0..0]);
    assert_eq!(regions(7, &[Some(5), None]), [0..7, 7..7]);
    assert_eq!(regions(0, &[Some(5), Some(1)]), [0..0, 0..0]);
}

#[test]
fn a_short_column_beside_a_long_one_gets_its_chunk() {
    // An equal part is 50: the short column first gets its chunk, 10, and the rest, 90,
    // splits by size, all but a byte of it to the long column.
    assert_eq!(regions(100, &[Some(1_000_000), Some(10)]), [0..89, 89..100]);
    // Two long beside one short: 5 first, then the rest, 95, by size.
    let split = regions(100, &[Some(1 << 40), Some(5), None, Some(1 << 40)]);
    assert_eq!(split, [0..47, 47..52, 52..52, 52..100]);
    // Shares whose sum overflows a u64: 1 first, then the rest, 8, by size.
    assert_eq!(regions(9, &[Some(u64::MAX), Some(1)]), [0..7, 7..9]);
}

#[test]
fn chunks_larger_than_an_equal_part_split_by_size_alone() {
    assert_eq!(
        regions(100, &[Some(600), Some(200), Some(200)]),
        [0..60, 60..80, 80..100]
    );
    assert_eq!(regions(100, &[Some(134), Some(266)]), [0..33, 33..100]);
    assert_eq!(regions(9, &[]), []);
}

/// Columns of Int64, DELTA_BYTE_ARRAY strings, booleans and 2-byte fixed-length arrays,
/// dictionary-encoded: row group 0 of the given sizes, an empty row group 1 of huge ones,
/// and row group 2 of 1 byte each.
fn sized(sizes: [u64; 4]) -> Footer {
    let physicals = [
        Physical::Int64,
        Physical::ByteArray,
        Physical::Boolean,
        Physical::FixedLenByteArray(2),
    ];
    let column = |(i, physical)| footer::Leaf::flat(&format!("c{i}"), physical, true);
    let encodings = [None, Some(Encoding::DeltaByteArray.codes()), None, Some(4)];
    let chunk = |(uncompressed, encodings)| footer::Chunk {
        start: 4,
        len: 1,
        uncompressed: NonZeroU64::new(uncompressed),
        dictionary: None,
        codec: codec::Codec::Uncompressed.code(),
        encodings,
        page_ranges: footer::PageRanges::Believed,
    };
    let groups = [sizes, [u64::MAX; 4], [1; 4]];
    let chunks = groups.iter().flat_map(|g| g.iter().copied().zip(encodings));
    Footer::new(
        physicals.into_iter().enumerate().map(column).collect(),
        vec![10, 0, 5],
        chunks.map(chunk).collect(),
    )
    .unwrap()
}

#[test]
fn footer_budgets_hold_the_row_group_that_needs_the_most() {
    let footer = sized([100, 10, 3, 7]);
    let budgets = |columns: &[usize]| footer_budgets(&footer, columns);
    let all = Budgets {
        // 100 + 2 × 10 + 3 + 7; and 100 + 32 × 3 + 2 × 7, column 1's pages using no
        // dictionary.
        page_bytes: 130,
        dictionary_bytes: 210,
        string_bytes: STRING_BYTES,
    };
    assert_eq!(budgets(&[0, 1, 2, 3]), Ok(all));
    // Column 1's chunk of 10 bytes may begin with a dictionary all the same.
    let grown = Budgets {
        dictionary_bytes: 220,
        ..all
    };
    assert_eq!(growth_budgets(&footer, &[0, 1, 2, 3]), Ok(grown));
    let no_strings = Budgets {
        page_bytes: 103,
        dictionary_bytes: 196,
        string_bytes: 0,
    };
    assert_eq!(budgets(&[0, 2]), Ok(no_strings));
    let none = Budgets {
        page_bytes: 0,
        dictionary_bytes: 0,
        string_bytes: 0,
    };
    assert_eq!(budgets(&[]), Ok(none));
    // Row group 2 needs more than row group 0 for these.
    let small = sized([0, 0, 0, 0]);
    let last = footer_budgets(&small, &[1, 3]).unwrap();
    assert_eq!((last.page_bytes, last.dictionary_bytes), (3, 2));
    let huge = footer_budgets(&sized([u64::MAX, 1, 0, 0]), &[0, 1]).unwrap();
    assert_eq!(
        (huge.page_bytes, huge.dictionary_bytes),
        (usize::MAX, usize::MAX)
    );
}

/// Where the footer gives no size, a page is bound by what its chunk's bytes on disk can
/// decompress to, or by the most a page header can say: never by 0, which no page fits.
#[test]
fn a_chunk_of_no_size_bounds_its_pages_by_its_bytes_on_disk() {
    let budgets = |codec: codec::Codec, len, encoding: Encoding| {
        let chunk = footer::Chunk {
            start: 4,
            len,
            uncompressed: None,
            dictionary: Some(30),
            codec: codec.code(),
            encodings: Some(encoding.codes()),
            page_ranges: footer::PageRanges::Believed,
        };
        let column = footer::Leaf::flat("c", Physical::ByteArray, true);
        let footer = Footer::new(vec![column], vec![1], vec![chunk]).unwrap();
        let budgets = footer_budgets(&footer, &[0]).unwrap();
        let share = string_share(&footer, 0, 0);
        (budgets.page_bytes, budgets.dictionary_bytes, share)
    };
    use codec::Codec as C;
    use Encoding as E;
    let most = i32::MAX as usize;
    assert_eq!(budgets(C::Uncompressed, 300, E::Plain), (300, 30, None));
    // Snappy decompresses at most 64 bytes from 3.
    assert_eq!(budgets(C::Snappy, 300, E::Plain), (6400, 640, None));
    assert_eq!(budgets(C::Snappy, 1 << 40, E::Plain), (most, 640, None));
    assert_eq!(budgets(C::Zstd, 300, E::Plain), (most, most, None));
    // DELTA_BYTE_ARRAY's values take a page's size again, and room among the strings.
    assert_eq!(
        budgets(C::Snappy, 300, E::DeltaByteArray),
        (12_800, 640, Some(6400))
    );
}

/// Two INT64 columns whose chunks lie at `spans`, row group by row group, of `rows` each.
fn placed(rows: &[u64], spans: &[(u64, u64)]) -> Footer {
    let column = |i| footer::Leaf::flat(&format!("c{i}"), Physical::Int64, false);
    let chunk = |&(start, len): &(u64, u64)| footer::Chunk {
        start,
        len,
        uncompressed: NonZeroU64::new(len),
        dictionary: None,
        codec: codec::Codec::Uncompressed.code(),
        encodings: Some(Encoding::Plain.codes()),
        page_ranges: footer::PageRanges::Believed,
    };
    Footer::new(
        (0..2).map(column).collect(),
        rows.to_vec(),
        spans.iter().map(chunk).collect(),
    )
    .unwrap()
}

#[test]
fn the_read_window_holds_what_the_scan_reads_and_no_more() {
    // Two row groups of two adjacent 100-byte chunks; a third row group of no rows, never
    // read, of huge ones.
    let footer = placed(
        &[1, 1, 0],
        &[
            (4, 100),
            (104, 100),
            (204, 100),
            (304, 100),
            (404, 1 << 40),
            (1 << 41, 1),
        ],
    );
    let fit = |footer: &Footer, columns: &[usize], (buffers, read_bytes), gap| {
        let most = ReadWindow {
            buffers,
            read_bytes,
        };
        let fit = fit_reads(footer, columns, most, gap).unwrap();
        (fit.buffers, fit.read_bytes)
    };
    // One read of each row group's 200 bytes: two buffers of 200, not eight of 2 MiB.
    assert_eq!(fit(&footer, &[0, 1], (8, 2 << 20), 0), (2, 200));
    // Reads cut at 64 bytes take four a row group, so the window keeps its eight buffers.
    assert_eq!(fit(&footer, &[0, 1], (8, 64), 0), (8, 64));
    assert_eq!(fit(&footer, &[0, 1], (4, 64), 0), (4, 64));
    // One column: a chunk a row group.
    assert_eq!(fit(&footer, &[1], (8, 2 << 20), 0), (2, 100));
    assert_eq!(fit(&footer, &[], (8, 2 << 20), 0), (1, 1));
    // Chunks 10 bytes apart join only within the gap allowed.
    let gapped = placed(&[1], &[(4, 100), (114, 100)]);
    let fit = |gap| fit(&gapped, &[0, 1], (8, 2 << 20), gap);
    assert_eq!(fit(9), (2, 100));
    assert_eq!(fit(10), (1, 210));
}

/// Only values that are packed claim string room: a byte array's delta values, any
/// fixed-length array's values, and anything a footer does not describe.
#[test]
fn string_room_is_claimed_only_where_values_are_packed() {
    use Encoding as E;
    let claims = |physical, encodings: Option<&[E]>| {
        let column = footer::Leaf::flat("c", physical, true);
        let codes = encodings.map(|es| es.iter().fold(0, |set, e| set | e.codes()));
        let chunk = footer::Chunk {
            start: 4,
            len: 10,
            uncompressed: NonZeroU64::new(77),
            dictionary: None,
            codec: codec::Codec::Uncompressed.code(),
            encodings: codes,
            page_ranges: footer::PageRanges::Believed,
        };
        let footer = Footer::new(vec![column], vec![1], vec![chunk]).unwrap();
        string_share(&footer, 0, 0).is_some()
    };
    let bytes = Physical::ByteArray;
    assert!(!claims(bytes, Some(&[E::Plain])));
    assert!(!claims(bytes, Some(&[E::Dictionary])));
    assert!(!claims(bytes, Some(&[E::Plain, E::Dictionary])));
    assert!(claims(bytes, Some(&[E::DeltaLengthByteArray])));
    assert!(claims(bytes, Some(&[E::Plain, E::DeltaByteArray])));
    assert!(claims(bytes, None));
    let fixed = Physical::FixedLenByteArray(16);
    assert!(claims(fixed, Some(&[E::Plain])));
    assert!(claims(fixed, Some(&[E::DeltaByteArray])));
    assert!(!claims(fixed, Some(&[E::Dictionary])));
    assert!(claims(fixed, None));
    assert!(!claims(Physical::Int64, None));
}

#[test]
fn a_dictionary_is_bound_by_its_page_on_disk() {
    let chunk = |codec, dictionary| footer::Chunk {
        start: 4,
        len: 100,
        uncompressed: NonZeroU64::new(1000),
        dictionary,
        codec,
        encodings: Some(Encoding::Plain.codes()),
        page_ranges: footer::PageRanges::Believed,
    };
    let bound = |codec, dictionary| dictionary_bound(&chunk(codec, dictionary), 1000);
    let (plain, snappy) = (
        codec::Codec::Uncompressed.code(),
        codec::Codec::Snappy.code(),
    );
    assert_eq!(bound(plain, Some(30)), Some(30));
    // Snappy decompresses at most 64 bytes from 3: 30 bytes to 640.
    assert_eq!(bound(snappy, Some(30)), Some(640));
    assert_eq!(bound(snappy, Some(60)), Some(1000));
    assert_eq!(bound(codec::Codec::Gzip.code(), Some(30)), Some(1000));
    assert_eq!(bound(6, Some(30)), Some(1000));
    // No dictionary offset: none, unless the data pages may use one.
    assert_eq!(bound(snappy, None), None);
    let ids = footer::Chunk {
        encodings: Some(Encoding::Dictionary.codes()),
        ..chunk(snappy, None)
    };
    assert_eq!(dictionary_bound(&ids, 1000), Some(1000));
    let unknown = footer::Chunk {
        encodings: None,
        ..chunk(snappy, None)
    };
    assert_eq!(dictionary_bound(&unknown, 1000), Some(1000));
}

#[test]
fn footer_budgets_check_the_columns() {
    let footer = sized([1; 4]);
    let columns = Err(Error::Config(Setting::Columns));
    assert_eq!(footer_budgets(&footer, &[1, 0]), columns);
    assert_eq!(footer_budgets(&footer, &[1, 1]), columns);
    assert_eq!(footer_budgets(&footer, &[4]), columns);
    let (mut leaves, row_groups, chunks) = footer.clone().into_parts();
    leaves[2].max_rep = 1;
    let unsupported = Footer::new(leaves, row_groups, chunks).unwrap();
    let nested = Err(Error::Unsupported {
        column: 2,
        row_group: None,
        why: Unsupported::Nested,
    });
    assert_eq!(footer_budgets(&unsupported, &[2]), nested);
    assert!(footer_budgets(&unsupported, &[3]).is_ok());
}

#[test]
fn shares_too_large_to_multiply_still_split_the_whole_buffer() {
    let huge = Some(u64::MAX);
    let split = regions(usize::MAX, &[huge, huge, huge, None, huge]);
    let quarter = usize::MAX / 4;
    assert_eq!(split[0], 0..quarter);
    assert_eq!(split[3].len(), 0);
    assert_eq!(split[4].end, usize::MAX);
    assert!(split.windows(2).all(|w| w[0].end == w[1].start));
}
