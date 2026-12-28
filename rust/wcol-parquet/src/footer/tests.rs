use super::*;
use compact_parquet_thrift::{SliceSink, WireType, Writer};
use wcol_data::catalog::TimeUnit;

/// A `SchemaElement`: name, physical type, type length, repetition and children.
type El = (
    &'static str,
    Option<i32>,
    Option<i32>,
    Option<i32>,
    Option<i32>,
);

fn leaf(name: &'static str, physical: i32, repetition: i32) -> El {
    let length = (physical == 7).then_some(16);
    (name, Some(physical), length, Some(repetition), None)
}

fn group(name: &'static str, repetition: i32, children: i32) -> El {
    (name, None, None, Some(repetition), Some(children))
}

/// Each row group's rows, if given, and column chunks.
type Groups = Vec<(Option<i64>, Vec<Cc>)>;

/// A column chunk's metadata, as a writer gives it.
#[derive(Clone, Copy)]
struct Cc {
    physical: Option<i32>,
    codec: Option<i32>,
    data: Option<i64>,
    dictionary: Option<i64>,
    compressed: Option<i64>,
    uncompressed: Option<i64>,
    encodings: Option<&'static [i32]>,
    /// `encoding_stats`: (page type, encoding, count).
    stats: Option<&'static [(i32, i32, i32)]>,
    external: bool,
}

fn cc(physical: i32, data: i64, len: i64) -> Cc {
    Cc {
        physical: Some(physical),
        codec: Some(1),
        data: Some(data),
        dictionary: None,
        compressed: Some(len),
        uncompressed: Some(len * 2),
        encodings: Some(&[0, 3]),
        stats: None,
        external: false,
    }
}

/// File metadata in Thrift: the schema, then each row group's rows and chunks, then the
/// file's rows (when given).
fn metadata(schema: &[El], groups: &[(Option<i64>, Vec<Cc>)], rows: Option<i64>) -> Vec<u8> {
    metadata_lists(schema, groups, rows, 1)
}

/// The same, with the row groups' list written `lists` times.
fn metadata_lists(
    schema: &[El],
    groups: &[(Option<i64>, Vec<Cc>)],
    rows: Option<i64>,
    lists: usize,
) -> Vec<u8> {
    let mut buffer = vec![0u8; 1 << 16];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_i32(1, 2)?;
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, schema.len() as u32)?;
        for &(name, physical, length, repetition, children) in schema {
            w.structure(|w| {
                let fields = [(1, physical), (2, length), (3, repetition)];
                for (id, value) in fields {
                    value.map_or(Ok(()), |v| w.field_i32(id, v))?;
                }
                w.field_binary(4, name.as_bytes())?;
                children.map_or(Ok(()), |v| w.field_i32(5, v))
            })?;
        }
        if let Some(rows) = rows {
            w.field_i64(3, rows)?;
        }
        for _ in 0..lists {
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, groups.len() as u32)?;
            for (rows, chunks) in groups {
                w.structure(|w| {
                    w.field_header(1, WireType::List)?;
                    w.list_header(WireType::Struct, chunks.len() as u32)?;
                    for c in chunks {
                        w.structure(|w| {
                            if c.external {
                                w.field_binary(1, b"other.parquet")?;
                            }
                            w.field_i64(2, 0)?;
                            w.field_struct(3, |w| {
                                c.physical.map_or(Ok(()), |v| w.field_i32(1, v))?;
                                if let Some(codes) = c.encodings {
                                    w.field_header(2, WireType::List)?;
                                    w.list_header(WireType::I32, codes.len() as u32)?;
                                    codes.iter().try_for_each(|&code| w.i32(code))?;
                                }
                                c.codec.map_or(Ok(()), |v| w.field_i32(4, v))?;
                                if let Some(stats) = c.stats {
                                    w.field_header(13, WireType::List)?;
                                    w.list_header(WireType::Struct, stats.len() as u32)?;
                                    for &(page, encoding, count) in stats {
                                        w.structure(|w| {
                                            w.field_i32(1, page)?;
                                            w.field_i32(2, encoding)?;
                                            w.field_i32(3, count)
                                        })?;
                                    }
                                }
                                w.field_i64(5, 1)?;
                                c.uncompressed.map_or(Ok(()), |v| w.field_i64(6, v))?;
                                c.compressed.map_or(Ok(()), |v| w.field_i64(7, v))?;
                                c.data.map_or(Ok(()), |v| w.field_i64(9, v))?;
                                c.dictionary.map_or(Ok(()), |v| w.field_i64(11, v))
                            })
                        })?;
                    }
                    w.field_i64(2, 0)?;
                    rows.map_or(Ok(()), |v| w.field_i64(3, v))
                })?;
            }
        }
        Ok(())
    })
    .unwrap();
    w.into_inner().as_written().to_vec()
}

/// Where the data ends in the files built here.
const END: u64 = 1000;

/// Three columns, in two row groups of 10 and 5 rows.
fn flat() -> (Vec<El>, Groups) {
    let schema = vec![
        group("schema", 0, 3),
        leaf("id", 2, 0),
        leaf("name", 6, 1),
        leaf("uuid", 7, 1),
    ];
    let groups = vec![
        (
            Some(10),
            vec![cc(2, 4, 100), cc(6, 104, 100), cc(7, 204, 100)],
        ),
        (
            Some(5),
            vec![cc(2, 304, 50), cc(6, 354, 50), cc(7, 404, 50)],
        ),
    ];
    (schema, groups)
}

fn read_flat(change: impl FnOnce(&mut Vec<El>, &mut Groups)) -> Result<Footer, FooterError> {
    let (mut schema, mut groups) = flat();
    change(&mut schema, &mut groups);
    read(&metadata(&schema, &groups, Some(15)), END)
}

fn layouts(footer: &Footer) -> Vec<Result<Layout, Unsupported>> {
    (0..footer.leaves.len()).map(|c| footer.layout(c)).collect()
}

fn optional(physical: Physical) -> Result<Layout, Unsupported> {
    Ok(Layout {
        physical,
        optional: true,
    })
}

/// A footer built from a read footer's parts is that footer; parts that cannot work are
/// errors, as `read` gives them.
#[test]
fn a_footer_is_built_from_its_parts_and_checked() {
    let read = read_flat(|_, _| {}).unwrap();
    let parts = || {
        (
            read.leaves.clone(),
            read.row_groups.clone(),
            read.chunks.clone(),
        )
    };
    let (columns, row_groups, chunks) = parts();
    assert_eq!(Footer::new(columns, row_groups, chunks), Ok(read.clone()));
    assert_eq!(read.clone().into_parts(), parts());

    let (_, row_groups, chunks) = parts();
    assert_eq!(
        Footer::new(Vec::new(), row_groups, chunks),
        Err(FooterError::Schema)
    );
    let (mut columns, row_groups, chunks) = parts();
    columns[2].type_length = Some(0);
    assert_eq!(
        Footer::new(columns, row_groups, chunks),
        Err(FooterError::Schema)
    );
    let (columns, row_groups, mut chunks) = parts();
    chunks.pop();
    assert_eq!(
        Footer::new(columns, row_groups, chunks),
        Err(FooterError::RowGroup(1))
    );
    let (columns, row_groups, mut chunks) = parts();
    chunks.push(chunks[0]);
    assert_eq!(
        Footer::new(columns, row_groups, chunks),
        Err(FooterError::RowGroup(2))
    );
    let bad = Err(FooterError::Chunk {
        row_group: 1,
        column: 1,
    });
    let (columns, row_groups, mut chunks) = parts();
    chunks[4].start = 3;
    assert_eq!(Footer::new(columns, row_groups, chunks), bad);
    let (columns, row_groups, mut chunks) = parts();
    chunks[4].len = u64::MAX;
    assert_eq!(Footer::new(columns, row_groups, chunks), bad);
    // A dictionary page that fills the chunk leaves no room for its data pages.
    let (columns, row_groups, mut chunks) = parts();
    chunks[4].dictionary = Some(chunks[4].len);
    assert_eq!(Footer::new(columns, row_groups, chunks), bad);
    let (columns, row_groups, mut chunks) = parts();
    chunks[4].dictionary = Some(chunks[4].len - 1);
    assert!(Footer::new(columns, row_groups, chunks).is_ok());
    let (columns, mut row_groups, chunks) = parts();
    row_groups[1] = u64::MAX;
    assert_eq!(
        Footer::new(columns, row_groups, chunks),
        Err(FooterError::Rows)
    );
}

#[test]
fn a_flat_file_is_read() {
    let footer = read_flat(|_, _| {}).unwrap();
    let names: Vec<_> = footer.leaves().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "uuid"]);
    assert_eq!(
        footer.leaves()[2],
        Leaf::flat("uuid", Physical::FixedLenByteArray(16), true)
    );
    assert_eq!(
        layouts(&footer),
        [
            Ok(Layout {
                physical: Physical::Int64,
                optional: false
            }),
            optional(Physical::ByteArray),
            optional(Physical::FixedLenByteArray(16)),
        ]
    );
    assert_eq!(
        (footer.row_groups.as_slice(), footer.rows()),
        (&[10, 5][..], 15)
    );
    let chunk = Chunk {
        start: 354,
        len: 50,
        uncompressed: std::num::NonZeroU64::new(100),
        dictionary: None,
        codec: Codec::Snappy.code(),
        encodings: Some(1 | 1 << 3),
        page_ranges: PageRanges::Believed,
    };
    assert_eq!(*footer.chunk(1, 1), chunk);
    let column = ColumnType {
        physical: Physical::ByteArray,
        optional: true,
        codec: Codec::Snappy,
    };
    assert_eq!(footer.column_type(1, 1), Ok(column));
}

#[test]
fn only_parquet_net_misstates_timestamps() {
    for writer in [
        "Parquet.Net version 4.25.0 (build 687fbb462e94eddd1dc5a0aa26f33ba8e53f60e3)",
        "Parquet.Net version 6.2.0 (build 57c3494f8d)",
        "Parquet.Net version LocalDev (build Local)",
        "Parquet.Net",
    ] {
        assert!(misstates_timestamps(writer.as_bytes()), "{writer}");
    }
    for writer in [
        "",
        "parquet-mr version 1.16.0 (build 402c3810c372d29603e181771acebfecc71bef61)",
        "parquet-cpp-arrow version 26.0.0",
        "parquet-rs version 4.1.0",
        "DuckDB version v2.0.0-dev88462 (build 38479865",
        "compact-parquet-thrift",
    ] {
        assert!(!misstates_timestamps(writer.as_bytes()), "{writer}");
    }
}

#[test]
fn a_chunk_may_use_the_encodings_its_footer_lists_or_any_if_none() {
    let footer = read_flat(|_, groups| {
        groups[0].1[1].encodings = Some(&[2, 0, 7]);
        groups[0].1[2].encodings = Some(&[]);
        groups[1].1[1].encodings = None;
        // The stats name the data pages' encodings, and win over the list.
        groups[1].1[2].encodings = Some(&[0, 8]);
        groups[1].1[2].stats = Some(&[(2, 0, 1), (0, 8, 3)]);
        groups[1].1[0].encodings = None;
        groups[1].1[0].stats = Some(&[(3, 7, 1)]);
    })
    .unwrap();
    let may_use = |g, c, e| footer.chunk(g, c).may_use(e);
    assert!(may_use(0, 1, Encoding::Dictionary) && may_use(0, 1, Encoding::DeltaByteArray));
    assert!(!may_use(0, 1, Encoding::Rle) && !may_use(0, 1, Encoding::DeltaLengthByteArray));
    assert!(may_use(0, 2, Encoding::Dictionary) && may_use(0, 2, Encoding::Plain));
    assert!(may_use(1, 1, Encoding::DeltaByteArray) && may_use(1, 1, Encoding::Plain));
    assert!(may_use(1, 2, Encoding::Dictionary) && !may_use(1, 2, Encoding::Plain));
    assert!(may_use(1, 0, Encoding::DeltaByteArray) && !may_use(1, 0, Encoding::Plain));
}

#[test]
fn nesting_is_supported_up_to_one_optional_level() {
    let schema = [
        group("schema", 0, 5),
        group("required", 0, 2),
        leaf("a", 1, 1),
        leaf("b", 1, 0),
        group("optional", 1, 2),
        leaf("c", 1, 0),
        leaf("d", 1, 1),
        group("list", 2, 1),
        leaf("e", 1, 0),
        leaf("f", 1, 2),
        leaf("g", 1, 1),
    ];
    let chunks = (0..7).map(|i| cc(1, 4 + i * 10, 10)).collect();
    let footer = read(&metadata(&schema, &[(Some(3), chunks)], Some(3)), END).unwrap();
    let required = Ok(Layout {
        physical: Physical::Int32,
        optional: false,
    });
    let nested = Err(Unsupported::Nested);
    let int32 = optional(Physical::Int32);
    assert_eq!(
        layouts(&footer),
        [int32, required, int32, nested, nested, nested, int32]
    );
    // Each leaf is named by its path, so no two share a name.
    let names: Vec<_> = footer.leaves().iter().map(|c| c.name.as_str()).collect();
    let paths = [
        "required.a",
        "required.b",
        "optional.c",
        "optional.d",
        "list.e",
    ];
    assert_eq!(names, [&paths[..], &["f", "g"]].concat());
    assert_eq!(footer.column_type(0, 3), Err(Unsupported::Nested));
}

#[test]
fn unsupported_types_and_codecs_fail_only_their_columns() {
    let footer = read_flat(|schema, groups| {
        schema[1] = leaf("time", 3, 0);
        groups[0].1[0].physical = Some(3);
        groups[1].1[0].physical = Some(3);
        groups[1].1[2].codec = Some(7);
    })
    .unwrap();
    assert_eq!(footer.layout(0), Err(Unsupported::Int96));
    assert_eq!(footer.column_type(0, 0), Err(Unsupported::Int96));
    assert_eq!(footer.column_type(1, 2), Err(Unsupported::Codec(7)));
    assert!(footer.column_type(0, 2).is_ok());
}

/// The format gains codecs: one it does not define yet, in a chunk of one column, leaves the
/// footer read and every other chunk scanned. Only a scan of that chunk is refused.
#[test]
fn a_codec_the_format_does_not_define_fails_only_its_chunk() {
    for code in [8, 99, -1] {
        let footer = read_flat(|_, groups| groups[1].1[2].codec = Some(code)).unwrap();
        assert_eq!(footer.column_type(1, 2), Err(Unsupported::Codec(code)));
        for (row_group, column) in [(0, 2), (1, 0), (1, 1)] {
            assert!(footer.column_type(row_group, column).is_ok(), "{code}");
        }
    }
}

#[test]
fn a_dictionary_offset_counts_only_before_the_data_page() {
    let start = |dictionary| {
        let footer = read_flat(|_, groups| groups[0].1[1].dictionary = dictionary).unwrap();
        let chunk = footer.chunk(0, 1);
        (chunk.start, chunk.dictionary)
    };
    assert_eq!(start(None), (104, None));
    assert_eq!(start(Some(110)), (104, None));
    assert_eq!(start(Some(0)), (104, None));
    assert_eq!(start(Some(-5)), (104, None));
    // A real one, before the data page; the chunk's length then counts from it, and its
    // dictionary page is what lies before the data page.
    let footer = read_flat(|_, groups| {
        let c = &mut groups[0].1[1];
        (c.dictionary, c.data) = (Some(104), Some(150));
    })
    .unwrap();
    let chunk = footer.chunk(0, 1);
    assert_eq!(
        (chunk.start, chunk.len, chunk.dictionary),
        (104, 100, Some(46))
    );
}

/// parquet-cpp gives an empty table's chunks a data page at 0, before its dictionary page. None
/// of their pages is read, where those of a row group of some rows must lie in the file.
#[test]
fn a_chunk_of_no_rows_may_lie_anywhere() {
    let placed = |rows| {
        let (schema, mut groups) = flat();
        groups[1].0 = Some(rows);
        let name = &mut groups[1].1[1];
        (name.data, name.dictionary) = (Some(0), Some(354));
        read(&metadata(&schema, &groups, Some(10 + rows)), END)
    };
    let footer = placed(0).unwrap();
    let none = Chunk {
        codec: Codec::Snappy.code(),
        ..Chunk::ABSENT
    };
    assert_eq!((footer.rows(), *footer.chunk(1, 1)), (10, none));
    // One in its place is kept as it is.
    assert_eq!(
        (footer.chunk(1, 2).start, footer.chunk(1, 2).len),
        (404, 50)
    );
    let (row_group, column) = (1, 1);
    assert_eq!(placed(5), Err(FooterError::Chunk { row_group, column }));
}

/// No page takes 0 bytes, so a footer that says a chunk's do says nothing: the chunk may still be
/// read, and is weighed by its bytes in the file.
#[test]
fn a_chunk_said_to_decompress_to_nothing_has_no_size() {
    let footer = read_flat(|_, groups| groups[1].1[1].uncompressed = Some(0)).unwrap();
    let chunk = footer.chunk(1, 1);
    assert_eq!((chunk.uncompressed, chunk.weight()), (None, 50));
    let sized = footer.chunk(0, 1);
    assert_eq!(
        sized.uncompressed.map(|size| size.get()),
        Some(sized.weight())
    );
    assert!(!footer.sizes_every_chunk());
    assert!(read_flat(|_, _| {}).unwrap().sizes_every_chunk());
}

#[test]
fn bad_footers_are_errors() {
    type Change = fn(&mut Vec<El>, &mut Groups);
    let chunk = |row_group, column| FooterError::Chunk { row_group, column };
    let cases: [(Change, FooterError); 23] = [
        (|_, g| g[1].1[2].data = None, chunk(1, 2)),
        (|_, g| g[1].1[2].data = Some(-1), chunk(1, 2)),
        // The data page past the chunk's end, its dictionary page at the start.
        (
            |_, g| (g[1].1[2].dictionary, g[1].1[2].data) = (Some(404), Some(454)),
            chunk(1, 2),
        ),
        (|_, g| g[0].1[0].data = Some(3), chunk(0, 0)),
        (|_, g| g[1].1[2].compressed = Some(-1), chunk(1, 2)),
        (|_, g| g[1].1[2].compressed = Some(0), chunk(1, 2)),
        (|_, g| g[1].1[2].compressed = Some(597), chunk(1, 2)),
        (|_, g| g[1].1[2].compressed = Some(i64::MAX), chunk(1, 2)),
        (|_, g| g[1].1[2].compressed = None, chunk(1, 2)),
        (|_, g| g[1].1[2].uncompressed = None, chunk(1, 2)),
        (|_, g| g[1].1[2].codec = None, chunk(1, 2)),
        (|_, g| g[1].1[2].physical = Some(1), chunk(1, 2)),
        (|_, g| g[1].1[2].physical = None, chunk(1, 2)),
        (|_, g| g[1].1[1].external = true, FooterError::ExternalFile),
        (|_, g| _ = g[0].1.pop(), FooterError::RowGroup(0)),
        (|_, g| g[0].1.push(cc(2, 4, 1)), FooterError::RowGroup(0)),
        (|_, g| _ = g[1].1.pop(), FooterError::RowGroup(1)),
        (|_, g| g[1].1.clear(), FooterError::RowGroup(1)),
        (|_, g| g[1].0 = None, FooterError::RowGroup(1)),
        (|_, g| g[1].0 = Some(-1), FooterError::RowGroup(1)),
        (|_, g| g[1].0 = Some(6), FooterError::Rows),
        (|s, _| s[3].2 = None, FooterError::Schema),
        (|s, _| s[3].2 = Some(0), FooterError::Schema),
    ];
    for (i, (change, error)) in cases.into_iter().enumerate() {
        assert_eq!(read_flat(change), Err(error), "case {i}");
    }
}

#[test]
fn bad_schemas_are_errors() {
    let int = leaf("a", 1, 0);
    let schemas: [&[El]; 11] = [
        &[],
        &[group("schema", 0, 0)],
        &[group("schema", 0, 2), int],
        &[group("schema", 0, 1), int, int],
        &[group("schema", 0, -1)],
        &[group("schema", 0, 1), ("a", None, None, Some(0), None)],
        &[group("schema", 0, 1), ("a", Some(1), None, Some(3), None)],
        &[
            group("schema", 0, 1),
            ("\u{ff}", Some(1), None, Some(0), None),
        ],
        &[int],
        // Physical types the format does not define: one past FIXED_LEN_BYTE_ARRAY (7), and
        // one below 0.
        &[group("schema", 0, 1), leaf("a", 8, 0)],
        &[group("schema", 0, 1), leaf("a", -1, 0)],
    ];
    for (i, schema) in schemas.into_iter().enumerate() {
        let mut bytes = metadata(schema, &[], Some(0));
        if i == 7 {
            // Not UTF-8: Latin-1's ÿ, where the name's two UTF-8 bytes were.
            let at = bytes
                .windows(2)
                .position(|w| w == "\u{ff}".as_bytes())
                .unwrap();
            bytes.splice(at..at + 2, [0xff, b' ']);
        }
        assert_eq!(read(&bytes, END), Err(FooterError::Schema), "schema {i}");
    }
    // A schema written `copies` times, after a row group of a chunk when `late`: once and
    // before any chunk is a footer; none, twice, or after a chunk is not.
    let schemas = |copies, late: bool| {
        let mut buffer = vec![0u8; 256];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            if late {
                w.field_header(4, WireType::List)?;
                w.list_header(WireType::Struct, 1)?;
                w.structure(|w| {
                    w.field_header(1, WireType::List)?;
                    w.list_header(WireType::Struct, 1)?;
                    w.structure(|_| Ok(()))
                })?;
            }
            for _ in 0..copies {
                w.field_header(2, WireType::List)?;
                w.list_header(WireType::Struct, 2)?;
                w.structure(|w| w.field_i32(5, 1))?;
                w.structure(|w| w.field_i32(1, 1))?;
            }
            w.field_i64(3, 0)
        })
        .unwrap();
        read(w.into_inner().as_written(), END)
    };
    assert!(schemas(1, false).is_ok());
    assert_eq!(schemas(0, false), Err(FooterError::Schema));
    assert_eq!(schemas(2, false), Err(FooterError::Schema));
    assert_eq!(schemas(1, true), Err(FooterError::Schema));
}

#[test]
fn the_file_rows_must_be_the_row_groups_rows() {
    let (schema, groups) = flat();
    for rows in [None, Some(14), Some(16), Some(-15)] {
        assert_eq!(
            read(&metadata(&schema, &groups, rows), END),
            Err(FooterError::Rows)
        );
    }
    let empty = read(&metadata(&schema, &[], Some(0)), END).unwrap();
    assert_eq!((empty.rows(), empty.row_groups.len()), (0, 0));
    // A row group of no rows is a row group.
    let mut no_rows = groups.clone();
    no_rows[1].0 = Some(0);
    let footer = read(&metadata(&schema, &no_rows, Some(10)), END).unwrap();
    assert_eq!(footer.row_groups, [10, 0]);
}

#[test]
fn the_row_groups_are_listed_once() {
    let (schema, groups) = flat();
    for rows in [15, 30] {
        let twice = metadata_lists(&schema, &groups, Some(rows), 2);
        // The second list's row groups start again at 0.
        assert_eq!(read(&twice, END), Err(FooterError::RowGroup(0)), "{rows}");
    }
}

/// File metadata of only `schema` and no row group, built in a buffer large enough for
/// schemas too large for [`metadata`]'s.
fn schema_only(schema: &[El]) -> Vec<u8> {
    let mut buffer = vec![0u8; 4 << 20];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, schema.len() as u32)?;
        for &(name, physical, _, repetition, children) in schema {
            w.structure(|w| {
                physical.map_or(Ok(()), |v| w.field_i32(1, v))?;
                repetition.map_or(Ok(()), |v| w.field_i32(3, v))?;
                w.field_binary(4, name.as_bytes())?;
                children.map_or(Ok(()), |v| w.field_i32(5, v))
            })?;
        }
        w.field_i64(3, 0)
    })
    .unwrap();
    w.into_inner().as_written().to_vec()
}

#[test]
fn deep_nesting_does_not_overflow_the_stack() {
    let depth = 200_000;
    let mut schema = vec![group("schema", 0, 1)];
    schema.extend((0..depth).map(|_| group("g", 0, 1)));
    schema.push(leaf("a", 1, 1));
    let footer = read(&schema_only(&schema), END).unwrap();
    assert_eq!(layouts(&footer), [optional(Physical::Int32)]);
    assert_eq!(footer.leaves()[0].name.len(), 2 * depth + 1);
}

/// Many leaves deep in a small footer would cost the square of its size to name: past the
/// footer's size, or 1 MiB, the schema is refused; within it, read.
#[test]
fn leaf_paths_are_bounded_by_the_footer() {
    let nested = |depth: usize, leaves: usize| {
        let mut schema = vec![group("schema", 0, 1)];
        schema.extend((1..depth).map(|_| group("g", 0, 1)));
        schema.push(group("g", 0, leaves as i32));
        schema.extend((0..leaves).map(|_| leaf("a", 1, 1)));
        schema_only(&schema)
    };
    let footer = read(&nested(300, 300), END).unwrap();
    assert_eq!(footer.leaves().len(), 300);
    assert!(footer.leaves().iter().all(|leaf| leaf.name.len() == 601));
    assert_eq!(read(&nested(1000, 1000), END), Err(FooterError::Schema));
}

/// The leaves read from file metadata of a root and one INT32 leaf `c`, with what `annotate`
/// writes after its other fields.
fn annotated(
    annotate: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>,
) -> Result<Vec<Leaf>, FooterError> {
    let mut buffer = vec![0u8; 1 << 10];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, 2)?;
        w.structure(|w| {
            w.field_binary(4, b"schema")?;
            w.field_i32(5, 1)
        })?;
        w.structure(|w| {
            w.field_i32(1, 1)?;
            w.field_i32(3, 1)?;
            w.field_binary(4, b"c")?;
            annotate(w)
        })?;
        w.field_i64(3, 0)
    })
    .unwrap();
    read(w.into_inner().as_written(), END).map(|footer| footer.into_parts().0)
}

/// A `LogicalType` union of one member, `id`, whose struct `member` writes.
fn union(
    id: i16,
    member: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>,
) -> impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift> {
    move |w| w.field_struct(10, |w| w.field_struct(id, member))
}

fn logical(annotate: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>) -> Logical {
    annotated(annotate).unwrap()[0].logical
}

#[test]
fn every_converted_type_is_read() {
    use Logical as L;
    let utc = false;
    let integer = |bits, signed| L::Integer { bits, signed };
    let expected = [
        (0, L::String),
        (1, L::Other(2)),
        (2, L::Other(2)),
        (3, L::Other(3)),
        (4, L::Enum),
        (6, L::Date),
        (
            7,
            L::Time {
                unit: TimeUnit::Millis,
                utc,
            },
        ),
        (
            8,
            L::Time {
                unit: TimeUnit::Micros,
                utc,
            },
        ),
        (
            9,
            L::Timestamp {
                unit: TimeUnit::Millis,
                utc,
            },
        ),
        (
            10,
            L::Timestamp {
                unit: TimeUnit::Micros,
                utc,
            },
        ),
        (11, integer(8, false)),
        (12, integer(16, false)),
        (13, integer(32, false)),
        (14, integer(64, false)),
        (15, integer(8, true)),
        (16, integer(16, true)),
        (17, integer(32, true)),
        (18, integer(64, true)),
        (19, L::Json),
        (20, L::Bson),
        (21, L::Interval),
        (22, L::Other(0)),
        (24, L::Null),
    ];
    for (code, want) in expected {
        assert_eq!(logical(|w| w.field_i32(6, code)), want, "{code}");
    }
    let decimal = |w: &mut Writer<SliceSink<'_>>| {
        w.field_i32(6, 5)?;
        w.field_i32(7, 2)?;
        w.field_i32(8, 9)
    };
    let want = L::Decimal {
        precision: 9,
        scale: 2,
    };
    assert_eq!(logical(decimal), want);
    // Past a byte, or below 0, a precision or scale reads as one no DECIMAL has.
    let unread = |w: &mut Writer<SliceSink<'_>>| {
        w.field_i32(6, 5)?;
        w.field_i32(7, -1)?;
        w.field_i32(8, 300)
    };
    let want = L::Decimal {
        precision: u8::MAX,
        scale: u8::MAX,
    };
    assert_eq!(logical(unread), want);
    assert_eq!(logical(|_| Ok(())), L::None);
}

#[test]
fn every_logical_type_is_read_and_wins_over_the_converted_type() {
    use Logical as L;
    let empty = |_: &mut Writer<SliceSink<'_>>| Ok(());
    for (id, want) in [
        (1, L::String),
        (2, L::Other(2)),
        (3, L::Other(3)),
        (4, L::Enum),
        (6, L::Date),
        (11, L::Null),
        (12, L::Json),
        (13, L::Bson),
        (14, L::Uuid),
        (15, L::Float16),
        (16, L::Other(16)),
        (17, L::Other(17)),
        (99, L::Other(99)),
    ] {
        assert_eq!(logical(union(id, empty)), want, "{id}");
    }
    let decimal = union(5, |w| {
        w.field_i32(1, 3)?;
        w.field_i32(2, 18)
    });
    let want = L::Decimal {
        precision: 18,
        scale: 3,
    };
    assert_eq!(logical(decimal), want);
    let integer = union(10, |w| {
        w.field_header(1, WireType::Byte)?;
        w.i8(16)?;
        w.field_bool(2, false)
    });
    let want = L::Integer {
        bits: 16,
        signed: false,
    };
    assert_eq!(logical(integer), want);
    for (id, unit, code) in [
        (7, TimeUnit::Millis, 1),
        (8, TimeUnit::Micros, 2),
        (8, TimeUnit::Nanos, 3),
    ] {
        for utc in [false, true] {
            let time = union(id, |w| {
                w.field_bool(1, utc)?;
                w.field_struct(2, |w| w.field_struct(code, |_| Ok(())))
            });
            let want = match id {
                7 => L::Time { unit, utc },
                _ => L::Timestamp { unit, utc },
            };
            // Before it, a converted TIMESTAMP_MICROS, local.
            let both = |w: &mut Writer<SliceSink<'_>>| {
                w.field_i32(6, 10)?;
                time(w)
            };
            assert_eq!(logical(both), want);
        }
    }
}

#[test]
fn a_logical_type_missing_what_it_needs_is_other_and_one_of_no_member_malformed() {
    let integer = union(10, |w| {
        w.field_header(1, WireType::Byte)?;
        w.i8(32)
    });
    assert_eq!(logical(integer), Logical::Other(10));
    let time = union(8, |w| w.field_bool(1, true));
    assert_eq!(logical(time), Logical::Other(8));
    let unit = union(7, |w| {
        w.field_bool(1, true)?;
        w.field_struct(2, |w| w.field_struct(9, |_| Ok(())))
    });
    assert_eq!(logical(unit), Logical::Other(7));
    let decimal = union(5, |w| w.field_i32(1, 2));
    assert_eq!(logical(decimal), Logical::Other(5));
    let none = |w: &mut Writer<SliceSink<'_>>| w.field_struct(10, |_| Ok(()));
    assert_eq!(annotated(none), Err(FooterError::Schema));
}

#[test]
fn every_truncation_is_an_error() {
    let (schema, groups) = flat();
    let bytes = metadata(&schema, &groups, Some(15));
    assert!(read(&bytes, END).is_ok());
    for len in 0..bytes.len() {
        assert!(
            read(&bytes[..len], END).is_err(),
            "{len} of {} bytes",
            bytes.len()
        );
    }
}

#[test]
fn the_trailer_gives_the_metadata_range() {
    let tail = |len: u32| {
        let mut tail = [0u8; 8];
        tail[..4].copy_from_slice(&len.to_le_bytes());
        tail[4..].copy_from_slice(b"PAR1");
        tail
    };
    assert_eq!(metadata_range(100, &tail(50)), Ok(42..92));
    assert_eq!(metadata_range(100, &tail(88)), Ok(4..92));
    assert_eq!(metadata_range(100, &tail(89)), Err(FooterError::Trailer));
    assert_eq!(metadata_range(7, &tail(0)), Err(FooterError::Trailer));
    let mut bad = tail(50);
    bad[7] = b'2';
    assert_eq!(metadata_range(100, &bad), Err(FooterError::Trailer));
}

fn classed(error: FooterError) -> (ErrorClass, String) {
    let error = WcolError::from(error);
    (error.class(), error.to_string())
}

#[test]
fn chunks_in_another_file_are_refused() {
    assert_eq!(
        classed(FooterError::ExternalFile),
        (
            ErrorClass::Refused,
            "Parquet footer: column chunks are stored in another file".into()
        )
    );
}

#[test]
fn a_damaged_footer_is_bad_input() {
    assert_eq!(
        classed(FooterError::Trailer),
        (
            ErrorClass::BadInput,
            "Parquet footer: the file does not end in PAR1 after a footer length that fits the file"
                .into()
        )
    );
}

/// The words are for the file's sender: none is a Rust name of ours, as `Footer(Thrift(..))`.
#[test]
fn every_failure_says_what_is_wrong_in_words() {
    let thrift = compact_parquet_thrift::Error::EndOfInput;
    let told = [
        (
            FooterError::Thrift(thrift),
            "its Thrift is not well-formed: unexpected end of Thrift input",
        ),
        (
            FooterError::RowGroup(2),
            "row group 2 has a missing or negative row count, or not one chunk for each column",
        ),
        (
            FooterError::Chunk {
                row_group: 1,
                column: 3,
            },
            "the chunk of column 3 in row group 1 has an offset, size, codec or type that is \
             missing or wrong, or lies outside the file's data",
        ),
        (
            FooterError::Rows,
            "the file's rows are not the sum of its row groups' rows",
        ),
    ];
    for (error, words) in told {
        let told = (ErrorClass::BadInput, format!("Parquet footer: {words}"));
        assert_eq!(classed(error), told);
    }
}

/// As `footer::read` gives a physical type of a code the format does not define.
#[test]
fn a_physical_type_the_format_does_not_define_is_bad_input() {
    assert_eq!(
        classed(FooterError::Schema),
        (
            ErrorClass::BadInput,
            "Parquet footer: the schema is missing or not one WCOL can read".into()
        )
    );
}
