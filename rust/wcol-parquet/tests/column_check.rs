//! Column chunks decoded across their pages with `column.rs`, one column alone: what a
//! chunk can get wrong, the bytes a column asks for and takes, the header buffer, and the page
//! arena and dictionary budgets. Columns decoded together by the batch rule, through the
//! scanner, are in `sim.rs`.

#[expect(dead_code, reason = "only a part of it is used here")]
mod oracle;
#[expect(dead_code, reason = "only a part of it is used here")]
mod rows;
#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use oracle::first_difference;
use std::num::NonZeroU64;
use support::{Rng, Value};
use wcol_data::{DictRef, WcolColumn};
use wcol_parquet::footer::{Chunk, PageRanges};
use wcol_parquet::internals::arena::Arena;
use wcol_parquet::internals::codec::Decompressor;
use wcol_parquet::internals::column::{
    ChunkReader, Dictionaries, Fill, Filling, IdRoom, Load, Loading, Output, Place,
};
use wcol_parquet::internals::fusion::ColumnPlan;
use wcol_parquet::internals::page::ColumnType;
use wcol_parquet::internals::selection::Selection;
use wcol_parquet::{Codec, ColumnRole, Counters, Encoding, Physical, Problem, Shortage, SourceNs};

/// The most rows a read takes.
const MOST: usize = 256;

/// The header buffer: room for every test file's page headers, the largest 70 bytes.
const HEADER_BYTES: usize = 128;

/// How a chunk is read: its header buffer, the bytes given at each ask, and its string buffer.
#[derive(Clone, Copy)]
struct Feed {
    header: usize,
    piece: usize,
    strings: usize,
}

const FEED: Feed = Feed {
    header: HEADER_BYTES,
    piece: usize::MAX,
    strings: 1 << 16,
};

/// A scan's memory, for a chunk decoded alone and not filtered.
struct Scan<'a> {
    arena: &'a mut Arena,
    dictionaries: &'a mut Dictionaries,
    decompressor: Decompressor,
    header: Vec<u8>,
    strings: Vec<u8>,
    selection: Selection,
    plan: ColumnPlan,
    counters: Counters,
    source_ns: SourceNs,
}

impl<'a> Scan<'a> {
    fn new(
        arena: &'a mut Arena,
        dictionaries: &'a mut Dictionaries,
        column: ColumnType,
        feed: Feed,
    ) -> Self {
        Self {
            arena,
            dictionaries,
            decompressor: Decompressor::new([column.codec]).unwrap(),
            header: vec![0; feed.header],
            strings: vec![0; feed.strings],
            // More rows than any batch here has.
            selection: Selection::all(512),
            plan: ColumnPlan::unfiltered(ColumnRole::Materialize),
            counters: Counters::default(),
            source_ns: SourceNs::default(),
        }
    }

    fn loading<'s>(&'s mut self, output: &'s Output) -> Loading<'s> {
        Loading {
            arena: self.arena,
            dictionaries: self.dictionaries,
            decompressor: &mut self.decompressor,
            header: &mut self.header,
            plan: &self.plan,
            output,
            counters: &mut self.counters,
            source_ns: &mut self.source_ns,
        }
    }

    fn filling(&mut self) -> Filling<'_> {
        Filling {
            arena: self.arena,
            dictionaries: self.dictionaries,
            strings: &mut self.strings,
            selection: &mut self.selection,
            plan: &self.plan,
            counters: &mut self.counters,
            source_ns: &mut self.source_ns,
        }
    }
}

/// A byte-array chunk of 500 rows, with a dictionary and several dictionary-encoded pages or
/// without one, in a file of its own.
fn bad_chunk_case(dictionary: bool) -> (ColumnType, Vec<Value>, support::Chunk, Vec<u8>, Chunk) {
    let mut rng = Rng(14);
    let column = ColumnType {
        physical: Physical::ByteArray,
        optional: true,
        codec: Codec::Snappy,
    };
    let values: Vec<Value> = (0..500)
        .map(|_| support::value(&mut rng, column.physical, 20))
        .collect();
    let truth: Vec<Option<Value>> = values.iter().cloned().map(Some).collect();
    let chunk = loop {
        let chunk = support::chunk(&mut rng, column, &truth);
        if chunk.dictionary == dictionary && (!dictionary || chunk.pages[2] > 1) {
            break chunk;
        }
    };
    let file = [b"PAR1".as_slice(), &chunk.bytes].concat();
    let at = Chunk {
        start: 4,
        len: chunk.bytes.len() as u64,
        uncompressed: NonZeroU64::new(chunk.uncompressed as u64),
        dictionary: None,
        codec: column.codec.code(),
        encodings: None,
        page_ranges: PageRanges::Believed,
    };
    (column, values, chunk, file, at)
}

/// Memory for one chunk.
struct Memory {
    arena: usize,
    dictionaries: usize,
    strings: usize,
}

/// Decode one chunk alone, a few bytes at a time; its problem, if any.
fn run(
    column: ColumnType,
    file: &[u8],
    at: Chunk,
    rows: u64,
    memory: &Memory,
) -> Result<(), Problem> {
    let mut arena = Arena::new(memory.arena, 1).unwrap();
    let mut dictionaries = Dictionaries::new(memory.dictionaries).unwrap();
    let feed = Feed {
        piece: 100,
        strings: memory.strings,
        ..FEED
    };
    read_chunk(
        file,
        (column, at),
        rows,
        &mut arena,
        &mut dictionaries,
        feed,
    )
    .map(drop)
}

/// Problems a chunk can have, beyond its pages' own (which `page.rs` tests).
#[test]
fn bad_chunks_are_errors() {
    let _watchdog = support::watchdog();
    let (column, _, chunk, file, at) = bad_chunk_case(true);
    let memory = |arena, dictionaries| Memory {
        arena,
        dictionaries,
        strings: 400,
    };
    let enough = memory(
        chunk.largest.max(chunk.dictionary_size),
        chunk.dictionary_room,
    );
    let run = |file: &[u8], at, rows, memory: &Memory| run(column, file, at, rows, memory);
    assert_eq!(run(&file, at, 500, &enough), Ok(()));
    // More rows than the pages hold, and fewer.
    assert_eq!(run(&file, at, 501, &enough), Err(Problem::Rows));
    assert_eq!(run(&file, at, 499, &enough), Err(Problem::Rows));
    // Bytes after the last page.
    let longer = [file.as_slice(), &[0u8; 3]].concat();
    let past = Chunk {
        len: at.len + 3,
        ..at
    };
    assert_eq!(run(&longer, past, 500, &enough), Err(Problem::Bytes));
    // A chunk cut inside its last page, or inside its second page's header, or after its
    // first page.
    let truncated = Err(Problem::Malformed(wcol_parquet::Malformed::Truncated));
    let cut = |len| Chunk { len, ..at };
    assert_eq!(run(&file, cut(at.len - 1), 500, &enough), truncated);
    let (header, len) = wcol_parquet::internals::page::header(&chunk.bytes, column)
        .unwrap()
        .unwrap();
    let dictionary_page = &chunk.bytes[..len + header.stored];
    let first = dictionary_page.len() as u64;
    assert_eq!(run(&file, cut(first + 3), 500, &enough), truncated);
    assert_eq!(run(&file, cut(first), 500, &enough), Err(Problem::Rows));
    // The dictionary page twice.
    let twice = [b"PAR1".as_slice(), dictionary_page, &chunk.bytes].concat();
    let longer = Chunk {
        len: at.len + dictionary_page.len() as u64,
        ..at
    };
    assert_eq!(
        run(&twice, longer, 500, &enough),
        Err(Problem::DictionaryOrder)
    );
    // Too little memory for its pages, or its dictionary.
    let arena = memory(enough.arena - 1, enough.dictionaries);
    assert!(matches!(
        run(&file, at, 500, &arena),
        Err(Problem::Room(Shortage::Page(_)))
    ));
    let dictionaries = memory(enough.arena, 16);
    let too_large = run(&file, at, 500, &dictionaries);
    assert!(
        matches!(
            too_large,
            Err(Problem::Room(Shortage::Dictionary { free: 16, .. }))
        ),
        "{too_large:?}"
    );
}

#[test]
fn a_value_longer_than_the_string_buffer_is_an_error() {
    let _watchdog = support::watchdog();
    let (column, values, chunk, file, at) = bad_chunk_case(false);
    let longest = values.iter().map(|v| match v {
        Value::Bytes(b) => b.len(),
        _ => 0,
    });
    let longest = longest.max().unwrap();
    let memory = |strings| Memory {
        arena: chunk.largest,
        dictionaries: 0,
        strings,
    };
    assert_eq!(run(column, &file, at, 500, &memory(longest)), Ok(()));
    assert_eq!(
        run(column, &file, at, 500, &memory(longest - 1)),
        Err(Problem::ValueTooLong)
    );
}

/// Read a whole chunk alone, in batches of [`MOST`] rows, into the memory given, as `feed`
/// says: each ask for bytes is given `feed.piece` bytes from where it asks, or to the file's
/// end. Returns where each ask was.
fn read_chunk(
    file: &[u8],
    (column, at): (ColumnType, Chunk),
    rows: u64,
    arena: &mut Arena,
    dictionaries: &mut Dictionaries,
    feed: Feed,
) -> Result<Vec<u64>, Problem> {
    let mut scan = Scan::new(arena, dictionaries, column, feed);
    let mut reader = ChunkReader::new(
        Place {
            index: 0,
            row_group: 0,
            slot: 0,
        },
        column,
        at,
        rows,
    );
    let mut out = Output::new(column.physical, MOST, IdRoom::Rows).unwrap();
    let mut asks = Vec::new();
    let (mut input, mut input_at): (&[u8], u64) = (&[], 0);
    while reader.rows_left() > 0 {
        let fill = reader.fill(MOST, &mut out, &mut scan.filling());
        if fill.map_err(|e| e.problem)? == Fill::NeedPage {
            while let Load::Need { at } = reader
                .load(input, input_at, &mut scan.loading(&out))
                .map_err(|e| e.problem)?
            {
                let from = at as usize;
                (input, input_at) = (
                    &file[from..from.saturating_add(feed.piece).min(file.len())],
                    at,
                );
                asks.push(at);
            }
        }
        out.keep_from(out.rows(), &mut scan.strings);
    }
    Ok(asks)
}

/// One byte at a time, a column asks for every byte of its chunk once, in order: so headers
/// are gathered from every cut, and no byte is asked for twice.
#[test]
fn every_byte_is_asked_for_once_in_order() {
    let _watchdog = support::watchdog();
    let (column, _, chunk, file, at) = bad_chunk_case(true);
    let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
    let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
    let chunk_ = (column, at);
    let asks = read_chunk(
        &file,
        chunk_,
        500,
        &mut arena,
        &mut dictionaries,
        Feed { piece: 1, ..FEED },
    );
    assert_eq!(asks, Ok((at.start..at.start + at.len).collect()));
}

/// A header longer than the header buffer is an error, however its bytes arrive.
#[test]
fn a_header_must_fit_the_header_buffer() {
    let _watchdog = support::watchdog();
    let (column, _, chunk, file, at) = bad_chunk_case(true);
    let mut longest = 0;
    let mut bytes = chunk.bytes.as_slice();
    while let Some((header, len)) = wcol_parquet::internals::page::header(bytes, column).unwrap() {
        longest = longest.max(len);
        bytes = &bytes[len + header.stored..];
    }
    assert!(longest > 8, "{longest}");
    let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
    for piece in [1, 5, longest - 1, longest, usize::MAX] {
        let mut read = |header| {
            let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
            let chunk = (column, at);
            read_chunk(
                &file,
                chunk,
                500,
                &mut arena,
                &mut dictionaries,
                Feed {
                    header,
                    piece,
                    ..FEED
                },
            )
        };
        assert!(read(longest).is_ok(), "{piece}");
        assert_eq!(read(longest - 1), Err(Problem::HeaderTooLarge), "{piece}");
    }
}

#[test]
fn dictionaries_are_emptied_between_row_groups() {
    let _watchdog = support::watchdog();
    let (column, _, chunk, file, at) = bad_chunk_case(true);
    let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
    // Room for its dictionary once, not twice.
    let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
    let read = |arena: &mut Arena, dictionaries: &mut Dictionaries| {
        read_chunk(&file, (column, at), 500, arena, dictionaries, FEED)
    };
    for _ in 0..2 {
        dictionaries.clear();
        read(&mut arena, &mut dictionaries).unwrap();
    }
    let twice = read(&mut arena, &mut dictionaries);
    assert!(
        matches!(twice, Err(Problem::Room(Shortage::Dictionary { .. }))),
        "{twice:?}"
    );
}

#[test]
fn a_read_page_gives_its_room_back_at_once() {
    let _watchdog = support::watchdog();
    // Two required INT64 columns of one PLAIN page each, in an arena with room for one page.
    let column = ColumnType {
        physical: Physical::Int64,
        optional: false,
        codec: Codec::Uncompressed,
    };
    let values: Vec<i64> = (0..100).collect();
    let body: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    let page = [support::v1_header(800, 800, 100, 0), body].concat();
    let file = [b"PAR1".as_slice(), &page, &page].concat();
    let chunk = |start| Chunk {
        start,
        len: page.len() as u64,
        uncompressed: NonZeroU64::new(page.len() as u64),
        dictionary: None,
        codec: Codec::Uncompressed.code(),
        encodings: None,
        page_ranges: PageRanges::Believed,
    };
    let mut arena = Arena::new(800, 2).unwrap();
    let mut dictionaries = Dictionaries::new(0).unwrap();
    let mut scan = Scan::new(&mut arena, &mut dictionaries, column, FEED);
    for (slot, start) in [(0, 4), (1, 4 + page.len() as u64)] {
        let mut reader = ChunkReader::new(
            Place {
                index: slot,
                row_group: 0,
                slot,
            },
            column,
            chunk(start),
            100,
        );
        let mut out = Output::new(column.physical, 100, IdRoom::Rows).unwrap();
        assert_eq!(
            reader.load(&file, 0, &mut scan.loading(&out)),
            Ok(Load::Ready)
        );
        assert_eq!(
            reader.fill(100, &mut out, &mut scan.filling()),
            Ok(Fill::Reached)
        );
        assert_eq!(out.rows(), 100);
    }
}

/// A chunk with a dictionary, of `rows` rows of `column` type, some NULL if it is optional, in
/// a file of its own; and the rows.
fn dictionary_chunk(
    rng: &mut Rng,
    column: ColumnType,
    rows: usize,
) -> (support::Chunk, Vec<u8>, Chunk, Vec<Option<Value>>) {
    let null = |rng: &mut Rng| column.optional && rng.one_in(4);
    let truth: Vec<Option<Value>> = (0..rows)
        .map(|_| (!null(rng)).then(|| support::value(rng, column.physical, 50)))
        .collect();
    let chunk = loop {
        let chunk = support::chunk(rng, column, &truth);
        if chunk.dictionary {
            break chunk;
        }
    };
    let file = [b"PAR1".as_slice(), &chunk.bytes].concat();
    let at = Chunk {
        start: 4,
        len: chunk.bytes.len() as u64,
        uncompressed: NonZeroU64::new(chunk.uncompressed as u64),
        dictionary: None,
        codec: column.codec.code(),
        encodings: None,
        page_ranges: PageRanges::Believed,
    };
    (chunk, file, at, truth)
}

/// A column of `physical` type, uncompressed.
fn plain_column(physical: Physical, optional: bool) -> ColumnType {
    ColumnType {
        physical,
        optional,
        codec: Codec::Uncompressed,
    }
}

/// Dictionaries take the larger of their page and 4 bytes an entry, and no more: so two fit
/// exactly twice that, also when their pages are smaller than their ends.
#[test]
fn dictionary_budgets_are_exact() {
    let _watchdog = support::watchdog();
    let mut rng = Rng(17);
    for physical in [
        Physical::FixedLenByteArray(1),
        Physical::Boolean,
        Physical::ByteArray,
        Physical::Int32,
    ] {
        let column = plain_column(physical, false);
        let (chunk, file, at, _) = dictionary_chunk(&mut rng, column, 300);
        let room = chunk.dictionary_room;
        let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
        let mut twice = |budget| {
            let mut dictionaries = Dictionaries::new(budget).unwrap();
            let mut read = || {
                read_chunk(
                    &file,
                    (column, at),
                    300,
                    &mut arena,
                    &mut dictionaries,
                    FEED,
                )
            };
            read().and_then(|_| read())
        };
        assert!(twice(2 * room).is_ok(), "{physical:?}");
        let error = Problem::Room(Shortage::Dictionary {
            needs: room,
            free: room - 1,
        });
        assert_eq!(twice(2 * room - 1), Err(error), "{physical:?}");
    }
}

/// Numbers are never cut short: a batch begun on dictionary ids that reaches a page of values
/// goes on in values, the ids read so far resolved, and ids pages in a batch of values are
/// resolved as they are read. Read whole, or in batches of any size, a chunk decodes to its
/// values, and a batch of ids only stays ids.
#[test]
fn numbers_switch_from_ids_to_values_within_a_batch() {
    let _watchdog = support::watchdog();
    let mut rng = Rng(23);
    let (mut ids_first, mut ids_after_values, mut ids_only) = (0, 0, 0);
    let numbers = [
        Physical::Boolean,
        Physical::Int32,
        Physical::Int64,
        Physical::Float,
        Physical::Double,
    ];
    for i in 0..400 {
        let column = plain_column(numbers[i % numbers.len()], i % 3 == 0);
        let rows = 1 + rng.below(400) as usize;
        let (chunk, file, at, truth) = dictionary_chunk(&mut rng, column, rows);
        let whole = i % 2 == 0;
        let batch = if whole {
            rows
        } else {
            1 + rng.below(rows as u64) as usize
        };
        let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
        let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
        let mut scan = Scan::new(&mut arena, &mut dictionaries, column, FEED);
        let mut reader = ChunkReader::new(
            Place {
                index: 0,
                row_group: 0,
                slot: 0,
            },
            column,
            at,
            rows as u64,
        );
        let mut out = Output::new(column.physical, batch, IdRoom::Rows).unwrap();
        let mut got = rows::empty(column.physical);
        while reader.rows_left() > 0 {
            let left = reader.rows_left() as usize;
            while reader.fill(batch, &mut out, &mut scan.filling()) == Ok(Fill::NeedPage) {
                assert_eq!(
                    reader.load(&file, 0, &mut scan.loading(&out)),
                    Ok(Load::Ready)
                );
            }
            assert_eq!(out.rows(), batch.min(left));
            let view = out.view(
                0,
                out.rows(),
                &[],
                None,
                reader.dictionary(scan.dictionaries).map(DictRef::Lent),
            );
            rows::append(&mut got, view);
            if whole {
                let is_ids = |&(_, code): &(i32, i32)| {
                    Encoding::from_code(code) == Some(Encoding::Dictionary)
                };
                let data = &chunk.encodings[1..];
                let values = data.iter().filter(|page| !is_ids(page)).count();
                let in_ids = matches!(view, WcolColumn::DictId { .. });
                assert_eq!(in_ids, values == 0, "{:?}", chunk.encodings);
                ids_only += usize::from(in_ids);
                ids_first += usize::from(is_ids(&data[0]) && values > 0);
                let back = data.windows(2).any(|w| !is_ids(&w[0]) && is_ids(&w[1]));
                ids_after_values += usize::from(back);
            }
            out.keep_from(out.rows(), &mut []);
        }
        if let Some(diff) = first_difference(&got, &rows::expected(column.physical, &truth)) {
            panic!("{column:?} in batches of {batch}: {diff}");
        }
    }
    assert!(
        ids_first > 20 && ids_after_values > 10 && ids_only > 20,
        "{ids_first} begun on ids, {ids_after_values} with ids after values, {ids_only} ids only"
    );
}

/// A column whose output has no room for ids, as its footer lists no dictionary, asks for it at
/// its first page of them, taking nothing of it.
#[test]
fn a_dictionary_without_room_for_its_ids_asks_for_it() {
    let _watchdog = support::watchdog();
    let mut rng = Rng(29);
    let column = plain_column(Physical::Int64, false);
    let (chunk, file, at, _) = dictionary_chunk(&mut rng, column, 300);
    let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
    let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
    let mut scan = Scan::new(&mut arena, &mut dictionaries, column, FEED);
    let place = Place {
        index: 0,
        row_group: 0,
        slot: 0,
    };
    let mut reader = ChunkReader::new(place, column, at, 300);
    let out = Output::new(column.physical, 300, IdRoom::None).unwrap();
    let ids = Problem::Room(Shortage::Ids { needs: 4 * 300 });
    for _ in 0..2 {
        let short = reader.load(&file, 0, &mut scan.loading(&out));
        assert_eq!(short.map_err(|e| e.problem), Err(ids));
    }
    let out = Output::new(column.physical, 300, IdRoom::Rows).unwrap();
    assert_eq!(
        reader.load(&file, 0, &mut scan.loading(&out)),
        Ok(Load::Ready)
    );
}

/// A column takes its next page from whatever bytes it is given, if they hold it: none, bytes
/// from past where it asks, which it cannot use, or the whole file.
#[test]
fn any_bytes_may_be_given_at_any_time() {
    let _watchdog = support::watchdog();
    let (column, values, chunk, file, at) = bad_chunk_case(true);
    let truth: Vec<Option<Value>> = values.into_iter().map(Some).collect();
    let mut arena = Arena::new(chunk.largest.max(chunk.dictionary_size), 1).unwrap();
    let mut dictionaries = Dictionaries::new(chunk.dictionary_room).unwrap();
    let mut scan = Scan::new(&mut arena, &mut dictionaries, column, FEED);
    let mut reader = ChunkReader::new(
        Place {
            index: 0,
            row_group: 0,
            slot: 0,
        },
        column,
        at,
        500,
    );
    let mut out = Output::new(column.physical, MOST, IdRoom::Rows).unwrap();
    let mut rows = rows::empty(column.physical);
    let (mut batches, mut pages) = (0, 0);
    while reader.rows_left() > 0 {
        while reader.fill(MOST, &mut out, &mut scan.filling()) == Ok(Fill::NeedPage) {
            let Ok(Load::Need { at }) = reader.load(&[], 0, &mut scan.loading(&out)) else {
                panic!("given no bytes, a column needs some");
            };
            let past = (at + 1) as usize;
            let need = reader.load(&file[past..], past as u64, &mut scan.loading(&out));
            assert_eq!(need, Ok(Load::Need { at }));
            assert_eq!(
                reader.load(&file, 0, &mut scan.loading(&out)),
                Ok(Load::Ready)
            );
            pages += 1;
        }
        rows::append(
            &mut rows,
            out.view(
                0,
                out.rows(),
                &scan.strings,
                None,
                reader.dictionary(scan.dictionaries).map(DictRef::Lent),
            ),
        );
        out.keep_from(out.rows(), &mut scan.strings);
        batches += 1;
    }
    assert!(batches > 1 && pages > 2, "{batches} batches, {pages} pages");
    if let Some(diff) = first_difference(&rows, &rows::expected(column.physical, &truth)) {
        panic!("{diff}");
    }
}

/// A row group of no rows has nothing to read: its chunk's bytes are not looked at.
#[test]
fn a_row_group_of_no_rows_is_not_read() {
    let _watchdog = support::watchdog();
    let (column, _, chunk, _, at) = bad_chunk_case(true);
    let mut arena = Arena::new(chunk.largest, 1).unwrap();
    let mut dictionaries = Dictionaries::new(0).unwrap();
    let mut scan = Scan::new(&mut arena, &mut dictionaries, column, FEED);
    let mut reader = ChunkReader::new(
        Place {
            index: 0,
            row_group: 0,
            slot: 0,
        },
        column,
        at,
        0,
    );
    let mut out = Output::new(column.physical, MOST, IdRoom::Rows).unwrap();
    assert_eq!(
        reader.load(&[], 0, &mut scan.loading(&out)),
        Ok(Load::Ready)
    );
    assert_eq!(
        reader.fill(MOST, &mut out, &mut scan.filling()),
        Ok(Fill::Reached)
    );
    assert_eq!((out.rows(), reader.rows_left()), (0, 0));
}
