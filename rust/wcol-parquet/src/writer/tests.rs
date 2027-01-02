use super::held::Values;
use super::*;
use compact_parquet_thrift::{Error as ThriftError, Reader, WireType};
use wcol_data::catalog::PhysicalType::{Int32, Int64};
use wcol_data::catalog::TimeUnit;
use wcol_data::OwnedColumn;

fn column(name: &str, optional: bool, physical: PhysicalType) -> ParquetSinkColumn {
    ParquetSinkColumn {
        name: name.into(),
        optional,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    }
}

/// Pages take no place of a dictionary's whose rows are not yet written: they would be lost.
#[test]
fn pages_over_a_gathering_dictionary_are_a_bug() {
    let dictionary = Dictionary::new(&column("n", false, Int32)).unwrap();
    let mut pages = Pages::Gathering(dictionary);
    let error = pages.push((vec![0], Default::default())).unwrap_err();
    assert_eq!(error.class(), ErrorClass::Bug);
    assert!(pages.take_dictionary().is_some());
}

/// One partition's rows use a few entries of their batch's dictionary; writing all of it
/// made `partitionBy` files five times the size of an unpartitioned export.
#[test]
fn row_groups_keep_only_the_dictionary_entries_they_use() {
    let schema = column("d", false, PhysicalType::ByteArray);
    let chunk = |ids: &[u32]| {
        let held = Held {
            values: HeldValues::Ids {
                dictionary: DictEntries::byte_arrays(&["a", "b", "c", "d"]),
                ids: ids.to_vec(),
            },
            ..Held::new(&schema)
        };
        held.into_chunk(&schema)
    };
    let used = chunk(&[3, 1, 3]).unwrap();
    assert_eq!(used.values.slices(), [b"d", b"b"]);
    assert_eq!(used.ids, Some(vec![0, 1, 0]));
    assert!(chunk(&[4]).is_err());
}

/// A row group's rows come from many batches: a batch's presence goes on from the bit the
/// last one ended at, and only rows with a value have one.
#[test]
fn presence_goes_on_from_one_batch_to_the_next() {
    let schema = column("n", true, PhysicalType::Int64);
    let mut held = Held::new(&schema);
    let batch = WcolColumn::I64 {
        column: 0,
        values: wcol_data::IntValues::I64(&[0, 1, 2, 3, 4, 5, 6]),
        present: &[1, 0, 1, 1, 0, 1, 1],
    };
    let mut mask = SelectionMask::all(7);
    held.extend(&schema, &batch, Selected::of(&mask).first(5))
        .unwrap();
    (2..4).for_each(|row| mask.set_selected(row, false));
    held.extend(&schema, &batch, Selected::of(&mask)).unwrap();
    assert_eq!(held.present, [0b0010_1101, 0b11]);
    assert!(
        matches!(held.values, HeldValues::Plain(Values::I64(values)) if values == [0, 2, 3, 0, 5, 6])
    );
}

/// The footer says what a DATE and a TIMESTAMP of each of Parquet's units mean, and the
/// writer takes neither of values stored as another type.
#[test]
fn dates_and_timestamps_are_annotated() {
    let timestamp = |unit, utc| Logical::Timestamp { unit, utc };
    let logicals = [
        Logical::None,
        Logical::Date,
        timestamp(TimeUnit::Millis, true),
        timestamp(TimeUnit::Micros, false),
        timestamp(TimeUnit::Nanos, true),
    ];
    let schema = |physical: [PhysicalType; 5]| -> Vec<_> {
        (logicals.iter().zip(physical))
            .map(|(&logical, physical)| ParquetSinkColumn {
                logical,
                ..column("c", true, physical)
            })
            .collect()
    };
    let open =
        |physical| ParquetEncode::open_typed(schema(physical), ParquetEncodeConfig::FULL_FILE);
    let mut file = open([Int32, Int32, Int64, Int64, Int64]).unwrap();
    file.finish_file().unwrap();
    let mut bytes = Vec::new();
    file.take_output(&mut bytes);
    let footer = crate::plan_footer(&bytes[4..bytes.len() - 8], bytes.len() as u64).unwrap();
    let read: Vec<_> = footer.leaves.iter().map(|leaf| leaf.logical).collect();
    assert_eq!(read, logicals);
    assert!(open([Int32, Int64, Int64, Int64, Int64]).is_err());
    assert!(open([Int32, Int32, Int64, Int32, Int64]).is_err());
}

/// A file of two row groups, of a column of dictionary ids and one of integers.
fn two_row_groups() -> Vec<u8> {
    let config = ParquetEncodeConfig {
        max_row_group_rows: 2,
        ..ParquetEncodeConfig::default()
    };
    let schema = vec![
        column("d", false, PhysicalType::ByteArray),
        column("n", true, PhysicalType::Int64),
    ];
    let mut file = ParquetEncode::open_typed(schema, config).unwrap();
    let dictionary = DictEntries::byte_arrays(&["one", "two", "three"]);
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::dict_id(0, vec![0, 1, 2], vec![1; 3], dictionary),
        OwnedColumn::i64(1, vec![7, 0, 9], vec![1, 0, 1]),
    ])
    .unwrap();
    file.push_rows(&batch).unwrap();
    file.finish_file().unwrap();
    let mut bytes = Vec::new();
    file.take_output(&mut bytes);
    bytes
}

fn footer_of(file: &[u8]) -> &[u8] {
    let (rest, trailer) = file.split_at(file.len() - 8);
    let len = u32::from_le_bytes(trailer[..4].try_into().unwrap());
    &rest[rest.len() - len as usize..]
}

/// What a sink of one text column, of at most `max_row_groups` row groups, writes from batches of
/// dictionary ids: each batch's entries, and how many rows go through them in turn. Its row
/// groups' rows, or why it stopped.
fn rows_of_groups(
    max_row_groups: usize,
    batches: impl IntoIterator<Item = (Vec<String>, usize)>,
) -> WcolResult<Vec<i64>> {
    let config = ParquetEncodeConfig {
        max_row_groups,
        ..ParquetEncodeConfig::FULL_FILE
    };
    let mut sink =
        ParquetEncode::open_typed(vec![column("s", false, PhysicalType::ByteArray)], config)?;
    for (entries, rows) in batches {
        let ids = (0..rows).map(|row| (row % entries.len()) as u32).collect();
        let dictionary = DictEntries::byte_arrays(&entries);
        let column = OwnedColumn::dict_id(0, ids, vec![1; rows], dictionary);
        sink.push_rows(&OwnedWcolBatch::of_columns(vec![column])?)?;
        assert!(sink.value_bytes() < MAX_ROW_GROUP_VALUE_BYTES, "held");
    }
    sink.finish_file()?;
    let mut file = Vec::new();
    sink.take_output(&mut file);
    let groups = listed(footer_of(&file), 4).expect("a footer");
    let rows = |group: Fields| group.into_iter().find_map(|(id, n)| n.filter(|_| id == 3));
    Ok(groups.into_iter().filter_map(rows).collect())
}

/// A join's batches each have a dictionary of their own. A row group for each was past the limit
/// of a file's row groups, which a model of a few million rows met.
#[test]
fn small_batches_of_other_dictionaries_share_a_row_group() {
    let batch = |at: usize| (vec![format!("a{at}"), format!("b{at}")], 100);
    let groups = rows_of_groups(3, (0..200).map(batch));
    assert_eq!(groups, Ok(vec![8200, 8200, 3600]));
}

/// A dictionary of many rows stays one: a change of it ends their row group.
#[test]
fn a_change_of_dictionary_ends_a_row_group_of_many_rows() {
    let batch = |at: usize| (vec![format!("a{at}")], LEAST_CODED_ROWS);
    let groups = rows_of_groups(8, (0..3).map(batch));
    assert_eq!(groups, Ok(vec![LEAST_CODED_ROWS as i64; 3]));
}

/// A long text that many rows share takes its bytes once as a dictionary's entry, and once a row
/// as plain values: those are held only as far as any plain text is.
#[test]
fn a_long_text_of_many_rows_is_not_held_a_row_at_a_time() {
    let batch = |at: usize| (vec![format!("{at}").repeat(30_000)], 1000);
    let groups = rows_of_groups(8, (0..4).map(batch));
    assert_eq!(groups, Ok(vec![1000; 4]));
    // The second batch's rows, plain beside the first's, are written as they fill a row group.
    let batches = [(vec!["a".into()], 1), (vec!["b".repeat(30_000)], 200)];
    let groups = rows_of_groups(8, batches).unwrap();
    assert_eq!((groups.len(), groups.iter().sum::<i64>()), (2, 201));
}

/// A struct's fields by id: an i64's value, and none for a field of another type.
type Fields = Vec<(i16, Option<i64>)>;

/// Each struct in the list that is `footer`'s field `id`.
fn listed(footer: &[u8], id: i16) -> Result<Vec<Fields>, ThriftError> {
    let mut reader = Reader::new(footer);
    let mut file = reader.structure()?;
    while let Some(field) = file.next_field()? {
        if field.id != id {
            file.skip(field.kind)?;
            continue;
        }
        let len = file.list_header()?.len;
        let read = |_| {
            let mut item = file.structure()?;
            let mut fields = Vec::new();
            while let Some(field) = item.next_field()? {
                let value = match field.kind {
                    WireType::I64 => Some(item.i64()?),
                    kind => item.skip(kind).map(|()| None)?,
                };
                fields.push((field.id, value));
            }
            Ok(fields)
        };
        return (0..len).map(read).collect();
    }
    Ok(Vec::new())
}

/// A `RowGroup` says where its first page starts, here a dictionary's (field 5,
/// `file_offset`), and what its chunks take compressed (field 6, `total_compressed_size`).
#[test]
fn each_row_group_says_where_it_starts_and_what_it_takes() {
    let file = two_row_groups();
    let footer = footer_of(&file);
    let plan = crate::plan_footer(footer, file.len() as u64).unwrap();
    let groups = listed(footer, 4).unwrap();
    assert_eq!(groups.len(), 2);
    for (at, group) in (0..).zip(&groups) {
        let chunks = plan.chunks.iter().filter(|chunk| chunk.row_group == at);
        let pages: Vec<_> = chunks.map(|chunk| chunk.pages).collect();
        assert!(pages[0].dictionary.is_some());
        let taken: u64 = pages.iter().map(|pages| pages.len).sum();
        assert!(group.contains(&(5, Some(pages[0].start as i64))));
        assert!(group.contains(&(6, Some(taken as i64))));
    }
}

/// `column_orders` (field 7) says of each column that its bounds are in its type's order
/// (`TYPE_ORDER`, field 1), without which they mean nothing.
#[test]
fn each_column_says_what_order_its_bounds_are_in() {
    let file = two_row_groups();
    let orders = listed(footer_of(&file), 7).unwrap();
    assert_eq!(orders, [[(1, None)], [(1, None)]]);
}

fn ints(values: &[i64], present: &[u8]) -> OwnedWcolBatch {
    OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, values.to_vec(), present.to_vec())])
        .unwrap()
}

/// How a sink of `column` alone fails, opened with `config` and given `batches`.
fn failure(
    column: ParquetSinkColumn,
    config: ParquetEncodeConfig,
    batches: &[OwnedWcolBatch],
) -> (ErrorClass, String) {
    let written = ParquetEncode::open_typed(vec![column], config).and_then(|mut sink| {
        batches.iter().try_for_each(|batch| sink.push_rows(batch))?;
        sink.finish_file()
    });
    let error = written.unwrap_err();
    (error.class(), error.as_str().to_string())
}

/// A failure says whose it is, for whoever decides what to do about the job. What Parquet
/// allows and the writer does not write is refused; rows a table cannot take are bad input,
/// which only an Iceberg append can give it; and anything else is the planner's or a
/// kernel's doing, since they make every other schema and batch the writer is given.
#[test]
fn a_failure_says_whether_the_writer_the_rows_or_the_engine_is_at_fault() {
    let default = ParquetEncodeConfig::default();
    let one_row_group = ParquetEncodeConfig {
        max_row_group_rows: 1,
        max_row_groups: 1,
        ..default
    };
    let gzip = ParquetEncodeConfig {
        codec: Codec::Gzip,
        ..default
    };
    let table = |column: ParquetSinkColumn| ParquetSinkColumn {
        field_id: Some(1),
        ..column
    };
    let blob =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(0, vec![0, 1], vec![0xff], vec![1])])
            .unwrap();
    let null = [ints(&[1, 0], &[1, 0])];
    let said = |class, text: &str| (class, text.to_string());

    assert_eq!(
        failure(column("n", false, PhysicalType::Int64), gzip, &[]),
        said(
            ErrorClass::Refused,
            "WCOL does not write files compressed with gzip"
        )
    );
    assert_eq!(
        failure(column("n", false, PhysicalType::Int96), default, &[]),
        said(
            ErrorClass::Refused,
            "unsupported parquet physical type INT96"
        )
    );
    assert_eq!(
        failure(
            column("n", false, PhysicalType::Int64),
            one_row_group,
            &[ints(&[1, 2], &[1, 1])]
        ),
        said(ErrorClass::Refused, "max_row_groups exceeded")
    );
    assert_eq!(
        failure(
            table(column("n", false, PhysicalType::Int64)),
            default,
            &null
        ),
        said(ErrorClass::BadInput, "null in required column n")
    );
    assert_eq!(
        failure(
            table(column("s", false, PhysicalType::ByteArray)),
            default,
            &[blob]
        ),
        said(
            ErrorClass::BadInput,
            "column s holds text that is not UTF-8"
        )
    );
    assert_eq!(
        failure(column("n", false, PhysicalType::Int64), default, &null),
        said(ErrorClass::Bug, "null in required column n")
    );
    assert_eq!(
        failure(
            column("n", false, PhysicalType::Int32),
            default,
            &[ints(&[1 << 40], &[1])]
        ),
        said(ErrorClass::Bug, "value 1099511627776 does not fit INT32")
    );
    // A DATE's days are the rows' own: past INT32, what a Parquet DATE does not hold.
    let day = ParquetSinkColumn {
        logical: Logical::Date,
        ..column("d", false, PhysicalType::Int32)
    };
    assert_eq!(
        failure(day, default, &[ints(&[1 << 40], &[1])]),
        said(
            ErrorClass::Refused,
            "value 1099511627776 does not fit INT32"
        )
    );
    assert_eq!(
        failure(
            column("b", false, PhysicalType::Boolean),
            default,
            &[ints(&[2], &[1])]
        ),
        said(ErrorClass::Bug, "boolean value 2 is not 0 or 1")
    );
    // A SUM that outgrew BIGINT comes as its exact text: the rows' own, and past what an
    // INT64 column holds. Any other text for one is the planner's or a kernel's mistake.
    // The batch's sums that fit come as text beside it, and are no failure.
    let text = |text: &str| {
        let (fits, ends) = ("-8000000000000000000", vec![0, 20, 20 + text.len() as u32]);
        let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
            0,
            ends,
            [fits, text].concat().into(),
            vec![1, 1],
        )])
        .unwrap();
        [batch]
    };
    for past in ["16000000000000000000", "-9223372036854775809"] {
        let held = "a Parquet file, and a nested query, hold an integer SUM as BIGINT";
        assert_eq!(
            failure(column("s", true, PhysicalType::Int64), default, &text(past)),
            said(
                ErrorClass::Refused,
                &format!("column s holds {past}, past BIGINT: {held}")
            )
        );
    }
    for other in ["", "-", "1.5", "sixteen"] {
        assert_eq!(
            failure(
                column("s", true, PhysicalType::Int64),
                default,
                &text(other)
            ),
            said(
                ErrorClass::Bug,
                "column s of physical type INT64 cannot hold its batch's values"
            )
        );
    }
    assert_eq!(
        failure(column("s", true, PhysicalType::Int32), default, &text("16")),
        said(
            ErrorClass::Bug,
            "column s of physical type INT32 cannot hold its batch's values"
        )
    );
}

/// A shard export opens its sink when the reducer starts, long before its first row:
/// a sink sized for a full 65,536-row group then held 7 MiB of a reducer's memory.
#[test]
fn opening_a_sink_reserves_no_row_group() {
    let sink = ParquetEncode::open_typed(
        vec![
            column("Title", true, PhysicalType::ByteArray),
            column("c", false, PhysicalType::Int64),
        ],
        ParquetEncodeConfig::FULL_FILE,
    )
    .unwrap();
    assert_eq!(sink.out.pending.capacity(), 0);
    assert!((sink.pages.iter()).all(|pages| matches!(pages, Pages::None)));
    for held in &sink.held {
        assert_eq!(held.present.capacity(), 0);
        match &held.values {
            HeldValues::Plain(Values::Bytes { ends, bytes }) => {
                assert_eq!((ends.capacity(), bytes.capacity()), (0, 0));
            }
            HeldValues::Plain(Values::I64(values)) => assert_eq!(values.capacity(), 0),
            _ => panic!("the columns are text and INT64"),
        }
    }
}

/// A page is encoded once, into room for the most it can take, so its worst cases fit: text
/// that Snappy cannot shrink, which it stores longer than it was, and dictionary ids none of which
/// repeats the one before, which pack at their full width.
#[test]
fn pages_at_their_largest_fit_the_room_made_for_them() {
    // A generator of bytes with no repeats for Snappy to find.
    let mut state = 1u64;
    let mut random = move || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 33) as u32
    };
    const TEXTS: usize = 40;
    const IDS: usize = 60_000;
    let text: Vec<u8> = (0..TEXTS * 20_000).map(|_| random() as u8).collect();
    let ends = (0..=TEXTS).map(|row| (row * 20_000) as u32).collect();
    let texts = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
        0,
        ends,
        text.clone(),
        vec![1; TEXTS],
    )])
    .unwrap();
    let entries: Vec<String> = (0..IDS).map(|entry| format!("{entry:x}")).collect();
    let dictionary = DictEntries::byte_arrays(&entries);
    let ids = (0..IDS).map(|_| random() % IDS as u32).collect();
    let present = (0..IDS).map(|row| (row % 3 != 0).into()).collect();
    let coded = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(0, ids, present, dictionary)])
        .unwrap();
    for codec in [Codec::Uncompressed, Codec::Snappy] {
        let config = ParquetEncodeConfig {
            codec,
            ..ParquetEncodeConfig::FULL_FILE
        };
        for (batch, optional) in [(&texts, false), (&coded, true)] {
            let schema = vec![column("s", optional, PhysicalType::ByteArray)];
            let mut sink = ParquetEncode::open_typed(schema, config).unwrap();
            sink.push_rows(batch).unwrap();
            sink.finish_file().unwrap();
            let mut file = Vec::new();
            sink.take_output(&mut file);
            let plan = crate::plan_footer(footer_of(&file), file.len() as u64).unwrap();
            assert_eq!(plan.chunks.len(), 1);
            let stored = plan.chunks[0].pages.len as usize;
            // Neither shrinks: the text is stored whole, and the ids at their 16 bits.
            let least = if optional {
                IDS * 2 / 3 * 2
            } else {
                text.len()
            };
            assert!(stored > least, "{stored} bytes of {least}");
        }
    }
}

/// A file ends once: ending it again writes nothing, and rows given after its footer, which
/// would follow it in the file, are an error, the fault of whoever holds the sink.
#[test]
fn a_file_that_has_its_footer_takes_no_more_rows() {
    let schema = vec![column("n", false, PhysicalType::Int64)];
    let mut sink = ParquetEncode::open_typed(schema, ParquetEncodeConfig::default()).unwrap();
    sink.push_rows(&ints(&[1], &[1])).unwrap();
    sink.finish_file().unwrap();
    let mut file = Vec::new();
    sink.take_output(&mut file);
    sink.finish_file().unwrap();
    assert!(sink.take_pieces().is_empty());
    let error = sink.push_rows(&ints(&[2], &[1])).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (ErrorClass::Bug, "rows after the parquet file's footer")
    );
    assert!(sink.take_pieces().is_empty());
}

/// A selection is of the batch's own rows: one of fewer or of more is the caller's fault, and
/// none of the batch is written.
#[test]
fn a_selection_of_another_length_is_a_bug() {
    let schema = vec![column("n", false, PhysicalType::Int64)];
    let mut sink = ParquetEncode::open_typed(schema, ParquetEncodeConfig::default()).unwrap();
    for rows in [1, 3] {
        let error = sink
            .push_selected(&ints(&[1, 2], &[1, 1]), &SelectionMask::all(rows))
            .unwrap_err();
        let text = format!("a selection of {rows} rows for a batch of 2");
        assert_eq!((error.class(), error.as_str()), (ErrorClass::Bug, &*text));
    }
    assert_eq!(sink.rows, 0);
}

/// A deterministic generator for [`golden_batches`].
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = (self.0.wrapping_mul(6364136223846793005)).wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Whether each of `rows` rows has a value: all but `nulls` in 10.
    fn present(&mut self, rows: usize, nulls: u64) -> Vec<u8> {
        (0..rows)
            .map(|_| (self.below(10) >= nulls).into())
            .collect()
    }

    /// A column of byte arrays of the lengths `len` gives, half of bytes that repeat.
    fn texts(
        &mut self,
        rows: usize,
        mut len: impl FnMut(&mut Self) -> usize,
    ) -> (Vec<u32>, Vec<u8>) {
        let (mut ends, mut bytes) = (vec![0], Vec::new());
        for _ in 0..rows {
            let (len, random) = (len(self), self.below(2) == 0);
            bytes.extend((0..len).map(|at| match random {
                true => self.next() as u8,
                false => b'a' + (at % 5) as u8,
            }));
            ends.push(bytes.len() as u32);
        }
        (ends, bytes)
    }
}

/// The columns of [`golden_batches`]: every physical type the writer takes.
fn golden_schema() -> Vec<ParquetSinkColumn> {
    use PhysicalType::{Boolean, ByteArray, Double, FixedLenByteArray, Float};
    vec![
        column("a", false, Int64),
        column("b", true, Int64),
        column("c", true, Int32),
        column("d", true, Double),
        column("e", false, Boolean),
        column("f", true, Float),
        column("g", true, ByteArray),
        column("h", false, ByteArray),
        column("i", true, ByteArray),
        ParquetSinkColumn {
            type_length: 4,
            ..column("j", true, FixedLenByteArray)
        },
    ]
}

/// Sixteen batches of up to 1,500 rows: one of none, one of 30 KB texts, text short and
/// long, ids of a dictionary that changes every fifth batch, and selections of every row,
/// nine rows in ten, and one in 40.
fn golden_batches(seed: u64) -> Vec<(OwnedWcolBatch, SelectionMask)> {
    let mut rng = Lcg(seed);
    let words: Vec<String> = (0..300)
        .map(|word| format!("entry-{}", word * 7919 % 1000))
        .collect();
    let dictionaries = [
        DictEntries::byte_arrays(&words),
        DictEntries::byte_arrays(&words[..17]),
    ];
    let batch = |at: usize| {
        let rng = &mut rng;
        let rows = match at {
            3 => 0,
            5 => 20,
            _ => rng.below(1500) as usize,
        };
        let mut columns = Vec::new();
        let ints = |rng: &mut Lcg, most| (0..rows).map(|_| rng.below(most) as i64).collect();
        columns.push(OwnedColumn::i64(0, ints(rng, 1 << 62), vec![1; rows]));
        columns.push(OwnedColumn::i64(1, ints(rng, 50), rng.present(rows, 3)));
        columns.push(OwnedColumn::i64(
            2,
            ints(rng, 1 << 20),
            rng.present(rows, 1),
        ));
        let floats =
            |rng: &mut Lcg, by| (0..rows).map(|_| rng.below(1 << 30) as f64 / by).collect();
        columns.push(OwnedColumn::f64(3, floats(rng, 7.0), rng.present(rows, 5)));
        columns.push(OwnedColumn::i64(4, ints(rng, 2), vec![1; rows]));
        columns.push(OwnedColumn::f64(5, floats(rng, 4.0), rng.present(rows, 2)));
        let len = |rng: &mut Lcg| match (at, rng.below(40)) {
            (5, _) => 30_000,
            (_, 0) => 0,
            (_, 1) => 2000,
            (_, short) => short as usize * 3,
        };
        let (ends, bytes) = rng.texts(rows, len);
        columns.push(OwnedColumn::utf8(6, ends, bytes, rng.present(rows, 2)));
        let (ends, bytes) = rng.texts(rows, len);
        columns.push(OwnedColumn::utf8(7, ends, bytes, vec![1; rows]));
        let which = usize::from(at % 5 == 4);
        let dictionary = dictionaries[which].clone();
        let ids = (0..rows)
            .map(|_| rng.below([300, 17][which]) as u32)
            .collect();
        columns.push(OwnedColumn::dict_id(
            8,
            ids,
            rng.present(rows, 2),
            dictionary,
        ));
        let (ends, bytes) = rng.texts(rows, |_| 4);
        columns.push(OwnedColumn::utf8(9, ends, bytes, rng.present(rows, 4)));
        let mut mask = SelectionMask::all(rows);
        let keeps = [1, 10, 40][at % 3];
        if rows > 0 && keeps > 1 {
            for row in 0..rows {
                let kept = rng.below(keeps) != 0;
                mask.set_selected(row, kept == (keeps == 10));
            }
        }
        (OwnedWcolBatch::of_columns(columns).unwrap(), mask)
    };
    (0..16).map(batch).collect()
}

/// The length and XXH3 of the file each configuration writes from [`golden_batches`], as
/// the writer gave them once a change of dictionary no longer ended a short row group, and, of the
/// second half, which Snappy compresses, once `wcol-snappy` did: a change that is to write the same
/// file leaves them as they are, and one that is not says so by changing them.
const GOLDEN: [(usize, u64); 24] = [
    (1_703_158, 0x03576eb33bd90383),
    (1_701_216, 0x55809a25659da738),
    (1_701_834, 0x3bc1f653db94c0fa),
    (1_700_838, 0xb665a28b577a11ac),
    (1_512_344, 0x7da1adeb8d10ba12),
    (1_523_310, 0xe5625d5f42be79cc),
    (1_391_478, 0x16b697fe6e7c24c1),
    (1_326_581, 0xd69f1c041399631e),
    (1_573_578, 0xbb1241cef1e5c073),
    (1_575_786, 0xa95d39ba27d54e48),
    (1_524_995, 0xbb67f2e00affc656),
    (1_514_584, 0xe8dc8f3621243d49),
    (1_259_738, 0xa29d799bb78ff3cf),
    (1_257_195, 0x4a3d27f6cced1f47),
    (1_258_000, 0xa0e387cf70b5717b),
    (1_256_856, 0xcb595b772e94af5a),
    (884_025, 0x10a5c27eec45d692),
    (877_577, 0x8753fb61a65c3ba4),
    (870_311, 0xb1600439b2c1a4ed),
    (861_369, 0xbcdc570487d79746),
    (907_333, 0x3000c83adb4ff717),
    (897_354, 0x997032e4cc6fc3a7),
    (888_076, 0xd08a2e312c1e4368),
    (882_039, 0xce4b04522871ac5e),
];

#[test]
fn the_files_written_are_the_same_byte_for_byte() {
    let mut written = Vec::new();
    for codec in [Codec::Uncompressed, Codec::Snappy] {
        for max_row_group_rows in [7, 1000, 65_536] {
            for (row_group_bytes, held_bytes) in [
                (0, 1 << 10),
                (0, 16 << 20),
                (1 << 20, 1 << 10),
                (1 << 20, 16 << 20),
            ] {
                let config = ParquetEncodeConfig {
                    max_row_group_rows,
                    max_row_groups: 1 << 20,
                    codec,
                    held_bytes,
                    row_group_bytes,
                };
                let mut sink = ParquetEncode::open_typed(golden_schema(), config).unwrap();
                let mut file = Vec::new();
                let batches = golden_batches(max_row_group_rows as u64);
                for (at, (batch, mask)) in batches.iter().enumerate() {
                    sink.push_selected(batch, mask).unwrap();
                    // A partitioned sink's flush, and output taken as the file goes.
                    if at % 4 == 1 {
                        sink.write_held_rows().unwrap();
                    }
                    if at % 3 == 0 {
                        sink.take_output(&mut file);
                    }
                }
                sink.finish_file().unwrap();
                sink.take_output(&mut file);
                written.push((file.len(), xxhash_rust::xxh3::xxh3_64(&file)));
            }
        }
    }
    assert_eq!(written, GOLDEN, "{written:#x?}");
}
