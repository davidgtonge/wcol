use super::*;
use compact_parquet_thrift::{Error as ThriftError, Reader, WireType};
use wcol_data::catalog::PhysicalType::{Int32, Int64};
use wcol_data::catalog::TimeUnit;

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

/// One partition's rows use a few entries of their batch's dictionary; writing all of it
/// made `partitionBy` files five times the size of an unpartitioned export.
#[test]
fn row_groups_keep_only_the_dictionary_entries_they_use() {
    let schema = column("d", false, PhysicalType::ByteArray);
    let chunk = |ids: &[u32]| {
        let held = Held {
            dictionary: Some(DictEntries::byte_arrays(&["a", "b", "c", "d"])),
            ids: ids.to_vec(),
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
        nulls: &[1, 0, 1, 1, 0, 1, 1],
    };
    held.extend(&schema, &batch, Selected::of(None, 7).first(5))
        .unwrap();
    // Rows 0, 1, 4, 5 and 6.
    held.extend(&schema, &batch, Selected::of(Some(&[0b111_0011]), 7))
        .unwrap();
    assert_eq!(held.present, [0b0010_1101, 0b11]);
    assert!(matches!(held.values, Values::I64(values) if values == [0, 2, 3, 0, 5, 6]));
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
    let dictionary = wcol_data::DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::byte_arrays(&["one", "two", "three"]),
    };
    let mut batch = OwnedWcolBatch::empty();
    batch.push_dict_id_column(0, vec![0, 1, 2], vec![1; 3], dictionary);
    batch.push_i64_column(1, vec![7, 0, 9], vec![1, 0, 1]);
    batch.set_row_count(3).unwrap();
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
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, values.to_vec(), present.to_vec());
    batch.set_row_count(values.len()).unwrap();
    batch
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
    let mut blob = OwnedWcolBatch::empty();
    blob.push_utf8_column(0, vec![0, 1], vec![0xff], vec![1]);
    blob.set_row_count(1).unwrap();
    let null = [ints(&[1, 0], &[1, 0])];
    let said = |class, text: &str| (class, text.to_string());

    assert_eq!(
        failure(column("n", false, PhysicalType::Int64), gzip, &[]),
        said(ErrorClass::Refused, "the writer has no Gzip")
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
    assert!((sink.pages.iter()).all(|pages| pages.encoded.capacity() == 0));
    for held in &sink.held {
        assert_eq!((held.present.capacity(), held.ids.capacity()), (0, 0));
        match &held.values {
            Values::Bytes { ends, bytes } => {
                assert_eq!((ends.capacity(), bytes.capacity()), (0, 0));
            }
            Values::I64(values) => assert_eq!(values.capacity(), 0),
            _ => panic!("the columns are text and INT64"),
        }
    }
}

/// A page is encoded once, into room for the most it can take, so its worst cases fit: text
/// that Snappy cannot shrink, which it stores longer than it was by a tag for every 60 bytes
/// (room for the text alone is too little), and dictionary ids none of which repeats the one
/// before, which pack at their full width.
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
    let mut texts = OwnedWcolBatch::empty();
    texts.push_utf8_column(0, ends, text.clone(), vec![1; TEXTS]);
    texts.set_row_count(TEXTS).unwrap();
    let entries: Vec<String> = (0..IDS).map(|entry| format!("{entry:x}")).collect();
    let dictionary = wcol_data::DictionaryValues {
        scope: 0,
        column: 0,
        entries: DictEntries::byte_arrays(&entries),
    };
    let ids = (0..IDS).map(|_| random() % IDS as u32).collect();
    let present = (0..IDS).map(|row| (row % 3 != 0).into()).collect();
    let mut coded = OwnedWcolBatch::empty();
    coded.push_dict_id_column(0, ids, present, dictionary);
    coded.set_row_count(IDS).unwrap();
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
