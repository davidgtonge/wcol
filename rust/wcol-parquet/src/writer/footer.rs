//! A Parquet file's footer. Each row group's part is encoded once the row group is, and kept
//! until the file ends: about 80 bytes for each of its columns.
//!
//! The encoder of pages (`compact_parquet_thrift::encode`) writes footers too, but annotates no
//! TIMESTAMP and needs every chunk's description at once.

use compact_parquet_thrift::encode::{ChunkPlace, ChunkStats, ValueRange};
use compact_parquet_thrift::{Error, Sink, WireType, Writer};
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::WcolResult;

use super::ParquetSinkColumn;
use wcol_data::catalog::PhysicalType;

/// `Encoding`s: PLAIN, RLE of definition levels, and RLE_DICTIONARY.
const PLAIN: i32 = 0;
const RLE: i32 = 3;
const RLE_DICTIONARY: i32 = 8;

/// `ConvertedType`s.
const UTF8: i32 = 0;
const DATE: i32 = 6;

const CREATED_BY: &[u8] = b"compact-parquet-thrift";

/// The row groups of a file written so far.
#[derive(Default)]
pub struct FileFooter {
    /// Each one's `RowGroup`, encoded.
    groups: Vec<Vec<u8>>,
    rows: i64,
}

impl FileFooter {
    /// Add a row group of `rows` rows: a chunk of each of `columns`, compressed by `codec` and
    /// at its place in the file.
    pub fn push(
        &mut self,
        columns: &[ParquetSinkColumn],
        codec: i32,
        rows: i64,
        places: &[ChunkPlace],
    ) -> WcolResult<()> {
        let total = |size: fn(&ChunkPlace) -> u64| long(places.iter().map(size).sum());
        let group = encoded(|w| {
            w.field_header(1, WireType::List)?;
            w.list_header(WireType::Struct, count(places)?)?;
            for (column, place) in columns.iter().zip(places) {
                w.structure(|w| write_chunk(w, column, codec, rows, place))?;
            }
            w.field_i64(2, total(|place| place.uncompressed_size)?)?;
            w.field_i64(3, rows)?;
            // Where its first page starts, a dictionary's if it has one.
            w.field_i64(5, long(places.first().map_or(0, |place| place.offset))?)?;
            w.field_i64(6, total(|place| place.compressed_size)?)
        })?;
        self.groups.push(group);
        self.rows = self.rows.checked_add(rows).ok_or("row count overflow")?;
        Ok(())
    }

    pub fn row_groups(&self) -> usize {
        self.groups.len()
    }

    /// The last bytes of the file of `columns`, its footer and trailer, in pieces.
    pub fn finish(self, columns: &[ParquetSinkColumn]) -> WcolResult<Vec<Vec<u8>>> {
        let mut head = encoded(|w| {
            w.field_i32(1, 1)?;
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, count(columns)?.saturating_add(1))?;
            w.structure(|w| {
                w.field_binary(4, b"schema")?;
                w.field_i32(5, count(columns)? as i32)
            })?;
            for column in columns {
                w.structure(|w| write_leaf(w, column))?;
            }
            w.field_i64(3, self.rows)?;
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, count(&self.groups)?)
        })?;
        // Its STOP: the struct goes on with the row groups.
        head.pop();
        // The fields after them follow a field 4 here as well, since each says how far its id is
        // from the last one's: an empty list, of two bytes, which the row groups stand in for.
        let tail = encoded(|w| {
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 0)?;
            w.field_binary(6, CREATED_BY)?;
            w.field_header(7, WireType::List)?;
            w.list_header(WireType::Struct, count(columns)?)?;
            for _ in columns {
                // `ColumnOrder.TYPE_ORDER`: a column's least and greatest value are those of its
                // type's order. Without it they mean nothing.
                w.structure(|w| w.field_struct(1, |_| Ok(())))?;
            }
            Ok(())
        })?;
        let tail = &tail[2..];
        let groups: usize = self.groups.iter().map(Vec::len).sum();
        let len = u32::try_from(head.len() + groups + tail.len())
            .map_err(|_| "a footer of more than 4 GiB")?;
        let tail = [tail, &len.to_le_bytes(), b"PAR1"].concat();
        let mut pieces = self.groups;
        pieces.insert(0, head);
        pieces.push(tail);
        Ok(pieces)
    }
}

/// A `SchemaElement`.
fn write_leaf(w: &mut Writer<Bytes>, column: &ParquetSinkColumn) -> Result<(), Error> {
    w.field_i32(1, column.physical.code())?;
    if column.physical == PhysicalType::FixedLenByteArray {
        w.field_i32(2, column.type_length)?;
    }
    w.field_i32(3, i32::from(column.optional))?;
    w.field_binary(4, column.name.as_bytes())?;
    let converted = match column.logical {
        _ if column.physical == PhysicalType::ByteArray => Some(UTF8),
        Logical::Date => Some(DATE),
        _ => None,
    };
    if let Some(converted) = converted {
        w.field_i32(6, converted)?;
    }
    if let Some(id) = column.field_id {
        w.field_i32(9, id)?;
    }
    match column.logical {
        Logical::Timestamp { unit, utc } => {
            let unit = match unit {
                TimeUnit::Seconds => return Ok(()),
                TimeUnit::Millis => 1,
                TimeUnit::Micros => 2,
                TimeUnit::Nanos => 3,
            };
            // `LogicalType.TIMESTAMP`: a `ConvertedType` cannot say it is no instant.
            w.field_struct(10, |w| {
                w.field_struct(8, |w| {
                    w.field_bool(1, utc)?;
                    w.field_struct(2, |w| w.field_struct(unit, |_| Ok(())))
                })
            })
        }
        _ => Ok(()),
    }
}

/// A `ColumnChunk` of `rows` rows.
fn write_chunk(
    w: &mut Writer<Bytes>,
    column: &ParquetSinkColumn,
    codec: i32,
    rows: i64,
    place: &ChunkPlace,
) -> Result<(), Error> {
    let encodings = [
        Some(PLAIN),
        column.optional.then_some(RLE),
        place.dictionary_page_offset.map(|_| RLE_DICTIONARY),
    ];
    w.field_i64(2, long(place.offset)?)?;
    w.field_struct(3, |w| {
        w.field_i32(1, column.physical.code())?;
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::I32, encodings.iter().flatten().count() as u32)?;
        for &encoding in encodings.iter().flatten() {
            w.i32(encoding)?;
        }
        w.field_header(3, WireType::List)?;
        w.list_header(WireType::Binary, 1)?;
        w.binary(column.name.as_bytes())?;
        w.field_i32(4, codec)?;
        w.field_i64(5, rows)?;
        w.field_i64(6, long(place.uncompressed_size)?)?;
        w.field_i64(7, long(place.compressed_size)?)?;
        w.field_i64(9, long(place.data_page_offset)?)?;
        if let Some(dictionary) = place.dictionary_page_offset {
            w.field_i64(11, long(dictionary)?)?;
        }
        write_statistics(w, place.stats)
    })
}

/// `Statistics`, if there are any: the NULLs, and the least and greatest value as plain bytes.
fn write_statistics(w: &mut Writer<Bytes>, stats: ChunkStats) -> Result<(), Error> {
    let bounds = match stats.range {
        Some(ValueRange::Bool { min, max }) => Some([vec![min.into()], vec![max.into()]]),
        Some(ValueRange::I32 { min, max }) => Some([min, max].map(|at| at.to_le_bytes().to_vec())),
        Some(ValueRange::I64 { min, max }) => Some([min, max].map(|at| at.to_le_bytes().to_vec())),
        None => None,
    };
    if stats == ChunkStats::default() {
        return Ok(());
    }
    w.field_struct(12, |w| {
        if let Some(nulls) = stats.null_count {
            w.field_i64(3, nulls)?;
        }
        if let Some([min, max]) = bounds {
            w.field_binary(5, &max)?;
            w.field_binary(6, &min)?;
        }
        Ok(())
    })
}

/// Encoded bytes, as long as they need to be.
struct Bytes(Vec<u8>);

impl Sink for Bytes {
    fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.0.extend_from_slice(bytes);
        Ok(())
    }
}

/// The struct whose fields `write` writes, and its STOP.
fn encoded(write: impl FnOnce(&mut Writer<Bytes>) -> Result<(), Error>) -> WcolResult<Vec<u8>> {
    let mut writer = Writer::new(Bytes(Vec::new()));
    let written = writer.structure(write);
    written.map_err(|err| format!("parquet footer: {err}"))?;
    let mut bytes = writer.into_inner().0;
    bytes.shrink_to_fit();
    Ok(bytes)
}

fn count<T>(items: &[T]) -> Result<u32, Error> {
    u32::try_from(items.len()).map_err(|_| Error::IntegerOverflow)
}

fn long(size: u64) -> Result<i64, Error> {
    i64::try_from(size).map_err(|_| Error::IntegerOverflow)
}
