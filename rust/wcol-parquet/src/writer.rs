//! WCOL row-batch stream → incremental Parquet file bytes (format sink only).
//!
//! [`ParquetEncode`] holds each column's rows ([`Held`]) until its row group is full, then has
//! [`FileOut`] encode them.

mod footer;

use compact_parquet_thrift::encode::{
    scratch_len, write_magic, write_row_group, ChunkPlace, Column, ColumnValues, EncodeError,
};

use wcol_data::catalog::Logical;
use wcol_data::{DictEntries, Entry, OwnedWcolBatch, WcolColumn};

use crate::codec::Codec;

pub use footer::FileFooter;

/// One output column of a typed Parquet sink. `physical` is the Parquet physical type
/// (0 BOOLEAN, 1 INT32, 2 INT64, 4 FLOAT, 5 DOUBLE, 6 BYTE_ARRAY, 7 FIXED_LEN_BYTE_ARRAY). The
/// file annotates a DATE of INT32 and a TIMESTAMP of INT64 (of seconds, which Parquet has no
/// unit for, as a plain integer), and calls byte arrays UTF-8.
#[derive(Clone, Debug)]
pub struct ParquetSinkColumn {
    pub name: String,
    pub optional: bool,
    pub physical: i32,
    pub type_length: i32,
    pub logical: Logical,
}

/// Value bytes a typed row group may hold before it is written, whatever its row count.
/// Writing one holds its values, page scratch and output at once, about 4-5x the value
/// bytes: 65,536 Title strings took a reducer's shard export from 46 MiB to 105 MiB of Wasm
/// memory, an 8 MiB cap to 82 MiB, and this cap to 54 MiB (its ingest peak).
const MAX_ROW_GROUP_VALUE_BYTES: usize = 2 << 20;

/// What a held byte array takes besides its bytes: its end, and its slice as it is encoded.
const BYTE_ARRAY_OVERHEAD: usize = size_of::<usize>() + size_of::<&[u8]>();

/// Slots of the table Snappy finds repeats with: a page of 64 KiB, its window, fills it.
const SNAPPY_SLOTS: usize = 1 << 14;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParquetEncodeConfig {
    pub max_row_group_rows: usize,
    pub max_row_groups: usize,
    /// What the pages are compressed with: Snappy, or nothing.
    pub codec: Codec,
}

impl Default for ParquetEncodeConfig {
    fn default() -> Self {
        Self {
            max_row_group_rows: 8192,
            max_row_groups: 256,
            codec: Codec::Uncompressed,
        }
    }
}

impl ParquetEncodeConfig {
    /// Full-file row sink: larger groups, and more of them.
    pub const FULL_FILE: Self = Self {
        max_row_group_rows: 65_536,
        max_row_groups: 8_192,
        codec: Codec::Uncompressed,
    };
}

/// Streaming Parquet sink: consumes a sequence of row [`OwnedWcolBatch`] values. For a sink
/// that writes several files (see `partitioned.rs`), and for the scan task. Bytes collect in
/// the encoder until [`ParquetEncode::take_output`] moves them out.
pub struct ParquetEncode {
    schema: Vec<ParquetSinkColumn>,
    config: ParquetEncodeConfig,
    /// The next row group: a column's rows each, how many, and what they take.
    held: Vec<Held>,
    rows: usize,
    /// Bytes of the byte-array values held, with their overhead.
    value_bytes: usize,
    /// Bytes of the dictionaries held. Kept apart from `value_bytes`: a dictionary is written
    /// once per row group, so it does not bring the next flush closer.
    dictionary_bytes: usize,
    out: FileOut,
}

impl ParquetEncode {
    pub fn open_typed(
        schema: Vec<ParquetSinkColumn>,
        config: ParquetEncodeConfig,
    ) -> Result<Self, String> {
        if schema.is_empty() {
            return Err("parquet encode requires at least one column".to_string());
        }
        if config.max_row_group_rows == 0 || config.max_row_groups == 0 {
            return Err("row group limits must be positive".to_string());
        }
        if !matches!(config.codec, Codec::Uncompressed | Codec::Snappy) {
            return Err(format!("the writer has no {:?}", config.codec));
        }
        for column in &schema {
            if !matches!(column.physical, 0 | 1 | 2 | 4 | 5 | 6 | 7) {
                return Err(format!(
                    "unsupported parquet physical type {}",
                    column.physical
                ));
            }
            if column.physical == 7 && column.type_length <= 0 {
                return Err("FIXED_LEN_BYTE_ARRAY needs a positive type_length".to_string());
            }
            let stored = match column.logical {
                Logical::Date => 1,
                Logical::Timestamp { .. } => 2,
                _ => column.physical,
            };
            if column.physical != stored {
                let (name, logical) = (&column.name, column.logical);
                return Err(format!("column {name} is stored as no {logical} is"));
            }
        }
        Ok(Self {
            held: schema.iter().map(Held::new).collect(),
            schema,
            config,
            rows: 0,
            value_bytes: 0,
            dictionary_bytes: 0,
            out: FileOut::default(),
        })
    }

    pub fn max_row_group_rows(&self) -> usize {
        self.config.max_row_group_rows
    }

    pub fn max_row_groups(&self) -> usize {
        self.config.max_row_groups
    }

    /// Append the batch's selected rows, writing a row group when one fills.
    pub fn push_rows(&mut self, batch: &OwnedWcolBatch) -> Result<(), String> {
        self.out.begin()?;
        if batch.row_count() == 0 {
            return Ok(());
        }
        let mut columns = Vec::new();
        let columns = batch.view_with(&mut columns).columns;
        if columns.len() != self.schema.len() {
            return Err(format!(
                "batch column count {} != schema {}",
                columns.len(),
                self.schema.len()
            ));
        }
        // Held rows and these go in one row group when each column is plain in both, or ids of
        // one dictionary. Batches that share a dictionary are told so without reading it.
        let goes_on = (self.held.iter().zip(columns))
            .all(|(held, column)| held.dictionary == shared_entries(column));
        if !goes_on {
            self.write_held_rows()?;
        }
        let mask = batch.effective_selection_mask();
        let rows: Vec<usize> = (0..batch.row_count())
            .filter(|&row| mask.is_selected(row))
            .collect();
        let mut rows = &rows[..];
        while !rows.is_empty() {
            if self.rows == 0 {
                self.hold_dictionaries(columns);
            }
            let (now, later) = rows.split_at(self.rows_until_full(columns, rows));
            for ((held, schema), column) in self.held.iter_mut().zip(&self.schema).zip(columns) {
                self.value_bytes += held.extend(schema, column, now, self.rows)?;
            }
            self.rows += now.len();
            if self.rows >= self.config.max_row_group_rows
                || self.value_bytes >= MAX_ROW_GROUP_VALUE_BYTES
            {
                self.write_held_rows()?;
            }
            rows = later;
        }
        Ok(())
    }

    /// How many of `rows` the row group takes: the rows left to it, or up to the one whose byte
    /// arrays fill it.
    fn rows_until_full(&self, columns: &[WcolColumn<'_>], rows: &[usize]) -> usize {
        let most = rows.len().min(self.config.max_row_group_rows - self.rows);
        let text = |column: &&WcolColumn<'_>| matches!(column, WcolColumn::Utf8 { .. });
        let texts: Vec<_> = columns.iter().filter(text).collect();
        if texts.is_empty() {
            return most;
        }
        let mut bytes = self.value_bytes;
        let filled = rows[..most].iter().position(|&row| {
            let valued = texts.iter().filter(|column| has_value(column.nulls(), row));
            bytes += valued
                .map(|column| column.text(row).len() + BYTE_ARRAY_OVERHEAD)
                .sum::<usize>();
            bytes >= MAX_ROW_GROUP_VALUE_BYTES
        });
        filled.map_or(most, |last| last + 1)
    }

    /// Begin a row group with the dictionaries `columns`' ids index.
    fn hold_dictionaries(&mut self, columns: &[WcolColumn<'_>]) {
        for (held, column) in self.held.iter_mut().zip(columns) {
            held.dictionary = shared_entries(column);
        }
        let dictionaries = self.held.iter().filter_map(|held| held.dictionary.as_ref());
        self.dictionary_bytes = dictionaries.map(DictEntries::byte_len).sum();
    }

    /// Write the rows held as a row group now, to release their memory.
    pub fn write_held_rows(&mut self) -> Result<(), String> {
        if self.rows == 0 {
            return Ok(());
        }
        if self.out.footer.row_groups() >= self.config.max_row_groups {
            return Err("max_row_groups exceeded".to_string());
        }
        let empty = self.schema.iter().map(Held::new).collect();
        let held = std::mem::replace(&mut self.held, empty);
        let rows = std::mem::take(&mut self.rows);
        (self.value_bytes, self.dictionary_bytes) = (0, 0);
        let chunks = (held.into_iter().zip(&self.schema))
            .map(|(held, schema)| held.into_chunk(schema))
            .collect::<Result<Vec<_>, _>>()?;
        (self.out).write_group(&self.schema, &chunks, rows, self.config.codec)
    }

    /// Write the last row group and the footer.
    pub fn finish_file(&mut self) -> Result<(), String> {
        self.out.begin()?;
        self.write_held_rows()?;
        self.out.finish(&self.schema)
    }

    /// Move the encoded bytes not yet taken onto the end of `out`.
    pub fn take_output(&mut self, out: &mut Vec<u8>) {
        // Freed rather than cleared: a sink with several files open would otherwise keep
        // each one's largest row group allocated while it waits for rows.
        out.extend_from_slice(&std::mem::take(&mut self.out.pending));
    }

    /// Bytes the held rows occupy: byte-array values and dictionaries as counted, every other
    /// cell as 8, and its presence as 1.
    pub fn held_bytes(&self) -> usize {
        self.value_bytes
            .saturating_add(self.dictionary_bytes)
            .saturating_add(self.rows.saturating_mul(self.schema.len() * 9))
    }
}

/// A column's rows held for the next row group.
struct Held {
    /// A bit a row, set where it has a value; none for a required column.
    present: Vec<u8>,
    /// The rows' values, unless their batches gave `ids`.
    values: Values,
    /// The dictionary `ids` index, shared with the batches that gave it; none for a column of
    /// plain values.
    dictionary: Option<DictEntries>,
    ids: Vec<u32>,
}

/// A column of a full row group, ready to encode.
struct Chunk {
    present: Vec<u8>,
    /// The rows' values, or the dictionary entries `ids` index.
    values: Values,
    ids: Option<Vec<u32>>,
}

impl Held {
    fn new(schema: &ParquetSinkColumn) -> Self {
        Self {
            present: Vec::new(),
            values: Values::new(schema.physical),
            dictionary: None,
            ids: Vec::new(),
        }
    }

    /// Append `column`'s rows `rows`, the first as the group's row `at`. Returns the bytes
    /// their byte arrays now hold, 0 for any other values.
    fn extend(
        &mut self,
        schema: &ParquetSinkColumn,
        column: &WcolColumn<'_>,
        rows: &[usize],
        at: usize,
    ) -> Result<usize, String> {
        let nulls = column.nulls();
        if schema.optional {
            self.present.resize((at + rows.len()).div_ceil(8), 0);
            for (at, &row) in (at..).zip(rows) {
                self.present[at / 8] |= u8::from(has_value(nulls, row)) << (at % 8);
            }
        } else if !rows.iter().all(|&row| has_value(nulls, row)) {
            return Err(format!("null in required column {}", schema.name));
        }
        let rows = rows.iter().copied().filter(|&row| has_value(nulls, row));
        let values = &mut self.values;
        match column {
            WcolColumn::I64 { values: from, .. } => {
                values.extend(schema, rows.map(|row| Entry::Int(from.get(row))))
            }
            WcolColumn::F64 { values: from, .. } => {
                values.extend(schema, rows.map(|row| Entry::Float(from.get(row))))
            }
            WcolColumn::Utf8 { .. } => {
                values.extend(schema, rows.map(|row| Entry::Bytes(column.text(row))))
            }
            WcolColumn::DictId { ids, .. } => {
                self.ids.extend(rows.map(|row| ids[row]));
                Ok(0)
            }
        }
    }

    /// The rows as they are encoded: ids index only the dictionary entries they use, in
    /// first-use order. A row group holding a subset of a batch's rows (a filter's, or one
    /// partition's) would otherwise write the batch's whole dictionary.
    fn into_chunk(mut self, schema: &ParquetSinkColumn) -> Result<Chunk, String> {
        if let Some(dictionary) = &self.dictionary {
            let entries = dictionary.as_entries();
            let mut places = vec![u32::MAX; entries.len()];
            let mut used = Vec::new();
            for id in &mut self.ids {
                let place = places.get_mut(*id as usize);
                let place = place.ok_or("dictionary id out of range")?;
                if *place == u32::MAX {
                    *place = used.len() as u32;
                    used.push(*id as usize);
                }
                *id = *place;
            }
            let used = used.into_iter().filter_map(|id| entries.get(id));
            self.values.extend(schema, used)?;
        }
        Ok(Chunk {
            present: self.present,
            values: self.values,
            ids: self.dictionary.map(|_| self.ids),
        })
    }
}

impl Chunk {
    /// About the bytes it takes encoded.
    fn encoded_bytes(&self) -> usize {
        let ids = self.ids.as_ref().map_or(0, Vec::len);
        (self.values.encoded_bytes() + ids * size_of::<u32>()).max(64)
    }
}

/// Whether row `row` has a value, by its column's `nulls`.
fn has_value(nulls: &[u8], row: usize) -> bool {
    nulls.get(row).is_none_or(|&present| present != 0)
}

/// The dictionary `column`'s ids index, shared rather than copied; none if it is plain.
fn shared_entries(column: &WcolColumn<'_>) -> Option<DictEntries> {
    match column {
        WcolColumn::DictId { dictionary, .. } => Some(dictionary.keep().entries),
        _ => None,
    }
}

/// Values of one physical type, as the encoder takes them.
enum Values {
    Bool(Vec<bool>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    /// Byte arrays one after another, and where each ends.
    Bytes {
        ends: Vec<usize>,
        bytes: Vec<u8>,
    },
}

impl Values {
    /// None yet, of a physical type that [`ParquetEncode::open_typed`] allows.
    fn new(physical: i32) -> Self {
        match physical {
            0 => Self::Bool(Vec::new()),
            1 => Self::I32(Vec::new()),
            2 => Self::I64(Vec::new()),
            4 => Self::F32(Vec::new()),
            5 => Self::F64(Vec::new()),
            _ => Self::Bytes {
                ends: Vec::new(),
                bytes: Vec::new(),
            },
        }
    }

    /// Append `from`. Returns the bytes byte arrays now hold, 0 for any other values. The type
    /// is matched once for all of them, not for each.
    fn extend<'a>(
        &mut self,
        schema: &ParquetSinkColumn,
        mut from: impl Iterator<Item = Entry<'a>>,
    ) -> Result<usize, String> {
        let int = |value| match value {
            Entry::Int(value) => Ok(value),
            _ => Err(mismatch(schema)),
        };
        let float = |value| match value {
            Entry::Float(value) => Ok(value),
            _ => Err(mismatch(schema)),
        };
        match self {
            Self::Bool(values) => from.try_for_each(|value| {
                values.push(match int(value)? {
                    0 => false,
                    1 => true,
                    value => return Err(format!("boolean value {value} is not 0 or 1")),
                });
                Ok(())
            })?,
            Self::I32(values) => from.try_for_each(|value| {
                let value = int(value)?;
                let narrow = i32::try_from(value);
                values.push(narrow.map_err(|_| format!("value {value} does not fit INT32"))?);
                Ok::<_, String>(())
            })?,
            Self::I64(values) => from.try_for_each(|value| int(value).map(|v| values.push(v)))?,
            Self::F32(values) => {
                from.try_for_each(|value| float(value).map(|v| values.push(v as f32)))?;
            }
            Self::F64(values) => from.try_for_each(|value| float(value).map(|v| values.push(v)))?,
            Self::Bytes { ends, bytes } => {
                let before = bytes.len() + ends.len() * BYTE_ARRAY_OVERHEAD;
                from.try_for_each(|value| {
                    let Entry::Bytes(value) = value else {
                        return Err(mismatch(schema));
                    };
                    if schema.physical == 7 && value.len() != schema.type_length as usize {
                        return Err("value length does not match FIXED_LEN_BYTE_ARRAY".to_string());
                    }
                    bytes.extend_from_slice(value);
                    ends.push(bytes.len());
                    Ok(())
                })?;
                return Ok(bytes.len() + ends.len() * BYTE_ARRAY_OVERHEAD - before);
            }
        }
        Ok(0)
    }

    /// Each byte array; none of any other type.
    fn slices(&self) -> Vec<&[u8]> {
        let Self::Bytes { ends, bytes } = self else {
            return Vec::new();
        };
        let starts = std::iter::once(&0).chain(ends);
        starts.zip(ends).map(|(&s, &e)| &bytes[s..e]).collect()
    }

    /// The values as the encoder takes them, `slices` being [`Self::slices`].
    fn encoded<'a>(
        &'a self,
        schema: &ParquetSinkColumn,
        slices: &'a [&'a [u8]],
    ) -> ColumnValues<'a> {
        match self {
            Self::Bool(values) => ColumnValues::Bool(values),
            Self::I32(values) => ColumnValues::I32(values),
            Self::I64(values) => ColumnValues::I64(values),
            Self::F32(values) => ColumnValues::F32(values),
            Self::F64(values) => ColumnValues::F64(values),
            Self::Bytes { .. } if schema.physical == 7 => ColumnValues::Fixed {
                width: schema.type_length as u32,
                values: slices,
            },
            Self::Bytes { .. } => ColumnValues::Bytes(slices),
        }
    }

    /// About the bytes the values take encoded plain.
    fn encoded_bytes(&self) -> usize {
        match self {
            Self::Bool(values) => values.len().div_ceil(8) + 16,
            Self::I32(values) => size_of_val(&values[..]),
            Self::I64(values) => size_of_val(&values[..]),
            Self::F32(values) => size_of_val(&values[..]),
            Self::F64(values) => size_of_val(&values[..]),
            Self::Bytes { ends, bytes } => 16 + bytes.len() + ends.len() * 4,
        }
    }
}

fn mismatch(schema: &ParquetSinkColumn) -> String {
    format!(
        "column {} of physical type {} cannot hold its batch's values",
        schema.name, schema.physical
    )
}

/// `values` as the dictionary `ids` index.
fn with_ids<'a>(values: ColumnValues<'a>, ids: &'a [u32]) -> Result<ColumnValues<'a>, String> {
    Ok(match values {
        ColumnValues::I32(dictionary) => ColumnValues::DictI32 { dictionary, ids },
        ColumnValues::I64(dictionary) => ColumnValues::DictI64 { dictionary, ids },
        ColumnValues::F32(dictionary) => ColumnValues::DictF32 { dictionary, ids },
        ColumnValues::F64(dictionary) => ColumnValues::DictF64 { dictionary, ids },
        ColumnValues::Bytes(dictionary) => ColumnValues::DictBytes { dictionary, ids },
        ColumnValues::Fixed { width, values } => ColumnValues::DictFixed {
            width,
            dictionary: values,
            ids,
        },
        _ => return Err("a BOOLEAN column has no dictionary".to_string()),
    })
}

/// A file's bytes: those encoded and not yet taken, and what its footer needs of the rest.
#[derive(Default)]
struct FileOut {
    pending: Vec<u8>,
    /// Bytes encoded so far: 0 until the magic is.
    len: u64,
    footer: FileFooter,
    finished: bool,
    /// Sized by the first row group that needs it: a typed sink of short rows never needs the
    /// full-group worst case, and a shard export opens before its first row.
    page_scratch: Vec<u8>,
}

impl FileOut {
    /// Write the magic, once.
    fn begin(&mut self) -> Result<(), String> {
        if self.len > 0 {
            return Ok(());
        }
        let len = queue(&mut self.pending, 4, write_magic)?.ok_or("no room for the magic")?;
        self.advance(len)
    }

    fn advance(&mut self, len: usize) -> Result<(), String> {
        let end = self.len.checked_add(len as u64);
        self.len = end.ok_or("file size overflow")?;
        Ok(())
    }

    fn write_group(
        &mut self,
        schema: &[ParquetSinkColumn],
        chunks: &[Chunk],
        rows: usize,
        codec: Codec,
    ) -> Result<(), String> {
        let num_rows = i64::try_from(rows).map_err(|_| "row count overflow")?;
        let slices: Vec<_> = chunks.iter().map(|chunk| chunk.values.slices()).collect();
        let columns = (schema.iter().zip(chunks).zip(&slices))
            .map(|((schema, chunk), slices)| {
                let values = chunk.values.encoded(schema, slices);
                let values = match &chunk.ids {
                    Some(ids) => with_ids(values, ids)?,
                    None => values,
                };
                Ok(Column {
                    name: &schema.name,
                    rows,
                    codec: codec.code(),
                    present: schema.optional.then_some(&chunk.present[..]),
                    values,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let mut places = vec![ChunkPlace::default(); columns.len()];
        let mut snappy_table = match codec {
            Codec::Snappy => vec![0; SNAPPY_SLOTS],
            _ => Vec::new(),
        };
        // Doubled on each retry. The page scratch holds the widest column; the group holds
        // every column, so it is the sum of their needs, not the widest one times the count.
        for slack in (0..6).map(|retry| 1usize << retry) {
            let needs = (chunks.iter())
                .map(|chunk| scratch_len(rows, chunk.encoded_bytes().saturating_mul(slack)))
                .collect::<Option<Vec<_>>>()
                .ok_or("scratch overflow")?;
            let widest = needs.iter().copied().max().unwrap_or(0);
            if self.page_scratch.len() < widest {
                self.page_scratch.resize(widest, 0);
            }
            let room = needs.into_iter().fold(4096, usize::saturating_add);
            let written = queue(&mut self.pending, room, |out| {
                let (scratch, table) = (&mut self.page_scratch, &mut snappy_table);
                write_row_group(out, num_rows, &columns, &mut places, scratch, table)
            })?;
            let Some(len) = written else { continue };
            let start = self.len;
            self.advance(len)?;
            // Each place is within the group, whose end was just checked.
            for place in &mut places {
                place.offset += start;
                place.data_page_offset += start;
                place.dictionary_page_offset = place.dictionary_page_offset.map(|at| at + start);
            }
            return self.footer.push(schema, codec.code(), num_rows, &places);
        }
        Err("parquet row group did not fit the encode buffer".to_string())
    }

    /// Write the footer, once.
    fn finish(&mut self, schema: &[ParquetSinkColumn]) -> Result<(), String> {
        if self.finished {
            return Ok(());
        }
        for piece in std::mem::take(&mut self.footer).finish(schema)? {
            self.advance(piece.len())?;
            self.pending.extend_from_slice(&piece);
        }
        self.finished = true;
        Ok(())
    }
}

/// Encode with `write` onto the end of `pending`, after any bytes not yet taken, in `room`
/// bytes: how many it wrote, or none if they did not fit. A buffer apart and a copy out of it
/// held each row group three times.
fn queue(
    pending: &mut Vec<u8>,
    room: usize,
    write: impl FnOnce(&mut [u8]) -> Result<usize, EncodeError>,
) -> Result<Option<usize>, String> {
    let queued = pending.len();
    pending.resize(queued.saturating_add(room), 0);
    let written = write(&mut pending[queued..]);
    pending.truncate(queued + written.as_ref().map_or(0, |&len| len));
    match written {
        Ok(len) => Ok(Some(len)),
        Err(EncodeError::OutputFull) => Ok(None),
        Err(err) => Err(format!("parquet encode: {err:?}")),
    }
}

/// The sink columns for catalog columns `ids`, in order.
pub fn sink_columns(
    catalog: &[wcol_data::catalog::CatalogColumn],
    ids: &[u32],
) -> Result<Vec<ParquetSinkColumn>, String> {
    if ids.is_empty() {
        return Err("parquet sink has no output columns".to_string());
    }
    ids.iter()
        .map(|id| {
            let column = catalog
                .get(*id as usize)
                .ok_or_else(|| format!("parquet sink column {id} is not in the catalog"))?;
            Ok(ParquetSinkColumn {
                name: column.name.clone(),
                optional: column.max_def > 0,
                physical: column.physical,
                type_length: column.type_length,
                logical: column.logical,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use compact_parquet_thrift::{Error as ThriftError, Reader, WireType};
    use wcol_data::catalog::TimeUnit;

    fn column(name: &str, optional: bool, physical: i32) -> ParquetSinkColumn {
        ParquetSinkColumn {
            name: name.into(),
            optional,
            physical,
            type_length: 0,
            logical: Logical::None,
        }
    }

    /// One partition's rows use a few entries of their batch's dictionary; writing all of it
    /// made `partitionBy` files five times the size of an unpartitioned export.
    #[test]
    fn row_groups_keep_only_the_dictionary_entries_they_use() {
        let schema = column("d", false, 6);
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
        let schema = column("n", true, 2);
        let mut held = Held::new(&schema);
        let batch = WcolColumn::I64 {
            column: 0,
            values: wcol_data::IntValues::I64(&[0, 1, 2, 3, 4, 5, 6]),
            nulls: &[1, 0, 1, 1, 0, 1, 1],
        };
        held.extend(&schema, &batch, &[0, 1, 2, 3, 4], 0).unwrap();
        held.extend(&schema, &batch, &[5, 1, 6, 0, 4], 5).unwrap();
        assert_eq!(held.present, [0b1010_1101, 0b01]);
        assert!(matches!(held.values, Values::I64(values) if values == [0, 2, 3, 5, 6, 0]));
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
        let schema = |physical: [i32; 5]| -> Vec<_> {
            (logicals.iter().zip(physical))
                .map(|(&logical, physical)| ParquetSinkColumn {
                    logical,
                    ..column("c", true, physical)
                })
                .collect()
        };
        let open =
            |physical| ParquetEncode::open_typed(schema(physical), ParquetEncodeConfig::FULL_FILE);
        let mut file = open([1, 1, 2, 2, 2]).unwrap();
        file.finish_file().unwrap();
        let mut bytes = Vec::new();
        file.take_output(&mut bytes);
        let footer = crate::plan_footer(&bytes[4..bytes.len() - 8], bytes.len() as u64).unwrap();
        let read: Vec<_> = footer.leaves.iter().map(|leaf| leaf.logical).collect();
        assert_eq!(read, logicals);
        assert!(open([1, 2, 2, 2, 2]).is_err());
        assert!(open([1, 1, 2, 1, 2]).is_err());
    }

    /// A file of two row groups, of a column of dictionary ids and one of integers.
    fn two_row_groups() -> Vec<u8> {
        let config = ParquetEncodeConfig {
            max_row_group_rows: 2,
            ..ParquetEncodeConfig::default()
        };
        let schema = vec![column("d", false, 6), column("n", true, 2)];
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

    /// A shard export opens its sink when the reducer starts, long before its first row:
    /// a sink sized for a full 65,536-row group then held 7 MiB of a reducer's memory.
    #[test]
    fn opening_a_sink_reserves_no_row_group() {
        let sink = ParquetEncode::open_typed(
            vec![column("Title", true, 6), column("c", false, 2)],
            ParquetEncodeConfig::FULL_FILE,
        )
        .unwrap();
        assert_eq!(sink.out.page_scratch.capacity(), 0);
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
}
