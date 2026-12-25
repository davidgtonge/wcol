//! WCOL row-batch stream → incremental Parquet file bytes (format sink only).
//!
//! [`ParquetEncode`] holds each column's rows ([`Held`]), and encodes them as a page of the
//! column's chunk ([`Pages`]). [`FileOut`] places the chunks of a row group once it is full.

mod dictionary;
mod footer;

use compact_parquet_thrift::encode::{
    scratch_len, write_row_group, ChunkPlace, ChunkStats, Column, ColumnValues, EncodeError,
    ValueRange, MAGIC_LEN,
};

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, Entry, OwnedWcolBatch, WcolColumn};

use crate::codec::Codec;

use dictionary::Dictionary;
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
    /// Its `field_id`, by which a table format names it: an Iceberg table's column. A byte
    /// array of such a column must be UTF-8, as the file says it is and its table requires.
    pub field_id: Option<i32>,
}

impl ParquetSinkColumn {
    /// A NULL among the column's rows, which it does not take. A table's column is required
    /// because its table says so, so the rows are wrong for it; any other because the planner
    /// found that no NULL reaches it, so the planner or a kernel is.
    fn null_in_required(&self) -> WcolError {
        let class = match self.field_id {
            Some(_) => ErrorClass::BadInput,
            None => ErrorClass::Bug,
        };
        WcolError::new(class, format!("null in required column {}", self.name))
    }

    /// A `value` past the column's INT32. A DATE's days are the rows' own, as a far
    /// TIMESTAMP's cast to one: valid, and past what a Parquet DATE holds, so refused. Any
    /// other column the planner types INT32 because its values fit, so it or a kernel is wrong.
    fn past_int32(&self, value: i64) -> WcolError {
        let class = match self.logical {
            Logical::Date => ErrorClass::Refused,
            _ => ErrorClass::Bug,
        };
        WcolError::new(class, format!("value {value} does not fit INT32"))
    }
}

/// Value bytes the rows held may have before they are encoded, whatever their count.
/// Encoding them holds their values, page scratch and output at once, about 4-5x the value
/// bytes: 65,536 Title strings took a reducer's shard export from 46 MiB to 105 MiB of Wasm
/// memory, an 8 MiB cap to 82 MiB, and this cap to 54 MiB (its ingest peak).
const MAX_ROW_GROUP_VALUE_BYTES: usize = 2 << 20;

/// What a held byte array takes besides its bytes: its end, and its slice as it is encoded.
const BYTE_ARRAY_OVERHEAD: usize = size_of::<usize>() + size_of::<&[u8]>();
/// What a held cell counts as, its byte array apart: a value or a dictionary id, and its presence.
const CELL_BYTES: usize = 9;

/// Slots of the table Snappy finds repeats with: a page of 64 KiB, its window, fills it.
const SNAPPY_SLOTS: usize = 1 << 14;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParquetEncodeConfig {
    pub max_row_group_rows: usize,
    pub max_row_groups: usize,
    /// What the pages are compressed with: Snappy, or nothing.
    pub codec: Codec,
    /// The most bytes of rows to hold before they are encoded, as [`ParquetEncode::held_bytes`]
    /// counts them.
    pub held_bytes: usize,
    /// The bytes a row group gathers, over as many pages a column as they take, before it ends
    /// short of its rows. At 0 it ends with its first pages. Rows that gather get dictionaries
    /// where those make a column smaller.
    pub row_group_bytes: usize,
}

impl Default for ParquetEncodeConfig {
    fn default() -> Self {
        Self {
            max_row_group_rows: 8192,
            max_row_groups: 256,
            codec: Codec::Uncompressed,
            held_bytes: 16 << 20,
            row_group_bytes: 0,
        }
    }
}

impl ParquetEncodeConfig {
    /// Full-file row sink: larger groups, and more of them.
    pub const FULL_FILE: Self = Self {
        max_row_group_rows: 65_536,
        max_row_groups: 8_192,
        codec: Codec::Uncompressed,
        held_bytes: 16 << 20,
        row_group_bytes: 0,
    };
}

/// Streaming Parquet sink: consumes a sequence of row [`OwnedWcolBatch`] values. For a sink
/// that writes several files (see `partitioned.rs`), and for the scan task. Bytes collect in
/// the encoder until [`ParquetEncode::take_output`] moves them out.
pub struct ParquetEncode {
    schema: Vec<ParquetSinkColumn>,
    config: ParquetEncodeConfig,
    /// The next row group: how many rows it has, each column's pages of the first of them, and
    /// its rows not yet encoded.
    rows: usize,
    pages: Vec<Pages>,
    held: Vec<Held>,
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
    ) -> WcolResult<Self> {
        if schema.is_empty() {
            return Err("parquet encode requires at least one column".into());
        }
        if config.max_row_group_rows == 0 || config.max_row_groups == 0 {
            return Err("row group limits must be positive".into());
        }
        if !matches!(config.codec, Codec::Uncompressed | Codec::Snappy) {
            return Err(refused(format!("the writer has no {:?}", config.codec)));
        }
        for column in &schema {
            if !matches!(column.physical, 0 | 1 | 2 | 4 | 5 | 6 | 7) {
                return Err(refused(format!(
                    "unsupported parquet physical type {}",
                    column.physical
                )));
            }
            if column.physical == 7 && column.type_length <= 0 {
                return Err("FIXED_LEN_BYTE_ARRAY needs a positive type_length".into());
            }
            let stored = match column.logical {
                Logical::Date => 1,
                Logical::Timestamp { .. } => 2,
                _ => column.physical,
            };
            if column.physical != stored {
                let (name, logical) = (&column.name, column.logical);
                return Err(format!("column {name} is stored as no {logical} is").into());
            }
        }
        Ok(Self {
            held: schema.iter().map(Held::new).collect(),
            pages: schema.iter().map(|_| Pages::default()).collect(),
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
    pub fn push_rows(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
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
            )
            .into());
        }
        // The row group goes on with these rows when each column is plain in both, or ids of one
        // dictionary. Batches that share a dictionary are told so without reading it.
        let goes_on = (self.held.iter().zip(columns))
            .all(|(held, column)| held.dictionary == shared_entries(column));
        if !goes_on {
            self.end_row_group()?;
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
                self.value_bytes += held.extend(schema, column, now)?;
            }
            self.rows += now.len();
            if self.rows >= self.config.max_row_group_rows {
                self.end_row_group()?;
            } else if self.value_bytes >= MAX_ROW_GROUP_VALUE_BYTES {
                self.write_held_rows()?;
            }
            rows = later;
        }
        let most = self.config.held_bytes;
        if self.row_group_bytes() > most.max(self.config.row_group_bytes) {
            self.end_row_group()?;
        } else if self.plain_bytes() > most {
            self.write_held_rows()?;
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

    /// Encode the plain values held, to release their memory, and end the row group if it then has
    /// its bytes. Dictionary ids wait for that end: a chunk has one dictionary, which holds the
    /// entries all of its ids use.
    pub fn write_held_rows(&mut self) -> WcolResult<()> {
        self.encode_held(|held| held.dictionary.is_none())?;
        match self.row_group_bytes() >= self.config.row_group_bytes {
            true => self.end_row_group(),
            false => Ok(()),
        }
    }

    fn end_row_group(&mut self) -> WcolResult<()> {
        if self.rows == 0 {
            return Ok(());
        }
        if self.out.footer.row_groups() >= self.config.max_row_groups {
            return Err(refused("max_row_groups exceeded"));
        }
        self.encode_held(|_| true)?;
        self.encode_dictionaries()?;
        self.dictionary_bytes = 0;
        let rows = std::mem::take(&mut self.rows);
        let pages = self.pages.iter_mut().map(std::mem::take);
        (self.out).write_group(&self.schema, pages, rows, self.config.codec)
    }

    /// Encode the rows held of the columns that `which` picks, a column at a time. Plain values
    /// from the start of a chunk that gathers go to a dictionary instead, for as long as it pays.
    fn encode_held(&mut self, which: fn(&Held) -> bool) -> WcolResult<()> {
        let mut encoder = PageEncoder::new(self.config.codec);
        // Wasm goes without dictionaries of its own: its module's size is limited.
        let gathers = cfg!(not(target_arch = "wasm32")) && self.config.row_group_bytes > 0;
        let most = self.config.row_group_bytes / 4;
        let columns = self.held.iter_mut().zip(&self.schema).zip(&mut self.pages);
        for ((held, schema), pages) in columns {
            if held.rows > 0 && which(held) {
                let held = std::mem::replace(held, Held::new(schema));
                if gathers && held.dictionary.is_none() {
                    if pages.encoded.is_empty() && pages.dictionary.is_none() {
                        pages.dictionary = Dictionary::new(schema);
                    }
                    if let Some(mut dictionary) = pages.dictionary.take() {
                        if dictionary.extend(&held, most) {
                            pages.dictionary = Some(dictionary);
                            continue;
                        }
                        if let Some(before) = dictionary.into_chunk() {
                            pages.push(encoder.encode(schema, before)?);
                        }
                    }
                }
                pages.push(encoder.encode(schema, held.into_chunk(schema)?)?);
            }
        }
        self.value_bytes = 0;
        Ok(())
    }

    /// Encode the rows that dictionaries hold, a column at a time.
    fn encode_dictionaries(&mut self) -> WcolResult<()> {
        let mut encoder = PageEncoder::new(self.config.codec);
        for (schema, pages) in self.schema.iter().zip(&mut self.pages) {
            let dictionary = pages.dictionary.take();
            if let Some(chunk) = dictionary.and_then(Dictionary::into_chunk) {
                pages.push(encoder.encode(schema, chunk)?);
            }
        }
        Ok(())
    }

    /// Write the last row group and the footer.
    pub fn finish_file(&mut self) -> WcolResult<()> {
        self.out.begin()?;
        self.end_row_group()?;
        self.out.finish(&self.schema)
    }

    /// Move the encoded bytes not yet taken onto the end of `out`.
    pub fn take_output(&mut self, out: &mut Vec<u8>) {
        self.take_pieces()
            .iter()
            .for_each(|piece| out.extend(piece));
    }

    /// The encoded bytes not yet taken, in pieces that follow each other: none of them empty.
    pub fn take_pieces(&mut self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.out.pending)
    }

    /// Bytes the held rows occupy: byte-array values and dictionaries as counted, an id as 4,
    /// every other cell as 8, and its presence as 1.
    pub fn held_bytes(&self) -> usize {
        let coded = self.held.iter().filter(|held| held.dictionary.is_some());
        let ids: usize = coded.map(|held| held.rows).sum();
        self.plain_bytes()
            .saturating_add(self.dictionary_bytes)
            .saturating_add(ids.saturating_mul(size_of::<u32>() + 1))
    }

    /// Those of them that plain values occupy.
    fn plain_bytes(&self) -> usize {
        let plain = self.held.iter().filter(|held| held.dictionary.is_none());
        let cells: usize = plain.map(|held| held.rows).sum();
        self.value_bytes
            .saturating_add(cells.saturating_mul(CELL_BYTES))
    }

    /// Bytes the row group occupies: its pages and dictionaries, and the rows held for more.
    fn row_group_bytes(&self) -> usize {
        let pages: u64 = (self.pages.iter())
            .map(|pages| pages.place.compressed_size)
            .sum();
        let dictionaries = self
            .pages
            .iter()
            .filter_map(|pages| pages.dictionary.as_ref());
        let dictionaries: usize = dictionaries.map(Dictionary::held_bytes).sum();
        (self.held_bytes().saturating_add(pages as usize)).saturating_add(dictionaries)
    }
}

/// A column's rows of the next row group not yet encoded.
struct Held {
    rows: usize,
    /// A bit a row, set where it has a value; none for a required column.
    present: Vec<u8>,
    /// The rows' values, unless their batches gave `ids`.
    values: Values,
    /// The dictionary `ids` index, shared with the batches that gave it; none for a column of
    /// plain values.
    dictionary: Option<DictEntries>,
    ids: Vec<u32>,
}

/// A column's rows, ready to encode.
struct Chunk {
    rows: usize,
    present: Vec<u8>,
    /// The rows' values, or the dictionary entries `ids` index.
    values: Values,
    ids: Option<Vec<u32>>,
}

impl Held {
    fn new(schema: &ParquetSinkColumn) -> Self {
        Self {
            rows: 0,
            present: Vec::new(),
            values: Values::new(schema.physical),
            dictionary: None,
            ids: Vec::new(),
        }
    }

    /// Append `column`'s rows `rows`. Returns the bytes their byte arrays now hold, 0 for any
    /// other values.
    fn extend(
        &mut self,
        schema: &ParquetSinkColumn,
        column: &WcolColumn<'_>,
        rows: &[usize],
    ) -> WcolResult<usize> {
        let at = self.rows;
        self.rows += rows.len();
        let nulls = column.nulls();
        if schema.optional {
            self.present.resize((at + rows.len()).div_ceil(8), 0);
            for (at, &row) in (at..).zip(rows) {
                self.present[at / 8] |= u8::from(has_value(nulls, row)) << (at % 8);
            }
        } else if !rows.iter().all(|&row| has_value(nulls, row)) {
            return Err(schema.null_in_required());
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
    fn into_chunk(mut self, schema: &ParquetSinkColumn) -> WcolResult<Chunk> {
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
            rows: self.rows,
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
    ) -> WcolResult<usize> {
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
                    value => return Err(format!("boolean value {value} is not 0 or 1").into()),
                });
                Ok::<_, WcolError>(())
            })?,
            Self::I32(values) => from.try_for_each(|value| {
                let value = int(value)?;
                let narrow = i32::try_from(value);
                values.push(narrow.map_err(|_| schema.past_int32(value))?);
                Ok::<_, WcolError>(())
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
                        return Err("value length does not match FIXED_LEN_BYTE_ARRAY".into());
                    }
                    if schema.field_id.is_some() && std::str::from_utf8(value).is_err() {
                        return Err(WcolError::new(
                            ErrorClass::BadInput,
                            format!("column {} holds text that is not UTF-8", schema.name),
                        ));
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

    fn len(&self) -> usize {
        match self {
            Self::Bool(values) => values.len(),
            Self::I32(values) => values.len(),
            Self::I64(values) => values.len(),
            Self::F32(values) => values.len(),
            Self::F64(values) => values.len(),
            Self::Bytes { ends, .. } => ends.len(),
        }
    }

    /// Keep the first `len`.
    fn truncate(&mut self, len: usize) {
        match self {
            Self::Bool(values) => values.truncate(len),
            Self::I32(values) => values.truncate(len),
            Self::I64(values) => values.truncate(len),
            Self::F32(values) => values.truncate(len),
            Self::F64(values) => values.truncate(len),
            Self::Bytes { ends, bytes } => {
                ends.truncate(len);
                bytes.truncate(ends.last().copied().unwrap_or(0));
            }
        }
    }

    /// Bytes they hold.
    fn held_bytes(&self) -> usize {
        match self {
            Self::Bool(values) => values.capacity(),
            Self::I32(values) => values.capacity() * size_of::<i32>(),
            Self::I64(values) => values.capacity() * size_of::<i64>(),
            Self::F32(values) => values.capacity() * size_of::<f32>(),
            Self::F64(values) => values.capacity() * size_of::<f64>(),
            Self::Bytes { ends, bytes } => bytes.capacity() + ends.capacity() * size_of::<usize>(),
        }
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

fn mismatch(schema: &ParquetSinkColumn) -> WcolError {
    format!(
        "column {} of physical type {} cannot hold its batch's values",
        schema.name, schema.physical
    )
    .into()
}

/// What the writer does not write, of what Parquet allows.
fn refused(message: impl Into<std::borrow::Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::Refused, message)
}

/// `values` as the dictionary `ids` index.
fn with_ids<'a>(values: ColumnValues<'a>, ids: &'a [u32]) -> WcolResult<ColumnValues<'a>> {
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
        _ => return Err("a BOOLEAN column has no dictionary".into()),
    })
}

/// A column's pages in the row group being written, and their place, as if their chunk began the
/// file.
#[derive(Default)]
struct Pages {
    encoded: Vec<Vec<u8>>,
    place: ChunkPlace,
    /// The chunk's rows so far, while a dictionary holds them all: none are encoded yet.
    dictionary: Option<Dictionary>,
}

impl Pages {
    /// Add `pages`, those of the chunk's next rows, which are at `place` in a chunk of their own.
    /// Only the first may begin with a dictionary's.
    fn push(&mut self, (pages, place): (Vec<u8>, ChunkPlace)) {
        self.place = match self.encoded.is_empty() {
            true => place,
            false => ChunkPlace {
                compressed_size: self.place.compressed_size + place.compressed_size,
                uncompressed_size: self.place.uncompressed_size + place.uncompressed_size,
                stats: both(self.place.stats, place.stats),
                ..self.place
            },
        };
        self.encoded.push(pages);
    }
}

/// What two runs of a column's rows say of their values together. A run has no range if it has no
/// values, or if its type has none: then neither has the other.
fn both(a: ChunkStats, b: ChunkStats) -> ChunkStats {
    use ValueRange::{Bool, I32, I64};
    ChunkStats {
        null_count: a.null_count.zip(b.null_count).map(|(a, b)| a + b),
        range: match (a.range, b.range) {
            (Some(Bool { min: a, max: b }), Some(Bool { min: c, max: d })) => {
                let (min, max) = (a.min(c), b.max(d));
                Some(Bool { min, max })
            }
            (Some(I32 { min: a, max: b }), Some(I32 { min: c, max: d })) => {
                let (min, max) = (a.min(c), b.max(d));
                Some(I32 { min, max })
            }
            (Some(I64 { min: a, max: b }), Some(I64 { min: c, max: d })) => {
                let (min, max) = (a.min(c), b.max(d));
                Some(I64 { min, max })
            }
            (a, b) => a.or(b),
        },
    }
}

/// Room to encode columns in, one after another.
struct PageEncoder {
    codec: Codec,
    out: Vec<u8>,
    scratch: Vec<u8>,
    snappy_table: Vec<u32>,
}

impl PageEncoder {
    fn new(codec: Codec) -> Self {
        Self {
            codec,
            out: Vec::new(),
            scratch: Vec::new(),
            snappy_table: match codec {
                Codec::Snappy => vec![0; SNAPPY_SLOTS],
                _ => Vec::new(),
            },
        }
    }

    /// `chunk`'s rows as a data page, after a dictionary's if they are ids, and its place.
    fn encode(
        &mut self,
        schema: &ParquetSinkColumn,
        chunk: Chunk,
    ) -> WcolResult<(Vec<u8>, ChunkPlace)> {
        let rows = chunk.rows;
        let num_rows = i64::try_from(rows).map_err(|_| "row count overflow")?;
        let slices = chunk.values.slices();
        let values = chunk.values.encoded(schema, &slices);
        let column = Column {
            name: &schema.name,
            rows,
            codec: self.codec.code(),
            present: schema.optional.then_some(&chunk.present[..]),
            values: match &chunk.ids {
                Some(ids) => with_ids(values, ids)?,
                None => values,
            },
        };
        let mut places = [ChunkPlace::default()];
        // Doubled on each retry.
        for slack in (0..6).map(|retry| 1usize << retry) {
            let room = scratch_len(rows, chunk.encoded_bytes().saturating_mul(slack));
            let room = room.ok_or("scratch overflow")?;
            self.scratch.resize(self.scratch.len().max(room), 0);
            self.out.resize(self.out.len().max(room + PAGE_HEADERS), 0);
            let (out, scratch) = (&mut self.out, &mut self.scratch);
            let table = &mut self.snappy_table;
            match write_row_group(out, num_rows, &[column], &mut places, scratch, table) {
                Ok(len) => return Ok((out[..len].to_vec(), places[0])),
                Err(EncodeError::OutputFull) => {}
                Err(err) => return Err(format!("parquet encode: {err:?}").into()),
            }
        }
        Err("parquet page did not fit the encode buffer".into())
    }
}

/// Room for the headers of a data page and a dictionary's.
const PAGE_HEADERS: usize = 4096;

/// A file's bytes: those encoded and not yet taken, and what its footer needs of the rest.
#[derive(Default)]
struct FileOut {
    pending: Vec<Vec<u8>>,
    /// Bytes encoded so far: 0 until the magic is.
    len: u64,
    footer: FileFooter,
    finished: bool,
}

impl FileOut {
    /// Write the magic, once.
    fn begin(&mut self) -> WcolResult<()> {
        if self.len > 0 {
            return Ok(());
        }
        self.pending.push(b"PAR1".to_vec());
        self.advance(MAGIC_LEN as u64)
    }

    fn advance(&mut self, len: u64) -> WcolResult<()> {
        self.len = self.len.checked_add(len).ok_or("file size overflow")?;
        Ok(())
    }

    /// Write a row group of `rows` rows: a chunk of each column's `pages`.
    fn write_group(
        &mut self,
        schema: &[ParquetSinkColumn],
        pages: impl Iterator<Item = Pages>,
        rows: usize,
        codec: Codec,
    ) -> WcolResult<()> {
        let mut places = Vec::with_capacity(schema.len());
        for Pages { encoded, place, .. } in pages {
            let start = self.len;
            self.advance(place.compressed_size)?;
            // Each is within the chunk, whose end was just checked.
            places.push(ChunkPlace {
                offset: start + place.offset,
                data_page_offset: start + place.data_page_offset,
                dictionary_page_offset: place.dictionary_page_offset.map(|at| start + at),
                ..place
            });
            self.pending.extend(encoded);
        }
        let rows = i64::try_from(rows).map_err(|_| "row count overflow")?;
        self.footer.push(schema, codec.code(), rows, &places)
    }

    /// Write the footer, once.
    fn finish(&mut self, schema: &[ParquetSinkColumn]) -> WcolResult<()> {
        if self.finished {
            return Ok(());
        }
        for piece in std::mem::take(&mut self.footer).finish(schema)? {
            self.advance(piece.len() as u64)?;
            self.pending.push(piece);
        }
        self.finished = true;
        Ok(())
    }
}

/// The sink columns for catalog columns `ids`, in order.
pub fn sink_columns(
    catalog: &[wcol_data::catalog::CatalogColumn],
    ids: &[u32],
) -> WcolResult<Vec<ParquetSinkColumn>> {
    if ids.is_empty() {
        return Err("parquet sink has no output columns".into());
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
                field_id: None,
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
            field_id: None,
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
        held.extend(&schema, &batch, &[0, 1, 2, 3, 4]).unwrap();
        held.extend(&schema, &batch, &[5, 1, 6, 0, 4]).unwrap();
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
            failure(column("n", false, 2), gzip, &[]),
            said(ErrorClass::Refused, "the writer has no Gzip")
        );
        assert_eq!(
            failure(column("n", false, 3), default, &[]),
            said(ErrorClass::Refused, "unsupported parquet physical type 3")
        );
        assert_eq!(
            failure(
                column("n", false, 2),
                one_row_group,
                &[ints(&[1, 2], &[1, 1])]
            ),
            said(ErrorClass::Refused, "max_row_groups exceeded")
        );
        assert_eq!(
            failure(table(column("n", false, 2)), default, &null),
            said(ErrorClass::BadInput, "null in required column n")
        );
        assert_eq!(
            failure(table(column("s", false, 6)), default, &[blob]),
            said(
                ErrorClass::BadInput,
                "column s holds text that is not UTF-8"
            )
        );
        assert_eq!(
            failure(column("n", false, 2), default, &null),
            said(ErrorClass::Bug, "null in required column n")
        );
        assert_eq!(
            failure(column("n", false, 1), default, &[ints(&[1 << 40], &[1])]),
            said(ErrorClass::Bug, "value 1099511627776 does not fit INT32")
        );
        // A DATE's days are the rows' own: past INT32, what a Parquet DATE does not hold.
        let day = ParquetSinkColumn {
            logical: Logical::Date,
            ..column("d", false, 1)
        };
        assert_eq!(
            failure(day, default, &[ints(&[1 << 40], &[1])]),
            said(
                ErrorClass::Refused,
                "value 1099511627776 does not fit INT32"
            )
        );
        assert_eq!(
            failure(column("b", false, 0), default, &[ints(&[2], &[1])]),
            said(ErrorClass::Bug, "boolean value 2 is not 0 or 1")
        );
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
}
