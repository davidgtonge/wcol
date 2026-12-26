//! WCOL row-batch stream → incremental Parquet file bytes (format sink only).
//!
//! [`ParquetEncode`] holds each column's rows ([`Held`]), and encodes them as a page of the
//! column's chunk ([`Pages`]). [`FileOut`] places the chunks of a row group once it is full.
//!
//! The writer keeps the scanner's rules but two, since it cannot know its rows before they
//! come. Its memory is bounded by its config, not sized when it opens: rows are held in
//! vectors that grow, up to `held_bytes` and [`MAX_ROW_GROUP_VALUE_BYTES`], and an idle sink
//! holds none (a partitioned export has a sink a file). And its errors are [`WcolError`]s,
//! classed where they start: a sink's failure is its job's, with no caller between to class
//! it as `wcol-exec` classes a scan's. A bare message is a `Bug`: the planner or a kernel
//! made the schema or the batch, so a wrong one is theirs.

mod dictionary;
mod footer;
mod held;
mod selected;

use compact_parquet_thrift::encode::{
    scratch_len, write_row_group, ChunkPlace, ChunkStats, Column, ColumnValues, EncodeError,
    ValueRange, MAGIC_LEN,
};

use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, OwnedWcolBatch, SelectionMask, WcolColumn};

use crate::codec::Codec;

use dictionary::Dictionary;
pub use footer::FileFooter;
use held::{Chunk, Held, Values};
use selected::Selected;

/// One output column of a typed Parquet sink, of any physical type but INT96. The file
/// annotates a DATE of INT32 and a TIMESTAMP of INT64 (of seconds, which Parquet has no
/// unit for, as a plain integer), and calls byte arrays UTF-8.
#[derive(Clone, Debug)]
pub struct ParquetSinkColumn {
    pub name: String,
    pub optional: bool,
    pub physical: PhysicalType,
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

    /// `integer`, in decimal and past the column's INT64: a SUM that outgrew it, which a
    /// finaliser sends as exact text. The rows' own and valid, as an answer prints it, and
    /// past what the column holds, so refused: a file's column, and a nested query's table,
    /// hold an integer SUM as BIGINT.
    fn past_int64(&self, integer: &[u8]) -> WcolError {
        let (name, integer) = (&self.name, String::from_utf8_lossy(integer));
        let held = "a Parquet file, and a nested query, hold an integer SUM as BIGINT";
        let why = format!("column {name} holds {integer}, past BIGINT: {held}");
        WcolError::new(ErrorClass::Refused, why)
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
    /// The columns of byte arrays, by their place in `schema`: those whose values' bytes count
    /// towards a row group's.
    byte_arrays: Vec<usize>,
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
            return Err(refused(format!(
                "WCOL does not write files compressed with {}",
                config.codec
            )));
        }
        for column in &schema {
            if column.physical == PhysicalType::Int96 {
                let name = column.physical.name();
                return Err(refused(format!("unsupported parquet physical type {name}")));
            }
            if column.physical == PhysicalType::FixedLenByteArray && column.type_length <= 0 {
                return Err("FIXED_LEN_BYTE_ARRAY needs a positive type_length".into());
            }
            let stored = match column.logical {
                Logical::Date => PhysicalType::Int32,
                Logical::Timestamp { .. } => PhysicalType::Int64,
                _ => column.physical,
            };
            if column.physical != stored {
                let (name, logical) = (&column.name, column.logical);
                return Err(format!("column {name} is stored as no {logical} is").into());
            }
        }
        let byte_array = |column: &ParquetSinkColumn| {
            use PhysicalType::{ByteArray, FixedLenByteArray};
            matches!(column.physical, ByteArray | FixedLenByteArray)
        };
        Ok(Self {
            byte_arrays: (0..schema.len())
                .filter(|&at| byte_array(&schema[at]))
                .collect(),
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
        // One encoder for every page these rows fill: its room is reused, and freed with it.
        let mut encoder = PageEncoder::new(self.config.codec);
        if !goes_on {
            self.end_row_group(&mut encoder)?;
        }
        let mask = batch.selection_mask().and_then(SelectionMask::words);
        let mut rows = Selected::of(mask, batch.row_count());
        while rows.len() > 0 {
            if self.rows == 0 {
                self.hold_dictionaries(columns);
            }
            let now = rows.first(self.rows_until_full(columns, rows));
            for ((held, schema), column) in self.held.iter_mut().zip(&self.schema).zip(columns) {
                self.value_bytes += held.extend(schema, column, now)?;
            }
            self.rows += now.len();
            if self.rows >= self.config.max_row_group_rows {
                self.end_row_group(&mut encoder)?;
            } else if self.value_bytes >= MAX_ROW_GROUP_VALUE_BYTES {
                self.write_held(&mut encoder)?;
            }
            // A row group takes a row at least.
            rows.nth(now.len() - 1);
        }
        let most = self.config.held_bytes;
        if self.row_group_bytes() > most.max(self.config.row_group_bytes) {
            self.end_row_group(&mut encoder)?;
        } else if self.plain_bytes() > most {
            self.write_held(&mut encoder)?;
        }
        Ok(())
    }

    /// How many of `rows` the row group takes: the rows left to it, or up to the one whose byte
    /// arrays fill it.
    fn rows_until_full(&self, columns: &[WcolColumn<'_>], rows: Selected<'_>) -> usize {
        let most = rows.len().min(self.config.max_row_group_rows - self.rows);
        // Dictionary ids' values are their dictionary's, counted apart.
        let text = |column: &&WcolColumn<'_>| matches!(column, WcolColumn::Utf8 { .. });
        let texts = || self.byte_arrays.iter().map(|&at| &columns[at]).filter(text);
        if texts().next().is_none() {
            return most;
        }
        let mut bytes = self.value_bytes;
        let filled = rows.first(most).position(|row| {
            let valued = texts().filter(|column| has_value(column.nulls(), row));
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
        self.write_held(&mut PageEncoder::new(self.config.codec))
    }

    fn write_held(&mut self, encoder: &mut PageEncoder) -> WcolResult<()> {
        self.encode_held(encoder, |held| held.dictionary.is_none())?;
        match self.row_group_bytes() >= self.config.row_group_bytes {
            true => self.end_row_group(encoder),
            false => Ok(()),
        }
    }

    fn end_row_group(&mut self, encoder: &mut PageEncoder) -> WcolResult<()> {
        if self.rows == 0 {
            return Ok(());
        }
        if self.out.footer.row_groups() >= self.config.max_row_groups {
            return Err(refused("max_row_groups exceeded"));
        }
        self.encode_held(encoder, |_| true)?;
        self.encode_dictionaries(encoder)?;
        self.dictionary_bytes = 0;
        let rows = std::mem::take(&mut self.rows);
        let pages = self.pages.iter_mut().map(std::mem::take);
        (self.out).write_group(&self.schema, pages, rows, self.config.codec)
    }

    /// Encode the rows held of the columns that `which` picks, a column at a time. Plain values
    /// from the start of a chunk that gathers go to a dictionary instead, for as long as it pays.
    fn encode_held(
        &mut self,
        encoder: &mut PageEncoder,
        which: fn(&Held) -> bool,
    ) -> WcolResult<()> {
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
    fn encode_dictionaries(&mut self, encoder: &mut PageEncoder) -> WcolResult<()> {
        for (schema, pages) in self.schema.iter().zip(&mut self.pages) {
            let dictionary = pages.dictionary.take();
            if let Some(chunk) = dictionary.and_then(Dictionary::into_chunk) {
                pages.push(encoder.encode(schema, chunk)?);
            }
        }
        Ok(())
    }

    /// Write the last row group and the footer, once.
    pub fn finish_file(&mut self) -> WcolResult<()> {
        if self.out.written == Written::Footer {
            return Ok(());
        }
        self.out.begin()?;
        self.end_row_group(&mut PageEncoder::new(self.config.codec))?;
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

/// Room to encode columns in, one after another: none until the first is encoded, so that
/// one made for rows that fill no page costs nothing. A sink keeps none between its calls:
/// the room is that of its largest page, and a partitioned export has a sink a file.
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
            snappy_table: Vec::new(),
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
        // The most each page's body takes: a dictionary's entries, and a data page's levels
        // and values. The scratch holds one at a time, and the output both as they are stored.
        let (dictionary, values) = chunk.page_bytes();
        let scratch = scratch_len(rows, dictionary.max(values)).ok_or("scratch overflow")?;
        let data = scratch_len(rows, values).ok_or("scratch overflow")?;
        let room = PAGE_HEADERS + self.stored(dictionary) + self.stored(data);
        self.scratch.resize(self.scratch.len().max(scratch), 0);
        self.out.resize(self.out.len().max(room), 0);
        if self.codec == Codec::Snappy && self.snappy_table.is_empty() {
            self.snappy_table = vec![0; SNAPPY_SLOTS];
        }
        let mut places = [ChunkPlace::default()];
        let (out, scratch) = (&mut self.out, &mut self.scratch);
        let table = &mut self.snappy_table;
        match write_row_group(out, num_rows, &[column], &mut places, scratch, table) {
            Ok(len) => Ok((out[..len].to_vec(), places[0])),
            // The room is the most the pages take, so the bounds it is made of are wrong.
            Err(EncodeError::OutputFull) => Err(WcolError::new(
                ErrorClass::Bug,
                "parquet page did not fit the encode buffer",
            )),
            Err(err) => Err(format!("parquet encode: {err:?}").into()),
        }
    }

    /// The most a page body of `len` bytes takes as the file stores it. Snappy at its worst
    /// finds no repeat, and gives every 60 bytes a tag and the body a length of 5 bytes at
    /// most: counted here as a byte in 32, and 16.
    fn stored(&self, len: usize) -> usize {
        match self.codec {
            Codec::Snappy => len + len / 32 + 16,
            _ => len,
        }
    }
}

/// Room for the headers of a data page and a dictionary's: 96 bytes each at most.
const PAGE_HEADERS: usize = 4096;

/// A file's bytes: those encoded and not yet taken, and what its footer needs of the rest.
#[derive(Default)]
struct FileOut {
    pending: Vec<Vec<u8>>,
    /// Bytes encoded so far.
    len: u64,
    footer: FileFooter,
    written: Written,
}

/// How much of a file is encoded.
#[derive(Default, PartialEq, Eq)]
enum Written {
    #[default]
    Nothing,
    /// The magic, and the row groups so far.
    RowGroups,
    Footer,
}

impl FileOut {
    /// Write the magic, once. A file that has its footer takes no more rows: its sink's
    /// owner ended it, so giving it more is that owner's fault.
    fn begin(&mut self) -> WcolResult<()> {
        match self.written {
            Written::Nothing => {
                self.written = Written::RowGroups;
                self.pending.push(b"PAR1".to_vec());
                self.advance(MAGIC_LEN as u64)
            }
            Written::RowGroups => Ok(()),
            Written::Footer => Err("rows after the parquet file's footer".into()),
        }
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

    /// Write the footer.
    fn finish(&mut self, schema: &[ParquetSinkColumn]) -> WcolResult<()> {
        for piece in std::mem::take(&mut self.footer).finish(schema)? {
            self.advance(piece.len() as u64)?;
            self.pending.push(piece);
        }
        self.written = Written::Footer;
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
mod tests;
