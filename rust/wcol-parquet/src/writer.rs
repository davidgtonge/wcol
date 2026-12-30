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
mod file;
mod footer;
mod held;
mod pages;
mod selected;

use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, OwnedWcolBatch, SelectionMask, WcolColumn};

use crate::codec::Codec;

use dictionary::Dictionary;
use file::{FileOut, Written};
pub use footer::FileFooter;
use held::{Held, HeldValues};
use pages::{PageEncoder, Pages};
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

/// The rows a row group has before a change of dictionary ends it. A join's batches each bring a
/// dictionary of their own, and a group for each made files of thousands of groups of a few
/// hundred rows. A shorter group goes on with plain values instead ([`ParquetEncode::go_on_plain`]).
/// TPC-H's joins took a little less time at this than at 65,536, which keeps fewer dictionaries.
const LEAST_CODED_ROWS: usize = 8_192;

/// What a held byte array takes besides its bytes: its end, and its slice as it is encoded.
const BYTE_ARRAY_OVERHEAD: usize = size_of::<usize>() + size_of::<&[u8]>();
/// What a held cell counts as, its byte array apart: a value or a dictionary id, and its presence.
const CELL_BYTES: usize = 9;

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
            out: FileOut::default(),
        })
    }

    /// Append the batch's rows, writing a row group when one fills.
    pub fn push_rows(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
        self.push_selected(batch, &SelectionMask::all(batch.row_count()))
    }

    /// Append the batch's rows `selected`, writing a row group when one fills.
    pub fn push_selected(
        &mut self,
        batch: &OwnedWcolBatch,
        selected: &SelectionMask,
    ) -> WcolResult<()> {
        if selected.rows() != batch.row_count() {
            return Err(format!(
                "a selection of {} rows for a batch of {}",
                selected.rows(),
                batch.row_count()
            )
            .into());
        }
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
        // The row group goes on with these rows as they are when each column is plain in both, or
        // ids of one dictionary. Batches that share a dictionary are told so without reading it.
        let goes_on = (self.held.iter().zip(columns))
            .all(|(held, column)| held.dictionary() == shared_entries(column).as_ref());
        // One encoder for every page these rows fill: its room is reused, and freed with it.
        let mut encoder = PageEncoder::new(self.config.codec);
        if !goes_on && !self.go_on_plain(columns)? {
            self.end_row_group(&mut encoder)?;
        }
        let mut rows = Selected::of(selected);
        while rows.len() > 0 {
            if self.rows == 0 {
                self.hold_dictionaries(columns);
            }
            let now = rows.first(self.rows_until_full(columns, rows));
            for ((held, schema), column) in self.held.iter_mut().zip(&self.schema).zip(columns) {
                held.extend(schema, column, now)?;
            }
            self.rows += now.len();
            if self.rows >= self.config.max_row_group_rows {
                self.end_row_group(&mut encoder)?;
            } else if self.value_bytes() >= MAX_ROW_GROUP_VALUE_BYTES {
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

    /// Hold plain values in each column whose dictionary is not that of `columns`, the next rows',
    /// for one row group to have both. Whether it may: not once it has [`LEAST_CODED_ROWS`], nor
    /// where the values are more than it holds at once, as a long text of many rows would be.
    fn go_on_plain(&mut self, columns: &[WcolColumn<'_>]) -> WcolResult<bool> {
        if self.rows >= LEAST_CODED_ROWS {
            return Ok(false);
        }
        let plain = self.value_bytes();
        let mut changed: Vec<_> = (self.held.iter_mut().zip(&self.schema).zip(columns))
            .filter(|((held, _), column)| held.dictionary() != shared_entries(column).as_ref())
            .map(|(held, _)| held)
            .collect();
        let coded: usize = changed.iter().map(|(held, _)| held.coded_bytes()).sum();
        if plain.saturating_add(coded) >= MAX_ROW_GROUP_VALUE_BYTES {
            return Ok(false);
        }
        for (held, schema) in &mut changed {
            held.make_plain(schema)?;
        }
        Ok(true)
    }

    /// How many of `rows` the row group takes: the rows left to it, or up to the one whose byte
    /// arrays fill it.
    fn rows_until_full(&self, columns: &[WcolColumn<'_>], rows: Selected<'_>) -> usize {
        let most = rows.len().min(self.config.max_row_group_rows - self.rows);
        // The values of ids held as ids are their dictionary's, counted apart.
        let plain = |&&at: &&usize| self.held[at].dictionary().is_none();
        let texts = || (self.byte_arrays.iter().filter(plain)).map(|&at| &columns[at]);
        if texts().next().is_none() {
            return most;
        }
        let mut bytes = self.value_bytes();
        let filled = rows.first(most).position(|row| {
            let valued = texts().filter(|column| has_value(column.present(), row));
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
            if let Some(dictionary) = shared_entries(column) {
                let ids = Vec::new();
                held.values = HeldValues::Ids { dictionary, ids };
            }
        }
    }

    /// Encode the plain values held, to release their memory, and end the row group if it then has
    /// its bytes. Dictionary ids wait for that end: a chunk has one dictionary, which holds the
    /// entries all of its ids use.
    pub fn write_held_rows(&mut self) -> WcolResult<()> {
        self.write_held(&mut PageEncoder::new(self.config.codec))
    }

    fn write_held(&mut self, encoder: &mut PageEncoder) -> WcolResult<()> {
        self.encode_held(encoder, |held| held.dictionary().is_none())?;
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
                let rows = std::mem::replace(held, Held::new(schema)).into_chunk(schema)?;
                if gathers && rows.ids.is_none() {
                    let dictionary = match pages {
                        Pages::None => Dictionary::new(schema),
                        _ => pages.take_dictionary(),
                    };
                    if let Some(mut dictionary) = dictionary {
                        if dictionary.extend(&rows, most) {
                            *pages = Pages::Gathering(dictionary);
                            continue;
                        }
                        if let Some(before) = dictionary.into_chunk() {
                            pages.push(encoder.encode(schema, before)?)?;
                        }
                    }
                }
                pages.push(encoder.encode(schema, rows)?)?;
            }
        }
        Ok(())
    }

    /// Encode the rows that dictionaries hold, a column at a time.
    fn encode_dictionaries(&mut self, encoder: &mut PageEncoder) -> WcolResult<()> {
        for (schema, pages) in self.schema.iter().zip(&mut self.pages) {
            let dictionary = pages.take_dictionary();
            if let Some(chunk) = dictionary.and_then(Dictionary::into_chunk) {
                pages.push(encoder.encode(schema, chunk)?)?;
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
        let coded = (self.held.iter()).filter_map(|held| Some((held.rows, held.dictionary()?)));
        coded.fold(self.plain_bytes(), |bytes, (ids, dictionary)| {
            bytes
                .saturating_add(dictionary.byte_len())
                .saturating_add(ids.saturating_mul(size_of::<u32>() + 1))
        })
    }

    /// Those of them that plain values occupy.
    fn plain_bytes(&self) -> usize {
        let plain = self.held.iter().filter(|held| held.dictionary().is_none());
        let cells: usize = plain.map(|held| held.rows).sum();
        self.value_bytes()
            .saturating_add(cells.saturating_mul(CELL_BYTES))
    }

    /// Bytes of the byte-array values held, with their overhead. Dictionaries' are apart: one is
    /// written once per row group, so it does not bring the next flush closer.
    fn value_bytes(&self) -> usize {
        self.held.iter().map(Held::value_bytes).sum()
    }

    /// Bytes the row group occupies: its pages and dictionaries, and the rows held for more.
    fn row_group_bytes(&self) -> usize {
        let pages: usize = self.pages.iter().map(Pages::bytes).sum();
        self.held_bytes().saturating_add(pages)
    }
}

/// Whether row `row` has a value, by its column's `present`.
fn has_value(present: &[u8], row: usize) -> bool {
    present.get(row).is_none_or(|&present| present != 0)
}

/// The dictionary `column`'s ids index, shared rather than copied; none if it is plain.
fn shared_entries(column: &WcolColumn<'_>) -> Option<DictEntries> {
    match column {
        WcolColumn::DictId { dictionary, .. } => Some(dictionary.keep()),
        _ => None,
    }
}

/// What the writer does not write, of what Parquet allows.
fn refused(message: impl Into<std::borrow::Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::Refused, message)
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
