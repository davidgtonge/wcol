//! A column's pages: encoded from the rows held of it, and gathered for the chunk they make.

use std::cell::RefCell;

use compact_parquet_thrift::encode::{
    self, scratch_len, write_row_group, ChunkPlace, ChunkStats, Column, ColumnValues, EncodeError,
    ValueRange,
};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_snappy::{max_compressed_len, CompressError};

use super::dictionary::Dictionary;
use super::held::Chunk;
use super::ParquetSinkColumn;
use crate::codec::Codec;

/// Slots of the table Snappy finds repeats with: the most it uses.
const SNAPPY_SLOTS: usize = 1 << 14;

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

/// A column's chunk in the row group being written, but for its rows still held.
#[derive(Default)]
pub(super) enum Pages {
    #[default]
    None,
    /// A dictionary holds all of its rows: none are encoded yet.
    Gathering(Dictionary),
    /// Its pages, and their place, as if the chunk began the file.
    Encoded {
        pages: Vec<Vec<u8>>,
        place: ChunkPlace,
    },
}

impl Pages {
    /// These with `more`, the pages of the chunk's next rows, and `more`'s place in a chunk of
    /// their own. Only the first may begin with a dictionary's. An error over a dictionary that
    /// gathers: its rows come before `more`, and `more` in its place would lose them.
    pub fn push(&mut self, (more, at): (Vec<u8>, ChunkPlace)) -> WcolResult<()> {
        match self {
            Self::Encoded { pages, place } => {
                *place = ChunkPlace {
                    compressed_size: place.compressed_size + at.compressed_size,
                    uncompressed_size: place.uncompressed_size + at.uncompressed_size,
                    stats: both(place.stats, at.stats),
                    ..*place
                };
                pages.push(more);
            }
            Self::None => {
                *self = Self::Encoded {
                    pages: vec![more],
                    place: at,
                }
            }
            Self::Gathering(_) => {
                return Err(WcolError::new(
                    ErrorClass::Bug,
                    "parquet pages written before the rows its dictionary gathers",
                ))
            }
        }
        Ok(())
    }

    /// Take the dictionary that holds the chunk's rows, if one does, leaving no pages.
    pub fn take_dictionary(&mut self) -> Option<Dictionary> {
        match std::mem::take(self) {
            Self::Gathering(dictionary) => Some(dictionary),
            pages => {
                *self = pages;
                None
            }
        }
    }

    /// Bytes it takes: as encoded, or as its dictionary holds it.
    pub fn bytes(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Gathering(dictionary) => dictionary.held_bytes(),
            Self::Encoded { place, .. } => place.compressed_size as usize,
        }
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
pub(super) struct PageEncoder {
    codec: Codec,
    out: Vec<u8>,
    scratch: Vec<u8>,
    snappy_table: Vec<u16>,
}

impl PageEncoder {
    pub fn new(codec: Codec) -> Self {
        Self {
            codec,
            out: Vec::new(),
            scratch: Vec::new(),
            snappy_table: Vec::new(),
        }
    }

    /// `chunk`'s rows as a data page, after a dictionary's if they are ids, and its place.
    pub fn encode(
        &mut self,
        schema: &ParquetSinkColumn,
        chunk: Chunk,
    ) -> WcolResult<(Vec<u8>, ChunkPlace)> {
        let rows = chunk.rows;
        let num_rows = i64::try_from(rows).map_err(|_| "row count overflow")?;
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
        let table = RefCell::new(&mut self.snappy_table[..]);
        let snappy =
            |body: &[u8], out: &mut [u8]| compress_snappy(body, out, &mut table.borrow_mut());
        let codec = match self.codec {
            Codec::Uncompressed => encode::Codec::Uncompressed,
            Codec::Snappy => encode::Codec::Compressed {
                code: self.codec.code(),
                compress: &snappy,
            },
            // Refused as the sink opens.
            Codec::Gzip | Codec::Zstd => {
                return Err("the parquet writer compresses with Snappy alone".into())
            }
        };
        let slices = chunk.values.slices();
        let values = chunk.values.encoded(schema, &slices);
        let column = Column {
            name: &schema.name,
            rows,
            codec,
            present: schema.optional.then_some(&chunk.present[..]),
            values: match &chunk.ids {
                Some(ids) => with_ids(values, ids)?,
                None => values,
            },
        };
        let mut places = [ChunkPlace::default()];
        let (out, scratch) = (&mut self.out, &mut self.scratch);
        match write_row_group(out, num_rows, &[column], &mut places, scratch) {
            Ok(len) => Ok((out[..len].to_vec(), places[0])),
            // The room is the most the pages take, so the bounds it is made of are wrong.
            Err(EncodeError::OutputFull) => Err(WcolError::new(
                ErrorClass::Bug,
                "parquet page did not fit the encode buffer",
            )),
            Err(err) => Err(format!("parquet encode: {err:?}").into()),
        }
    }

    /// The most a page body of `len` bytes takes as the file stores it.
    fn stored(&self, len: usize) -> usize {
        match self.codec {
            Codec::Snappy => max_compressed_len(len),
            _ => len,
        }
    }
}

fn compress_snappy(body: &[u8], out: &mut [u8], table: &mut [u16]) -> encode::Result<usize> {
    wcol_snappy::compress(body, out, table).map_err(|err| match err {
        CompressError::InputTooLong => EncodeError::Overflow,
        CompressError::OutputFull => EncodeError::OutputFull,
    })
}

/// Room for the headers of a data page and a dictionary's: 96 bytes each at most.
const PAGE_HEADERS: usize = 4096;
