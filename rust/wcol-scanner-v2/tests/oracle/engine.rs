//! The current engine scanner (`wcol_engine::formats::parquet::NumericScan`), driven one column
//! chunk at a time: the differential oracle for the tests and the baseline for the benchmarks.
//! Shared by both, so they measure and check the same thing.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use wcol_engine::formats::parquet::decode::{DecodeProgress, ScanLimits};
use wcol_engine::formats::parquet::schema::{Chunk, Leaf, Plan};
use wcol_engine::formats::parquet::{open_plan, NumericScan, ScanValueMode};
use wcol_engine::stream::batch::DictEntries;
use wcol_scanner_v2::codec::Codec;
use wcol_scanner_v2::encoding::Physical;
use wcol_scanner_v2::page::ColumnType;

/// A Parquet file in memory with its footer plan.
pub struct File {
    pub plan: Plan,
    pub bytes: Vec<u8>,
}

pub fn open(path: &Path) -> Result<File, String> {
    let (mut file, plan) = open_plan(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut bytes = Vec::new();
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(File { plan, bytes })
}

impl File {
    /// The column chunks of leaf `leaf`, in row-group order.
    pub fn chunks(&self, leaf: usize) -> impl Iterator<Item = &Chunk> {
        self.plan
            .chunks
            .iter()
            .filter(move |c| c.leaf as usize == leaf)
    }

    pub fn chunk_bytes(&self, chunk: &Chunk) -> &[u8] {
        let start = chunk.start as usize;
        &self.bytes[start..start + chunk.compressed_size as usize]
    }

    /// What scanner v2 needs to know of `chunk`'s column, from the engine's footer plan.
    pub fn column_type(&self, chunk: &Chunk) -> ColumnType {
        let leaf = &self.plan.leaves[chunk.leaf as usize];
        let physical = match leaf.physical {
            0 => Physical::Boolean,
            1 => Physical::Int32,
            2 => Physical::Int64,
            4 => Physical::Float,
            5 => Physical::Double,
            6 => Physical::ByteArray,
            7 => Physical::FixedLenByteArray(leaf.type_length as usize),
            code => panic!("{}: physical type {code}", leaf.name),
        };
        ColumnType {
            physical,
            optional: leaf.max_def == 1,
            codec: Codec::from_code(chunk.codec).expect("a codec v2 decodes"),
        }
    }
}

/// One batch as the engine hands it over: the lane its scan mode fills, and presence flags
/// (1 present, 0 NULL). Buffers are reused from batch to batch.
#[derive(Default)]
pub struct Batch {
    pub mode: Option<ScanValueMode>,
    pub ints: Vec<i64>,
    pub floats: Vec<f64>,
    pub ids: Vec<u32>,
    pub offsets: Vec<u32>,
    pub bytes: Vec<u8>,
    pub nulls: Vec<u8>,
    /// The chunk's dictionary, while the scan is in dictionary-id mode.
    pub dictionary: Option<DictEntries>,
}

impl Batch {
    fn clear(&mut self) {
        self.ints.clear();
        self.floats.clear();
        self.ids.clear();
        self.offsets.clear();
        self.bytes.clear();
        self.nulls.clear();
    }
}

/// Decode `chunk` of `leaf` from its `bytes`, `batch_rows` rows at a time, into `out`, calling
/// `on_batch` after each batch. Byte-array chunks with a dictionary are read as dictionary ids,
/// and switch to plain values if the writer fell back part-way; other chunks as values.
pub fn decode_chunk(
    leaf: &Leaf,
    chunk: &Chunk,
    bytes: &[u8],
    batch_rows: usize,
    out: &mut Batch,
    mut on_batch: impl FnMut(&Batch),
) -> Result<(), String> {
    let err = |e: wcol_engine::formats::parquet::Error| {
        format!("{} row group {}: {e}", leaf.name, chunk.row_group)
    };
    let limits = ScanLimits::for_batch_rows(batch_rows);
    let (len, rows) = (chunk.compressed_size as u32, Some(chunk.rows as u64));
    let codec = chunk.codec;
    let mut scan = match (leaf.physical, chunk.has_dictionary) {
        (6 | 7, true) => {
            NumericScan::begin_dict_ids_with_limits(leaf.clone(), codec, limits, len, rows)
        }
        (6 | 7, false) => {
            NumericScan::begin_plain_utf8_with_limits(leaf.clone(), codec, limits, len, rows)
        }
        _ => NumericScan::begin_with_limits(leaf.clone(), codec, limits, len, rows),
    }
    .map_err(err)?;
    scan.push_compressed(bytes).map_err(err)?;
    out.dictionary = None;
    loop {
        let rows = match scan.poll(batch_rows).map_err(err)? {
            DecodeProgress::BatchReady { rows } => rows,
            DecodeProgress::Finished => break,
            DecodeProgress::NeedInput => {
                return Err(format!("{}: needs input past its chunk", leaf.name))
            }
        };
        out.clear();
        let mode = scan.value_mode();
        out.mode = Some(mode);
        match mode {
            ScanValueMode::MaterializedI64 => {
                scan.copy_materialized_rows(&mut out.ints, &mut out.nulls, rows)
            }
            ScanValueMode::MaterializedF64 => {
                scan.copy_f64_rows(&mut out.floats, &mut out.nulls, rows)
            }
            ScanValueMode::DictionaryIds => {
                if out.dictionary.is_none() {
                    out.dictionary = Some(scan.dictionary_entries().map_err(err)?);
                }
                scan.copy_dict_id_rows(&mut out.ids, &mut out.nulls, rows)
            }
            ScanValueMode::PlainUtf8 => {
                out.dictionary = None;
                scan.copy_plain_utf8_rows(&mut out.offsets, &mut out.bytes, &mut out.nulls, rows)
            }
        }
        .map_err(err)?;
        on_batch(out);
        scan.advance_batch(rows).map_err(err)?;
    }
    if scan.rows_emitted() != chunk.rows as u64 {
        return Err(format!(
            "{} row group {}: {} rows decoded, footer says {}",
            leaf.name,
            chunk.row_group,
            scan.rows_emitted(),
            chunk.rows
        ));
    }
    Ok(())
}
