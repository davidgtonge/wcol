//! Physical stream programs (v2 operator byte sequences).

use std::collections::HashSet;

use crate::error::{WcolError, WcolResult};
use crate::formats::parquet::schema::Plan;
use crate::formats::parquet::RowGroupSpec;

/// Decode memory caps (Wasm-safe; no env).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum IngestMemoryProfile {
    #[default]
    ExecutionGroup = 0,
    /// [`ScanMemoryBudget::q3_acceptance_restrictive`] per row group.
    Q3Restrictive = 1,
}

impl IngestMemoryProfile {
    pub fn decode(byte: u8) -> WcolResult<Self> {
        match byte {
            0 => Ok(Self::ExecutionGroup),
            1 => Ok(Self::Q3Restrictive),
            _ => Err(WcolError::from("unknown ingest memory profile")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroupChunk {
    pub column: u32,
    pub offset: u64,
    pub codec: i32,
    pub length: u32,
    /// Parquet column chunk includes a dictionary page (preserve `DictId` in decode).
    pub dict_encoded: bool,
    /// The column chunk's pages once decompressed, headers included: the same on every read of
    /// the chunk. Scanner v2 sizes its page arena from it.
    pub uncompressed: u64,
    /// The encodings the chunk's data pages may use, as scanner v2's footer has them
    /// (`wcol_scanner_v2::footer::Chunk::encodings`): the same on every read of the chunk.
    pub encodings: Option<u64>,
    /// Its chunk's dictionary page's bytes on disk, header included: from the chunk's start to
    /// its first data page; `None` without one. The same on every read of the chunk.
    pub dictionary_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroup {
    pub row_group: u32,
    pub rows: u64,
    pub chunks: Vec<IngestGroupChunk>,
}

/// Column ids that should use dictionary-preserving decode for this ingest plan.
pub fn dict_columns_from_ingest_groups(groups: &[IngestGroup]) -> HashSet<u32> {
    let mut out = HashSet::new();
    for group in groups {
        for chunk in &group.chunks {
            if chunk.dict_encoded {
                out.insert(chunk.column);
            }
        }
    }
    out
}

pub fn decode_groups_from_ingest(groups: &[IngestGroup]) -> Vec<RowGroupSpec> {
    groups
        .iter()
        .map(|group| {
            (
                group.row_group,
                group.rows,
                group
                    .chunks
                    .iter()
                    .map(|chunk| (chunk.column, chunk.offset, chunk.codec, chunk.length))
                    .collect(),
            )
        })
        .collect()
}

pub fn ingest_groups_from_plan(plan: &Plan, column_ids: &[u32]) -> Vec<IngestGroup> {
    if plan.chunks.is_empty() {
        return Vec::new();
    }
    let row_groups = plan
        .chunks
        .iter()
        .map(|c| c.row_group)
        .max()
        .map(|max| max + 1)
        .unwrap_or(0) as usize;
    let mut out = Vec::with_capacity(row_groups);
    for row_group in 0..row_groups {
        let mut rows = 0u64;
        let mut chunks = Vec::new();
        for chunk in plan
            .chunks
            .iter()
            .filter(|c| c.row_group as usize == row_group)
        {
            rows = chunk.rows.max(0) as u64;
            if (column_ids.is_empty() || column_ids.contains(&chunk.leaf)) && !column_ids.is_empty()
            {
                chunks.push(IngestGroupChunk {
                    column: chunk.leaf,
                    offset: chunk.start,
                    codec: chunk.codec,
                    length: chunk.compressed_size as u32,
                    dict_encoded: chunk.has_dictionary,
                    uncompressed: chunk.uncompressed_size,
                    encodings: chunk.encodings,
                    dictionary_bytes: chunk.dictionary_bytes,
                });
            }
        }
        out.push(IngestGroup {
            row_group: row_group as u32,
            rows,
            chunks,
        });
    }
    out
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod dict_plan_tests {
    use super::*;
    use crate::formats::parquet::open_plan;
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, SNAPPY,
    };

    #[test]
    fn ingest_groups_mark_dictionary_columns_from_footer() {
        let dictionary = [10i32, 20, 30];
        let ids: Vec<u32> = vec![0, 1, 2];
        let column = Column {
            name: "v",
            rows: 3,
            codec: SNAPPY,
            present: None,
            values: ColumnValues::DictI32 {
                dictionary: &dictionary,
                ids: &ids,
            },
        };
        let mut places = [ChunkPlace::default()];
        let mut scratch = vec![0u8; scratch_len(3, 64).unwrap()];
        let mut table = vec![0u32; 256];
        let mut file_bytes = vec![0u8; 64 * 1024];
        let n = write_file(
            &mut file_bytes,
            3,
            std::slice::from_ref(&column),
            &mut places,
            &mut scratch,
            &mut table,
        )
        .unwrap();
        file_bytes.truncate(n);
        let path = std::env::temp_dir().join(format!(
            "wcol-ingest-dict-{}-{}.parquet",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path, &file_bytes).unwrap();

        let (_file, plan) = open_plan(&path).unwrap();
        let groups = ingest_groups_from_plan(&plan, &[0]);
        let (group, chunk) = (&groups[0].chunks[0], &plan.chunks[0]);
        assert!(group.dict_encoded);
        assert!(chunk.dictionary_bytes.is_some());
        assert_eq!(
            (group.uncompressed, group.encodings, group.dictionary_bytes),
            (
                chunk.uncompressed_size,
                chunk.encodings,
                chunk.dictionary_bytes
            )
        );
        let dict = dict_columns_from_ingest_groups(&groups);
        assert!(dict.contains(&0));
        let _ = std::fs::remove_file(path);
    }
}
