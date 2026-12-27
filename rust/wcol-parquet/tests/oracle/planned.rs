//! A Parquet file in memory with its footer plan (`wcol_parquet::footer_plan`), as the planner
//! reads it: the test files' column chunks, and the column types the scanner is given for them.

use std::path::Path;

use wcol_data::catalog::PhysicalType;
use wcol_parquet::codec::Codec;
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer::metadata_range;
use wcol_parquet::footer_plan::{plan_footer, Chunk, Plan};
use wcol_parquet::internals::page::ColumnType;

/// A Parquet file in memory with its footer plan.
pub struct File {
    pub plan: Plan,
    pub bytes: Vec<u8>,
}

pub fn open(path: &Path) -> Result<File, String> {
    let named = |error: String| format!("{}: {error}", path.display());
    let bytes = std::fs::read(path).map_err(|e| named(e.to_string()))?;
    let tail = bytes
        .last_chunk()
        .ok_or_else(|| named("no trailer".into()))?;
    let metadata = metadata_range(bytes.len() as u64, tail).map_err(|e| named(format!("{e:?}")))?;
    let metadata = &bytes[metadata.start as usize..metadata.end as usize];
    let plan = plan_footer(metadata, bytes.len() as u64).map_err(|e| named(e.to_string()))?;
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
        let start = chunk.pages.start as usize;
        &self.bytes[start..start + chunk.pages.len as usize]
    }

    /// What the scanner needs to know of `chunk`'s column, from the footer plan.
    pub fn column_type(&self, chunk: &Chunk) -> ColumnType {
        let leaf = &self.plan.leaves[chunk.leaf as usize];
        let physical = match leaf.physical {
            PhysicalType::Boolean => Physical::Boolean,
            PhysicalType::Int32 => Physical::Int32,
            PhysicalType::Int64 => Physical::Int64,
            PhysicalType::Float => Physical::Float,
            PhysicalType::Double => Physical::Double,
            PhysicalType::ByteArray => Physical::ByteArray,
            PhysicalType::FixedLenByteArray => {
                Physical::FixedLenByteArray(leaf.type_length.expect("a width") as usize)
            }
            PhysicalType::Int96 => panic!("{}: INT96", leaf.name),
        };
        ColumnType {
            physical,
            optional: leaf.max_def == 1,
            codec: Codec::from_code(chunk.pages.codec).expect("a codec the scanner decodes"),
        }
    }
}
