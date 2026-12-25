//! A Parquet file in memory with its footer plan (`wcol_parquet::footer_plan`), as the planner
//! reads it: the test files' column chunks, and the column types the scanner is given for them.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use wcol_data::catalog::PhysicalType;
use wcol_parquet::codec::Codec;
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer_plan::{Chunk, Plan};
use wcol_parquet::open_plan;
use wcol_parquet::page::ColumnType;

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
