//! A Parquet file in memory with the engine's footer plan of it, which the planner uses: the
//! test files' column chunks, and the column types scanner v2 is given for them.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use wcol_engine::formats::parquet::open_plan;
use wcol_engine::formats::parquet::schema::{Chunk, Plan};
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
        let start = chunk.pages.start as usize;
        &self.bytes[start..start + chunk.pages.len as usize]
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
            7 => Physical::FixedLenByteArray(leaf.type_length.expect("a width") as usize),
            code => panic!("{}: physical type {code}", leaf.name),
        };
        ColumnType {
            physical,
            optional: leaf.max_def == 1,
            codec: Codec::from_code(chunk.pages.codec).expect("a codec v2 decodes"),
        }
    }
}
