//! A Vortex file as a table: its columns and their types, from its footer, and the splits of its
//! rows that scans claim.

use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::WcolResult;
use wcol_exec::tasks::scan::program::vortex::{is_text, VortexInput};
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::{Physical, Plan};
use wcol_vortex::{open, Column, File, Footer, Listed, Opening, PType, Type};

/// The most rows of a split of a file of up to [`MAX_SPLITS`] of them: as many as the writer puts
/// in a chunk of 64-bit integers.
const SPLIT_ROWS: u64 = 128 << 10;
const MAX_SPLITS: u64 = 512;
/// What a writer's chunks are multiples of, and so a cut that is at the end of none.
const BLOCK_ROWS: u64 = 8192;

/// What planning reads of a Vortex file. It has no statistics.
#[derive(Clone, Debug)]
pub struct VortexFile {
    /// Its columns, those not read among them, as the footer of a Parquet file of no row groups,
    /// which is what `--types` types.
    pub(crate) columns: Arc<Plan>,
    pub(crate) file: Arc<File>,
}

impl VortexFile {
    /// The file of `file_bytes` bytes that `read` reads at an offset.
    pub fn open(
        file_bytes: u64,
        read: impl Fn(u64, usize) -> WcolResult<Vec<u8>>,
    ) -> WcolResult<Self> {
        let mut from = file_bytes;
        let file = loop {
            let end = read(from, (file_bytes - from) as usize)?;
            match open(file_bytes, &end)? {
                Opening::Footer(file) => break file,
                // Each ask is for more of the file, so there are few.
                Opening::More { offset } if offset < from => from = offset,
                Opening::More { .. } => return Err("a Vortex footer that never ends".into()),
            }
        };
        Ok(Self {
            columns: Arc::new(Plan {
                rows: file.rows,
                leaves: file.columns.iter().map(leaf).collect(),
                field_ids: vec![None; file.columns.len()],
                row_groups: Vec::new(),
                deleted: Vec::new(),
                constants: Default::default(),
                chunks: Vec::new(),
                split_hints: Vec::new(),
            }),
            file: Arc::new(file),
        })
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.columns.leaves
    }

    pub fn rows(&self) -> u64 {
        self.file.rows
    }

    /// About the bytes of the columns `read` once they are decoded: of text, as it is stored.
    pub fn bytes(&self, read: impl Fn(u32) -> bool) -> u64 {
        let columns = self.file.columns.iter().filter_map(|of| of.read().ok());
        let read = columns.filter(|column| read(column.id));
        read.fold(0, |sum, column| {
            sum.saturating_add(bytes(column, self.rows()))
        })
    }

    /// Why no query reads `column`, if none does.
    pub(crate) fn unread(&self, column: u32) -> Option<&str> {
        match self.file.columns.get(column as usize)? {
            Listed::Read(_) => None,
            Listed::Unread { why, .. } => Some(why),
        }
    }

    /// Each split's bytes, as its share of the columns', and its rows, for a scan of `columns`.
    pub fn splits(&self, columns: &[u32]) -> WcolResult<impl Iterator<Item = (u64, u64)>> {
        let bytes = self.bytes(|id| columns.contains(&id));
        let row_bytes = bytes.div_ceil(self.rows().max(1));
        let splits = splits(&self.only(columns)?).into_iter();
        Ok(splits.map(move |split| {
            let rows = split.end - split.start;
            (rows.saturating_mul(row_bytes), rows)
        }))
    }

    /// The input of a scan of `columns`, which may claim any split. Its memory is not yet said.
    pub fn input(&self, columns: &[u32]) -> WcolResult<VortexInput> {
        let file = self.only(columns)?;
        Ok(VortexInput {
            source: 0,
            splits: splits(&file),
            file: Arc::new(file),
            memory_bytes: 0,
        })
    }

    fn only(&self, columns: &[u32]) -> WcolResult<Footer> {
        let places: Vec<usize> = columns.iter().map(|&column| column as usize).collect();
        self.file.only(&places)
    }
}

fn leaf(listed: &Listed) -> Leaf {
    let Listed::Read(column) = listed else {
        // There for its name. A number, as most types not read are kinds of: a query is refused for
        // comparing text with a number before it is for the columns it reads.
        let mut leaf = Leaf::flat(listed.name(), Physical::Int64, true);
        leaf.logical = Logical::Other(0);
        return leaf;
    };
    let integer = |bits, signed| Logical::Integer { bits, signed };
    let logical = match column.ty {
        Type::Utf8 => Logical::String,
        Type::Number(PType::I8) => integer(8, true),
        Type::Number(PType::I16) => integer(16, true),
        Type::Number(PType::U8) => integer(8, false),
        Type::Number(PType::U16) => integer(16, false),
        Type::Bool | Type::Binary | Type::Number(_) => Logical::None,
    };
    Leaf {
        name: column.name.clone(),
        physical: column.ty.physical(),
        type_length: None,
        logical,
        max_def: u8::from(column.nullable),
        max_rep: 0,
    }
}

fn bytes(column: &Column, rows: u64) -> u64 {
    let width = match column.ty.physical() {
        PhysicalType::Boolean => 1,
        PhysicalType::Int64 | PhysicalType::Double => 8,
        _ => 4,
    };
    let chunks = column.chunks.iter().map(|chunk| chunk.segment.len);
    let dictionaries = column.dictionaries.iter().map(|of| of.segment.len);
    let text = match is_text(column.ty) {
        true => chunks.chain(dictionaries).map(u64::from).sum(),
        false => 0,
    };
    rows.saturating_mul(width).saturating_add(text)
}

/// All of `file`'s rows, cut for scans to claim.
///
/// A scan reads whole the segments its rows lie in, so a cut inside a column's chunk has two scans
/// read it. Columns have chunks of their own, of 8,192 rows to all of the file's, and a cut at the
/// ends of them all may be nowhere. So each split ends, between half and all of the most rows it may
/// have, where the segments cut take the fewest bytes: at the end of every column's chunk, if one is
/// there. Where no chunk ends, it has the most rows. No row is decoded twice wherever a cut lies, as
/// segments are decoded by ranges of rows; a dictionary is, for each split that needs it.
fn splits(file: &Footer) -> Vec<Range<u64>> {
    let rows = file.rows;
    if file.columns.is_empty() {
        // Nothing is read of it.
        return (rows > 0).then_some(0..rows).into_iter().collect();
    }
    let most = rows.div_ceil(MAX_SPLITS / 2).max(SPLIT_ROWS);
    let most = most.next_multiple_of(BLOCK_ROWS);
    let mut ends = chunk_ends(file).into_iter().peekable();
    let mut splits = Vec::new();
    let mut start = 0;
    while rows - start > most {
        let (least, last) = (start + most / 2, start + most);
        while ends.next_if(|end| end.row < least).is_some() {}
        let best = std::iter::from_fn(|| ends.next_if(|end| end.row <= last))
            .min_by_key(|end| (end.cut_bytes, Reverse(end.row)));
        let end = best.map_or(last / BLOCK_ROWS * BLOCK_ROWS, |end| end.row);
        splits.push(start..end);
        start = end;
    }
    if start < rows {
        splits.push(start..rows);
    }
    splits
}

/// Where a column's chunk ends, and the bytes of the segments that a cut there leaves on both
/// sides.
struct ChunkEnd {
    row: u64,
    cut_bytes: u64,
}

/// The ends of every column's chunks but the last, by row.
fn chunk_ends(file: &Footer) -> Vec<ChunkEnd> {
    // Where each segment's rows start and end. A row's ends come before its starts.
    let mut bounds: Vec<(u64, bool, u64)> = Vec::new();
    let mut add = |rows: Range<u64>, bytes: u32| {
        bounds.push((rows.start, true, u64::from(bytes)));
        bounds.push((rows.end, false, u64::from(bytes)));
    };
    for column in &file.columns {
        let mut row = 0;
        // The dictionary of the chunks last passed, and where the first of them starts.
        let mut dictionary: Option<(u32, u64)> = None;
        let bytes_of = |of: u32| {
            column
                .dictionaries
                .get(of as usize)
                .map(|of| of.segment.len)
        };
        for chunk in &column.chunks {
            if dictionary.map(|(of, _)| of) != chunk.dictionary {
                if let Some((of, start)) = dictionary {
                    add(start..row, bytes_of(of).unwrap_or(0));
                }
                dictionary = chunk.dictionary.map(|of| (of, row));
            }
            let end = row + chunk.rows;
            add(row..end, chunk.segment.len);
            row = end;
        }
        if let Some((of, start)) = dictionary {
            add(start..row, bytes_of(of).unwrap_or(0));
        }
    }
    bounds.sort_unstable();
    let mut ends: Vec<ChunkEnd> = Vec::new();
    let mut open = 0;
    for (row, starts, bytes) in bounds {
        if starts {
            open += bytes;
            continue;
        }
        open -= bytes;
        match ends.last_mut() {
            Some(end) if end.row == row => end.cut_bytes = open,
            _ if row < file.rows => ends.push(ChunkEnd {
                row,
                cut_bytes: open,
            }),
            _ => {}
        }
    }
    ends
}

#[cfg(test)]
mod tests;
