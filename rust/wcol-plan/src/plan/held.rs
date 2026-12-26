//! A table in memory, as planning reads it: its columns, and its chunks' rows. Its scans read the
//! table itself, which the host gives them ([`wcol_exec::tasks::scan::held`]).

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::program::held::{HeldInput, Part};
use wcol_parquet::footer_plan::Leaf;

/// The most rows of a part, a unit of work for a scan: a chunk is cut without copying it.
const PART_ROWS: u32 = 128 << 10;
/// The text a batch may have in a column, if no value of it is longer.
const TEXT_BYTES: u32 = 1 << 20;
/// The longest value a table may have: a batch holds one whole.
const VALUE_BYTES: u64 = 256 << 20;

/// What planning reads of a table in memory.
#[derive(Clone, Debug, PartialEq)]
pub struct HeldFile {
    pub leaves: Vec<Leaf>,
    /// What is known of each column of `leaves`.
    pub columns: Vec<HeldValues>,
    /// Each chunk's rows.
    pub chunks: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct HeldValues {
    pub nulls: bool,
    /// Its values' bytes, and those of the longest text.
    pub bytes: u64,
    pub longest: u64,
    /// Whether its scans copy its text.
    pub copied: bool,
}

impl HeldFile {
    pub fn rows(&self) -> u64 {
        self.chunks.iter().map(|&rows| u64::from(rows)).sum()
    }

    /// The bytes of the columns `read`.
    pub fn bytes(&self, read: impl Fn(u32) -> bool) -> u64 {
        let columns = (0..).zip(&self.columns);
        let read = columns.filter(|(id, _)| read(*id));
        read.fold(0, |sum, (_, column)| sum.saturating_add(column.bytes))
    }

    /// Its rows in order, cut into parts of at most `PART_ROWS`.
    fn parts(&self) -> impl Iterator<Item = Part> + '_ {
        (0..).zip(&self.chunks).flat_map(|(chunk, &rows)| {
            let starts = (0..rows).step_by(PART_ROWS as usize);
            starts.map(move |start| Part {
                chunk,
                start,
                rows: PART_ROWS.min(rows - start),
            })
        })
    }

    /// Each part's bytes, as its share of the table's rows, and its rows.
    pub fn splits(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        let row_bytes = self.bytes(|_| true).div_ceil(self.rows().max(1));
        self.parts().map(move |part| {
            let rows = u64::from(part.rows);
            (rows * row_bytes, rows)
        })
    }

    /// The input of a scan of `columns`, which may claim any part.
    pub fn input(&self, columns: &[u32]) -> WcolResult<HeldInput> {
        let (mut text_bytes, mut copied) = (TEXT_BYTES, 0);
        for id in columns.iter().map(|&id| id as usize) {
            let longest = self.columns[id].longest;
            if longest > VALUE_BYTES {
                let why = format!(
                    "column {} holds a value of {longest} bytes, and the most is {VALUE_BYTES}",
                    self.leaves[id].name
                );
                return Err(WcolError::new(ErrorClass::Refused, why));
            }
            text_bytes = text_bytes.max(longest as u32);
            copied += u32::from(self.columns[id].copied);
        }
        Ok(HeldInput {
            source: 0,
            columns: columns.to_vec(),
            parts: self.parts().collect(),
            text_bytes,
            copied,
        })
    }
}
