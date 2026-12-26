//! A table in memory, as planning reads it: its columns, and its chunks' rows. Its scans read the
//! table itself, which the host gives them ([`wcol_exec::tasks::scan::held`]).

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::program::held::{HeldInput, Part};
use wcol_parquet::encoding::Physical;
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
    /// Its columns as planning has any file's. One not read is there for its name alone: a query
    /// that reads it is refused by what `columns` says of it.
    leaves: Vec<Leaf>,
    /// One for each of `leaves`.
    columns: Vec<Known>,
    /// Each chunk's rows.
    chunks: Vec<u32>,
}

/// A column of a table in memory.
#[derive(Clone, Debug, PartialEq)]
pub enum HeldFileColumn {
    Read {
        leaf: Leaf,
        facts: Facts,
    },
    /// Of a type WCOL has none for, by the name its maker knows it by.
    Unread {
        name: String,
        ty: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
enum Known {
    Read(Facts),
    Unread(String),
}

/// What is known of the values of a column.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Facts {
    pub nulls: bool,
    /// Their bytes, and those of the longest text.
    pub bytes: u64,
    pub longest: u64,
    /// Whether scans copy their text.
    pub copied: bool,
}

impl HeldFile {
    /// A table of `columns`, in chunks of so many rows as `chunks` says.
    pub fn new(columns: Vec<HeldFileColumn>, chunks: Vec<u32>) -> Self {
        let columns = columns.into_iter().map(|column| match column {
            HeldFileColumn::Read { leaf, facts } => (leaf, Known::Read(facts)),
            HeldFileColumn::Unread { name, ty } => {
                let leaf = Leaf::flat(&name, Physical::ByteArray, true);
                (leaf, Known::Unread(ty))
            }
        });
        let (leaves, columns) = columns.unzip();
        Self {
            leaves,
            columns,
            chunks,
        }
    }

    pub(crate) fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    /// The type of column `id`, if WCOL does not read it.
    pub(crate) fn unread(&self, id: u32) -> Option<&str> {
        match self.columns.get(id as usize)? {
            Known::Read(_) => None,
            Known::Unread(ty) => Some(ty),
        }
    }

    /// Whether each column is known to hold no NULL.
    pub(crate) fn null_free(&self) -> impl Iterator<Item = bool> + '_ {
        let null_free = |column: &Known| match column {
            Known::Read(facts) => !facts.nulls,
            Known::Unread(_) => false,
        };
        self.columns.iter().map(null_free)
    }

    pub fn rows(&self) -> u64 {
        self.chunks.iter().map(|&rows| u64::from(rows)).sum()
    }

    /// The bytes of the columns `read`.
    pub fn bytes(&self, read: impl Fn(u32) -> bool) -> u64 {
        let columns = (0..).zip(&self.columns);
        let read = columns.filter(|(id, _)| read(*id));
        read.fold(0, |sum, (_, column)| match column {
            Known::Read(facts) => sum.saturating_add(facts.bytes),
            Known::Unread(_) => sum,
        })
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
            let Known::Read(Facts {
                longest,
                copied: is,
                ..
            }) = self.columns[id]
            else {
                return Err("a scan of a column that planning refuses".into());
            };
            if longest > VALUE_BYTES {
                let why = format!(
                    "column {} holds a value of {longest} bytes, and the most is {VALUE_BYTES}",
                    self.leaves[id].name
                );
                return Err(WcolError::new(ErrorClass::Refused, why));
            }
            text_bytes = text_bytes.max(longest as u32);
            copied += u32::from(is);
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
