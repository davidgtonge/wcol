//! What a scan reads of a CSV file: how its rows are written, the columns it lends, and the
//! splits it may claim.

use wcol_parquet::Budgets;

use crate::program::codec::{push_var, read_u8, read_var, read_var_list, read_var_u32};
use crate::program::error::Malformed;

/// How a CSV file's rows are written. A field may be in double quotes, a quote inside it doubled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dialect {
    pub delimiter: u8,
    /// Fields in every row.
    pub columns: u32,
}

/// Bytes of the file from a row's start to another's, or to the file's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Split {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvInput {
    /// The job source (object) it is.
    pub source: u16,
    pub dialect: Dialect,
    /// The columns it lends, ascending: a column's id is its field's place in a row.
    pub columns: Vec<u32>,
    /// All of the file's rows, in order. A claim unit names splits by their place here.
    pub splits: Vec<Split>,
}

/// The bytes of a read.
pub const WINDOW_BYTES: usize = 1 << 20;
/// The longest row a scan is sure to read: one may lie across two windows.
pub const ROW_BYTES: usize = 1 << 20;

/// A batch's text lies in one window and the row before it. It has no dictionaries.
pub const BUDGETS: Budgets = Budgets {
    page_bytes: ROW_BYTES + WINDOW_BYTES,
    dictionary_bytes: 0,
    string_bytes: 1 << 20,
};

/// The most a batch's fields hold: where each is, its value and whether it is NULL. More would
/// leave the cache between finding the fields and reading them.
const BATCH_BYTES: usize = 2 << 20;
const FIELD_BYTES: usize = 2 * size_of::<u32>() + size_of::<i64>() + size_of::<u8>();
const BATCH_ROWS: usize = 4096;

/// The rows of a batch of `columns` columns, at most `most`.
pub fn batch_rows(columns: usize, most: u32) -> u32 {
    let rows = (BATCH_BYTES / (FIELD_BYTES * columns.max(1))).clamp(1, BATCH_ROWS);
    most.min(rows as u32)
}

/// What a batch of `rows` rows of `columns` columns holds.
pub fn batch_bytes(columns: usize, rows: usize) -> usize {
    columns * rows * FIELD_BYTES
}

impl CsvInput {
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        push_var(out, u64::from(self.source));
        out.push(self.dialect.delimiter);
        push_var(out, u64::from(self.dialect.columns));
        super::push_var_ids(out, &self.columns);
        push_var(out, self.splits.len() as u64);
        for split in &self.splits {
            push_var(out, split.start);
            push_var(out, split.end);
        }
    }

    pub(super) fn decode(cur: &mut &[u8]) -> Result<Self, Malformed> {
        Ok(Self {
            source: super::read_source(cur)?,
            dialect: Dialect {
                delimiter: read_u8(cur)?,
                columns: read_var_u32(cur)?,
            },
            columns: read_var_list(cur, read_var_u32)?,
            splits: read_var_list(cur, |cur| {
                Ok(Split {
                    start: read_var(cur)?,
                    end: read_var(cur)?,
                })
            })?,
        })
    }
}
