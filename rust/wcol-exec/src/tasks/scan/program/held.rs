//! What a scan reads of a table in memory: the columns it lends, and the parts it may claim. The
//! table itself is the host's to give as it opens the task: a program's bytes cannot hold it.

use wcol_parquet::Budgets;

use crate::program::codec::push_var;
use crate::program::cursor::Cursor;
use crate::program::error::Malformed;

/// Rows `start..start + rows` of chunk `chunk` of the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    pub chunk: u32,
    pub start: u32,
    pub rows: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldInput {
    /// The job source (object) it is.
    pub source: u16,
    /// The columns it lends, ascending.
    pub columns: Vec<u32>,
    /// All of the table's rows, in order. A claim unit names parts by their place here.
    pub parts: Vec<Part>,
    /// The most text a batch has in one column: no value is longer.
    pub text_bytes: u32,
    /// How many of its columns have text that scans copy.
    pub copied: u32,
}

impl HeldInput {
    /// It lends no dictionaries.
    pub fn budgets(&self) -> Budgets {
        Budgets {
            page_bytes: self.text_bytes as usize,
            dictionary_bytes: 0,
            string_bytes: 1 << 20,
        }
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        push_var(out, u64::from(self.source));
        super::push_var_ids(out, &self.columns);
        push_var(out, u64::from(self.text_bytes));
        push_var(out, u64::from(self.copied));
        push_var(out, self.parts.len() as u64);
        for part in &self.parts {
            for field in [part.chunk, part.start, part.rows] {
                push_var(out, u64::from(field));
            }
        }
    }

    pub(super) fn decode(cur: &mut Cursor<'_>) -> Result<Self, Malformed> {
        Ok(Self {
            source: super::read_source(cur)?,
            columns: cur.var_list(Cursor::var_u32)?,
            text_bytes: cur.var_u32()?,
            copied: cur.var_u32()?,
            parts: cur.var_list(|cur| {
                Ok(Part {
                    chunk: cur.var_u32()?,
                    start: cur.var_u32()?,
                    rows: cur.var_u32()?,
                })
            })?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_input_reads_back_as_it_was_written() {
        let part = |chunk, start, rows| Part { chunk, start, rows };
        let input = HeldInput {
            source: 3,
            columns: vec![0, 4, 300],
            parts: vec![
                part(0, 0, 131_072),
                part(0, 131_072, 5),
                part(1, 0, u32::MAX),
            ],
            text_bytes: 1 << 20,
            copied: 2,
        };
        let mut wire = Vec::new();
        input.encode(&mut wire);
        let mut left = Cursor::new(&wire);
        assert_eq!(HeldInput::decode(&mut left).unwrap(), input);
        assert!(left.exhausted());
        for cut in 0..wire.len() {
            assert!(
                HeldInput::decode(&mut Cursor::new(&wire[..cut])).is_err(),
                "{cut}"
            );
        }
    }
}
