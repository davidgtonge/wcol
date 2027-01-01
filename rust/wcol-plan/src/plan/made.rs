//! What a job's host makes of a step's rows once, for each plan after it to read.

use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_data::{Entry, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::lookup::{Lookup, LookupOf};
use wcol_predicate::Bits;

use crate::plan::sql_parser::{Answer, Value};

/// How a host makes a step's rows what the graphs after it take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Make {
    /// Rows that scans look up.
    Lookup(LookupOf),
    /// A set of integers that scans test for.
    Set(SetOf),
}

/// What [`Make::read`] made.
#[derive(Clone, Debug, PartialEq)]
pub enum Made {
    /// `None` where no key tells the rows apart, or there is no room for them.
    Lookup(Option<Arc<Lookup>>),
    /// The set as its readers take it: `None` where they do without it.
    Set(Option<Answer>),
}

/// The set that a join implies, of a step's rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetOf {
    pub column: u32,
    /// The most rows that are worth testing for: with more the step was cut short.
    pub most: u64,
    /// The bytes it may take as bits.
    pub room: usize,
    /// The most values of a list, where they are too far apart to be bits.
    pub listed: u64,
}

impl Make {
    /// What it makes of row frames `rows`.
    pub fn read(&self, rows: &[u8]) -> WcolResult<Made> {
        Ok(match self {
            Self::Lookup(of) => Made::Lookup(Lookup::read(rows, of)?.map(Arc::new)),
            Self::Set(of) => Made::Set(of.read(rows)?),
        })
    }
}

impl SetOf {
    fn read(&self, rows: &[u8]) -> WcolResult<Option<Answer>> {
        let integers = integers_in(rows, self.column)?;
        if integers.len() as u64 > self.most {
            return Ok(None);
        }
        if let Some(bits) = Bits::of(integers.iter().copied(), self.room) {
            return Ok(Some(Answer::Ints(bits)));
        }
        Ok((integers.len() as u64 <= self.listed)
            .then(|| Answer::Values(integers.into_iter().map(Value::Int).collect())))
    }
}

/// The integers of column `column` in row frames `rows`, but for its NULLs, which equal no key.
fn integers_in(rows: &[u8], column: u32) -> WcolResult<Vec<i64>> {
    let mut integers = Vec::new();
    for batch in batches(rows)? {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = (view.columns.iter()).find(|found| found.column() == column);
        let found = found.ok_or("a set's rows lack its column")?;
        for row in 0..view.row_count {
            match found.entry(row)? {
                None => {}
                Some(Entry::Int(value)) => integers.push(value),
                Some(_) => return Err("an integer key whose rows hold another value".into()),
            }
        }
    }
    Ok(integers)
}

/// The batches in row frames `rows`.
pub(crate) fn batches(rows: &[u8]) -> WcolResult<Vec<OwnedWcolBatch>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    ingress.finish_feed()?;
    Ok(ingress.take_batches())
}
