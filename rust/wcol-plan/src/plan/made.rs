//! What a job's host makes of a step's rows once, for each plan after it to read.

use wcol_data::error::WcolResult;
use wcol_data::{OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::lookup::{Lookup, LookupOf, Shared};
use wcol_exec::tasks::scan::program::BitsOf;
use wcol_predicate::Bits;

use crate::plan::sql_parser::{Answer, Value};

/// How a host makes a step's rows what the graphs after it take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Make {
    /// Rows that scans look up, where there are at most `most`.
    Lookup { of: LookupOf, most: u64 },
    /// A set of integers that scans test for.
    Set(SetOf),
    /// The same, of rows that hold them as bits ([`Keep::Bits`]).
    ///
    /// [`Keep::Bits`]: wcol_exec::tasks::scan::program::Keep::Bits
    Bits(BitsOf, Nulls),
}

/// What a NULL among a set's rows is to its reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nulls {
    /// Nothing: no key equals it.
    Unmatched,
    /// Another value, by which a test that finds no match is NULL: no bits have it.
    Tested,
}

/// What [`Make::read`] made.
#[derive(Clone, Debug, PartialEq)]
pub enum Made {
    /// `None` where no key tells the rows apart, or there is no room for them.
    Lookup(Option<Shared>),
    /// The set as its readers take it: `None` where they do without it.
    Set(Option<Answer>),
}

/// The set that a join implies, of a step's rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetOf {
    pub column: u32,
    /// The most rows that are worth testing for.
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
            Self::Lookup { of, most } => {
                let lookup = match all_batches(rows, *most)? {
                    Some(batches) => Lookup::of(&batches, of)?,
                    None => None,
                };
                Made::Lookup(lookup.and_then(Shared::new))
            }
            Self::Set(of) => Made::Set(of.read(rows)?),
            &Self::Bits(of, nulls) => Made::Set(bits(rows, of, nulls)?.map(set_of)),
        })
    }
}

impl SetOf {
    fn read(&self, rows: &[u8]) -> WcolResult<Option<Answer>> {
        let Some(batches) = all_batches(rows, self.most)? else {
            return Ok(None);
        };
        let integers = integers_in(&batches, self.column)?;
        if let Some(bits) = Bits::of(integers.iter().copied(), self.room) {
            return Ok(Some(set_of(bits)));
        }
        Ok((integers.len() as u64 <= self.listed)
            .then(|| Answer::Values(integers.into_iter().map(Value::Int).collect())))
    }
}

/// The set that `bits` are: of none an empty list, as no value, and no NULL, is in that.
fn set_of(bits: Bits) -> Answer {
    match bits.count() {
        0 => Answer::Values(Vec::new()),
        _ => Answer::Ints(bits),
    }
}

/// The integers of row frames `rows`, whose one column has them as `of` says: `None` of more than are
/// of use, or with a NULL that counts.
fn bits(rows: &[u8], of: BitsOf, nulls: Nulls) -> WcolResult<Option<Bits>> {
    let (mut words, mut is_null) = (Vec::new(), false);
    for batch in batches(rows)? {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        for column in view.columns {
            column.each_int(view.row_count, None, |_, row| match row {
                None => is_null = true,
                Some(row) => words.push(((row >> 32) as u32, row as u32)),
            })?;
        }
    }
    let bits = Bits::joined(of.least, of.span, words.into_iter());
    let bits = bits.ok_or("the bits of a set past its greatest integer")?;
    let is_of_use = bits.count() as u64 <= of.most && !(is_null && nulls == Nulls::Tested);
    Ok(is_of_use.then_some(bits))
}

/// The integers of column `column` of `batches`, but for its NULLs, which equal no key.
fn integers_in(batches: &[OwnedWcolBatch], column: u32) -> WcolResult<Vec<i64>> {
    let mut integers = Vec::new();
    for batch in batches {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = (view.columns.iter()).find(|found| found.column() == column);
        let found = found.ok_or("a set's rows lack its column")?;
        found.each_int(view.row_count, None, |_, value| integers.extend(value))?;
    }
    Ok(integers)
}

/// The batches in row frames `rows` of a step that was cut at one row past `most`: `None` where it
/// gave that many, as there may be more. It is for its rows to tell, and not for what is made of them,
/// which may be fewer: a NULL is no key.
pub(crate) fn all_batches(rows: &[u8], most: u64) -> WcolResult<Option<Vec<OwnedWcolBatch>>> {
    let batches = batches(rows)?;
    let given: usize = batches.iter().map(OwnedWcolBatch::row_count).sum();
    Ok((given as u64 <= most).then_some(batches))
}

/// The batches in row frames `rows`.
pub(crate) fn batches(rows: &[u8]) -> WcolResult<Vec<OwnedWcolBatch>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    ingress.finish_feed()?;
    Ok(ingress.take_batches())
}

#[cfg(test)]
mod tests {
    use wcol_data::OwnedColumn;

    use super::*;
    use crate::plan::result::row_frames;

    /// A set of a step that was cut short lacks some of its values, however few the step gave.
    #[test]
    fn a_step_cut_short_at_a_null_makes_no_set() {
        let column = OwnedColumn::i64(0, vec![1, 0, 3], vec![1, 0, 1]);
        let rows = row_frames(OwnedWcolBatch::of_columns(vec![column]).unwrap()).unwrap();
        let of = |most| {
            let set = SetOf {
                column: 0,
                most,
                room: 1 << 10,
                listed: 10,
            };
            Make::Set(set).read(&rows).unwrap()
        };
        assert_eq!(of(2), Made::Set(None));
        let bits = Bits::of([1, 3].into_iter(), 1 << 10).unwrap();
        assert_eq!(of(3), Made::Set(Some(Answer::Ints(bits))));
    }
}
