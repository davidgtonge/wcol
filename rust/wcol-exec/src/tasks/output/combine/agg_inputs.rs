//! Each aggregate's input from a lent batch's columns, and why taking rows stopped.

use std::mem;
use std::ops::Range;

use wcol_aggregate::agg::{
    Agg, FloatEntries, FloatRows, Input, IntEntries, IntRows, TextEntries, TextRows,
};
use wcol_aggregate::arena::Kind;
use wcol_aggregate::combine::CombineError;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{Entries, FloatValues, IntValues, WcolColumn};

use super::{combine_error, AggInput, Columns};

/// Why taking rows stopped: the combiner failed, or a column is not one its aggregate reads. Put
/// in words outside the loop over rows, which inlining them there slows.
#[derive(Debug, PartialEq)]
pub(super) enum Failed {
    Combiner(CombineError),
    Input(WcolError),
}

impl From<CombineError> for Failed {
    fn from(error: CombineError) -> Self {
        Failed::Combiner(error)
    }
}

impl Failed {
    pub(super) fn describe(self) -> WcolError {
        match self {
            Failed::Combiner(error) => combine_error(error),
            Failed::Input(why) => why,
        }
    }
}

/// Each aggregate's input from `rows` of `columns`, with its offset, in the schema's order, in
/// `room`'s allocation: exactly one each, as [`Keyed::bytes`] counts them. Give the room back
/// with [`emptied`].
pub(super) fn agg_inputs<'c>(
    room: &mut Vec<(Input<'static>, i8)>,
    aggs: &[AggInput],
    columns: Columns<'_, 'c>,
    rows: Range<usize>,
) -> Result<Vec<(Input<'c>, i8)>, Failed> {
    let mut values = emptied(mem::take(room));
    for (a, agg) in aggs.iter().enumerate() {
        let input = input(agg.agg, columns.agg(a), rows.clone()).map_err(Failed::Input)?;
        values.push((input, agg.offset));
    }
    Ok(values)
}

/// `values` emptied, for another batch's inputs: its room, not its contents, outlives them, as
/// a batch's column views' does ([`wcol_data::emptied_views`]).
pub(super) fn emptied<'b>(mut values: Vec<(Input<'_>, i8)>) -> Vec<(Input<'b>, i8)> {
    values.clear();
    // std collects a vector into one of the same layout in place, keeping its allocation.
    values.into_iter().map(|_| unreachable!()).collect()
}

/// `agg`'s input from `rows` of `column` (none for COUNT(*)): COUNT reads only whether each
/// value is present; a text MIN or MAX reads text, and a codeviation text that holds pairs, or
/// numbers; the others read numbers, a dictionary's gathered from its entries.
pub(super) fn input<'c>(
    agg: Agg,
    column: Option<&WcolColumn<'c>>,
    rows: Range<usize>,
) -> WcolResult<Input<'c>> {
    let Some(column) = column else {
        return Ok(Input::Rows);
    };
    let text = || Err(format!("an aggregate of column {} reads text", column.column()).into());
    Ok(match *column {
        WcolColumn::I64 { nulls, .. }
        | WcolColumn::F64 { nulls, .. }
        | WcolColumn::DictId { nulls, .. }
        | WcolColumn::Utf8 { nulls, .. }
            if agg == Agg::Count =>
        {
            Input::Present(&nulls[rows])
        }
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } if agg.held() == Some(Kind::Text) || agg == Agg::Codeviation => Input::Text {
            values: TextRows {
                starts: match lengths {
                    Some(_) => &offsets[rows.clone()],
                    None => &offsets[rows.start..rows.end + 1],
                },
                lengths: lengths.map(|lengths| &lengths[rows.clone()]),
                bytes,
            },
            present: &nulls[rows],
        },
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } if agg.held() == Some(Kind::Text) => match dictionary.as_entries() {
            Entries::Bytes(ends, bytes) => Input::TextDict {
                ids: &ids[rows.clone()],
                entries: TextEntries { ends, bytes },
                present: &nulls[rows],
            },
            _ => {
                return Err(
                    format!("an aggregate of column {} reads numbers", column.column()).into(),
                )
            }
        },
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } if agg.held() == Some(Kind::Text) => {
            return Err(format!("an aggregate of column {} reads numbers", column.column()).into())
        }
        WcolColumn::I64 { values, nulls, .. } => Input::Int {
            values: match values.slice(rows.clone()) {
                IntValues::I64(v) => IntRows::I64(v),
                IntValues::I32(v) => IntRows::I32(v),
                IntValues::Bools(v) => IntRows::Bools(v),
            },
            present: &nulls[rows],
        },
        WcolColumn::F64 { values, nulls, .. } => Input::Float {
            values: match values.slice(rows.clone()) {
                FloatValues::F64(v) => FloatRows::F64(v),
                FloatValues::F32(v) => FloatRows::F32(v),
            },
            present: &nulls[rows],
        },
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let (ids, present) = (&ids[rows.clone()], &nulls[rows]);
            match dictionary.as_entries() {
                Entries::Bools(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Bools(e),
                    present,
                },
                Entries::Int32(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Int32(e),
                    present,
                },
                Entries::Int64(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Int64(e),
                    present,
                },
                Entries::Float(e) => Input::FloatDict {
                    ids,
                    entries: FloatEntries::Float(e),
                    present,
                },
                Entries::Double(e) => Input::FloatDict {
                    ids,
                    entries: FloatEntries::Double(e),
                    present,
                },
                Entries::Bytes(..) => return text(),
            }
        }
        WcolColumn::Utf8 { .. } => return text(),
    })
}
