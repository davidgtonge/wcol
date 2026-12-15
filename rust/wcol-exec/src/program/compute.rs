//! Columns a scan computes from the columns it reads (`docs/scan-task.md`). Each has a catalog
//! id of its own, after the table's columns, and once computed is an ordinary column of the
//! batch its outputs see.

use crate::program::codec::LogicalWireError;
use crate::program::codec::{push_var, push_var_signed, read_u8, read_var_signed, read_var_u32};

/// What a computed column holds for each row. Its input is a column the scan reads or one it
/// computes before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnExpr {
    /// Each row's id ([`crate::program::row_id`]): the scan's source knows where its rows are,
    /// so it fills this column, before the filter, which may read it.
    RowId,
    /// The same integer on every row.
    Constant(i64),
    /// An integer column plus `delta`, at the column's own width: past it the scan fails, as
    /// DuckDB's integer arithmetic does.
    AddInt { column: u32, delta: i64 },
    /// Seconds since the epoch, UTC, down to their minute.
    TruncMinute { seconds: u32 },
    /// The minute of the hour, 0 to 59, of seconds since the epoch, UTC.
    MinuteOfHour { seconds: u32 },
    /// The bytes of a text column.
    ByteLength { text: u32 },
}

/// A computed column: its catalog id and what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Computed {
    pub id: u32,
    pub expr: ColumnExpr,
}

impl ColumnExpr {
    /// The column it is computed from, if any.
    pub fn input(&self) -> Option<u32> {
        match *self {
            Self::RowId | Self::Constant(_) => None,
            Self::AddInt { column, .. } => Some(column),
            Self::TruncMinute { seconds } | Self::MinuteOfHour { seconds } => Some(seconds),
            Self::ByteLength { text } => Some(text),
        }
    }
}

const ROW_ID: u8 = 0;
const CONSTANT: u8 = 1;
const ADD_INT: u8 = 2;
const TRUNC_MINUTE: u8 = 3;
const MINUTE_OF_HOUR: u8 = 4;
const BYTE_LENGTH: u8 = 5;

pub fn encode_computed(computed: &Computed, out: &mut Vec<u8>) {
    push_var(out, u64::from(computed.id));
    match computed.expr {
        ColumnExpr::RowId => out.push(ROW_ID),
        ColumnExpr::Constant(value) => {
            out.push(CONSTANT);
            push_var_signed(out, value);
        }
        ColumnExpr::AddInt { column, delta } => {
            out.push(ADD_INT);
            push_var(out, u64::from(column));
            push_var_signed(out, delta);
        }
        ColumnExpr::TruncMinute { seconds } => {
            out.push(TRUNC_MINUTE);
            push_var(out, u64::from(seconds));
        }
        ColumnExpr::MinuteOfHour { seconds } => {
            out.push(MINUTE_OF_HOUR);
            push_var(out, u64::from(seconds));
        }
        ColumnExpr::ByteLength { text } => {
            out.push(BYTE_LENGTH);
            push_var(out, u64::from(text));
        }
    }
}

pub fn decode_computed(cur: &mut &[u8]) -> Result<Computed, LogicalWireError> {
    let id = read_var_u32(cur)?;
    let expr = match read_u8(cur)? {
        ROW_ID => ColumnExpr::RowId,
        CONSTANT => ColumnExpr::Constant(read_var_signed(cur)?),
        ADD_INT => ColumnExpr::AddInt {
            column: read_var_u32(cur)?,
            delta: read_var_signed(cur)?,
        },
        TRUNC_MINUTE => ColumnExpr::TruncMinute {
            seconds: read_var_u32(cur)?,
        },
        MINUTE_OF_HOUR => ColumnExpr::MinuteOfHour {
            seconds: read_var_u32(cur)?,
        },
        BYTE_LENGTH => ColumnExpr::ByteLength {
            text: read_var_u32(cur)?,
        },
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Computed { id, expr })
}
