//! Columns a scan computes from the columns it reads (`docs/scan-task.md`). Each has a catalog
//! id of its own, after the table's columns, and once computed is an ordinary column of the
//! batch its outputs see.

use wcol_data::catalog::ColumnKind;
use wcol_predicate::Predicate;

use crate::program::codec::LogicalWireError;
use crate::program::codec::{
    decode_predicate, encode_predicate, push_str, push_var, push_var_signed, read_str, read_u8,
    read_var_list, read_var_signed, read_var_u32,
};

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
    /// The bytes of a text column: DuckDB's `strlen`.
    ByteLength { text: u32 },
    /// The characters (Unicode code points) of a text column: DuckDB's `length`.
    CharLength { text: u32 },
    /// A text column with the first match of `pattern` replaced by `replacement`, as DuckDB's
    /// `REGEXP_REPLACE` (RE2) does: `\0` to `\9` in it are the match and its groups, `\\` a
    /// backslash. A value with no match is itself.
    RegexpReplace {
        text: u32,
        pattern: String,
        replacement: String,
    },
    /// `CASE WHEN when THEN then ELSE otherwise END` of text: `then`'s value where every
    /// predicate holds, else `otherwise`, NULL when there is none. A predicate on NULL does
    /// not hold.
    Case {
        when: Vec<Predicate>,
        then: u32,
        otherwise: Option<String>,
    },
}

/// A computed column: its catalog id and what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Computed {
    pub id: u32,
    pub expr: ColumnExpr,
}

impl ColumnExpr {
    /// The column whose values it maps, if any.
    pub fn input(&self) -> Option<u32> {
        match *self {
            Self::RowId | Self::Constant(_) => None,
            Self::AddInt { column, .. } => Some(column),
            Self::TruncMinute { seconds } | Self::MinuteOfHour { seconds } => Some(seconds),
            Self::ByteLength { text }
            | Self::CharLength { text }
            | Self::RegexpReplace { text, .. } => Some(text),
            Self::Case { then, .. } => Some(then),
        }
    }

    /// Every column it reads: its input, then those its predicates test.
    pub fn inputs(&self) -> impl Iterator<Item = u32> + '_ {
        let tested: &[Predicate] = match self {
            Self::Case { when, .. } => when,
            _ => &[],
        };
        self.input()
            .into_iter()
            .chain(tested.iter().flat_map(Predicate::columns))
    }

    /// What its rows are: text for a replacement or a `CASE`, else integers.
    pub fn kind(&self) -> ColumnKind {
        match self {
            Self::RegexpReplace { .. } | Self::Case { .. } => ColumnKind::Text,
            Self::RowId
            | Self::Constant(_)
            | Self::AddInt { .. }
            | Self::TruncMinute { .. }
            | Self::MinuteOfHour { .. }
            | Self::ByteLength { .. }
            | Self::CharLength { .. } => ColumnKind::Number,
        }
    }
}

const ROW_ID: u8 = 0;
const CONSTANT: u8 = 1;
const ADD_INT: u8 = 2;
const TRUNC_MINUTE: u8 = 3;
const MINUTE_OF_HOUR: u8 = 4;
const BYTE_LENGTH: u8 = 5;
const CASE: u8 = 6;
const REGEXP_REPLACE: u8 = 7;
const CHAR_LENGTH: u8 = 8;

pub fn encode_computed(computed: &Computed, out: &mut Vec<u8>) {
    push_var(out, u64::from(computed.id));
    match &computed.expr {
        ColumnExpr::RowId => out.push(ROW_ID),
        &ColumnExpr::Constant(value) => {
            out.push(CONSTANT);
            push_var_signed(out, value);
        }
        &ColumnExpr::AddInt { column, delta } => {
            out.push(ADD_INT);
            push_var(out, u64::from(column));
            push_var_signed(out, delta);
        }
        &ColumnExpr::TruncMinute { seconds } => {
            out.push(TRUNC_MINUTE);
            push_var(out, u64::from(seconds));
        }
        &ColumnExpr::MinuteOfHour { seconds } => {
            out.push(MINUTE_OF_HOUR);
            push_var(out, u64::from(seconds));
        }
        &ColumnExpr::ByteLength { text } => {
            out.push(BYTE_LENGTH);
            push_var(out, u64::from(text));
        }
        &ColumnExpr::CharLength { text } => {
            out.push(CHAR_LENGTH);
            push_var(out, u64::from(text));
        }
        ColumnExpr::RegexpReplace {
            text,
            pattern,
            replacement,
        } => {
            out.push(REGEXP_REPLACE);
            push_var(out, u64::from(*text));
            push_str(out, pattern);
            push_str(out, replacement);
        }
        ColumnExpr::Case {
            when,
            then,
            otherwise,
        } => {
            out.push(CASE);
            push_var(out, when.len() as u64);
            for predicate in when {
                encode_predicate(predicate, out);
            }
            push_var(out, u64::from(*then));
            match otherwise {
                None => out.push(0),
                Some(text) => {
                    out.push(1);
                    push_str(out, text);
                }
            }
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
        CHAR_LENGTH => ColumnExpr::CharLength {
            text: read_var_u32(cur)?,
        },
        REGEXP_REPLACE => ColumnExpr::RegexpReplace {
            text: read_var_u32(cur)?,
            pattern: read_str(cur)?,
            replacement: read_str(cur)?,
        },
        CASE => ColumnExpr::Case {
            when: read_var_list(cur, decode_predicate)?,
            then: read_var_u32(cur)?,
            otherwise: match read_u8(cur)? {
                0 => None,
                1 => Some(read_str(cur)?),
                _ => return Err(LogicalWireError::UnknownTag),
            },
        },
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Computed { id, expr })
}

#[cfg(test)]
mod tests {
    use wcol_predicate::{CmpOp, Literal};

    use super::*;

    /// Text expressions cross the wire whole.
    #[test]
    fn text_expressions_round_trip() {
        let exprs = [
            ColumnExpr::CharLength { text: 3 },
            ColumnExpr::RegexpReplace {
                text: 3,
                pattern: r"^https?://([^/]+)/.*$".into(),
                replacement: r"\1".into(),
            },
            ColumnExpr::Case {
                when: vec![Predicate::Compare {
                    column: 1,
                    op: CmpOp::Eq,
                    value: Literal::Int(0),
                }],
                then: 3,
                otherwise: Some(String::new()),
            },
            ColumnExpr::Case {
                when: Vec::new(),
                then: 2,
                otherwise: None,
            },
        ];
        for (id, expr) in (7..).zip(exprs) {
            let computed = Computed { id, expr };
            let mut wire = Vec::new();
            encode_computed(&computed, &mut wire);
            let mut cur = &wire[..];
            assert_eq!(decode_computed(&mut cur).unwrap(), computed);
            assert!(cur.is_empty());
            assert!(decode_computed(&mut &wire[..wire.len() - 1]).is_err());
        }
    }
}
