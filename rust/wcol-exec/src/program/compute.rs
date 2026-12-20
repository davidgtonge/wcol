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

/// What a computed column's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    Int,
    Text,
}

/// A literal, which a constant column holds on every row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Text(String),
}

/// How a [`ColumnExpr::MapText`] maps each value, as DuckDB's function of its name does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextMap {
    /// The first match of `pattern` replaced by `replacement`, as DuckDB's `REGEXP_REPLACE`
    /// (RE2) does: `\0` to `\9` in it are the match and its groups, `\\` a backslash. A value
    /// with no match is itself.
    RegexpReplace {
        pattern: String,
        replacement: String,
    },
    /// Each code point in lower case, or upper: one code point for one, as DuckDB maps them.
    Lower,
    Upper,
    /// Without the spaces (Unicode's space separators) it starts or ends with.
    Trim,
    /// Each `from`, left to right, replaced by `to`; an empty `from` replaces nothing.
    Replace {
        from: String,
        to: String,
    },
    /// `length` code points from the `start`th, the first 1, or all after it without one.
    Substring {
        start: u32,
        length: Option<u32>,
    },
}

/// `WHEN when THEN then` of a [`ColumnExpr::Case`]: the column whose value a row takes when
/// every predicate holds on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Branch {
    pub when: Vec<Predicate>,
    pub then: u32,
}

/// What a computed column holds for each row. The columns it reads are columns the scan reads
/// or ones it computes before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnExpr {
    /// Each row's id ([`crate::program::row_id`]): the scan's source knows where its rows are,
    /// so it fills this column, before the filter, which may read it.
    RowId,
    /// The same value on every row, written once.
    Constant(Value),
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
    /// Each value of a text column mapped by `map`.
    MapText { text: u32, map: TextMap },
    /// `CASE WHEN .. THEN .. ELSE otherwise END`: each row takes the value of the first branch
    /// whose predicates all hold on it, else `otherwise`'s, NULL without one. A predicate on
    /// NULL does not hold. Its values are all of type `of`.
    Case {
        branches: Vec<Branch>,
        otherwise: Option<u32>,
        of: Type,
    },
}

/// A computed column: its catalog id and what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Computed {
    pub id: u32,
    pub expr: ColumnExpr,
}

impl ColumnExpr {
    /// The one column whose values it maps value by value, if any: a dictionary's entries are
    /// mapped once each, the rows keeping their ids.
    pub fn input(&self) -> Option<u32> {
        match *self {
            Self::RowId | Self::Constant(_) | Self::Case { .. } => None,
            Self::AddInt { column, .. } => Some(column),
            Self::TruncMinute { seconds } | Self::MinuteOfHour { seconds } => Some(seconds),
            Self::ByteLength { text } | Self::CharLength { text } | Self::MapText { text, .. } => {
                Some(text)
            }
        }
    }

    /// Every column it reads: its input or its values, then those its predicates test.
    pub fn inputs(&self) -> impl Iterator<Item = u32> + '_ {
        let (branches, otherwise) = match self {
            Self::Case {
                branches,
                otherwise,
                ..
            } => (&branches[..], *otherwise),
            _ => (&[][..], None),
        };
        let values = branches.iter().map(|branch| branch.then).chain(otherwise);
        let tested = (branches.iter().flat_map(|branch| &branch.when)).flat_map(Predicate::columns);
        self.input().into_iter().chain(values).chain(tested)
    }

    pub fn ty(&self) -> Type {
        match self {
            Self::Constant(Value::Text(_)) | Self::MapText { .. } => Type::Text,
            Self::Case { of, .. } => *of,
            Self::RowId
            | Self::Constant(Value::Int(_))
            | Self::AddInt { .. }
            | Self::TruncMinute { .. }
            | Self::MinuteOfHour { .. }
            | Self::ByteLength { .. }
            | Self::CharLength { .. } => Type::Int,
        }
    }

    pub fn kind(&self) -> ColumnKind {
        match self.ty() {
            Type::Text => ColumnKind::Text,
            Type::Int => ColumnKind::Number,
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
const MAP_TEXT: u8 = 7;
const CHAR_LENGTH: u8 = 8;

const INT: u8 = 0;
const TEXT: u8 = 1;

const REGEXP_REPLACE: u8 = 0;
const LOWER: u8 = 1;
const UPPER: u8 = 2;
const TRIM: u8 = 3;
const REPLACE: u8 = 4;
const SUBSTRING: u8 = 5;

fn read_type(cur: &mut &[u8]) -> Result<Type, LogicalWireError> {
    match read_u8(cur)? {
        INT => Ok(Type::Int),
        TEXT => Ok(Type::Text),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

fn push_option(out: &mut Vec<u8>, value: Option<u32>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            push_var(out, u64::from(value));
        }
    }
}

fn read_option(cur: &mut &[u8]) -> Result<Option<u32>, LogicalWireError> {
    match read_u8(cur)? {
        0 => Ok(None),
        1 => Ok(Some(read_var_u32(cur)?)),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

pub fn encode_computed(computed: &Computed, out: &mut Vec<u8>) {
    push_var(out, u64::from(computed.id));
    match &computed.expr {
        ColumnExpr::RowId => out.push(ROW_ID),
        ColumnExpr::Constant(Value::Int(value)) => {
            out.push(CONSTANT);
            out.push(INT);
            push_var_signed(out, *value);
        }
        ColumnExpr::Constant(Value::Text(text)) => {
            out.push(CONSTANT);
            out.push(TEXT);
            push_str(out, text);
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
        ColumnExpr::MapText { text, map } => {
            out.push(MAP_TEXT);
            push_var(out, u64::from(*text));
            match map {
                TextMap::RegexpReplace {
                    pattern,
                    replacement,
                } => {
                    out.push(REGEXP_REPLACE);
                    push_str(out, pattern);
                    push_str(out, replacement);
                }
                TextMap::Lower => out.push(LOWER),
                TextMap::Upper => out.push(UPPER),
                TextMap::Trim => out.push(TRIM),
                TextMap::Replace { from, to } => {
                    out.push(REPLACE);
                    push_str(out, from);
                    push_str(out, to);
                }
                &TextMap::Substring { start, length } => {
                    out.push(SUBSTRING);
                    push_var(out, u64::from(start));
                    push_option(out, length);
                }
            }
        }
        ColumnExpr::Case {
            branches,
            otherwise,
            of,
        } => {
            out.push(CASE);
            out.push(match of {
                Type::Int => INT,
                Type::Text => TEXT,
            });
            push_var(out, branches.len() as u64);
            for branch in branches {
                push_var(out, branch.when.len() as u64);
                for predicate in &branch.when {
                    encode_predicate(predicate, out);
                }
                push_var(out, u64::from(branch.then));
            }
            push_option(out, *otherwise);
        }
    }
}

pub fn decode_computed(cur: &mut &[u8]) -> Result<Computed, LogicalWireError> {
    let id = read_var_u32(cur)?;
    let expr = match read_u8(cur)? {
        ROW_ID => ColumnExpr::RowId,
        CONSTANT => ColumnExpr::Constant(match read_type(cur)? {
            Type::Int => Value::Int(read_var_signed(cur)?),
            Type::Text => Value::Text(read_str(cur)?),
        }),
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
        MAP_TEXT => ColumnExpr::MapText {
            text: read_var_u32(cur)?,
            map: match read_u8(cur)? {
                REGEXP_REPLACE => TextMap::RegexpReplace {
                    pattern: read_str(cur)?,
                    replacement: read_str(cur)?,
                },
                LOWER => TextMap::Lower,
                UPPER => TextMap::Upper,
                TRIM => TextMap::Trim,
                REPLACE => TextMap::Replace {
                    from: read_str(cur)?,
                    to: read_str(cur)?,
                },
                SUBSTRING => TextMap::Substring {
                    start: read_var_u32(cur)?,
                    length: read_option(cur)?,
                },
                _ => return Err(LogicalWireError::UnknownTag),
            },
        },
        CASE => {
            let of = read_type(cur)?;
            let branch = |cur: &mut &[u8]| {
                Ok(Branch {
                    when: read_var_list(cur, decode_predicate)?,
                    then: read_var_u32(cur)?,
                })
            };
            ColumnExpr::Case {
                branches: read_var_list(cur, branch)?,
                otherwise: read_option(cur)?,
                of,
            }
        }
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Computed { id, expr })
}

#[cfg(test)]
mod tests {
    use wcol_predicate::{CmpOp, Literal};

    use super::*;

    /// Expressions cross the wire whole, and a cut one does not decode.
    #[test]
    fn expressions_round_trip() {
        let exprs = [
            ColumnExpr::Constant(Value::Int(-3)),
            ColumnExpr::Constant(Value::Text("a'b".into())),
            ColumnExpr::CharLength { text: 3 },
            ColumnExpr::MapText {
                text: 3,
                map: TextMap::RegexpReplace {
                    pattern: r"^https?://([^/]+)/.*$".into(),
                    replacement: r"\1".into(),
                },
            },
            ColumnExpr::MapText {
                text: 9,
                map: TextMap::Replace {
                    from: "a".into(),
                    to: String::new(),
                },
            },
            ColumnExpr::MapText {
                text: 9,
                map: TextMap::Substring {
                    start: 2,
                    length: Some(0),
                },
            },
            ColumnExpr::MapText {
                text: 9,
                map: TextMap::Substring {
                    start: 1,
                    length: None,
                },
            },
            ColumnExpr::MapText {
                text: 9,
                map: TextMap::Upper,
            },
            ColumnExpr::Case {
                branches: vec![
                    Branch {
                        when: vec![Predicate::Compare {
                            column: 1,
                            op: CmpOp::Eq,
                            value: Literal::Int(0),
                        }],
                        then: 3,
                    },
                    Branch {
                        when: Vec::new(),
                        then: 4,
                    },
                ],
                otherwise: Some(5),
                of: Type::Text,
            },
            ColumnExpr::Case {
                branches: Vec::new(),
                otherwise: None,
                of: Type::Int,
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
