//! Columns a scan computes from the columns it reads (`docs/scan-task.md`). Each has a catalog
//! id of its own, after the table's columns, and once computed is an ordinary column of the
//! batch its outputs see.

use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_predicate::{CmpOp, Predicate};

use crate::program::codec::LogicalWireError;
use crate::program::codec::{
    decode_cmp, decode_predicate, encode_cmp, encode_predicate, push_str, push_u64, push_var,
    push_var_signed, read_str, read_u64, read_u8, read_var_list, read_var_signed, read_var_u32,
};

/// What a computed column's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    Int,
    Float,
    Text,
}

/// The operator of a [`ColumnExpr::Arith`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// A field of a date or time, as DuckDB's `EXTRACT` and `DATE_TRUNC` name it. A week is ISO
/// 8601's: it starts on a Monday, and is its year's first if that year has its Thursday. The
/// days of a week count from 0, a Sunday, or in ISO 8601 from 1, a Monday.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateField {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Week,
    Quarter,
    DayOfWeek,
    IsoDayOfWeek,
    DayOfYear,
    /// Of a minute, its seconds' among them.
    Millisecond,
}

/// What a date or time column counts since 1970-01-01: a DATE's days, or a TIMESTAMP's unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ticks {
    Days,
    Of(TimeUnit),
}

impl Ticks {
    /// How many make a day.
    pub fn per_day(self) -> i64 {
        match self {
            Self::Days => 1,
            Self::Of(unit) => 86_400 * 10i64.pow(u32::from(unit.digits())),
        }
    }
}

/// The type a [`ColumnExpr::Cast`] makes: DuckDB's INTEGER, BIGINT or DOUBLE of a number, or its
/// DATE of a TIMESTAMP counting this unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastTo {
    Int32,
    Int64,
    Float,
    Date(TimeUnit),
}

/// A literal, which a constant column holds on every row: a float by its bits, as
/// [`wcol_predicate::Literal`] holds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Float(u64),
    Text(String),
}

/// How a [`ColumnExpr::MapText`] maps each value, as DuckDB's function of its name does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextMap {
    /// Those `matches` of `pattern` replaced by `replacement`, as DuckDB's `REGEXP_REPLACE`
    /// (RE2) does: `\0` to `\9` in it are the match and its groups, `\\` a backslash. A value
    /// with no match is itself.
    RegexpReplace {
        pattern: String,
        replacement: String,
        matches: Matches,
    },
    /// Each code point in lower case, or upper: one code point for one, as DuckDB maps them.
    Lower,
    Upper,
    /// Without the code points at its `ends` that are among `of`.
    Trim {
        ends: Ends,
        of: String,
    },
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
    /// `before`, the value, then `after`: `||` of one text column and constants.
    Affix {
        before: String,
        after: String,
    },
}

/// Which matches a [`TextMap::RegexpReplace`] replaces: DuckDB's option `g` is all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matches {
    First,
    All,
}

/// Which ends of a text a [`TextMap::Trim`] strips.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ends {
    Both,
    Start,
    End,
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
    /// `left op right`, two numbers, of type `of`: a float where either is, or `op` divides,
    /// as DuckDB's `/` does. Integers are computed at the wider operand's width, a constant's
    /// the narrowest that holds it, as DuckDB fits a literal to the other operand: past it the
    /// scan fails, as DuckDB does. A remainder by zero is NULL, and so is a float that is not
    /// finite, as DuckDB gives them.
    Arith {
        op: ArithOp,
        left: u32,
        right: u32,
        of: Type,
    },
    /// A number as type `to`: a float rounded half to even, as DuckDB casts one; past `to`'s
    /// range the scan fails. Or the day a TIMESTAMP is in.
    Cast { column: u32, to: CastTo },
    /// A number rounded down, a float: DuckDB's `floor`.
    Floor { column: u32 },
    /// A float rounded to `places` decimal places, as DuckDB's `round`
    /// ([`crate::program::types::round`]).
    Round { column: u32, places: i32 },
    /// Two numbers' or two texts' comparison as a value: 1 where it holds, 0 where not, NULL
    /// where either is.
    Compare { op: CmpOp, left: u32, right: u32 },
    /// Seconds since the epoch, UTC, down to their minute.
    TruncMinute { seconds: u32 },
    /// The minute of the hour, 0 to 59, of seconds since the epoch, UTC.
    MinuteOfHour { seconds: u32 },
    /// A field of a date or time: DuckDB's `EXTRACT`, an integer.
    DatePart {
        column: u32,
        field: DateField,
        ticks: Ticks,
    },
    /// A date or time down to the start of its `field`: DuckDB's `DATE_TRUNC`, a TIMESTAMP
    /// of a TIMESTAMP's unit, or of seconds of a DATE.
    DateTrunc {
        column: u32,
        field: DateField,
        ticks: Ticks,
    },
    /// How many whole `field`s lie from one date or time to another, below 0 where `to` is the
    /// earlier: DuckDB's `DATE_SUB`. From a day that the last month does not have, months are
    /// whole on its last day. `ticks` are what `from` and `to` count.
    DateSub {
        field: DateField,
        from: u32,
        to: u32,
        ticks: [Ticks; 2],
    },
    /// The bytes of a text column: DuckDB's `strlen`.
    ByteLength { text: u32 },
    /// The characters (Unicode code points) of a text column: DuckDB's `length`.
    CharLength { text: u32 },
    /// Each value of a text column mapped by `map`.
    MapText { text: u32, map: TextMap },
    /// Its parts' text back to back, NULL where any part is: DuckDB's `||`. A part is text, or
    /// an integer, which writes its decimal digits as DuckDB casts it to VARCHAR. Or a float,
    /// which writes its 8 bytes, little-endian: two are the pair a covariance reads.
    Concat { parts: Vec<u32> },
    /// `CASE WHEN .. THEN .. ELSE otherwise END`: each row takes the value of the first branch
    /// whose predicates all hold on it, else `otherwise`'s, NULL without one. A predicate on
    /// NULL does not hold. Its values are all of type `of`. Of no branches it is always NULL.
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
            Self::RowId
            | Self::Constant(_)
            | Self::Case { .. }
            | Self::Arith { .. }
            | Self::Compare { .. }
            | Self::DateSub { .. }
            | Self::Concat { .. } => None,
            Self::Cast { column, .. } | Self::Floor { column } | Self::Round { column, .. } => {
                Some(column)
            }
            Self::TruncMinute { seconds } | Self::MinuteOfHour { seconds } => Some(seconds),
            Self::DatePart { column, .. } | Self::DateTrunc { column, .. } => Some(column),
            Self::ByteLength { text } | Self::CharLength { text } | Self::MapText { text, .. } => {
                Some(text)
            }
        }
    }

    /// It, each column it reads numbered `to`: `None` where a CASE's predicate tests more than
    /// one column, which [`Predicate::set_column`] does not renumber.
    pub fn renumbered(&self, to: impl Fn(u32) -> u32) -> Option<Self> {
        let mut expr = self.clone();
        match &mut expr {
            Self::RowId | Self::Constant(_) => {}
            Self::Arith { left, right, .. }
            | Self::Compare { left, right, .. }
            | Self::DateSub {
                from: left,
                to: right,
                ..
            } => {
                (*left, *right) = (to(*left), to(*right));
            }
            Self::Cast { column, .. }
            | Self::Floor { column }
            | Self::Round { column, .. }
            | Self::DatePart { column, .. }
            | Self::DateTrunc { column, .. }
            | Self::TruncMinute { seconds: column }
            | Self::MinuteOfHour { seconds: column }
            | Self::ByteLength { text: column }
            | Self::CharLength { text: column }
            | Self::MapText { text: column, .. } => *column = to(*column),
            Self::Concat { parts } => parts.iter_mut().for_each(|part| *part = to(*part)),
            Self::Case {
                branches,
                otherwise,
                ..
            } => {
                for branch in branches {
                    branch.then = to(branch.then);
                    for test in &mut branch.when {
                        let column = test.column();
                        if test.columns().any(|other| other != column) {
                            return None;
                        }
                        test.set_column(to(column));
                    }
                }
                *otherwise = otherwise.map(&to);
            }
        }
        Some(expr)
    }

    /// Every column it reads: its input or operands or values, then those its predicates test.
    pub fn inputs(&self) -> impl Iterator<Item = u32> + '_ {
        let (branches, otherwise) = match self {
            Self::Case {
                branches,
                otherwise,
                ..
            } => (&branches[..], *otherwise),
            _ => (&[][..], None),
        };
        let operands = match *self {
            Self::Arith { left, right, .. }
            | Self::Compare { left, right, .. }
            | Self::DateSub {
                from: left,
                to: right,
                ..
            } => [Some(left), Some(right)],
            _ => [None, None],
        };
        let parts = match self {
            Self::Concat { parts } => &parts[..],
            _ => &[],
        };
        let values = (branches.iter().map(|branch| branch.then))
            .chain(otherwise)
            .chain(parts.iter().copied());
        let tested = (branches.iter().flat_map(|branch| &branch.when)).flat_map(Predicate::columns);
        (self
            .input()
            .into_iter()
            .chain(operands.into_iter().flatten()))
        .chain(values)
        .chain(tested)
    }

    pub fn ty(&self) -> Type {
        match self {
            Self::Constant(Value::Text(_)) | Self::MapText { .. } | Self::Concat { .. } => {
                Type::Text
            }
            Self::Case { of, .. } | Self::Arith { of, .. } => *of,
            Self::Constant(Value::Float(_))
            | Self::Floor { .. }
            | Self::Round { .. }
            | Self::Cast {
                to: CastTo::Float, ..
            } => Type::Float,
            Self::RowId
            | Self::Constant(Value::Int(_))
            | Self::Cast { .. }
            | Self::Compare { .. }
            | Self::TruncMinute { .. }
            | Self::MinuteOfHour { .. }
            | Self::DatePart { .. }
            | Self::DateTrunc { .. }
            | Self::DateSub { .. }
            | Self::ByteLength { .. }
            | Self::CharLength { .. } => Type::Int,
        }
    }

    pub fn kind(&self) -> ColumnKind {
        match self.ty() {
            Type::Text => ColumnKind::Text,
            Type::Int | Type::Float => ColumnKind::Number,
        }
    }
}

const ROW_ID: u8 = 0;
const CONSTANT: u8 = 1;
const ARITH: u8 = 2;
const TRUNC_MINUTE: u8 = 3;
const MINUTE_OF_HOUR: u8 = 4;
const BYTE_LENGTH: u8 = 5;
const CASE: u8 = 6;
const MAP_TEXT: u8 = 7;
const CHAR_LENGTH: u8 = 8;
const CAST: u8 = 9;
const FLOOR: u8 = 10;
const COMPARE: u8 = 11;
const CONCAT: u8 = 12;
const ROUND: u8 = 13;
const DATE_PART: u8 = 14;
const DATE_TRUNC: u8 = 15;
const DATE_SUB: u8 = 16;

const INT: u8 = 0;
const TEXT: u8 = 1;
const FLOAT: u8 = 2;

const ARITH_OPS: [ArithOp; 5] = [
    ArithOp::Add,
    ArithOp::Sub,
    ArithOp::Mul,
    ArithOp::Div,
    ArithOp::Rem,
];
const CASTS: [CastTo; 7] = [
    CastTo::Int32,
    CastTo::Int64,
    CastTo::Float,
    CastTo::Date(TimeUnit::Seconds),
    CastTo::Date(TimeUnit::Millis),
    CastTo::Date(TimeUnit::Micros),
    CastTo::Date(TimeUnit::Nanos),
];
const FIELDS: [DateField; 12] = [
    DateField::Year,
    DateField::Month,
    DateField::Day,
    DateField::Hour,
    DateField::Minute,
    DateField::Second,
    DateField::Week,
    DateField::Quarter,
    DateField::DayOfWeek,
    DateField::IsoDayOfWeek,
    DateField::DayOfYear,
    DateField::Millisecond,
];
const MATCHES: [Matches; 2] = [Matches::First, Matches::All];
const ENDS: [Ends; 3] = [Ends::Both, Ends::Start, Ends::End];
/// A [`Ticks`] by its place: days, then each [`TimeUnit`].
const TICKS: [Ticks; 5] = [
    Ticks::Days,
    Ticks::Of(TimeUnit::Seconds),
    Ticks::Of(TimeUnit::Millis),
    Ticks::Of(TimeUnit::Micros),
    Ticks::Of(TimeUnit::Nanos),
];

const REGEXP_REPLACE: u8 = 0;
const LOWER: u8 = 1;
const UPPER: u8 = 2;
const TRIM: u8 = 3;
const REPLACE: u8 = 4;
const SUBSTRING: u8 = 5;
const AFFIX: u8 = 6;

fn read_type(cur: &mut &[u8]) -> Result<Type, LogicalWireError> {
    match read_u8(cur)? {
        INT => Ok(Type::Int),
        TEXT => Ok(Type::Text),
        FLOAT => Ok(Type::Float),
        _ => Err(LogicalWireError::UnknownTag),
    }
}

fn push_type(out: &mut Vec<u8>, ty: Type) {
    out.push(match ty {
        Type::Int => INT,
        Type::Text => TEXT,
        Type::Float => FLOAT,
    });
}

/// The member of `all` at the place the next byte gives: its discriminant, in order.
fn read_tag<T: Copy>(cur: &mut &[u8], all: &[T]) -> Result<T, LogicalWireError> {
    let at = read_u8(cur)? as usize;
    all.get(at).copied().ok_or(LogicalWireError::UnknownTag)
}

/// The place of `value` in `all`, which has each value of its type.
fn push_tag<T: PartialEq>(out: &mut Vec<u8>, all: &[T], value: T) {
    out.push(all.iter().position(|at| *at == value).unwrap_or(0) as u8);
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
        ColumnExpr::Constant(Value::Float(bits)) => {
            out.push(CONSTANT);
            out.push(FLOAT);
            push_u64(out, *bits);
        }
        ColumnExpr::Constant(Value::Text(text)) => {
            out.push(CONSTANT);
            out.push(TEXT);
            push_str(out, text);
        }
        &ColumnExpr::Arith {
            op,
            left,
            right,
            of,
        } => {
            out.push(ARITH);
            out.push(op as u8);
            push_var(out, u64::from(left));
            push_var(out, u64::from(right));
            push_type(out, of);
        }
        &ColumnExpr::Cast { column, to } => {
            out.push(CAST);
            push_var(out, u64::from(column));
            push_tag(out, &CASTS, to);
        }
        &ColumnExpr::Floor { column } => {
            out.push(FLOOR);
            push_var(out, u64::from(column));
        }
        &ColumnExpr::Round { column, places } => {
            out.push(ROUND);
            push_var(out, u64::from(column));
            push_var(out, u64::from(places as u32));
        }
        &ColumnExpr::Compare { op, left, right } => {
            out.push(COMPARE);
            encode_cmp(op, out);
            push_var(out, u64::from(left));
            push_var(out, u64::from(right));
        }
        &ColumnExpr::TruncMinute { seconds } => {
            out.push(TRUNC_MINUTE);
            push_var(out, u64::from(seconds));
        }
        &ColumnExpr::MinuteOfHour { seconds } => {
            out.push(MINUTE_OF_HOUR);
            push_var(out, u64::from(seconds));
        }
        &(ColumnExpr::DatePart {
            column,
            field,
            ticks,
        }
        | ColumnExpr::DateTrunc {
            column,
            field,
            ticks,
        }) => {
            let trunc = matches!(computed.expr, ColumnExpr::DateTrunc { .. });
            out.push(if trunc { DATE_TRUNC } else { DATE_PART });
            push_var(out, u64::from(column));
            out.push(field as u8);
            push_tag(out, &TICKS, ticks);
        }
        &ColumnExpr::DateSub {
            field,
            from,
            to,
            ticks,
        } => {
            out.push(DATE_SUB);
            out.push(field as u8);
            push_var(out, u64::from(from));
            push_var(out, u64::from(to));
            for ticks in ticks {
                push_tag(out, &TICKS, ticks);
            }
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
                    matches,
                } => {
                    out.push(REGEXP_REPLACE);
                    out.push(*matches as u8);
                    push_str(out, pattern);
                    push_str(out, replacement);
                }
                TextMap::Lower => out.push(LOWER),
                TextMap::Upper => out.push(UPPER),
                TextMap::Trim { ends, of } => {
                    out.push(TRIM);
                    out.push(*ends as u8);
                    push_str(out, of);
                }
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
                TextMap::Affix { before, after } => {
                    out.push(AFFIX);
                    push_str(out, before);
                    push_str(out, after);
                }
            }
        }
        ColumnExpr::Concat { parts } => {
            out.push(CONCAT);
            push_var(out, parts.len() as u64);
            parts
                .iter()
                .for_each(|&part| push_var(out, u64::from(part)));
        }
        ColumnExpr::Case {
            branches,
            otherwise,
            of,
        } => {
            out.push(CASE);
            push_type(out, *of);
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
            Type::Float => Value::Float(read_u64(cur)?),
        }),
        ARITH => ColumnExpr::Arith {
            op: read_tag(cur, &ARITH_OPS)?,
            left: read_var_u32(cur)?,
            right: read_var_u32(cur)?,
            of: read_type(cur)?,
        },
        CAST => ColumnExpr::Cast {
            column: read_var_u32(cur)?,
            to: read_tag(cur, &CASTS)?,
        },
        FLOOR => ColumnExpr::Floor {
            column: read_var_u32(cur)?,
        },
        ROUND => ColumnExpr::Round {
            column: read_var_u32(cur)?,
            places: read_var_u32(cur)? as i32,
        },
        COMPARE => ColumnExpr::Compare {
            op: decode_cmp(cur)?,
            left: read_var_u32(cur)?,
            right: read_var_u32(cur)?,
        },
        TRUNC_MINUTE => ColumnExpr::TruncMinute {
            seconds: read_var_u32(cur)?,
        },
        MINUTE_OF_HOUR => ColumnExpr::MinuteOfHour {
            seconds: read_var_u32(cur)?,
        },
        tag @ (DATE_PART | DATE_TRUNC) => {
            let (column, field, ticks) = (
                read_var_u32(cur)?,
                read_tag(cur, &FIELDS)?,
                read_tag(cur, &TICKS)?,
            );
            match tag {
                DATE_PART => ColumnExpr::DatePart {
                    column,
                    field,
                    ticks,
                },
                _ => ColumnExpr::DateTrunc {
                    column,
                    field,
                    ticks,
                },
            }
        }
        DATE_SUB => ColumnExpr::DateSub {
            field: read_tag(cur, &FIELDS)?,
            from: read_var_u32(cur)?,
            to: read_var_u32(cur)?,
            ticks: [read_tag(cur, &TICKS)?, read_tag(cur, &TICKS)?],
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
                    matches: read_tag(cur, &MATCHES)?,
                    pattern: read_str(cur)?,
                    replacement: read_str(cur)?,
                },
                LOWER => TextMap::Lower,
                UPPER => TextMap::Upper,
                TRIM => TextMap::Trim {
                    ends: read_tag(cur, &ENDS)?,
                    of: read_str(cur)?,
                },
                REPLACE => TextMap::Replace {
                    from: read_str(cur)?,
                    to: read_str(cur)?,
                },
                SUBSTRING => TextMap::Substring {
                    start: read_var_u32(cur)?,
                    length: read_option(cur)?,
                },
                AFFIX => TextMap::Affix {
                    before: read_str(cur)?,
                    after: read_str(cur)?,
                },
                _ => return Err(LogicalWireError::UnknownTag),
            },
        },
        CONCAT => ColumnExpr::Concat {
            parts: read_var_list(cur, read_var_u32)?,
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
            ColumnExpr::Constant(Value::Float((-0.5f64).to_bits())),
            ColumnExpr::CharLength { text: 3 },
            ColumnExpr::DatePart {
                column: 3,
                field: DateField::Second,
                ticks: Ticks::Of(TimeUnit::Nanos),
            },
            ColumnExpr::DateTrunc {
                column: 3,
                field: DateField::Month,
                ticks: Ticks::Days,
            },
            ColumnExpr::DateSub {
                field: DateField::Millisecond,
                from: 3,
                to: 300,
                ticks: [Ticks::Days, Ticks::Of(TimeUnit::Micros)],
            },
            ColumnExpr::Round {
                column: 3,
                places: -2,
            },
            ColumnExpr::MapText {
                text: 3,
                map: TextMap::RegexpReplace {
                    pattern: r"^https?://([^/]+)/.*$".into(),
                    replacement: r"\1".into(),
                    matches: Matches::All,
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
            ColumnExpr::MapText {
                text: 9,
                map: TextMap::Trim {
                    ends: Ends::End,
                    of: "\t é".into(),
                },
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
            ColumnExpr::Arith {
                op: ArithOp::Rem,
                left: 3,
                right: 300,
                of: Type::Float,
            },
            ColumnExpr::Cast {
                column: 4,
                to: CastTo::Float,
            },
            ColumnExpr::Cast {
                column: 4,
                to: CastTo::Date(TimeUnit::Micros),
            },
            ColumnExpr::Floor { column: 5 },
            ColumnExpr::Compare {
                op: CmpOp::GtEq,
                left: 5,
                right: 6,
            },
            ColumnExpr::MapText {
                text: 2,
                map: TextMap::Affix {
                    before: "a:".into(),
                    after: String::new(),
                },
            },
            ColumnExpr::Concat {
                parts: vec![2, 300, 2],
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
