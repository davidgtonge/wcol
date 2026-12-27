//! Computed columns on the wire.

use wcol_data::catalog::TimeUnit;

use super::{
    ArithOp, Branch, CastTo, ColumnExpr, Computed, DateField, Ends, Matches, MathFn, TextMap,
    Ticks, Type, Value,
};
use crate::program::codec::{
    decode_cmp, decode_predicate, encode_cmp, encode_predicate, push_str, push_u64, push_var,
    push_var_signed, read_str, read_tag, read_u64, read_u8, read_var_list, read_var_signed,
    read_var_u32,
};
use crate::program::error::{unknown, Malformed};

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
// 10 was FLOOR's own, and stays unused: programs written with it may remain.
const COMPARE: u8 = 11;
const CONCAT: u8 = 12;
const ROUND: u8 = 13;
const DATE_PART: u8 = 14;
const DATE_TRUNC: u8 = 15;
const FINGERPRINT: u8 = 16;
const FINGERPRINT_HIGH: u8 = 17;
const ADD_INTERVAL: u8 = 18;
const STRFTIME: u8 = 19;
const MATH: u8 = 20;
const DATE_SUB: u8 = 21;

const INT: u8 = 0;
const TEXT: u8 = 1;
const FLOAT: u8 = 2;

const ARITH_OPS: [ArithOp; 6] = [
    ArithOp::Add,
    ArithOp::Sub,
    ArithOp::Mul,
    ArithOp::Div,
    ArithOp::Rem,
    ArithOp::Pow,
];
const MATH_FNS: [MathFn; 5] = [
    MathFn::Floor,
    MathFn::Sqrt,
    MathFn::Ln,
    MathFn::Log10,
    MathFn::Exp,
];
const CASTS: [CastTo; 10] = [
    CastTo::Int32,
    CastTo::Int64,
    CastTo::Float,
    CastTo::Date(TimeUnit::Seconds),
    CastTo::Date(TimeUnit::Millis),
    CastTo::Date(TimeUnit::Micros),
    CastTo::Date(TimeUnit::Nanos),
    CastTo::TryInt32,
    CastTo::TryInt64,
    CastTo::TryFloat,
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

const UNITS: [TimeUnit; 4] = [
    TimeUnit::Seconds,
    TimeUnit::Millis,
    TimeUnit::Micros,
    TimeUnit::Nanos,
];

const REGEXP_REPLACE: u8 = 0;
const LOWER: u8 = 1;
const UPPER: u8 = 2;
const TRIM: u8 = 3;
const REPLACE: u8 = 4;
const SUBSTRING: u8 = 5;
const AFFIX: u8 = 6;
const SPLIT_PART: u8 = 9;

fn read_type(cur: &mut &[u8]) -> Result<Type, Malformed> {
    match read_u8(cur)? {
        INT => Ok(Type::Int),
        TEXT => Ok(Type::Text),
        FLOAT => Ok(Type::Float),
        tag => unknown("type of value", tag),
    }
}

fn push_type(out: &mut Vec<u8>, ty: Type) {
    out.push(match ty {
        Type::Int => INT,
        Type::Text => TEXT,
        Type::Float => FLOAT,
    });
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

fn read_option(cur: &mut &[u8]) -> Result<Option<u32>, Malformed> {
    match read_u8(cur)? {
        0 => Ok(None),
        1 => Ok(Some(read_var_u32(cur)?)),
        tag => unknown("option's flag", tag),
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
        &ColumnExpr::Math { column, f } => {
            out.push(MATH);
            push_var(out, u64::from(column));
            out.push(f as u8);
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
        &ColumnExpr::AddInterval {
            column,
            ticks,
            unit,
            months,
            add,
        } => {
            out.push(ADD_INTERVAL);
            push_var(out, u64::from(column));
            push_tag(out, &TICKS, ticks);
            push_tag(out, &UNITS, unit);
            push_var_signed(out, i64::from(months));
            push_var_signed(out, add);
        }
        ColumnExpr::Strftime {
            column,
            ticks,
            format,
        } => {
            out.push(STRFTIME);
            push_var(out, u64::from(*column));
            push_tag(out, &TICKS, *ticks);
            push_str(out, format);
        }
        &ColumnExpr::ByteLength { text } => {
            out.push(BYTE_LENGTH);
            push_var(out, u64::from(text));
        }
        &ColumnExpr::CharLength { text } => {
            out.push(CHAR_LENGTH);
            push_var(out, u64::from(text));
        }
        &ColumnExpr::Fingerprint { text } => {
            out.push(FINGERPRINT);
            push_var(out, u64::from(text));
        }
        &ColumnExpr::FingerprintHigh { low } => {
            out.push(FINGERPRINT_HIGH);
            push_var(out, u64::from(low));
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
                TextMap::SplitPart { separator, part } => {
                    out.push(SPLIT_PART);
                    push_str(out, separator);
                    push_var_signed(out, *part);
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

pub fn decode_computed(cur: &mut &[u8]) -> Result<Computed, Malformed> {
    let id = read_var_u32(cur)?;
    let expr = match read_u8(cur)? {
        ROW_ID => ColumnExpr::RowId,
        CONSTANT => ColumnExpr::Constant(match read_type(cur)? {
            Type::Int => Value::Int(read_var_signed(cur)?),
            Type::Text => Value::Text(read_str(cur)?),
            Type::Float => Value::Float(read_u64(cur)?),
        }),
        ARITH => ColumnExpr::Arith {
            op: read_tag(cur, &ARITH_OPS, "arithmetic operation")?,
            left: read_var_u32(cur)?,
            right: read_var_u32(cur)?,
            of: read_type(cur)?,
        },
        CAST => ColumnExpr::Cast {
            column: read_var_u32(cur)?,
            to: read_tag(cur, &CASTS, "cast")?,
        },
        MATH => ColumnExpr::Math {
            column: read_var_u32(cur)?,
            f: read_tag(cur, &MATH_FNS, "math function")?,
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
                read_tag(cur, &FIELDS, "field of a date")?,
                read_tag(cur, &TICKS, "unit of a date column")?,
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
            field: read_tag(cur, &FIELDS, "field of a date")?,
            from: read_var_u32(cur)?,
            to: read_var_u32(cur)?,
            ticks: [
                read_tag(cur, &TICKS, "unit of a date column")?,
                read_tag(cur, &TICKS, "unit of a date column")?,
            ],
        },
        ADD_INTERVAL => ColumnExpr::AddInterval {
            column: read_var_u32(cur)?,
            ticks: read_tag(cur, &TICKS, "unit of a date column")?,
            unit: read_tag(cur, &UNITS, "unit of an interval")?,
            months: i32::try_from(read_var_signed(cur)?)
                .map_err(|_| Malformed::Invalid("an interval's months past 32 bits"))?,
            add: read_var_signed(cur)?,
        },
        STRFTIME => ColumnExpr::Strftime {
            column: read_var_u32(cur)?,
            ticks: read_tag(cur, &TICKS, "unit of a date column")?,
            format: read_str(cur)?,
        },
        BYTE_LENGTH => ColumnExpr::ByteLength {
            text: read_var_u32(cur)?,
        },
        CHAR_LENGTH => ColumnExpr::CharLength {
            text: read_var_u32(cur)?,
        },
        FINGERPRINT => ColumnExpr::Fingerprint {
            text: read_var_u32(cur)?,
        },
        FINGERPRINT_HIGH => ColumnExpr::FingerprintHigh {
            low: read_var_u32(cur)?,
        },
        MAP_TEXT => ColumnExpr::MapText {
            text: read_var_u32(cur)?,
            map: match read_u8(cur)? {
                REGEXP_REPLACE => TextMap::RegexpReplace {
                    matches: read_tag(cur, &MATCHES, "choice of matches")?,
                    pattern: read_str(cur)?,
                    replacement: read_str(cur)?,
                },
                LOWER => TextMap::Lower,
                UPPER => TextMap::Upper,
                TRIM => TextMap::Trim {
                    ends: read_tag(cur, &ENDS, "choice of ends")?,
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
                SPLIT_PART => TextMap::SplitPart {
                    separator: read_str(cur)?,
                    part: read_var_signed(cur)?,
                },
                AFFIX => TextMap::Affix {
                    before: read_str(cur)?,
                    after: read_str(cur)?,
                },
                tag => return unknown("function of text", tag),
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
        tag => return unknown("computed column", tag),
    };
    Ok(Computed { id, expr })
}
