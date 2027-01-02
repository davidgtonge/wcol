//! Computed columns on the wire.

use wcol_data::catalog::TimeUnit;

use super::{
    ArithOp, Branch, CastTo, ColumnExpr, Computed, DateField, Ends, Matches, MathFn, PrintedTime,
    TextMap, Ticks, Type, Value,
};
use crate::program::codec::{
    decode_predicate, encode_predicate, push_cmp, push_option, push_str, push_u64, push_var,
    push_var_ids, push_var_list, push_var_signed, read_cmp,
};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed};
use crate::program::tagged;

const ROW_ID: u8 = 0;
const CONSTANT: u8 = 1;
const ARITH: u8 = 2;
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
const PRINTED: u8 = 22;
const ADD_DAYS: u8 = 23;
const LIKE: u8 = 24;

const REGEXP_REPLACE: u8 = 0;
const LOWER: u8 = 1;
const UPPER: u8 = 2;
const TRIM: u8 = 3;
const REPLACE: u8 = 4;
const SUBSTRING: u8 = 5;
const AFFIX: u8 = 6;
const SPLIT_PART: u8 = 9;
const MD5: u8 = 10;

tagged!(push_type, read_type: Type, "type of value" {
    0 => Type::Int,
    1 => Type::Text,
    2 => Type::Float,
});
tagged!(push_arith, read_arith: ArithOp, "arithmetic operation" {
    0 => ArithOp::Add,
    1 => ArithOp::Sub,
    2 => ArithOp::Mul,
    3 => ArithOp::Div,
    4 => ArithOp::Rem,
    5 => ArithOp::Pow,
});
tagged!(push_math, read_math: MathFn, "math function" {
    0 => MathFn::Floor,
    1 => MathFn::Sqrt,
    2 => MathFn::Ln,
    3 => MathFn::Log10,
    4 => MathFn::Exp,
});
tagged!(push_field, read_field: DateField, "field of a date" {
    0 => DateField::Year,
    1 => DateField::Month,
    2 => DateField::Day,
    3 => DateField::Hour,
    4 => DateField::Minute,
    5 => DateField::Second,
    6 => DateField::Week,
    7 => DateField::Quarter,
    8 => DateField::DayOfWeek,
    9 => DateField::IsoDayOfWeek,
    10 => DateField::DayOfYear,
    11 => DateField::Millisecond,
    12 => DateField::MonthNumber,
    13 => DateField::QuarterNumber,
});
tagged!(push_matches, read_matches: Matches, "choice of matches" {
    0 => Matches::First,
    1 => Matches::All,
});
tagged!(push_ends, read_ends: Ends, "choice of ends" {
    0 => Ends::Both,
    1 => Ends::Start,
    2 => Ends::End,
});
tagged!(push_ticks, read_ticks: Ticks, "unit of a date column" {
    0 => Ticks::Days,
    1 => Ticks::Of(TimeUnit::Seconds),
    2 => Ticks::Of(TimeUnit::Millis),
    3 => Ticks::Of(TimeUnit::Micros),
    4 => Ticks::Of(TimeUnit::Nanos),
});
tagged!(push_unit, read_unit: TimeUnit, "unit of an interval" {
    0 => TimeUnit::Seconds,
    1 => TimeUnit::Millis,
    2 => TimeUnit::Micros,
    3 => TimeUnit::Nanos,
});

/// What a [`CAST`] writes: a number's type, or the day of a TIMESTAMP.
enum Cast {
    To(CastTo),
    Day(TimeUnit),
}

/// The most digits an integer is sure to have room for.
const MAX_DIGITS: u8 = 18;

/// A cast's tag, then its count of digits if it has one.
fn push_cast(out: &mut Vec<u8>, cast: Cast) {
    let (tag, digits) = match cast {
        Cast::To(CastTo::Int32) => (0, None),
        Cast::To(CastTo::Int64) => (1, None),
        Cast::To(CastTo::Float) => (2, None),
        Cast::Day(TimeUnit::Seconds) => (3, None),
        Cast::Day(TimeUnit::Millis) => (4, None),
        Cast::Day(TimeUnit::Micros) => (5, None),
        Cast::Day(TimeUnit::Nanos) => (6, None),
        Cast::To(CastTo::TryInt32) => (7, None),
        Cast::To(CastTo::TryInt64) => (8, None),
        Cast::To(CastTo::TryFloat) => (9, None),
        Cast::To(CastTo::Digits(digits)) => (10, Some(digits)),
        Cast::To(CastTo::TryDigits(digits)) => (11, Some(digits)),
        Cast::To(CastTo::Shortened(digits)) => (12, Some(digits)),
    };
    out.push(tag);
    out.extend(digits);
}

fn read_cast(cur: &mut Cursor<'_>) -> Result<Cast, Malformed> {
    Ok(match cur.u8()? {
        0 => Cast::To(CastTo::Int32),
        1 => Cast::To(CastTo::Int64),
        2 => Cast::To(CastTo::Float),
        3 => Cast::Day(TimeUnit::Seconds),
        4 => Cast::Day(TimeUnit::Millis),
        5 => Cast::Day(TimeUnit::Micros),
        6 => Cast::Day(TimeUnit::Nanos),
        7 => Cast::To(CastTo::TryInt32),
        8 => Cast::To(CastTo::TryInt64),
        9 => Cast::To(CastTo::TryFloat),
        10 => Cast::To(CastTo::Digits(read_digits(cur)?)),
        11 => Cast::To(CastTo::TryDigits(read_digits(cur)?)),
        12 => Cast::To(CastTo::Shortened(read_digits(cur)?)),
        tag => return unknown("cast", tag),
    })
}

fn read_digits(cur: &mut Cursor<'_>) -> Result<u8, Malformed> {
    match cur.u8()? {
        digits @ 0..=MAX_DIGITS => Ok(digits),
        digits => unknown("count of digits", digits),
    }
}

pub fn encode_computed(computed: &Computed, out: &mut Vec<u8>) {
    push_var(out, u64::from(computed.id));
    match &computed.expr {
        ColumnExpr::RowId => out.push(ROW_ID),
        ColumnExpr::Place { .. } | ColumnExpr::Found { .. } => {
            unreachable!("a program that looks rows up is opened as planned")
        }
        ColumnExpr::Constant(Value::Int(value)) => {
            out.push(CONSTANT);
            push_type(out, Type::Int);
            push_var_signed(out, *value);
        }
        ColumnExpr::Constant(Value::Float(bits)) => {
            out.push(CONSTANT);
            push_type(out, Type::Float);
            push_u64(out, *bits);
        }
        ColumnExpr::Constant(Value::Text(text)) => {
            out.push(CONSTANT);
            push_type(out, Type::Text);
            push_str(out, text);
        }
        &ColumnExpr::Arith {
            op,
            left,
            right,
            of,
        } => {
            out.push(ARITH);
            push_arith(out, op);
            push_var(out, u64::from(left));
            push_var(out, u64::from(right));
            push_type(out, of);
        }
        &ColumnExpr::Cast { column, to } => {
            out.push(CAST);
            push_var(out, u64::from(column));
            push_cast(out, Cast::To(to));
        }
        &ColumnExpr::Day { column, unit } => {
            out.push(CAST);
            push_var(out, u64::from(column));
            push_cast(out, Cast::Day(unit));
        }
        &ColumnExpr::Math { column, f } => {
            out.push(MATH);
            push_var(out, u64::from(column));
            push_math(out, f);
        }
        &ColumnExpr::Round { column, places } => {
            out.push(ROUND);
            push_var(out, u64::from(column));
            push_var(out, u64::from(places as u32));
        }
        &ColumnExpr::Compare { op, left, right } => {
            out.push(COMPARE);
            push_cmp(out, op);
            push_var(out, u64::from(left));
            push_var(out, u64::from(right));
        }
        &ColumnExpr::Like { text, pattern } => {
            out.push(LIKE);
            push_var(out, u64::from(text));
            push_var(out, u64::from(pattern));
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
            push_field(out, field);
            push_ticks(out, ticks);
        }
        &ColumnExpr::DateSub {
            field,
            from,
            to,
            ticks,
        } => {
            out.push(DATE_SUB);
            push_field(out, field);
            push_var(out, u64::from(from));
            push_var(out, u64::from(to));
            for ticks in ticks {
                push_ticks(out, ticks);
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
            push_ticks(out, ticks);
            push_unit(out, unit);
            push_var_signed(out, i64::from(months));
            push_var_signed(out, add);
        }
        &ColumnExpr::AddDays { column, days } => {
            out.push(ADD_DAYS);
            push_var(out, u64::from(column));
            push_var(out, u64::from(days));
        }
        ColumnExpr::Strftime {
            column,
            ticks,
            format,
        } => {
            out.push(STRFTIME);
            push_var(out, u64::from(*column));
            push_ticks(out, *ticks);
            push_str(out, format);
        }
        &ColumnExpr::Printed { column, print } => {
            let (ticks, utc) = match print {
                PrintedTime::Date => (Ticks::Days, false),
                PrintedTime::Timestamp { unit, utc } => (Ticks::Of(unit), utc),
            };
            out.push(PRINTED);
            push_var(out, u64::from(column));
            push_ticks(out, ticks);
            out.push(u8::from(utc));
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
                    push_matches(out, *matches);
                    push_str(out, pattern);
                    push_str(out, replacement);
                }
                TextMap::Lower => out.push(LOWER),
                TextMap::Upper => out.push(UPPER),
                TextMap::Md5 => out.push(MD5),
                TextMap::Trim { ends, of } => {
                    out.push(TRIM);
                    push_ends(out, *ends);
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
                    push_option(out, length.map(u64::from), push_var);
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
            push_var_ids(out, parts);
        }
        ColumnExpr::Case {
            branches,
            otherwise,
            of,
        } => {
            out.push(CASE);
            push_type(out, *of);
            push_var_list(out, branches, |branch, out| {
                push_var_list(out, &branch.when, encode_predicate);
                push_var(out, u64::from(branch.then));
            });
            push_option(out, otherwise.map(u64::from), push_var);
        }
    }
}

pub fn decode_computed(cur: &mut Cursor<'_>) -> Result<Computed, Malformed> {
    let id = cur.var_u32()?;
    let expr = match cur.u8()? {
        ROW_ID => ColumnExpr::RowId,
        CONSTANT => ColumnExpr::Constant(match read_type(cur)? {
            Type::Int => Value::Int(cur.var_signed()?),
            Type::Text => Value::Text(cur.text()?),
            Type::Float => Value::Float(cur.u64()?),
        }),
        ARITH => ColumnExpr::Arith {
            op: read_arith(cur)?,
            left: cur.var_u32()?,
            right: cur.var_u32()?,
            of: read_type(cur)?,
        },
        CAST => {
            let column = cur.var_u32()?;
            match read_cast(cur)? {
                Cast::To(to) => ColumnExpr::Cast { column, to },
                Cast::Day(unit) => ColumnExpr::Day { column, unit },
            }
        }
        MATH => ColumnExpr::Math {
            column: cur.var_u32()?,
            f: read_math(cur)?,
        },
        ROUND => ColumnExpr::Round {
            column: cur.var_u32()?,
            places: cur.var_u32()? as i32,
        },
        COMPARE => ColumnExpr::Compare {
            op: read_cmp(cur)?,
            left: cur.var_u32()?,
            right: cur.var_u32()?,
        },
        LIKE => ColumnExpr::Like {
            text: cur.var_u32()?,
            pattern: cur.var_u32()?,
        },
        MINUTE_OF_HOUR => ColumnExpr::MinuteOfHour {
            seconds: cur.var_u32()?,
        },
        tag @ (DATE_PART | DATE_TRUNC) => {
            let (column, field, ticks) = (cur.var_u32()?, read_field(cur)?, read_ticks(cur)?);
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
            field: read_field(cur)?,
            from: cur.var_u32()?,
            to: cur.var_u32()?,
            ticks: [read_ticks(cur)?, read_ticks(cur)?],
        },
        ADD_INTERVAL => ColumnExpr::AddInterval {
            column: cur.var_u32()?,
            ticks: read_ticks(cur)?,
            unit: read_unit(cur)?,
            months: i32::try_from(cur.var_signed()?)
                .map_err(|_| Malformed::Invalid("an interval's months past 32 bits"))?,
            add: cur.var_signed()?,
        },
        ADD_DAYS => ColumnExpr::AddDays {
            column: cur.var_u32()?,
            days: cur.var_u32()?,
        },
        STRFTIME => ColumnExpr::Strftime {
            column: cur.var_u32()?,
            ticks: read_ticks(cur)?,
            format: cur.text()?,
        },
        PRINTED => ColumnExpr::Printed {
            column: cur.var_u32()?,
            print: match (read_ticks(cur)?, cur.u8()?) {
                (Ticks::Days, 0) => PrintedTime::Date,
                (Ticks::Of(unit), utc @ (0 | 1)) => PrintedTime::Timestamp {
                    unit,
                    utc: utc == 1,
                },
                _ => return Err(Malformed::Invalid("a date or time that has no text")),
            },
        },
        BYTE_LENGTH => ColumnExpr::ByteLength {
            text: cur.var_u32()?,
        },
        CHAR_LENGTH => ColumnExpr::CharLength {
            text: cur.var_u32()?,
        },
        FINGERPRINT => ColumnExpr::Fingerprint {
            text: cur.var_u32()?,
        },
        FINGERPRINT_HIGH => ColumnExpr::FingerprintHigh {
            low: cur.var_u32()?,
        },
        MAP_TEXT => ColumnExpr::MapText {
            text: cur.var_u32()?,
            map: match cur.u8()? {
                REGEXP_REPLACE => TextMap::RegexpReplace {
                    matches: read_matches(cur)?,
                    pattern: cur.text()?,
                    replacement: cur.text()?,
                },
                LOWER => TextMap::Lower,
                MD5 => TextMap::Md5,
                UPPER => TextMap::Upper,
                TRIM => TextMap::Trim {
                    ends: read_ends(cur)?,
                    of: cur.text()?,
                },
                REPLACE => TextMap::Replace {
                    from: cur.text()?,
                    to: cur.text()?,
                },
                SUBSTRING => TextMap::Substring {
                    start: cur.var_u32()?,
                    length: cur.option("option's flag", Cursor::var_u32)?,
                },
                SPLIT_PART => TextMap::SplitPart {
                    separator: cur.text()?,
                    part: cur.var_signed()?,
                },
                AFFIX => TextMap::Affix {
                    before: cur.text()?,
                    after: cur.text()?,
                },
                tag => return unknown("function of text", tag),
            },
        },
        CONCAT => ColumnExpr::Concat {
            parts: cur.var_list(Cursor::var_u32)?,
        },
        CASE => {
            let of = read_type(cur)?;
            let branch = |cur: &mut Cursor<'_>| {
                Ok(Branch {
                    when: cur.var_list(decode_predicate)?,
                    then: cur.var_u32()?,
                })
            };
            ColumnExpr::Case {
                branches: cur.var_list(branch)?,
                otherwise: cur.option("option's flag", Cursor::var_u32)?,
                of,
            }
        }
        tag => return unknown("computed column", tag),
    };
    Ok(Computed { id, expr })
}
