//! Computed columns on the wire.

use wcol_data::catalog::TimeUnit;

use super::{
    ArithOp, Branch, CastTo, ColumnExpr, Computed, DateField, Ends, Matches, MathFn, PrintedTime,
    TextMap, Ticks, Type, Value,
};
use crate::program::codec::{
    decode_cmp, decode_predicate, encode_cmp, encode_predicate, push_str, push_u64, push_var,
    push_var_signed,
};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed};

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
/// What a [`CAST`] writes: a number's type, or the day of a TIMESTAMP.
#[derive(Clone, Copy)]
enum Cast {
    To(CastTo),
    Day(TimeUnit),
}

const CASTS: [Cast; 10] = [
    Cast::To(CastTo::Int32),
    Cast::To(CastTo::Int64),
    Cast::To(CastTo::Float),
    Cast::Day(TimeUnit::Seconds),
    Cast::Day(TimeUnit::Millis),
    Cast::Day(TimeUnit::Micros),
    Cast::Day(TimeUnit::Nanos),
    Cast::To(CastTo::TryInt32),
    Cast::To(CastTo::TryInt64),
    Cast::To(CastTo::TryFloat),
];
/// The casts after [`CASTS`], each followed by a count of digits.
const DIGIT_CASTS: [fn(u8) -> CastTo; 3] = [CastTo::Digits, CastTo::TryDigits, CastTo::Shortened];
/// The most digits an integer is sure to have room for.
const MAX_DIGITS: u8 = 18;
const FIELDS: [DateField; 14] = [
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
    DateField::MonthNumber,
    DateField::QuarterNumber,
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
const MD5: u8 = 10;

fn read_type(cur: &mut Cursor<'_>) -> Result<Type, Malformed> {
    match cur.u8()? {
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

// Each value's place in the table above that it is read from.

fn arith_tag(op: ArithOp) -> u8 {
    match op {
        ArithOp::Add => 0,
        ArithOp::Sub => 1,
        ArithOp::Mul => 2,
        ArithOp::Div => 3,
        ArithOp::Rem => 4,
        ArithOp::Pow => 5,
    }
}

fn math_tag(f: MathFn) -> u8 {
    match f {
        MathFn::Floor => 0,
        MathFn::Sqrt => 1,
        MathFn::Ln => 2,
        MathFn::Log10 => 3,
        MathFn::Exp => 4,
    }
}

fn read_cast(cur: &mut Cursor<'_>) -> Result<Cast, Malformed> {
    let tag = cur.u8()?;
    if let Some(&cast) = CASTS.get(usize::from(tag)) {
        return Ok(cast);
    }
    let Some(cast) = DIGIT_CASTS.get(usize::from(tag) - CASTS.len()) else {
        return unknown("cast", tag);
    };
    match cur.u8()? {
        digits @ 0..=MAX_DIGITS => Ok(Cast::To(cast(digits))),
        digits => unknown("count of digits", digits),
    }
}

fn push_cast(out: &mut Vec<u8>, cast: Cast) {
    out.push(cast_tag(cast));
    if let Cast::To(
        CastTo::Digits(digits) | CastTo::TryDigits(digits) | CastTo::Shortened(digits),
    ) = cast
    {
        out.push(digits);
    }
}

fn cast_tag(cast: Cast) -> u8 {
    match cast {
        Cast::To(CastTo::Int32) => 0,
        Cast::To(CastTo::Int64) => 1,
        Cast::To(CastTo::Float) => 2,
        Cast::Day(unit) => 3 + unit_tag(unit),
        Cast::To(CastTo::TryInt32) => 7,
        Cast::To(CastTo::TryInt64) => 8,
        Cast::To(CastTo::TryFloat) => 9,
        Cast::To(CastTo::Digits(_)) => 10,
        Cast::To(CastTo::TryDigits(_)) => 11,
        Cast::To(CastTo::Shortened(_)) => 12,
    }
}

fn field_tag(field: DateField) -> u8 {
    match field {
        DateField::Year => 0,
        DateField::Month => 1,
        DateField::Day => 2,
        DateField::Hour => 3,
        DateField::Minute => 4,
        DateField::Second => 5,
        DateField::Week => 6,
        DateField::Quarter => 7,
        DateField::DayOfWeek => 8,
        DateField::IsoDayOfWeek => 9,
        DateField::DayOfYear => 10,
        DateField::Millisecond => 11,
        DateField::MonthNumber => 12,
        DateField::QuarterNumber => 13,
    }
}

fn matches_tag(matches: Matches) -> u8 {
    match matches {
        Matches::First => 0,
        Matches::All => 1,
    }
}

fn ends_tag(ends: Ends) -> u8 {
    match ends {
        Ends::Both => 0,
        Ends::Start => 1,
        Ends::End => 2,
    }
}

fn ticks_tag(ticks: Ticks) -> u8 {
    match ticks {
        Ticks::Days => 0,
        Ticks::Of(unit) => 1 + unit_tag(unit),
    }
}

fn unit_tag(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Seconds => 0,
        TimeUnit::Millis => 1,
        TimeUnit::Micros => 2,
        TimeUnit::Nanos => 3,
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

pub fn encode_computed(computed: &Computed, out: &mut Vec<u8>) {
    push_var(out, u64::from(computed.id));
    match &computed.expr {
        ColumnExpr::RowId => out.push(ROW_ID),
        ColumnExpr::Place { .. } | ColumnExpr::Found { .. } => {
            unreachable!("a program that looks rows up is opened as planned")
        }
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
            out.push(arith_tag(op));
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
            out.push(math_tag(f));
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
            out.push(field_tag(field));
            out.push(ticks_tag(ticks));
        }
        &ColumnExpr::DateSub {
            field,
            from,
            to,
            ticks,
        } => {
            out.push(DATE_SUB);
            out.push(field_tag(field));
            push_var(out, u64::from(from));
            push_var(out, u64::from(to));
            for ticks in ticks {
                out.push(ticks_tag(ticks));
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
            out.push(ticks_tag(ticks));
            out.push(unit_tag(unit));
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
            out.push(ticks_tag(*ticks));
            push_str(out, format);
        }
        &ColumnExpr::Printed { column, print } => {
            let (ticks, utc) = match print {
                PrintedTime::Date => (Ticks::Days, false),
                PrintedTime::Timestamp { unit, utc } => (Ticks::Of(unit), utc),
            };
            out.push(PRINTED);
            push_var(out, u64::from(column));
            out.extend([ticks_tag(ticks), u8::from(utc)]);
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
                    out.push(matches_tag(*matches));
                    push_str(out, pattern);
                    push_str(out, replacement);
                }
                TextMap::Lower => out.push(LOWER),
                TextMap::Upper => out.push(UPPER),
                TextMap::Md5 => out.push(MD5),
                TextMap::Trim { ends, of } => {
                    out.push(TRIM);
                    out.push(ends_tag(*ends));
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
            op: cur.tag(&ARITH_OPS, "arithmetic operation")?,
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
            f: cur.tag(&MATH_FNS, "math function")?,
        },
        ROUND => ColumnExpr::Round {
            column: cur.var_u32()?,
            places: cur.var_u32()? as i32,
        },
        COMPARE => ColumnExpr::Compare {
            op: decode_cmp(cur)?,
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
            let (column, field, ticks) = (
                cur.var_u32()?,
                cur.tag(&FIELDS, "field of a date")?,
                cur.tag(&TICKS, "unit of a date column")?,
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
            field: cur.tag(&FIELDS, "field of a date")?,
            from: cur.var_u32()?,
            to: cur.var_u32()?,
            ticks: [
                cur.tag(&TICKS, "unit of a date column")?,
                cur.tag(&TICKS, "unit of a date column")?,
            ],
        },
        ADD_INTERVAL => ColumnExpr::AddInterval {
            column: cur.var_u32()?,
            ticks: cur.tag(&TICKS, "unit of a date column")?,
            unit: cur.tag(&UNITS, "unit of an interval")?,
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
            ticks: cur.tag(&TICKS, "unit of a date column")?,
            format: cur.text()?,
        },
        PRINTED => ColumnExpr::Printed {
            column: cur.var_u32()?,
            print: match (cur.tag(&TICKS, "unit of a date column")?, cur.u8()?) {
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
                    matches: cur.tag(&MATCHES, "choice of matches")?,
                    pattern: cur.text()?,
                    replacement: cur.text()?,
                },
                LOWER => TextMap::Lower,
                MD5 => TextMap::Md5,
                UPPER => TextMap::Upper,
                TRIM => TextMap::Trim {
                    ends: cur.tag(&ENDS, "choice of ends")?,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A value is written as the place it is read from.
    #[test]
    fn each_tag_is_its_values_place_in_its_table() {
        fn places<T: Copy>(all: &[T], tag: fn(T) -> u8) {
            let tags: Vec<u8> = all.iter().map(|&value| tag(value)).collect();
            assert_eq!(tags, (0..all.len() as u8).collect::<Vec<_>>());
        }
        places(&ARITH_OPS, arith_tag);
        places(&MATH_FNS, math_tag);
        places(&CASTS, cast_tag);
        places(&FIELDS, field_tag);
        places(&MATCHES, matches_tag);
        places(&ENDS, ends_tag);
        places(&TICKS, ticks_tag);
        places(&UNITS, unit_tag);
    }
}
