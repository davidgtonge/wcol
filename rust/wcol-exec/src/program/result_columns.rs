//! A result's columns, as the planner names them for a root: which row column holds each, and
//! how its values print ([`Print`]). Every sink reads them: the JSON writer, the typed rows of
//! the Node.js and Python packages, and Arrow.

use wcol_data::catalog::TimeUnit;

use super::codec::{push_str, push_u32};
use super::cursor::Cursor;
use super::error::{unknown, Malformed, ProgramKind, WireError};

/// One result column: its name, the row column id that holds it, and how its values print.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultColumn {
    pub name: String,
    pub column: u32,
    pub print: Print,
}

/// How a result column's values print: as they are, or as the logical type of the column they
/// come from says. Values outside JSON's types print as strings, as DuckDB casts them to text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Print {
    /// Integers, floats and text as they are.
    Plain,
    /// An integer counting units of 10^-scale, with its digits exact: a number while the
    /// integer is within ±(2^53 − 1), as plain integers are, else a string.
    Decimal { scale: u8 },
    /// Days since 1970-01-01, as `"YYYY-MM-DD"`, and a year before 1 as DuckDB prints it,
    /// `"0001-12-31 (BC)"`.
    Date,
    /// Time since midnight in its unit, as `"HH:MM:SS"` and any fraction of a second; one
    /// adjusted to UTC (`utc`) with `+00` after it. A time outside a day is the file's error.
    Time { unit: TimeUnit, utc: bool },
    /// Time since 1970-01-01 00:00 in its unit, as `"YYYY-MM-DD HH:MM:SS"` and any fraction
    /// of a second; an instant (`utc`) with `+00` after it.
    Timestamp { unit: TimeUnit, utc: bool },
    /// 16 bytes, as lower-case hex digits in groups of 8, 4, 4, 4 and 12.
    Uuid,
    /// A truth, 1 or 0, as that number.
    Boolean,
}

impl Print {
    /// Whether what prints is the number or text stored, a truth its 1 or 0.
    pub fn is_stored(self) -> bool {
        matches!(self, Self::Plain | Self::Boolean)
    }
}

/// A print as two bytes: a tag, then a decimal's scale or a time's digits of a second.
fn push_print(out: &mut Vec<u8>, print: Print) {
    out.extend_from_slice(&match print {
        Print::Plain => [0, 0],
        Print::Decimal { scale } => [1, scale],
        Print::Date => [2, 0],
        Print::Time { unit, utc: false } => [3, unit.digits()],
        Print::Timestamp { unit, utc: false } => [4, unit.digits()],
        Print::Timestamp { unit, utc: true } => [5, unit.digits()],
        Print::Uuid => [6, 0],
        Print::Time { unit, utc: true } => [7, unit.digits()],
        Print::Boolean => [8, 0],
    });
}

fn read_print(cur: &mut Cursor<'_>) -> Result<Print, Malformed> {
    let (tag, value) = (cur.u8()?, cur.u8()?);
    let unit =
        || TimeUnit::of_digits(value).ok_or(Malformed::Invalid("a time's digits are 3, 6 or 9"));
    Ok(match (tag, value) {
        (0, 0) => Print::Plain,
        (1, scale) => Print::Decimal { scale },
        (2, 0) => Print::Date,
        (3 | 7, _) => Print::Time {
            unit: unit()?,
            utc: tag == 7,
        },
        (4 | 5, _) => Print::Timestamp {
            unit: unit()?,
            utc: tag == 5,
        },
        (6, 0) => Print::Uuid,
        (8, 0) => Print::Boolean,
        _ => return unknown("way to print a value", tag),
    })
}

pub fn encode_result_columns(columns: &[ResultColumn]) -> Vec<u8> {
    let mut out = Vec::new();
    push_result_columns(&mut out, columns);
    out
}

pub(crate) fn push_result_columns(out: &mut Vec<u8>, columns: &[ResultColumn]) {
    push_u32(out, columns.len() as u32);
    for column in columns {
        push_str(out, &column.name);
        push_u32(out, column.column);
        push_print(out, column.print);
    }
}

pub fn decode_result_columns(bytes: &[u8]) -> Result<Vec<ResultColumn>, WireError> {
    let malformed = |why| ProgramKind::ResultColumns.malformed(why);
    let mut cur = Cursor::new(bytes);
    let columns = read_result_columns(&mut cur).map_err(malformed)?;
    cur.end().map_err(malformed)?;
    Ok(columns)
}

pub(crate) fn read_result_columns(cur: &mut Cursor<'_>) -> Result<Vec<ResultColumn>, Malformed> {
    cur.list(|cur| {
        Ok(ResultColumn {
            name: cur.text()?,
            column: cur.u32()?,
            print: read_print(cur)?,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::error::tests::assert_refuses_damage;

    #[test]
    fn result_columns_round_trip() {
        let prints = [
            Print::Plain,
            Print::Decimal { scale: 18 },
            Print::Date,
            Print::Time {
                unit: TimeUnit::Nanos,
                utc: false,
            },
            Print::Time {
                unit: TimeUnit::Millis,
                utc: true,
            },
            Print::Timestamp {
                unit: TimeUnit::Millis,
                utc: false,
            },
            Print::Timestamp {
                unit: TimeUnit::Micros,
                utc: true,
            },
            Print::Uuid,
            Print::Boolean,
        ];
        let columns: Vec<_> = (0..)
            .zip(prints)
            .map(|(column, print)| ResultColumn {
                name: "count_star()".into(),
                column,
                print,
            })
            .collect();
        let mut wire = encode_result_columns(&columns);
        assert_eq!(decode_result_columns(&wire).unwrap(), columns);
        assert_refuses_damage("result columns", &wire, |bytes| {
            Ok(decode_result_columns(bytes)?)
        });
        // A time's digits of a second are 3, 6 or 9.
        let instant = [6, 0, 0, 0, 5, 6];
        let at = wire.windows(6).position(|w| w == instant).unwrap();
        wire[at + 5] = 7;
        assert!(decode_result_columns(&wire).is_err());
    }
}
