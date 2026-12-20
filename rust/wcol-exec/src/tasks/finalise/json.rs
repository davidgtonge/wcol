//! Client JSON: the finaliser's other output, beside Parquet (`tail.rs`). The coordinator
//! build alone links it. A root on the coordinator's slot writes it as its sink, as its rows
//! arrive ([`JsonSink`]). A root on a node sends row frames instead, and the coordinator prints
//! them through the same writer ([`rows_json`]), decoding them as every row-frame reader does
//! ([`RowBatchWcsIngress`]). The planner names the columns and says how each prints
//! ([`ResultColumn`]); the graph has already sorted and limited the rows.

use std::collections::VecDeque;
use std::fmt::Write;

use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{utf8_span, Entry, OwnedWcolBatch, RowBatchWcsIngress, WcolColumn};

use crate::program::codec::{
    push_str, push_u32, read_list, read_str, read_u32, read_u8, LogicalWireError,
};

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
    /// integer is within ±(2^53 − 1), as plain integers are, else a string. A float (an
    /// average) is divided by 10^scale.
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
    });
}

fn read_print(bytes: &mut &[u8]) -> Result<Print, LogicalWireError> {
    let (tag, value) = (read_u8(bytes)?, read_u8(bytes)?);
    let unit = || TimeUnit::of_digits(value).ok_or(LogicalWireError::UnknownTag);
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
        _ => return Err(LogicalWireError::UnknownTag),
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

pub fn decode_result_columns(mut bytes: &[u8]) -> Result<Vec<ResultColumn>, LogicalWireError> {
    let columns = read_result_columns(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(LogicalWireError::UnknownTag);
    }
    Ok(columns)
}

pub(crate) fn read_result_columns(
    bytes: &mut &[u8],
) -> Result<Vec<ResultColumn>, LogicalWireError> {
    read_list(bytes, |bytes| {
        Ok(ResultColumn {
            name: read_str(bytes)?,
            column: read_u32(bytes)?,
            print: read_print(bytes)?,
        })
    })
}

/// `{"columns":[..],"rows":[[..],..]}`, written as rows arrive. With a row cap above zero, at
/// most that many rows print, and a body with rows past it ends `"truncated":true`.
struct JsonRows {
    columns: Vec<ResultColumn>,
    /// Rows still to print.
    left: usize,
    first: bool,
    /// A row arrived past the cap: nothing more prints.
    truncated: bool,
}

impl JsonRows {
    /// The writer of `columns`' rows, its header written to `out`.
    fn open(columns: Vec<ResultColumn>, row_cap: u32, out: &mut String) -> Self {
        out.push_str("{\"columns\":[");
        for (index, column) in columns.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            write_json_string(out, column.name.as_bytes());
        }
        out.push_str("],\"rows\":[");
        let left = match row_cap {
            0 => usize::MAX,
            cap => cap as usize,
        };
        Self {
            columns,
            left,
            first: true,
            truncated: false,
        }
    }

    /// Write `batch`'s selected rows from row `from` to `out`, up to the cap, until `out` holds
    /// `budget` bytes: the row to resume at, or the batch's row count once it is done.
    fn write(
        &mut self,
        batch: &OwnedWcolBatch,
        from: usize,
        out: &mut String,
        budget: usize,
    ) -> WcolResult<usize> {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        if self.truncated {
            return Ok(view.row_count);
        }
        let cells = self
            .columns
            .iter()
            .map(|result| {
                view.columns
                    .iter()
                    .find(|column| column.column() == result.column)
                    .map(|column| (column, result.print))
                    .ok_or_else(|| format!("rows have no column {}", result.column))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let mask = batch.effective_selection_mask();
        for row in (from..view.row_count).filter(|&row| mask.is_selected(row)) {
            if self.left == 0 {
                self.truncated = true;
                return Ok(view.row_count);
            }
            if out.len() >= budget {
                return Ok(row);
            }
            self.left -= 1;
            if !self.first {
                out.push(',');
            }
            self.first = false;
            out.push('[');
            for (index, (column, print)) in cells.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_cell(out, column, row, *print)?;
            }
            out.push(']');
        }
        Ok(view.row_count)
    }

    /// The rows have all arrived: close the body in `out`.
    fn end(&self, out: &mut String) {
        out.push(']');
        if self.truncated {
            out.push_str(",\"truncated\":true");
        }
        out.push('}');
    }
}

/// A root's client JSON, printed as the host drains it: each write prints the staged rows that
/// fill the room it is given, as the row-frame egress encodes a frame per write, so neither the
/// whole body nor its frames are ever held.
pub(crate) struct JsonSink {
    rows: JsonRows,
    /// Batches pushed and not yet printed, each with the row to resume at.
    staged: VecDeque<(OwnedWcolBatch, usize)>,
    /// Printed, and sent up to `sent`.
    text: String,
    sent: usize,
    ended: bool,
    closed: bool,
}

impl JsonSink {
    /// The JSON of `columns`, at most `row_cap` rows (0: no cap).
    pub(crate) fn new(columns: Vec<ResultColumn>, row_cap: u32) -> Self {
        let mut text = String::new();
        let rows = JsonRows::open(columns, row_cap, &mut text);
        Self {
            rows,
            staged: VecDeque::new(),
            text,
            sent: 0,
            ended: false,
            closed: false,
        }
    }

    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) {
        if !self.rows.truncated {
            self.staged.push_back((batch, 0));
        }
    }

    pub(crate) fn end(&mut self) {
        self.ended = true;
    }

    /// Whether bytes are still to go, the body's close among them.
    pub(crate) fn pending(&self) -> bool {
        self.sent < self.text.len() || !self.staged.is_empty() || (self.ended && !self.closed)
    }

    /// Send what fits in `out`, printing more once what was printed has gone: how many bytes.
    pub(crate) fn write(&mut self, out: &mut [u8]) -> WcolResult<usize> {
        if self.sent == self.text.len() {
            self.text.clear();
            self.sent = 0;
            self.print(out.len())?;
        }
        let n = (self.text.len() - self.sent).min(out.len());
        out[..n].copy_from_slice(&self.text.as_bytes()[self.sent..self.sent + n]);
        self.sent += n;
        Ok(n)
    }

    /// Print staged rows until `text` holds `budget` bytes, then the body's close once the
    /// rows have all arrived and printed.
    fn print(&mut self, budget: usize) -> WcolResult<()> {
        while self.text.len() < budget {
            let Some((batch, from)) = self.staged.front_mut() else {
                if self.ended && !self.closed {
                    self.rows.end(&mut self.text);
                    self.closed = true;
                }
                return Ok(());
            };
            *from = self.rows.write(batch, *from, &mut self.text, budget)?;
            if *from == batch.row_count() {
                self.staged.pop_front();
            }
        }
        Ok(())
    }
}

/// Row frames decode this many bytes at a time, so only the batches one chunk completes are
/// held, however many rows the root sent.
const FEED_BYTES: usize = 64 * 1024;

/// The client JSON of `wcs`, a root's WCS1 row frames, which must end: a root on a node, or a
/// footer answer.
pub fn rows_json(columns: &[ResultColumn], wcs: &[u8], row_cap: u32) -> WcolResult<String> {
    let mut out = String::new();
    let mut json = JsonRows::open(columns.to_vec(), row_cap, &mut out);
    let mut ingress = RowBatchWcsIngress::new();
    for chunk in wcs.chunks(FEED_BYTES) {
        // The frames' decoder classes what it meets: rows cut off by a lost producer are retryable.
        ingress.feed(chunk)?;
        for batch in ingress.take_batches() {
            json.write(&batch, 0, &mut out, usize::MAX)?;
        }
        if json.truncated {
            break;
        }
    }
    if !json.truncated {
        ingress.finish_feed()?;
    }
    json.end(&mut out);
    Ok(out)
}

fn write_cell(
    out: &mut String,
    column: &WcolColumn<'_>,
    row: usize,
    print: Print,
) -> WcolResult<()> {
    match cell(column, row)? {
        None => out.push_str("null"),
        Some(value) => write_value(out, value, print)?,
    }
    Ok(())
}

/// The entry `column` holds at `row`, as stored: `None` for NULL.
pub fn cell<'c>(column: &WcolColumn<'c>, row: usize) -> WcolResult<Option<Entry<'c>>> {
    Ok(match column {
        WcolColumn::I64 { values, nulls, .. } => {
            (nulls[row] != 0).then(|| Entry::Int(values.get(row)))
        }
        WcolColumn::F64 { values, nulls, .. } => {
            (nulls[row] != 0).then(|| Entry::Float(values.get(row)))
        }
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } => (nulls[row] != 0).then(|| Entry::Bytes(utf8_span(offsets, *lengths, bytes, row))),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => match nulls[row] {
            0 => None,
            _ => {
                let id = ids[row] as usize;
                let entry = dictionary.as_entries().get(id);
                Some(entry.ok_or_else(|| format!("dictionary id {id} is out of range"))?)
            }
        },
    })
}

/// One value, printed as `print` says.
fn write_value(out: &mut String, value: Entry<'_>, print: Print) -> WcolResult<()> {
    match (print, value) {
        (Print::Plain, Entry::Int(value)) => write_i64(out, value),
        (Print::Plain, Entry::Float(value)) => write_f64(out, value),
        (Print::Plain, Entry::Bytes(bytes)) => write_json_string(out, bytes),
        (Print::Decimal { scale }, Entry::Int(value)) => {
            let quoted = !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&value);
            write_decimal(out, value < 0, &value.unsigned_abs(), scale, quoted);
        }
        (Print::Decimal { scale }, Entry::Float(value)) => {
            write_f64(out, value / 10f64.powi(i32::from(scale)));
        }
        // A SUM past `i64`, as the finaliser prints it: an integer's decimal text.
        (Print::Decimal { scale }, Entry::Bytes(text)) => {
            let (negative, digits) = match text.strip_prefix(b"-") {
                Some(digits) => (true, digits),
                None => (false, text),
            };
            if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                return Err(format!("{value:?} is not an integer's digits").into());
            }
            // Only ASCII digits: valid UTF-8.
            let digits = std::str::from_utf8(digits).map_err(|err| err.to_string())?;
            write_decimal(out, negative, &digits, scale, true);
        }
        (Print::Date, Entry::Int(days)) => {
            out.push('"');
            write_date(out, days);
            out.push('"');
        }
        (Print::Time { unit, utc }, Entry::Int(value)) => {
            // DuckDB prints a time past 24:00:00, or before midnight, as garbage.
            if !(0..=ticks_per_day(unit)).contains(&value) {
                let why = format!("TIME {value} in {unit} is not a time of day");
                return Err(WcolError::new(ErrorClass::BadInput, why));
            }
            out.push('"');
            write_time_of_day(out, value, unit);
            if utc {
                out.push_str("+00");
            }
            out.push('"');
        }
        (Print::Timestamp { unit, utc }, Entry::Int(value)) => {
            let per_day = ticks_per_day(unit);
            out.push('"');
            write_date(out, value.div_euclid(per_day));
            out.push(' ');
            write_time_of_day(out, value.rem_euclid(per_day), unit);
            if utc {
                out.push_str("+00");
            }
            out.push('"');
        }
        (Print::Uuid, Entry::Bytes(bytes)) if bytes.len() == 16 => {
            out.push('"');
            for (index, byte) in bytes.iter().enumerate() {
                if matches!(index, 4 | 6 | 8 | 10) {
                    out.push('-');
                }
                let _ = write!(out, "{byte:02x}");
            }
            out.push('"');
        }
        (print, value) => return Err(format!("{value:?} cannot print as {print:?}").into()),
    }
    Ok(())
}

/// A day in `unit`.
fn ticks_per_day(unit: TimeUnit) -> i64 {
    86_400 * 10i64.pow(u32::from(unit.digits()))
}

/// The decimal of an integer, `negative` and of `digits`, counting units of 10^-scale: its
/// last `scale` digits after a point, padded with zeros to one digit before it. Quoted, a JSON
/// string.
fn write_decimal(
    out: &mut String,
    negative: bool,
    digits: &dyn core::fmt::Display,
    scale: u8,
    quoted: bool,
) {
    if quoted {
        out.push('"');
    }
    if negative {
        out.push('-');
    }
    let start = out.len();
    let _ = write!(out, "{digits}");
    let scale = usize::from(scale);
    if scale > 0 {
        while out.len() - start <= scale {
            out.insert(start, '0');
        }
        out.insert(out.len() - scale, '.');
    }
    if quoted {
        out.push('"');
    }
}

/// `YYYY-MM-DD`, `days` after 1970-01-01 (Howard Hinnant's civil-from-days), and as DuckDB
/// prints a year before 1, its count back from 1 BC and ` (BC)`.
fn write_date(out: &mut String, days: i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (year, era) = if year < 1 {
        (1 - year, " (BC)")
    } else {
        (year, "")
    };
    let _ = write!(out, "{year:04}-{month:02}-{day:02}{era}");
}

/// `HH:MM:SS`, then the fraction of a second without its trailing zeros, of `value`, a time
/// of day in `unit`.
fn write_time_of_day(out: &mut String, value: i64, unit: TimeUnit) {
    let per_second = 10i64.pow(u32::from(unit.digits()));
    let (seconds, fraction) = (value.div_euclid(per_second), value.rem_euclid(per_second));
    let (hours, minutes, seconds) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    let _ = write!(out, "{hours:02}:{minutes:02}:{seconds:02}");
    if fraction > 0 {
        let digits = usize::from(unit.digits());
        let _ = write!(out, ".{fraction:0digits$}");
        // The fraction is not zero, so only its own trailing zeros go.
        out.truncate(out.trim_end_matches('0').len());
    }
}

/// Largest integer a JSON client reading numbers as doubles (every JavaScript client) keeps exact.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// Integers outside ±(2^53 − 1) are strings: as numbers, `JSON.parse` would round them.
fn write_i64(out: &mut String, value: i64) {
    // Writing to a String cannot fail.
    let _ = if (-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&value) {
        write!(out, "{value}")
    } else {
        write!(out, "\"{value}\"")
    };
}

/// Non-finite floats are strings, since JSON numbers cannot carry them.
fn write_f64(out: &mut String, value: f64) {
    if value.is_nan() {
        out.push_str("\"NaN\"");
    } else if value.is_infinite() {
        out.push_str(if value > 0.0 {
            "\"Infinity\""
        } else {
            "\"-Infinity\""
        });
    } else if value == 0.0 {
        out.push('0');
    } else {
        let _ = write!(out, "{value}");
    }
}

fn write_json_string(out: &mut String, bytes: &[u8]) {
    out.push('"');
    for ch in String::from_utf8_lossy(bytes).chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::RowBatchWcsEgress;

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
        // A time's digits of a second are 3, 6 or 9.
        let instant = [6, 0, 0, 0, 5, 6];
        let at = wire.windows(6).position(|w| w == instant).unwrap();
        wire[at + 5] = 7;
        assert!(decode_result_columns(&wire).is_err());
    }

    /// Typed values print as DuckDB casts them to text, a decimal as a JSON number while its
    /// integer is exact in a double.
    #[test]
    fn typed_values_print_as_their_type_says() {
        use TimeUnit::{Micros, Millis, Nanos};
        let decimal = |scale| Print::Decimal { scale };
        let time = |unit, utc| Print::Time { unit, utc };
        let timestamp = |unit, utc| Print::Timestamp { unit, utc };
        let uuid = [
            0xcf, 0xcd, 0x20, 0x84, 0x95, 0xd5, 0x65, 0xef, 0x66, 0xe7, 0xdf, 0xf9, 0xf9, 0x87,
            0x64, 0xda,
        ];
        let cases = [
            (Entry::Int(-555), decimal(2), "-5.55"),
            (Entry::Int(5), decimal(3), "0.005"),
            (Entry::Int(-5), decimal(3), "-0.005"),
            (Entry::Int(1234), decimal(0), "1234"),
            (Entry::Int(1 << 53), decimal(2), r#""90071992547409.92""#),
            (Entry::Float(150.0), decimal(2), "1.5"),
            (
                Entry::Bytes(b"-123456789012345678901"),
                decimal(3),
                r#""-123456789012345678.901""#,
            ),
            (Entry::Int(-6), Print::Date, r#""1969-12-26""#),
            (Entry::Int(18_263), Print::Date, r#""2020-01-02""#),
            (Entry::Int(-719_528), Print::Date, r#""0001-01-01 (BC)""#),
            (Entry::Int(-719_529), Print::Date, r#""0002-12-31 (BC)""#),
            (
                Entry::Int(-2_147_483_648),
                Print::Date,
                r#""5877642-06-23 (BC)""#,
            ),
            (
                Entry::Int(-62_135_596_801_000),
                timestamp(Millis, true),
                r#""0001-12-31 (BC) 23:59:59+00""#,
            ),
            (
                Entry::Int(2_017_013_001),
                time(Micros, false),
                r#""00:33:37.013001""#,
            ),
            (Entry::Int(1), time(Nanos, false), r#""00:00:00.000000001""#),
            (Entry::Int(86_400_000), time(Millis, false), r#""24:00:00""#),
            (
                Entry::Int(43_200_000),
                time(Millis, true),
                r#""12:00:00+00""#,
            ),
            (
                Entry::Int(-1_500_000),
                timestamp(Micros, false),
                r#""1969-12-31 23:59:58.5""#,
            ),
            (
                Entry::Int(1_591_012_800_000),
                timestamp(Millis, true),
                r#""2020-06-01 12:00:00+00""#,
            ),
            (
                Entry::Int(9_223_372_036_854_775_000),
                timestamp(Nanos, false),
                r#""2262-04-11 23:47:16.854775""#,
            ),
            (
                Entry::Bytes(&uuid),
                Print::Uuid,
                r#""cfcd2084-95d5-65ef-66e7-dff9f98764da""#,
            ),
        ];
        for (value, print, want) in cases {
            let mut out = String::new();
            write_value(&mut out, value, print).unwrap();
            assert_eq!(out, want, "{value:?} as {print:?}");
        }
        for (value, print) in [
            (Entry::Bytes(&uuid[1..]), Print::Uuid),
            (Entry::Int(1), Print::Uuid),
            (Entry::Bytes(b"x"), Print::Date),
        ] {
            let err = write_value(&mut String::new(), value, print).unwrap_err();
            assert_eq!(err.class(), ErrorClass::Bug, "{value:?} as {print:?}");
        }
        // A time outside a day is the file's.
        for value in [-1, 86_400_001] {
            let err = write_value(&mut String::new(), Entry::Int(value), time(Millis, false));
            assert_eq!(err.unwrap_err().class(), ErrorClass::BadInput, "{value}");
        }
    }

    fn frames(batch: &OwnedWcolBatch) -> Vec<u8> {
        let mut egress = RowBatchWcsEgress::new();
        egress.push_batch(batch.clone()).unwrap();
        egress.push_end().unwrap();
        egress.drain_to_vec().unwrap()
    }

    #[test]
    fn row_frames_print_in_result_column_order() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![1 << 53, 0], vec![1, 0]);
        batch.push_utf8_column(1, vec![0, 3, 6], b"a\"bc\nd".to_vec(), vec![1, 1]);
        batch.push_f64_column(2, vec![f64::NAN, 1.5], vec![1, 1]);
        batch.set_row_count(2).unwrap();
        let columns = vec![
            ResultColumn {
                name: "f".into(),
                column: 2,
                print: Print::Plain,
            },
            ResultColumn {
                name: "k".into(),
                column: 0,
                print: Print::Plain,
            },
            ResultColumn {
                name: "s".into(),
                column: 1,
                print: Print::Plain,
            },
            ResultColumn {
                name: "k2".into(),
                column: 0,
                print: Print::Plain,
            },
        ];
        let json = rows_json(&columns, &frames(&batch), 0).unwrap();
        let capped = rows_json(&columns[1..2], &frames(&batch), 1).unwrap();
        assert_eq!(
            capped,
            r#"{"columns":["k"],"rows":[["9007199254740992"]],"truncated":true}"#
        );
        assert_eq!(
            json,
            r#"{"columns":["f","k","s","k2"],"rows":[["NaN","9007199254740992","a\"b","9007199254740992"],[1.5,null,"c\nd",null]]}"#
        );
    }

    #[test]
    fn row_frames_cut_short_are_refused() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![7], vec![1]);
        batch.set_row_count(1).unwrap();
        let columns = [ResultColumn {
            name: "k".into(),
            column: 0,
            print: Print::Plain,
        }];
        let whole = frames(&batch);
        assert!(rows_json(&columns, &whole[..whole.len() - 1], 0).is_err());
        assert!(rows_json(&columns, &[], 0).is_err());
    }

    /// `rows` rows of a key and a name, in batches of `batch_rows`.
    fn batches(rows: i64, batch_rows: i64) -> Vec<OwnedWcolBatch> {
        (0..rows)
            .step_by(batch_rows as usize)
            .map(|start| {
                let keys: Vec<i64> = (start..rows.min(start + batch_rows)).collect();
                let mut names = Vec::new();
                let mut offsets = vec![0];
                for key in &keys {
                    names.extend_from_slice(format!("name \"{key}\"").as_bytes());
                    offsets.push(names.len() as u32);
                }
                let mut batch = OwnedWcolBatch::empty();
                batch.push_i64_column(0, keys.clone(), vec![1; keys.len()]);
                batch.push_utf8_column(1, offsets, names, vec![1; keys.len()]);
                batch.set_row_count(keys.len()).unwrap();
                batch
            })
            .collect()
    }

    #[test]
    fn a_sink_drained_through_any_room_prints_what_row_frames_print() {
        let columns = vec![
            ResultColumn {
                name: "name".into(),
                column: 1,
                print: Print::Plain,
            },
            ResultColumn {
                name: "key".into(),
                column: 0,
                print: Print::Plain,
            },
        ];
        for row_cap in [0, 1, 250, 1000] {
            let mut egress = RowBatchWcsEgress::new();
            let mut sink = JsonSink::new(columns.clone(), row_cap);
            for batch in batches(1000, 300) {
                egress.push_batch(batch.clone()).unwrap();
                sink.push(batch);
            }
            egress.push_end().unwrap();
            sink.end();
            let printed = rows_json(&columns, &egress.drain_to_vec().unwrap(), row_cap).unwrap();
            // Rooms of 0 bytes, a byte, and odd sizes: rows split across writes, and none lost.
            let mut sent = Vec::new();
            let mut room = [0u8; 97];
            for write in 0.. {
                if !sink.pending() {
                    break;
                }
                let size = [0, 1, 97, 13][write % 4];
                let n = sink.write(&mut room[..size]).unwrap();
                sent.extend_from_slice(&room[..n]);
            }
            assert_eq!(String::from_utf8(sent).unwrap(), printed, "cap {row_cap}");
            assert!(printed.len() > 20_000 || (row_cap != 0 && row_cap < 1000));
            assert_eq!(
                printed.ends_with(",\"truncated\":true}"),
                row_cap == 1 || row_cap == 250
            );
        }
    }
}
