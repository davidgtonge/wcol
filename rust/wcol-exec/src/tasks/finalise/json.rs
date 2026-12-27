//! Client JSON: the finaliser's other output, beside Parquet (`tail.rs`). The coordinator
//! build and the native host link it. There a root writes it as its sink, as its rows arrive
//! ([`JsonSink`]). A root on a Workers node sends row frames instead, and the coordinator prints
//! them through the same writer ([`rows_json`]), decoding them as every row-frame reader does
//! ([`RowBatchWcsIngress`]). The planner names the columns and says how each prints
//! ([`ResultColumn`]); the graph has already sorted and limited the rows.

use std::collections::VecDeque;
use std::fmt::Write;

use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedWcolBatch, RowBatchWcsIngress, WcolColumn};

use crate::program::result_columns::{Print, ResultColumn};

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
                    .ok_or_else(|| format!("rows have no column {}", result.column).into())
            })
            .collect::<WcolResult<Vec<_>>>()?;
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
    body: Body,
}

/// How far a sink's body has come.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Body {
    /// More rows may be pushed.
    Open,
    /// The rows have all been pushed.
    Ended,
    /// Its close is printed too.
    Closed,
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
            body: Body::Open,
        }
    }

    pub(crate) fn push(&mut self, batch: OwnedWcolBatch) {
        if !self.rows.truncated {
            self.staged.push_back((batch, 0));
        }
    }

    pub(crate) fn end(&mut self) {
        self.body = Body::Ended;
    }

    /// Whether bytes are still to go, the body's close among them.
    pub(crate) fn pending(&self) -> bool {
        self.sent < self.text.len() || !self.staged.is_empty() || self.body == Body::Ended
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
                if self.body == Body::Ended {
                    self.rows.end(&mut self.text);
                    self.body = Body::Closed;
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
    match column.entry(row)? {
        None => out.push_str("null"),
        Some(value) => write_value(out, value, print)?,
    }
    Ok(())
}

/// One value, printed as `print` says.
pub fn write_value(out: &mut String, value: Entry<'_>, print: Print) -> WcolResult<()> {
    match (print, value) {
        (Print::Plain, Entry::Int(value)) => write_i64(out, value),
        (Print::Plain, Entry::Float(value)) => write_f64(out, value),
        (Print::Plain, Entry::Bytes(bytes)) => write_json_string(out, bytes),
        (Print::Decimal { scale }, Entry::Int(value)) => {
            let quoted = !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&value);
            write_decimal(out, value < 0, &value.unsigned_abs(), scale, quoted);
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
            check_time_of_day(value, unit)?;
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

/// Refuse a TIME past 24:00:00, or before midnight, which DuckDB prints as garbage.
pub fn check_time_of_day(value: i64, unit: TimeUnit) -> WcolResult<()> {
    if (0..=ticks_per_day(unit)).contains(&value) {
        return Ok(());
    }
    let why = format!("TIME {value} in {unit} is not a time of day");
    Err(WcolError::new(ErrorClass::BadInput, why))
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

/// `YYYY-MM-DD`, `days` after 1970-01-01, and as DuckDB prints a year before 1, its count back
/// from 1 BC and ` (BC)`.
fn write_date(out: &mut String, days: i64) {
    let (year, month, day) = wcol_data::date::civil_from_days(days);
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
mod tests;
