//! A DATE or TIMESTAMP as text, by DuckDB's `STRFTIME`, of one format for every row whose pieces
//! are read once, or by its cast to VARCHAR. Each row is written straight after the one before it.

use std::fmt;

use wcol_data::date::{civil_from_days, days_from_civil};
use wcol_data::error::WcolResult;
use wcol_data::WcolColumn;

use super::case::each_int;
use super::concat::{decimal, DIGITS};
use crate::kernels::filter::{mark_selected, mask_room};
use crate::kernels::print_time::{write_date, write_timestamp};
use crate::program::compute::PrintedTime;

/// The most bytes a format writes of one time.
pub const FORMAT_BYTES: usize = 256;

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
/// From Sunday.
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
/// The bytes of the longest of their names, and of a name's short form.
const LONG_NAME: usize = 9;
const SHORT_NAME: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    /// Itself.
    Text(String),
    /// `%Y`: four digits or more, and before the year 0 its sign and no zeros.
    Year,
    /// `%y`: the last two digits of the year, without its sign.
    ShortYear,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    ShortMonth,
    LongMonth,
    ShortDay,
    LongDay,
    /// `%j`: three digits.
    DayOfYear,
}

impl Piece {
    /// The most bytes it writes.
    fn width(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            // A sign and any year an `i64` of seconds reaches.
            Self::Year => DIGITS,
            Self::LongMonth | Self::LongDay => LONG_NAME,
            Self::ShortMonth | Self::ShortDay | Self::DayOfYear => SHORT_NAME,
            Self::ShortYear
            | Self::Month
            | Self::Day
            | Self::Hour
            | Self::Minute
            | Self::Second => 2,
        }
    }
}

/// A format of `STRFTIME`, read.
#[derive(Clone, Debug)]
pub struct Format {
    pieces: Vec<Piece>,
}

impl Format {
    /// `format`, whose codes are DuckDB's `%Y %y %m %d %H %M %S %b %B %a %A %j` and `%%`.
    pub fn new(format: &str) -> Result<Self, &'static str> {
        // DuckDB refuses an empty format.
        if format.is_empty() {
            return Err("it is empty");
        }
        let mut pieces = Vec::new();
        let mut text = String::new();
        let mut chars = format.chars();
        while let Some(char) = chars.next() {
            if char != '%' {
                text.push(char);
                continue;
            }
            let piece = match chars.next() {
                Some('%') => {
                    text.push('%');
                    continue;
                }
                Some('Y') => Piece::Year,
                Some('y') => Piece::ShortYear,
                Some('m') => Piece::Month,
                Some('d') => Piece::Day,
                Some('H') => Piece::Hour,
                Some('M') => Piece::Minute,
                Some('S') => Piece::Second,
                Some('b') => Piece::ShortMonth,
                Some('B') => Piece::LongMonth,
                Some('a') => Piece::ShortDay,
                Some('A') => Piece::LongDay,
                Some('j') => Piece::DayOfYear,
                _ => return Err("a code but %Y %y %m %d %H %M %S %b %B %a %A %j and %%"),
            };
            if !text.is_empty() {
                pieces.push(Piece::Text(std::mem::take(&mut text)));
            }
            pieces.push(piece);
        }
        if !text.is_empty() {
            pieces.push(Piece::Text(text));
        }
        let format = Self { pieces };
        if format.width() > FORMAT_BYTES {
            return Err("it writes more than 256 bytes");
        }
        Ok(format)
    }

    /// The most bytes it writes of one time.
    pub fn width(&self) -> usize {
        self.pieces.iter().map(Piece::width).sum()
    }

    /// `time`, counted `per_day` a day from 1970-01-01, onto the end of `out`. A fraction of a
    /// second is dropped.
    fn write(&self, time: i64, per_day: i64, out: &mut Vec<u8>) {
        let days = time.div_euclid(per_day);
        // A date's time of day is midnight.
        let second = match per_day {
            1 => 0,
            _ => time.rem_euclid(per_day) / (per_day / 86_400),
        };
        let (year, month, day) = civil_from_days(days);
        // 1970-01-01 was a Thursday.
        let weekday = DAYS[(days + 4).rem_euclid(7) as usize];
        let month_name = MONTHS[(month - 1) as usize];
        for piece in &self.pieces {
            match piece {
                Piece::Text(text) => out.extend_from_slice(text.as_bytes()),
                Piece::Year if year < 0 => number(year, 1, out),
                Piece::Year => number(year, 4, out),
                Piece::ShortYear => number((year % 100).abs(), 2, out),
                Piece::Month => number(month, 2, out),
                Piece::Day => number(day, 2, out),
                Piece::Hour => number(second / 3600, 2, out),
                Piece::Minute => number(second / 60 % 60, 2, out),
                Piece::Second => number(second % 60, 2, out),
                Piece::ShortMonth => out.extend_from_slice(&month_name.as_bytes()[..SHORT_NAME]),
                Piece::LongMonth => out.extend_from_slice(month_name.as_bytes()),
                Piece::ShortDay => out.extend_from_slice(&weekday.as_bytes()[..SHORT_NAME]),
                Piece::LongDay => out.extend_from_slice(weekday.as_bytes()),
                Piece::DayOfYear => number(days - days_from_civil(year, 1, 1) + 1, 3, out),
            }
        }
    }
}

/// `value`'s digits onto the end of `out`, after zeros to `width` of them.
fn number(value: i64, width: usize, out: &mut Vec<u8>) {
    let mut digits = [0; DIGITS];
    let digits = decimal(value, &mut digits);
    out.extend(std::iter::repeat_n(
        b'0',
        width.saturating_sub(digits.len()),
    ));
    out.extend_from_slice(digits);
}

impl PrintedTime {
    /// The most bytes it is as text: a year of an `i64` of seconds, one BC, and a fraction.
    pub fn width(self) -> usize {
        let date = DIGITS + "-06-22 (BC)".len();
        match self {
            Self::Date => date,
            Self::Timestamp { .. } => date + " 23:59:59.123456789+00".len(),
        }
    }

    /// `time` onto the end of `out`. The greatest its type holds, and that negated, are DuckDB's
    /// infinities.
    fn write(self, time: i64, out: &mut Vec<u8>) {
        let greatest = match self {
            Self::Date => i64::from(i32::MAX),
            Self::Timestamp { .. } => i64::MAX,
        };
        if time == greatest {
            return out.extend_from_slice(b"infinity");
        }
        if time == -greatest {
            return out.extend_from_slice(b"-infinity");
        }
        match self {
            Self::Date => write_date(&mut Ascii(out), time),
            Self::Timestamp { unit, utc } => write_timestamp(&mut Ascii(out), time, unit, utc),
        }
    }
}

/// Text written onto the end of a column's bytes.
struct Ascii<'a>(&'a mut Vec<u8>);

impl fmt::Write for Ascii<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0.extend_from_slice(text.as_bytes());
        Ok(())
    }
}

/// How a column writes its times.
pub enum Writes {
    /// By the format, of times counted so many a day.
    Format(Format, i64),
    Print(PrintedTime),
}

impl Writes {
    fn width(&self) -> usize {
        match self {
            Self::Format(format, _) => format.width(),
            Self::Print(print) => print.width(),
        }
    }
}

pub struct Strftime {
    writes: Writes,
    /// The rows the filter keeps, which alone are written.
    kept: Vec<u32>,
    /// A leading 0, then each row's end in `bytes`.
    offsets: Vec<u32>,
    /// Room for a batch's rows at [`Writes::width`] each, so that writing never grows it.
    bytes: Vec<u8>,
}

impl Strftime {
    pub fn new(writes: Writes, batch_rows: usize) -> Self {
        Self {
            kept: mask_room(batch_rows),
            offsets: vec![0; batch_rows + 1],
            bytes: Vec::with_capacity(batch_rows * writes.width()),
            writes,
        }
    }

    /// Compute column `id` from `column`'s `rows` rows that `selected` keeps (all without), and
    /// their presence into `present`.
    pub fn compute(
        &mut self,
        id: u32,
        column: WcolColumn<'_>,
        rows: usize,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let Self {
            writes,
            kept,
            offsets,
            bytes,
        } = self;
        mark_selected(kept, selected, rows);
        let (offsets, present) = (&mut offsets[..rows + 1], &mut present[..rows]);
        offsets.fill(0);
        present.fill(0);
        bytes.clear();
        each_int(column, kept, |row, time, valued| {
            present[row] = valued;
            if valued != 0 {
                match writes {
                    Writes::Format(format, per_day) => format.write(time, *per_day, bytes),
                    Writes::Print(print) => print.write(time, bytes),
                }
            }
            offsets[row + 1] = bytes.len() as u32;
        })
        .map_err(|what| format!("time text column {id} needs {what}"))?;
        // A row not written ends where the one before it does.
        for row in 0..rows {
            offsets[row + 1] = offsets[row + 1].max(offsets[row]);
        }
        Ok(())
    }

    /// Column `id`'s last batch of `rows` rows, whose presence is `present`.
    pub fn view<'a>(&'a self, id: u32, rows: usize, present: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::Utf8 {
            column: id,
            offsets: &self.offsets[..rows + 1],
            lengths: None,
            bytes: &self.bytes,
            present,
        }
    }
}

#[cfg(test)]
mod tests;
