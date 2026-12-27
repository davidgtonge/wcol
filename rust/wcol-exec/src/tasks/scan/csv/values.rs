//! A CSV column's values from its fields' bytes: numbers, dates and times straight into
//! columns at their physical width, text where it lies.
//!
//! Its grammar is not a cast's ([`wcol_data::number`]): `007` and `+7`, numbers to a cast, make a
//! column text here, so it reads numbers by itself.

use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType, TimeUnit};
use wcol_data::date::{days_from_text, digits};
use wcol_data::{FloatVec, IntVec};

/// What a column's fields hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Boolean,
    Integer,
    Float,
    /// Days since 1970, an INT32.
    Date,
    /// Microseconds since 1970.
    Timestamp,
    Text,
    /// An integer past 64 bits. No scan reads one: a query of its column is refused.
    Huge,
    /// A date, a time or a number in a form that a scan reads as text.
    Figures,
}

impl Kind {
    /// The kinds a scan reads, the strictest first.
    const READ: [Self; 6] = [
        Self::Boolean,
        Self::Date,
        Self::Timestamp,
        Self::Integer,
        Self::Float,
        Self::Text,
    ];

    /// The physical and logical type a column of this kind has in a catalog.
    pub fn types(self) -> (PhysicalType, Logical) {
        let timestamp = Logical::Timestamp {
            unit: TimeUnit::Micros,
            utc: false,
        };
        match self {
            Self::Boolean => (PhysicalType::Boolean, Logical::None),
            Self::Integer => (PhysicalType::Int64, Logical::None),
            Self::Float => (PhysicalType::Double, Logical::None),
            Self::Date => (PhysicalType::Int32, Logical::Date),
            Self::Timestamp => (PhysicalType::Int64, timestamp),
            Self::Text | Self::Figures => (PhysicalType::ByteArray, Logical::String),
            Self::Huge => (
                PhysicalType::ByteArray,
                Logical::Integer {
                    bits: 128,
                    signed: true,
                },
            ),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Integer => "BIGINT",
            Self::Float => "DOUBLE",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Text | Self::Figures => "VARCHAR",
            Self::Huge => "an integer past 64 bits",
        }
    }

    /// The kind of `column`, if a scan reads it.
    pub fn of(column: &CatalogColumn) -> Option<Self> {
        let types = (column.physical, column.logical);
        Self::READ.into_iter().find(|kind| kind.types() == types)
    }

    /// The strictest kind that reads `field`.
    pub fn of_field(field: &[u8]) -> Self {
        match Self::READ.into_iter().find(|kind| kind.reads(field)) {
            Some(Self::Float) if whole(field.trim_ascii()) => Self::Huge,
            Some(Self::Text) if figures(field.trim_ascii()) => Self::Figures,
            kind => kind.unwrap_or(Self::Text),
        }
    }

    /// The kind that reads the fields of both.
    pub fn with(self, other: Self) -> Self {
        use Kind::{Date, Figures, Float, Huge, Integer, Text, Timestamp};
        match (self, other) {
            (a, b) if a == b => a,
            (Date | Timestamp, Date | Timestamp) => Timestamp,
            (Date | Timestamp | Figures, Date | Timestamp | Figures) => Figures,
            (Integer | Huge, Integer | Huge) => Huge,
            (Integer | Huge | Float, Integer | Huge | Float) => Float,
            _ => Text,
        }
    }

    /// Whether `field` is of this kind, as DuckDB tells them apart.
    pub fn reads(self, field: &[u8]) -> bool {
        match self {
            Self::Boolean => boolean(field).is_some(),
            Self::Integer => integer(field).is_some(),
            Self::Float => float(field).is_some(),
            Self::Date => date(field).is_some(),
            Self::Timestamp => timestamp(field).is_some(),
            Self::Text => true,
            Self::Huge => whole(field.trim_ascii()),
            Self::Figures => figures(field.trim_ascii()),
        }
    }
}

/// Whether `field` is text although it parses as a number: an identifier such as 007, or +7.
#[inline]
fn padded(field: &[u8]) -> bool {
    matches!(field, [b'0', b'0'..=b'9', ..] | [b'+', ..])
}

/// Whether `field` is digits with a `:` or two other marks among them, such as 1/2/2020, 12:30 or
/// 2020-01-02T03:04:05Z, or a number such as 0x10.
fn figures(field: &[u8]) -> bool {
    let marks = |of: &[u8]| field.iter().filter(|byte| of.contains(byte)).count();
    let dated = || {
        field.first().is_some_and(u8::is_ascii_digit)
            && field.len() == marks(b"0123456789:/-. +TZ")
            && (marks(b":") > 0 || marks(b"/-. ") > 1)
    };
    matches!(field, [b'0', b'x' | b'b', _, ..]) || dated()
}

fn whole(field: &[u8]) -> bool {
    let digits = field.strip_prefix(b"-").unwrap_or(field);
    !padded(field) && !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

/// `field`'s value, or its value without the spaces around it.
#[inline(always)]
fn spaced<T>(field: &[u8], value: impl Fn(&[u8]) -> Option<T>) -> Option<T> {
    value(field).or_else(|| value(field.trim_ascii()))
}

/// A batch's values of one column.
pub enum Values {
    Ints(IntVec),
    Floats(FloatVec),
    /// None: text is lent from the bytes read.
    Text,
}

/// A row whose field does not read as its column's kind.
pub struct Mistyped(pub usize);

impl Values {
    pub fn new(kind: Kind, rows: usize) -> Self {
        match kind {
            Kind::Boolean => Self::Ints(IntVec::Bools(vec![0; rows])),
            Kind::Date => Self::Ints(IntVec::I32(vec![0; rows])),
            Kind::Integer | Kind::Timestamp => Self::Ints(IntVec::I64(vec![0; rows])),
            Kind::Float => Self::Floats(FloatVec::F64(vec![0.0; rows])),
            Kind::Text | Kind::Huge | Kind::Figures => Self::Text,
        }
    }

    /// Read the fields' values, 0 for an empty one, which is NULL; or check that they are text.
    pub fn fill(
        &mut self,
        kind: Kind,
        bytes: &[u8],
        starts: &[u32],
        lengths: &[u32],
    ) -> Result<(), Mistyped> {
        match (self, kind) {
            (Self::Ints(IntVec::Bools(out)), _) => each(out, bytes, starts, lengths, boolean),
            (Self::Ints(IntVec::I32(out)), _) => each(out, bytes, starts, lengths, date),
            (Self::Ints(IntVec::I64(out)), Kind::Timestamp) => {
                each(out, bytes, starts, lengths, timestamp)
            }
            (Self::Ints(IntVec::I64(out)), _) => each(out, bytes, starts, lengths, integer),
            (Self::Floats(FloatVec::F64(out)), _) => each(out, bytes, starts, lengths, float),
            (Self::Floats(FloatVec::F32(_)) | Self::Text, _) => text(bytes, starts, lengths),
        }
    }
}

#[inline(always)]
fn each<T: Copy + Default>(
    out: &mut [T],
    bytes: &[u8],
    starts: &[u32],
    lengths: &[u32],
    value: impl Fn(&[u8]) -> Option<T>,
) -> Result<(), Mistyped> {
    let fields = starts.iter().zip(lengths).zip(out).enumerate();
    for (row, ((&start, &length), out)) in fields {
        let field = &bytes[start as usize..][..length as usize];
        *out = match field.is_empty() {
            true => T::default(),
            false => value(field).ok_or(Mistyped(row))?,
        };
    }
    Ok(())
}

fn text(bytes: &[u8], starts: &[u32], lengths: &[u32]) -> Result<(), Mistyped> {
    let mut fields = (starts.iter().zip(lengths))
        .map(|(&start, &length)| &bytes[start as usize..][..length as usize]);
    match fields.position(|field| std::str::from_utf8(field).is_err()) {
        None => Ok(()),
        Some(row) => Err(Mistyped(row)),
    }
}

fn boolean(field: &[u8]) -> Option<u8> {
    let is =
        |words: [&str; 3]| (words.iter()).any(|word| field.eq_ignore_ascii_case(word.as_bytes()));
    match field {
        _ if is(["true", "t", "yes"]) => Some(1),
        _ if is(["false", "f", "no"]) => Some(0),
        _ => None,
    }
}

#[inline(always)]
fn integer(field: &[u8]) -> Option<i64> {
    spaced(field, whole_number)
}

#[inline]
fn whole_number(field: &[u8]) -> Option<i64> {
    let (negative, digits) = match field {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    // 19 digits fit in a u64.
    if digits.is_empty() || digits.len() > 19 || padded(field) {
        return None;
    }
    let mut value = 0u64;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        value = value * 10 + u64::from(digit);
    }
    match negative {
        false => i64::try_from(value).ok(),
        true => 0i64.checked_sub_unsigned(value),
    }
}

/// A number, `inf` or `nan`, with or without spaces before it. DuckDB takes one with spaces
/// after it for text.
fn float(field: &[u8]) -> Option<f64> {
    let number = field.trim_ascii_start();
    match padded(number) {
        true => None,
        false => std::str::from_utf8(number).ok()?.parse().ok(),
    }
}

fn date(field: &[u8]) -> Option<i32> {
    i32::try_from(spaced(field, days_from_text)?).ok()
}

fn timestamp(field: &[u8]) -> Option<i64> {
    spaced(field, day_and_time)
}

/// `YYYY-MM-DD`, alone or with ` HH:MM` or ` HH:MM:SS` after it, `T` for the space, and up to
/// nine digits of the second's fraction, in microseconds since 1970: what is finer is cut off.
fn day_and_time(field: &[u8]) -> Option<i64> {
    let (day, time) = field.split_at_checked(10)?;
    let days = days_from_text(day)?;
    let (hour, minute, rest) = match time {
        [] => (0, 0, &[][..]),
        [b' ' | b'T', a, b, b':', c, d, rest @ ..] => {
            (digits(&[*a, *b])?, digits(&[*c, *d])?, rest)
        }
        _ => return None,
    };
    let (second, fraction) = match rest {
        [] => (0, &[][..]),
        [b':', a, b] => (digits(&[*a, *b])?, &[][..]),
        [b':', a, b, b'.', places @ ..] if (1..=9).contains(&places.len()) => {
            (digits(&[*a, *b])?, places)
        }
        _ => return None,
    };
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let nanos = digits(fraction)? * 10i64.pow(9 - fraction.len() as u32);
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(seconds * 1_000_000 + nanos / 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each as DuckDB 2.0.1 reads it, but for those of [`Kind::Huge`], its HUGEINT, of
    /// [`Kind::Figures`], its TIME, DATE, TIMESTAMP, BIGINT or text, and `inf`, its DATE.
    #[test]
    fn a_field_is_of_the_strictest_kind_that_reads_it() {
        for (field, expected) in [
            ("true", Kind::Boolean),
            ("No", Kind::Boolean),
            ("-12", Kind::Integer),
            ("0", Kind::Integer),
            (" 7 ", Kind::Integer),
            (" 7.5", Kind::Float),
            ("7.5 ", Kind::Text),
            (" ", Kind::Text),
            ("-", Kind::Text),
            ("007", Kind::Text),
            ("007.5", Kind::Text),
            ("+7", Kind::Text),
            ("-007", Kind::Integer),
            ("-9223372036854775808", Kind::Integer),
            ("9223372036854775808", Kind::Huge),
            ("1e3", Kind::Float),
            (".5", Kind::Float),
            ("nan", Kind::Float),
            ("inf", Kind::Float),
            ("1_000", Kind::Text),
            ("2000-02-29", Kind::Date),
            ("1900-02-29", Kind::Figures),
            ("2020-01-02 03:04", Kind::Timestamp),
            ("2020-01-02 03:04:05 ", Kind::Timestamp),
            ("2020-01-02T03:04:05.25", Kind::Timestamp),
            ("2020-01-02 3:04", Kind::Figures),
            ("2020-01-02T03:04:05Z", Kind::Figures),
            ("1/2/2020", Kind::Figures),
            ("12:30", Kind::Figures),
            ("0x10", Kind::Figures),
            ("2019-20", Kind::Text),
            ("24h", Kind::Text),
        ] {
            assert_eq!(Kind::of_field(field.as_bytes()), expected, "{field}");
        }
    }

    #[test]
    fn a_column_is_of_the_kind_that_reads_all_its_fields() {
        for (a, b, both) in [
            (Kind::Date, Kind::Timestamp, Kind::Timestamp),
            (Kind::Integer, Kind::Float, Kind::Float),
            (Kind::Huge, Kind::Integer, Kind::Huge),
            (Kind::Huge, Kind::Float, Kind::Float),
            (Kind::Boolean, Kind::Integer, Kind::Text),
            (Kind::Figures, Kind::Integer, Kind::Text),
            (Kind::Figures, Kind::Date, Kind::Figures),
            (Kind::Date, Kind::Date, Kind::Date),
        ] {
            assert_eq!((a.with(b), b.with(a)), (both, both));
        }
    }

    #[test]
    fn a_number_is_what_a_cast_of_its_text_is() {
        use wcol_data::number;
        let texts = "0 -0 7 -7 12 1.5 -2.5 .5 1. 1e3 1E-3 -1.25e+2 0.1 0.30000000000000004 \
                     123456789012345678 9223372036854775807 -9223372036854775808 \
                     9223372036854775808 9007199254740993 1.7976931348623157e308 5e-324 1e400 \
                     2.2250738585072011e-308 inf -inf Infinity";
        let mut integers = 0;
        for text in texts.split_ascii_whitespace().map(str::as_bytes) {
            let read = float(text).map(f64::to_bits);
            assert!(read.is_some(), "{text:?}");
            assert_eq!(read, number::double(text).map(f64::to_bits), "{text:?}");
            if let Some(read) = integer(text) {
                assert_eq!(Some(read), number::integer(text), "{text:?}");
                integers += 1;
            }
        }
        assert_eq!(integers, 9);
        assert!(float(b"nan").is_some_and(f64::is_nan) && number::double(b"nan").is_some());
    }

    #[test]
    fn timestamps_count_from_1970() {
        assert_eq!(timestamp(b"1970-01-02 00:00:01.5"), Some(86_401_500_000));
        assert_eq!(timestamp(b"1970-01-01 00:00:00.0000019"), Some(1));
    }
}
