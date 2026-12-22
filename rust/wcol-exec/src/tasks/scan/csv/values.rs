//! A CSV column's values from its fields' bytes: numbers, dates and times straight into
//! columns at their physical width, text where it lies.

use wcol_data::catalog::{CatalogColumn, Logical, TimeUnit};
use wcol_data::date::days_from_civil;
use wcol_data::{FloatVec, IntVec};
use wcol_parquet::physical_type::{BYTE_ARRAY, DOUBLE, INT32, INT64};

/// Parquet's BOOLEAN.
const BOOLEAN: i32 = 0;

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
}

impl Kind {
    /// Every kind, the strictest first: a column is of the first that reads all its fields.
    pub const ALL: [Self; 6] = [
        Self::Boolean,
        Self::Date,
        Self::Timestamp,
        Self::Integer,
        Self::Float,
        Self::Text,
    ];

    /// The physical and logical type a column of this kind has in a catalog.
    pub fn types(self) -> (i32, Logical) {
        let timestamp = Logical::Timestamp {
            unit: TimeUnit::Micros,
            utc: false,
        };
        match self {
            Self::Boolean => (BOOLEAN, Logical::None),
            Self::Integer => (INT64, Logical::None),
            Self::Float => (DOUBLE, Logical::None),
            Self::Date => (INT32, Logical::Date),
            Self::Timestamp => (INT64, timestamp),
            Self::Text => (BYTE_ARRAY, Logical::String),
        }
    }

    pub fn of(column: &CatalogColumn) -> Option<Self> {
        let types = (column.physical, column.logical);
        Self::ALL.into_iter().find(|kind| kind.types() == types)
    }

    /// Whether `field` reads as this kind.
    pub fn reads(self, field: &[u8]) -> bool {
        match self {
            Self::Boolean => boolean(field).is_some(),
            // An identifier such as 007 is text, as DuckDB has it.
            Self::Integer => !padded(field) && integer(field).is_some(),
            Self::Float => !padded(field) && float(field).is_some(),
            Self::Date => date(field).is_some(),
            Self::Timestamp => timestamp(field).is_some(),
            Self::Text => true,
        }
    }
}

fn padded(field: &[u8]) -> bool {
    let digits = field.strip_prefix(b"-").unwrap_or(field);
    matches!(digits, [b'0', b'0'..=b'9', ..] | [b'+', ..])
}

/// A batch's values of one column.
pub enum Values {
    Ints(IntVec),
    Floats(FloatVec),
    /// Where its fields lie: text is lent from the bytes read.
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
            Kind::Text => Self::Text,
        }
    }

    /// The fields' values: 0 for an empty one, which is NULL.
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
            (Self::Floats(FloatVec::F32(_)) | Self::Text, _) => Ok(()),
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

fn boolean(field: &[u8]) -> Option<u8> {
    let is = |word: &str| field.eq_ignore_ascii_case(word.as_bytes());
    match (is("true") || is("t"), is("false") || is("f")) {
        (true, _) => Some(1),
        (_, true) => Some(0),
        _ => None,
    }
}

#[inline]
fn integer(field: &[u8]) -> Option<i64> {
    let (negative, digits) = match field {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    // 19 digits fit in a u64.
    if digits.is_empty() || digits.len() > 19 {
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

fn float(field: &[u8]) -> Option<f64> {
    std::str::from_utf8(field).ok()?.parse().ok()
}

/// `width` digits.
fn digits(field: &[u8]) -> Option<i64> {
    field
        .iter()
        .try_fold(0, |value, byte| match byte.wrapping_sub(b'0') {
            digit @ 0..=9 => Some(value * 10 + i64::from(digit)),
            _ => None,
        })
}

/// `YYYY-MM-DD`, in days since 1970.
fn date(field: &[u8]) -> Option<i32> {
    let &[a, b, c, d, b'-', e, f, b'-', g, h] = field else {
        return None;
    };
    let (year, month, day) = (digits(&[a, b, c, d])?, digits(&[e, f])?, digits(&[g, h])?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let last = match month {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if !(1..=last).contains(&day) {
        return None;
    }
    i32::try_from(days_from_civil(year, month, day)).ok()
}

/// `YYYY-MM-DD`, or `YYYY-MM-DD HH:MM:SS`, `T` for the space, with up to six digits of a second's fraction, in
/// microseconds since 1970.
fn timestamp(field: &[u8]) -> Option<i64> {
    let (day, time) = field.split_at_checked(10)?;
    let days = i64::from(date(day)?);
    if time.is_empty() {
        return Some(days * 86_400_000_000);
    }
    let (&[b' ' | b'T', a, b, b':', c, d, b':', e, f], fraction) = time.split_first_chunk::<9>()?
    else {
        return None;
    };
    let (hour, minute, second) = (digits(&[a, b])?, digits(&[c, d])?, digits(&[e, f])?);
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let micros = match fraction {
        [] => 0,
        [b'.', places @ ..] if (1..=6).contains(&places.len()) => {
            digits(places)? * 10i64.pow(6 - places.len() as u32)
        }
        _ => return None,
    };
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(seconds * 1_000_000 + micros)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_read_as_the_strictest_kind_that_takes_them() {
        let kind = |field: &str| {
            let reads = |kind: &Kind| kind.reads(field.as_bytes());
            Kind::ALL.into_iter().find(reads).unwrap()
        };
        for (field, expected) in [
            ("true", Kind::Boolean),
            ("-12", Kind::Integer),
            ("0", Kind::Integer),
            ("007", Kind::Text),
            ("+7", Kind::Text),
            ("-9223372036854775808", Kind::Integer),
            ("9223372036854775808", Kind::Float),
            ("1e3", Kind::Float),
            ("1_000", Kind::Text),
            ("2000-02-29", Kind::Date),
            ("1900-02-29", Kind::Text),
            ("2020-01-02 03:04:05", Kind::Timestamp),
            ("2020-01-02T03:04:05.25", Kind::Timestamp),
            ("2020-01-02 24:00:00", Kind::Text),
        ] {
            assert_eq!(kind(field), expected, "{field}");
        }
    }

    #[test]
    fn dates_count_from_1970() {
        assert_eq!(date(b"1970-01-01"), Some(0));
        assert_eq!(date(b"1969-12-31"), Some(-1));
        assert_eq!(date(b"2013-07-15"), Some(15901));
        assert_eq!(date(b"0000-01-01"), Some(-719_528));
        assert_eq!(timestamp(b"1970-01-02 00:00:01.5"), Some(86_401_500_000));
    }
}
