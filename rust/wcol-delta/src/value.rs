//! What a file's statistics and its partition say of the values its columns hold. The statistics only
//! rule files out, so one that cannot be made out says nothing, and is no error. A partition's text
//! is the column's value in the file, so it is read by the protocol's rules, or not at all.

use serde_json::Value as Json;
use wcol_data::date::{days_from_text, digits};
use wcol_iceberg::{Bounds, ColumnType, Constant};

use crate::{malformed, Error};

const MICROS_A_SECOND: i64 = 1_000_000;
/// Statistics count times in whole milliseconds, rounded down: the greatest may be this much more.
const ROUNDED_OFF: i64 = 999;

/// The bounds of a column of `of` that `least` and `most`, of a file's statistics, give.
pub(crate) fn between(of: ColumnType, least: &Json, most: &Json) -> Option<Bounds> {
    if of == ColumnType::String {
        // A long text is cut short, the greatest rounded up.
        let text = |bound: &Json| Some(bound.as_str()?.as_bytes().to_vec());
        let (least, most) = (text(least)?, text(most)?);
        return (least <= most).then_some(Bounds::Text(least, most));
    }
    let integer = |bound: &Json| match of {
        ColumnType::Int | ColumnType::Long => bound.as_i64(),
        _ => stored(of, bound.as_str()?),
    };
    let most = match of {
        ColumnType::Timestamp | ColumnType::Timestamptz => {
            integer(most)?.checked_add(ROUNDED_OFF)?
        }
        _ => integer(most)?,
    };
    let least = integer(least)?;
    (least <= most).then_some(Bounds::Int(least, most))
}

/// The value of a column of `of` that `text`, a file's partition's, stands for. An empty text is NULL,
/// of any type.
pub(crate) fn constant(of: ColumnType, text: &str) -> Result<Constant, Error> {
    let value = match of {
        _ if text.is_empty() => Some(Constant::Null),
        ColumnType::String => Some(Constant::Bytes(text.into())),
        // Writers differ in how they write a byte past 127, and in whether they escape others.
        ColumnType::Binary => Some(match text.is_ascii() && !text.contains('\\') {
            true => Constant::Bytes(text.into()),
            false => Constant::Untold,
        }),
        ColumnType::Boolean => match text {
            "true" => Some(Constant::Int(1)),
            "false" => Some(Constant::Int(0)),
            _ => None,
        },
        ColumnType::Float => (text.parse().ok()).map(|value: f32| Constant::Float(value.into())),
        ColumnType::Double => text.parse().ok().map(Constant::Float),
        ColumnType::Decimal { precision, scale } => match precision {
            0..=18 => unscaled(text, precision, scale).map(Constant::Int),
            // Of more digits than the integers that WCOL reads decimals as have.
            _ => Some(Constant::Untold),
        },
        // Without a zone, it is of its writer's, which the log does not say.
        ColumnType::Timestamptz if matches!(moment(text.as_bytes()), Some((_, None))) => {
            Some(Constant::Untold)
        }
        ColumnType::Other => Some(Constant::Untold),
        _ => stored(of, text).map(Constant::Int),
    };
    value.ok_or_else(|| {
        malformed(format!(
            "{text:?} is no value of its partition column's type"
        ))
    })
}

/// The bounds of a column whose one value in a file is `constant`.
pub(crate) fn only(of: ColumnType, constant: &Constant) -> Option<Bounds> {
    match constant {
        Constant::Int(value) => Some(Bounds::Int(*value, *value)),
        Constant::Bytes(text) if of == ColumnType::String => {
            Some(Bounds::Text(text.clone(), text.clone()))
        }
        Constant::Null | Constant::Float(_) | Constant::Bytes(_) | Constant::Untold => None,
    }
}

/// The integer that a decimal of `precision` digits, at most 18, `scale` of them after its point, is
/// stored as for `text`: `-1.50`, or `1E-7` as Java writes a small one.
fn unscaled(text: &str, precision: u8, scale: u8) -> Option<i64> {
    let (number, exponent) = match text.split_once(['E', 'e']) {
        Some((number, exponent)) => (number, exponent.parse().ok()?),
        None => (text, 0_i32),
    };
    let (sign, number) = match number.strip_prefix('-') {
        Some(number) => (-1, number),
        None => (1, number),
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = [whole, fraction].concat();
    let value = digits.bytes().try_fold(0_i128, |value, byte| {
        let digit = byte.is_ascii_digit().then(|| i128::from(byte - b'0'))?;
        value.checked_mul(10)?.checked_add(digit)
    })?;
    let after_point = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    let places = i32::from(scale).checked_sub(after_point)?;
    let size = match 10_i128.checked_pow(places.unsigned_abs()) {
        Some(size) => size,
        None => return (value == 0 && !digits.is_empty()).then_some(0),
    };
    let value = match places {
        0.. => value.checked_mul(size)?,
        _ => (value % size == 0).then_some(value / size)?,
    };
    let fits = !digits.is_empty() && value < 10_i128.pow(precision.into());
    fits.then_some(())?;
    i64::try_from(sign * value).ok()
}

/// The integer that a column of `of` stores for `text`: none of a type not stored as one.
fn stored(of: ColumnType, text: &str) -> Option<i64> {
    match of {
        ColumnType::Int => text.parse::<i32>().ok().map(i64::from),
        ColumnType::Long => text.parse().ok(),
        ColumnType::Date => days_from_text(text.as_bytes()),
        // Without a zone, it is of its writer's, which the log does not say.
        ColumnType::Timestamptz => match moment(text.as_bytes())? {
            (local, Some(ahead)) => local.checked_sub(ahead),
            (_, None) => None,
        },
        ColumnType::Timestamp => match moment(text.as_bytes())? {
            (local, None) => Some(local),
            (_, Some(_)) => None,
        },
        _ => None,
    }
}

/// The microseconds since 1970 of `YYYY-MM-DD HH:MM:SS[.ffffff]`, or the same with a T, as its clock
/// shows them, and how far that is ahead of UTC if it ends in a zone, `Z` or `±HH:MM`.
fn moment(text: &[u8]) -> Option<(i64, Option<i64>)> {
    let (date, rest) = text.split_first_chunk::<10>()?;
    let (&[b' ' | b'T', h, i, b':', m, n, b':', s, t], rest) = rest.split_first_chunk::<9>()?
    else {
        return None;
    };
    let (hour, minute, second) = (digits(&[h, i])?, digits(&[m, n])?, digits(&[s, t])?);
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let (micros, zone) = match rest.strip_prefix(b".") {
        None => (0, rest),
        Some(rest) => {
            let len = rest.iter().take_while(|byte| byte.is_ascii_digit()).count();
            let (fraction, zone) = rest.split_at(len);
            let unit = 10_i64.pow(6_u32.checked_sub(len as u32).filter(|&left| left < 6)?);
            (digits(fraction)? * unit, zone)
        }
    };
    let seconds = days_from_text(date)? * 86_400 + hour * 3600 + minute * 60 + second;
    let ahead = match *zone {
        [] => None,
        [b'Z'] => Some(0),
        [sign @ (b'+' | b'-'), h, i, b':', m, n] => {
            let ahead = (digits(&[h, i])? * 60 + digits(&[m, n])?) * 60 * MICROS_A_SECOND;
            Some(if sign == b'-' { -ahead } else { ahead })
        }
        _ => return None,
    };
    Some((seconds * MICROS_A_SECOND + micros, ahead))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// 2026-01-02 03:04:05.
    const AT: i64 = 1_767_323_045 * MICROS_A_SECOND;

    fn decimal(precision: u8, scale: u8) -> ColumnType {
        ColumnType::Decimal { precision, scale }
    }

    #[test]
    fn a_partitions_text_is_the_value_its_column_stores() {
        use ColumnType::*;
        for (of, text, value) in [
            (Int, "-7", -7),
            (Long, "9007199254740993", 9_007_199_254_740_993),
            (Boolean, "true", 1),
            (Boolean, "false", 0),
            (Date, "1970-01-02", 1),
            (Date, "1969-12-31", -1),
            (Timestamp, "2026-01-02 03:04:05", AT),
            (Timestamp, "2026-01-02 03:04:05.5", AT + 500_000),
            (Timestamp, "2026-01-02T03:04:05.000001", AT + 1),
            (Timestamp, "1969-12-31 23:59:59.999999", -1),
            (Timestamptz, "2026-01-02T03:04:05.000000Z", AT),
            (Timestamptz, "2026-01-02T04:34:05+01:30", AT),
            (Timestamptz, "2026-01-01T19:04:05.000-08:00", AT),
            (decimal(5, 2), "-1.5", -150),
            (decimal(5, 2), "999.99", 99_999),
            (decimal(5, 2), "1.500", 150),
            (decimal(5, 0), "12", 12),
            (decimal(18, 18), "1E-18", 1),
            (decimal(18, 18), "0E-18", 0),
            (
                decimal(18, 0),
                "-999999999999999999",
                -999_999_999_999_999_999,
            ),
        ] {
            let read = constant(of, text).unwrap();
            assert_eq!(read, Constant::Int(value), "{of:?} {text}");
        }
        for (of, text, value) in [
            (Double, "-1.5E-7", -1.5e-7),
            (Double, "Infinity", f64::INFINITY),
            // The nearest of its own width, not of a double's.
            (Float, "0.1", f64::from(0.1_f32)),
        ] {
            let read = constant(of, text).unwrap();
            assert_eq!(read, Constant::Float(value), "{of:?} {text}");
        }
        for (of, text) in [(String, "café \\u0001"), (Binary, "ab")] {
            let bytes = Constant::Bytes(text.into());
            assert_eq!(constant(of, text).unwrap(), bytes, "{of:?} {text}");
        }
    }

    #[test]
    fn an_empty_text_is_null_of_any_type() {
        use ColumnType::*;
        for of in [Int, String, Binary, Boolean, Timestamptz, decimal(38, 2)] {
            assert_eq!(constant(of, "").unwrap(), Constant::Null, "{of:?}");
        }
    }

    /// Which one it is, is not in the log: an error only to who reads the column.
    #[test]
    fn a_value_that_could_be_another_is_not_told() {
        use ColumnType::*;
        for (of, text) in [
            // Of whatever zone its writer was in.
            (Timestamptz, "2026-01-02 03:04:05"),
            (Binary, "\\u0001"),
            (Binary, "é"),
            (decimal(38, 2), "1.50"),
            (Other, "{}"),
        ] {
            let read = constant(of, text).unwrap();
            assert_eq!(read, Constant::Untold, "{of:?} {text}");
        }
    }

    #[test]
    fn a_text_that_is_no_value_of_its_type_is_malformed() {
        use ColumnType::*;
        for (of, text) in [
            (Int, "3000000000"),
            (Int, " 7"),
            (Long, "1.5"),
            (Boolean, "True"),
            (Boolean, "1"),
            (Double, "one"),
            (Date, "1970-02-30"),
            (Date, "1970-1-2"),
            (Timestamp, "2026-01-02 03:04:05Z"),
            (Timestamp, "2026-01-02 03:04:05."),
            (Timestamp, "2026-01-02 03:04:05.1234567"),
            (Timestamp, "2026-01-02 24:04:05"),
            (Timestamp, "2026-01-02"),
            (Timestamptz, "2026-01-02T03:04:05Zulu"),
            (Timestamptz, "2026-01-02"),
            (decimal(5, 2), "1.555"),
            (decimal(5, 2), "1000.00"),
            (decimal(5, 2), "."),
            (decimal(5, 2), "-"),
            (decimal(5, 2), "1.2.3"),
            (decimal(5, 2), "1e"),
            (decimal(5, 2), "--1"),
            (decimal(18, 0), "1E40"),
        ] {
            let read = constant(of, text);
            assert!(
                matches!(read, Err(Error::Malformed(_))),
                "{of:?} {text}: {read:?}"
            );
        }
    }

    #[test]
    fn a_partitions_value_bounds_its_column() {
        let text = || b"a".to_vec();
        let only = |of, constant| only(of, &constant);
        let int = Some(Bounds::Int(7, 7));
        assert_eq!(only(ColumnType::Long, Constant::Int(7)), int);
        let texts = Some(Bounds::Text(text(), text()));
        assert_eq!(only(ColumnType::String, Constant::Bytes(text())), texts);
        assert_eq!(only(ColumnType::Long, Constant::Null), None);
        assert_eq!(only(ColumnType::Double, Constant::Float(1.0)), None);
    }

    #[test]
    fn statistics_bound_a_column_or_say_nothing() {
        let between = |of, least: Json, most: Json| between(of, &least, &most);
        let int = |least, most| Some(Bounds::Int(least, most));
        assert_eq!(
            between(ColumnType::Long, json!(i64::MIN), json!(4)),
            int(i64::MIN, 4)
        );
        let days = between(ColumnType::Date, json!("1970-01-01"), json!("1970-01-03"));
        assert_eq!(days, int(0, 2));
        let time = json!("2026-01-02T03:04:05.000Z");
        // The greatest was rounded down.
        let times = between(ColumnType::Timestamptz, time.clone(), time);
        assert_eq!(times, int(AT, AT + 999));
        let texts = between(ColumnType::String, json!("a"), json!("b"));
        assert_eq!(texts, Some(Bounds::Text(b"a".to_vec(), b"b".to_vec())));
        for (of, least, most) in [
            (ColumnType::Long, Json::Null, json!(1)),
            (ColumnType::Long, json!(1), Json::Null),
            (ColumnType::Long, json!(2), json!(1)),
            (ColumnType::Long, json!(1.5), json!(2)),
            (ColumnType::Long, json!("1"), json!("2")),
            (ColumnType::String, json!("b"), json!("a")),
            (ColumnType::String, json!(1), json!(2)),
            (ColumnType::Double, json!(1.0), json!(2.0)),
            (ColumnType::Other, json!({"a": 1}), json!({"a": 2})),
        ] {
            assert_eq!(between(of, least, most), None, "{of:?}");
        }
    }
}
