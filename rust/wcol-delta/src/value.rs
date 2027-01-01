//! What a file's statistics and its partition say of the values its columns hold. Both only rule
//! files out, so one that cannot be made out says nothing, and is no error.

use serde_json::Value as Json;
use wcol_data::date::{days_from_text, digits};
use wcol_iceberg::{Bounds, ColumnType};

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

/// The bounds of a column of `of` whose one value in a file is `text`, its partition's.
pub(crate) fn only(of: ColumnType, text: &str) -> Option<Bounds> {
    match of {
        ColumnType::String => Some(Bounds::Text(text.into(), text.into())),
        _ => stored(of, text).map(|value| Bounds::Int(value, value)),
    }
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

    #[test]
    fn a_partitions_text_is_the_value_its_column_stores() {
        for (of, text, value) in [
            (ColumnType::Int, "-7", Some(-7)),
            (ColumnType::Int, "3000000000", None),
            (
                ColumnType::Long,
                "9007199254740993",
                Some(9_007_199_254_740_993),
            ),
            (ColumnType::Long, "1.5", None),
            (ColumnType::Date, "1970-01-02", Some(1)),
            (ColumnType::Date, "1970-02-30", None),
            (ColumnType::Timestamp, "2026-01-02 03:04:05", Some(AT)),
            (
                ColumnType::Timestamp,
                "2026-01-02 03:04:05.5",
                Some(AT + 500_000),
            ),
            (
                ColumnType::Timestamp,
                "2026-01-02T03:04:05.000001",
                Some(AT + 1),
            ),
            (
                ColumnType::Timestamp,
                "1969-12-31 23:59:59.999999",
                Some(-1),
            ),
            (ColumnType::Timestamp, "2026-01-02 03:04:05Z", None),
            (ColumnType::Timestamp, "2026-01-02 03:04:05.", None),
            (ColumnType::Timestamp, "2026-01-02 03:04:05.1234567", None),
            (ColumnType::Timestamp, "2026-01-02 24:04:05", None),
            (ColumnType::Timestamp, "2026-01-02", None),
            (
                ColumnType::Timestamptz,
                "2026-01-02T03:04:05.000000Z",
                Some(AT),
            ),
            (
                ColumnType::Timestamptz,
                "2026-01-02T04:34:05+01:30",
                Some(AT),
            ),
            (
                ColumnType::Timestamptz,
                "2026-01-01T19:04:05.000-08:00",
                Some(AT),
            ),
            // Of whatever zone its writer was in.
            (ColumnType::Timestamptz, "2026-01-02 03:04:05", None),
            (ColumnType::Timestamptz, "2026-01-02T03:04:05Zulu", None),
            (ColumnType::Double, "1.0", None),
            (ColumnType::Boolean, "true", None),
        ] {
            let bounds = value.map(|value| Bounds::Int(value, value));
            assert_eq!(only(of, text), bounds, "{of:?} {text}");
        }
        let text = Bounds::Text(b"caf\xc3\xa9".to_vec(), b"caf\xc3\xa9".to_vec());
        assert_eq!(only(ColumnType::String, "café"), Some(text));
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
