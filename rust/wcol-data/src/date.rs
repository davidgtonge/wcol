//! Days since 1970-01-01 and the proleptic Gregorian dates they name (Howard Hinnant's
//! `days_from_civil` and `civil_from_days`), as DuckDB counts them.

/// The year, month (1 to 12) and day of the month `days` after 1970-01-01.
pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// The days after 1970-01-01 of `day` of `month` (1 to 12) in `year`, which the caller has
/// checked name a date.
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The days after 1970-01-01 of a date written `YYYY-MM-DD`; none if `text` is not one.
#[inline]
pub fn days_from_text(text: &[u8]) -> Option<i64> {
    let &[a, b, c, d, b'-', e, f, b'-', g, h] = text else {
        return None;
    };
    let (year, month, day) = (digits(&[a, b, c, d])?, digits(&[e, f])?, digits(&[g, h])?);
    let date = (1..=12).contains(&month) && (1..=month_length(year, month)).contains(&day);
    date.then(|| days_from_civil(year, month, day))
}

/// The days of `month` (1 to 12) in `year`.
fn month_length(year: i64, month: i64) -> i64 {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    match month {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `time`, counted `per_day` a day from 1970-01-01, moved `months` months and then `add`, as
/// DuckDB adds an INTERVAL: the time of day is kept, and the day of the month, or the new
/// month's last where it is shorter. `None` past `i64`.
#[inline]
pub fn shift(time: i64, per_day: i64, months: i32, add: i64) -> Option<i64> {
    if months == 0 {
        return time.checked_add(add);
    }
    let (year, month, day) = civil_from_days(time.div_euclid(per_day));
    let count = year * 12 + month - 1 + i64::from(months);
    let (year, month) = (count.div_euclid(12), count.rem_euclid(12) + 1);
    let days = days_from_civil(year, month, day.min(month_length(year, month)));
    days.checked_mul(per_day)?
        .checked_add(time.rem_euclid(per_day))?
        .checked_add(add)
}

/// The DATE `days` after `day`, both in days, as DuckDB adds an INTEGER to a DATE: an infinite one,
/// the greatest an `i32` holds or that negated, stays as it is. `None` past the finite ones.
#[inline]
pub fn add_days(day: i64, days: i64) -> Option<i64> {
    const INFINITY: i64 = i32::MAX as i64;
    if day == INFINITY || day == -INFINITY {
        return Some(day);
    }
    (day.checked_add(days)).filter(|day| (1 - INFINITY..INFINITY).contains(day))
}

/// The number that `text`'s digits write, at most 18 of them, if they are all digits.
#[inline]
pub fn digits(text: &[u8]) -> Option<i64> {
    text.iter()
        .try_fold(0, |value, byte| match byte.wrapping_sub(b'0') {
            digit @ 0..=9 => Some(value * 10 + i64::from(digit)),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_a_date_or_none() {
        for (text, days) in [
            ("1970-01-01", Some(0)),
            ("1969-12-31", Some(-1)),
            ("2013-07-01", Some(15_887)),
            ("2000-02-29", Some(11_016)),
            ("0000-01-01", Some(-719_528)),
            ("2013-02-29", None),
            ("1900-02-29", None),
            ("2013-13-01", None),
            ("2013-04-31", None),
            ("2013-01-00", None),
            ("2013-7-1", None),
            ("2013/07/01", None),
            ("+013-07-01", None),
            ("2013-07-01 ", None),
        ] {
            assert_eq!(days_from_text(text.as_bytes()), days, "{text}");
        }
    }

    /// DuckDB's answers: a month's end clamps to a shorter month's, and the time is kept.
    #[test]
    fn months_clamp_to_a_shorter_month() {
        let day = |text: &str| days_from_text(text.as_bytes()).unwrap();
        for (from, months, to) in [
            ("2020-01-31", 1, "2020-02-29"),
            ("2020-03-31", -1, "2020-02-29"),
            ("2020-02-29", 12, "2021-02-28"),
            ("2019-12-15", 1, "2020-01-15"),
            ("0001-01-01", -1, "0000-12-01"),
        ] {
            assert_eq!(
                shift(day(from), 1, months, 0),
                Some(day(to)),
                "{from} {months}"
            );
        }
        // A second before February ends the last day of January.
        let time = day("2020-02-01") * 86_400 - 1;
        let moved = day("2020-02-29") * 86_400 + 86_399;
        assert_eq!(shift(time, 86_400, 1, 0), Some(moved));
        assert_eq!(shift(i64::MAX, 86_400, 0, 1), None);
        assert_eq!(shift(i64::MAX, 86_400, 1, 0), None);
    }

    /// DuckDB's answers: an infinite DATE stays, and a finite one never becomes infinite.
    #[test]
    fn days_are_added_within_the_finite_dates() {
        const INFINITY: i64 = i32::MAX as i64;
        for (day, days, sum) in [
            (0, -7, Some(-7)),
            (INFINITY, -1, Some(INFINITY)),
            (-INFINITY, i64::MAX, Some(-INFINITY)),
            (INFINITY - 2, 1, Some(INFINITY - 1)),
            (INFINITY - 1, 1, None),
            (1 - INFINITY, -1, None),
            (1, i64::MAX, None),
        ] {
            assert_eq!(add_days(day, days), sum, "{day} {days}");
        }
    }

    /// Each day from 2000 BC to AD 3000 names the date that names it, one after the other.
    #[test]
    fn days_and_dates_round_trip() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(15_901), (2013, 7, 15));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        let mut last = civil_from_days(-1_450_000);
        for days in -1_449_999..376_000 {
            let date = civil_from_days(days);
            assert_eq!(days_from_civil(date.0, date.1, date.2), days);
            assert!(date > last);
            last = date;
        }
    }
}
