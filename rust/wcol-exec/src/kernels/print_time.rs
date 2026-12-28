//! Dates and times as DuckDB prints them, for every result that prints one.

use std::fmt::Write;

use wcol_data::catalog::TimeUnit;
use wcol_data::date::civil_from_days;

use crate::program::compute::Ticks;

/// `YYYY-MM-DD`, `days` after 1970-01-01, and as DuckDB prints a year before 1, its count back
/// from 1 BC and ` (BC)`.
pub(crate) fn write_date(out: &mut impl Write, days: i64) {
    let (year, month, day) = civil_from_days(days);
    let (year, era) = if year < 1 {
        (1 - year, " (BC)")
    } else {
        (year, "")
    };
    let _ = write!(out, "{year:04}-{month:02}-{day:02}{era}");
}

/// `HH:MM:SS`, then the fraction of a second without its trailing zeros, of `value`, a time
/// of day in `unit`.
pub(crate) fn write_time_of_day(out: &mut impl Write, value: i64, unit: TimeUnit) {
    let per_second = 10i64.pow(u32::from(unit.digits()));
    let (seconds, mut fraction) = (value.div_euclid(per_second), value.rem_euclid(per_second));
    let (hours, minutes, seconds) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    let _ = write!(out, "{hours:02}:{minutes:02}:{seconds:02}");
    if fraction > 0 {
        let mut digits = usize::from(unit.digits());
        while fraction % 10 == 0 {
            (fraction, digits) = (fraction / 10, digits - 1);
        }
        let _ = write!(out, ".{fraction:0digits$}");
    }
}

/// [`write_date`], a space and [`write_time_of_day`] of `value`, counting `unit`s from 1970-01-01;
/// an instant (`utc`) with `+00` after it.
pub(crate) fn write_timestamp(out: &mut impl Write, value: i64, unit: TimeUnit, utc: bool) {
    let per_day = Ticks::Of(unit).per_day();
    write_date(out, value.div_euclid(per_day));
    let _ = out.write_char(' ');
    write_time_of_day(out, value.rem_euclid(per_day), unit);
    if utc {
        let _ = out.write_str("+00");
    }
}
