use wcol_data::catalog::TimeUnit;

use super::*;

fn written(format: &str, time: i64, per_day: i64) -> String {
    let format = Format::new(format).unwrap();
    let mut out = Vec::new();
    format.write(time, per_day, &mut out);
    assert!(out.len() <= format.width(), "{format:?}");
    String::from_utf8(out).unwrap()
}

/// What DuckDB writes for each, checked there: of days, before the year 0 too, and of times,
/// whose fraction of a second is dropped before 1970 as after.
#[test]
fn a_time_is_written_as_duckdb_writes_it() {
    let day = |year, month, day| days_from_civil(year, month, day);
    let all = "%Y|%y|%m|%d|%H:%M:%S|%b|%B|%a|%A|%j|%%";
    assert_eq!(
        written(all, day(2020, 3, 5), 1),
        "2020|20|03|05|00:00:00|Mar|March|Thu|Thursday|065|%"
    );
    for (year, expected) in [
        (0, "0000|00|065|Sun"),
        (-1, "-1|01|064|Fri"),
        (-44, "-44|44|065|Mon"),
        (-105, "-105|05|064|Tue"),
        (99, "0099|99|064|Thu"),
        (10_000, "10000|00|065|Sun"),
    ] {
        assert_eq!(written("%Y|%y|%j|%a", day(year, 3, 5), 1), expected);
    }
    let nanos = 86_400_000_000_000;
    assert_eq!(written("%Y %H:%M:%S", -1, nanos), "1969 23:59:59");
    assert_eq!(written("día %d/%m, %Hh", 3_600, 86_400), "día 01/01, 01h");
}

/// DuckDB's cast to VARCHAR of each, checked there, within the width its buffer is reserved by.
#[test]
fn a_time_is_cast_as_duckdb_casts_it() {
    let cast = |print: PrintedTime, time| {
        let mut out = Vec::new();
        print.write(time, &mut out);
        assert!(out.len() <= print.width(), "{print:?} {time}");
        String::from_utf8(out).unwrap()
    };
    for (days, expected) in [
        (0, "1970-01-01"),
        (-719_163, "0001-12-31 (BC)"),
        (2_147_483_646, "5881580-07-10"),
        (-2_147_483_646, "5877642-06-25 (BC)"),
        (2_147_483_647, "infinity"),
        (-2_147_483_647, "-infinity"),
    ] {
        assert_eq!(cast(PrintedTime::Date, days), expected);
    }
    let time = |unit, utc, value| cast(PrintedTime::Timestamp { unit, utc }, value);
    use TimeUnit::{Micros, Millis, Nanos, Seconds};
    for (unit, value, expected) in [
        (Micros, 0, "1970-01-01 00:00:00"),
        (Micros, -1, "1969-12-31 23:59:59.999999"),
        (Millis, -100, "1969-12-31 23:59:59.9"),
        (Micros, i64::MAX - 1, "294247-01-10 04:00:54.775806"),
        (
            Micros,
            -9_223_372_022_400_000_000,
            "290309-12-22 (BC) 00:00:00",
        ),
        (Micros, i64::MAX, "infinity"),
        (Nanos, -i64::MAX, "-infinity"),
        (Nanos, 1_500_000_001, "1970-01-01 00:00:01.500000001"),
    ] {
        assert_eq!(time(unit, false, value), expected);
    }
    assert_eq!(
        time(Micros, true, -62_135_596_800_900_000),
        "0001-12-31 (BC) 23:59:59.1+00"
    );
    // No DuckDB timestamp, but a file may hold them.
    for unit in [Seconds, Millis, Micros, Nanos] {
        for value in [i64::MIN, i64::MIN + 2, i64::MAX - 1] {
            time(unit, true, value);
        }
    }
}

#[test]
fn a_format_wcol_does_not_write_is_refused() {
    let long = "x".repeat(FORMAT_BYTES + 1);
    for format in ["", "%", "abc%", "%f", "%-d", "%Q", "%z", "%I %p", &long] {
        assert!(Format::new(format).is_err(), "{format:?}");
    }
}
