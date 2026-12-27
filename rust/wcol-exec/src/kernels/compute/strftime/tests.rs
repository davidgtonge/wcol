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

#[test]
fn a_format_wcol_does_not_write_is_refused() {
    let long = "x".repeat(FORMAT_BYTES + 1);
    for format in ["", "%", "abc%", "%f", "%-d", "%Q", "%z", "%I %p", &long] {
        assert!(Format::new(format).is_err(), "{format:?}");
    }
}
