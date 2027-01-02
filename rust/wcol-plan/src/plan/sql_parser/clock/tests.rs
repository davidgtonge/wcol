use super::*;
use crate::plan::sql_parser::{parse, parse_query, settle, Written};
use wcol_data::catalog::PhysicalType;

/// 2026-12-28 17:13:42.194122.
const NOW: i64 = 1_798_478_022_194_122;

fn table() -> TableShape<'static> {
    TableShape {
        name: "t",
        columns: vec!["d", "ts", "LocalTimestamp"],
        #[cfg(feature = "trino")]
        alike: Vec::new(),
        key: Box::new(|_| None),
        stored: vec![PhysicalType::Int64; 3],
        rows: 0,
        values: Box::new(|_| None),
    }
}

fn read<'a>(
    sql: &'a str,
    now: Option<JobTime>,
    names: &'a Names,
) -> Result<Written<'a>, PlanError> {
    let mut query = parse(sql).unwrap();
    set_clock(&mut query, &[table()], now, Some(names))?;
    settle(&mut query);
    Ok(query)
}

/// Each query at [`NOW`] is the one beside it, its constants written out.
#[test]
fn a_reading_is_the_constant_it_is_when_the_job_was_accepted() {
    const DATE: &str = "CAST('2026-12-28' AS date)";
    const LOCAL: &str = "CAST('2026-12-28 17:13:42.194122' AS timestamp)";
    const INSTANT: &str = "CAST('2026-12-28 17:13:42.194122' AS timestamptz)";
    let now = JobTime::of_micros(NOW);
    for (sql, constants) in [
        (
            "SELECT Current_Date, today() AS b, current_date() AS c FROM t",
            format!("SELECT {DATE} AS \"Current_Date\", {DATE} AS b, {DATE} AS c FROM t"),
        ),
        (
            "SELECT NOW(), current_timestamp AS b, get_current_timestamp() AS c FROM t",
            format!("SELECT {INSTANT} AS \"now()\", {INSTANT} AS b, {INSTANT} AS c FROM t"),
        ),
        (
            "SELECT current_localtimestamp() AS a, MAX(current_date - 7) FROM t",
            format!("SELECT {LOCAL} AS a, MAX({DATE} - 7) AS \"max((current_date - 7))\" FROM t"),
        ),
        // At any depth, and in each clause.
        (
            "WITH w AS (SELECT d FROM t WHERE d > current_date) SELECT d FROM w
             JOIN (SELECT ts FROM t WHERE ts < (SELECT now() AS n)) AS o ON w.d = current_date
             GROUP BY d HAVING MAX(d) < current_date ORDER BY current_date - d",
            format!(
                "WITH w AS (SELECT d FROM t WHERE d > {DATE}) SELECT d FROM w
                 JOIN (SELECT ts FROM t WHERE ts < (SELECT {INSTANT} AS n)) AS o ON w.d = {DATE}
                 GROUP BY d HAVING MAX(d) < {DATE} ORDER BY {DATE} - d"
            ),
        ),
        // An alias of the same reading is that, whichever of the two a name is read as.
        (
            "SELECT current_date AS CURRENT_DATE FROM t ORDER BY current_date",
            format!("SELECT {DATE} AS CURRENT_DATE FROM t ORDER BY {DATE}"),
        ),
    ] {
        let names = [Names::default(), Names::default()];
        let read = |sql, names| read(sql, now, names).unwrap();
        assert_eq!(read(sql, &names[0]), read(&constants, &names[1]), "{sql}");
    }
}

#[test]
fn a_columns_name_is_no_reading() {
    let names = Names::default();
    for sql in [
        "SELECT localtimestamp FROM t",
        "SELECT ts AS current_date FROM t ORDER BY current_date",
        "SELECT current_date FROM (SELECT ts AS Current_Date FROM t)",
        "SELECT current_date FROM (SELECT ts FROM t) AS o(current_date)",
        "WITH w(current_date) AS (SELECT ts FROM t) SELECT current_date FROM w",
        "SELECT t.current_date, now FROM t",
    ] {
        let read = read(sql, None, &names);
        assert_eq!(read.unwrap(), parse_query(sql).unwrap(), "{sql}");
    }
}

#[test]
fn a_reading_without_a_clock_is_refused() {
    let names = Names::default();
    for sql in [
        "SELECT now() FROM t",
        "SELECT d FROM t WHERE d IN (SELECT current_date AS d)",
    ] {
        assert!(read(sql, None, &names).is_err(), "{sql}");
        assert!(reads_clock(&mut parse(sql).unwrap()), "{sql}");
    }
    assert!(!reads_clock(&mut parse("SELECT now FROM t").unwrap()));
}

#[test]
fn a_time_is_of_the_years_1_to_9999() {
    let [first, last] = [-62_135_596_800_000_000, 253_402_300_799_999_999];
    for (micros, taken) in [
        (first, true),
        (first - 1, false),
        (last, true),
        (last + 1, false),
    ] {
        assert_eq!(JobTime::of_micros(micros).is_some(), taken, "{micros}");
    }
}
