//! Queries over PyIceberg's tables (`tests/fixtures/iceberg/make.py`), from a catalog and an S3 in
//! this process. The answers are those `tests/iceberg-job.test.ts` has of the Cloudflare host.

mod warehouse;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use warehouse::{client, expected, table, warehouse};
use warehouse::{Served, TOKEN};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::job::{Dialect, JobTime, Sql};
use wcol_server::query::{Limits, Opened};
use wcol_tables::engine::Engine;
use wcol_tables::tables::{Table, Version};

const BUDGET: u64 = 1 << 30;

fn answer_on(lake: &Engine, tables: &[Table], sql: Sql, workers: usize) -> WcolResult<Value> {
    let limits = Limits {
        workers,
        memory: BUDGET,
        row_cap: 0,
        answer: u64::MAX,
        ahead: 32 << 20,
    };
    let tables = (tables
        .iter()
        .map(|table| lake.locate(table, None, &Until::Never)))
    .collect::<WcolResult<Vec<_>>>()?;
    let query = Opened::new(lake, &tables, sql, limits, &Until::Never)?;
    let answer = query.plan()?.run(workers, &Until::Never)??;
    Ok(serde_json::from_str(&answer.json).unwrap())
}

fn rows_on(lake: &Engine, tables: &[Table], sql: &str, workers: usize) -> WcolResult<Value> {
    Ok(answer_on(lake, tables, sql.into(), workers)?["rows"].clone())
}

fn sum(ids: &[i64]) -> i64 {
    ids.iter().sum()
}

#[test]
fn answers_over_renamed_added_and_deleted() {
    let lake = client(&Arc::new(warehouse()), TOKEN);
    let events: Vec<i64> = (100..400).filter(|id| *id != 150).collect();
    let deleted: Vec<i64> = serde_json::from_value(expected()["deleted_ids"].clone()).unwrap();
    let trimmed: Vec<i64> = (events.iter().copied())
        .filter(|id| !deleted.contains(id))
        .collect();
    // Ids are whole, so one is above their mean when its multiple by their count is above the sum.
    let above = |ids: &[i64]| -> Vec<i64> {
        let (count, sum) = (ids.len() as i64, sum(ids));
        ids.iter().copied().filter(|id| id * count > sum).collect()
    };
    let cases = [
        (
            "events",
            "SELECT COUNT(*), SUM(id), COUNT(country) FROM t",
            json!([[299, sum(&events), 100]]),
        ),
        (
            "events",
            "SELECT id, user_name, country FROM t WHERE id IN (150, 299, 300) ORDER BY id",
            json!([[299, "user4", null], [300, "user0", "GB"]]),
        ),
        (
            "events",
            "SELECT COUNT(*) FROM t WHERE id > (SELECT AVG(id) FROM t)",
            json!([[above(&events).len()]]),
        ),
        (
            "trimmed",
            "SELECT COUNT(*), MIN(id), SUM(id) FROM t",
            json!([[trimmed.len(), trimmed[0], sum(&trimmed)]]),
        ),
        (
            "trimmed",
            "SELECT COUNT(*), SUM(id) FROM t WHERE id > (SELECT AVG(id) FROM t)",
            json!([[above(&trimmed).len(), sum(&above(&trimmed))]]),
        ),
    ];
    for workers in [1, 4] {
        for (name, sql, rows) in &cases {
            let got = rows_on(&lake, &[table("t", name)], sql, workers).unwrap();
            assert_eq!(got, *rows, "{sql} on {workers}");
        }
    }
}

#[test]
fn joins_two_tables() {
    let lake = client(&Arc::new(warehouse()), TOKEN);
    let tables = [table("a", "events"), table("b", "trimmed")];
    let sql = "SELECT COUNT(*) FROM a JOIN b ON a.id = b.id";
    let deleted = expected()["deleted_ids"].as_array().unwrap().len();
    assert_eq!(
        rows_on(&lake, &tables, sql, 4).unwrap(),
        json!([[299 - deleted]])
    );
}

#[test]
fn reads_only_files_the_filter_may_pass() {
    let served = Arc::new(warehouse());
    let cases = [
        ("events", "id >= 300", 100, 1),
        ("events", "id > 1000", 0, 0),
        ("events", "id >= 199", 201, 3),
        ("visits", "country = 'GB'", 150, 3),
        ("visits", "at >= TIMESTAMP '2026-03-03 00:00:00'", 100, 2),
    ];
    for (name, filter, count, files) in cases {
        served.asked.lock().unwrap().clear();
        // One that has kept nothing.
        let lake = client(&served, TOKEN);
        let sql = format!("SELECT COUNT(*) FROM t WHERE {filter}");
        assert_eq!(
            rows_on(&lake, &[table("t", name)], &sql, 2).unwrap(),
            json!([[count]]),
            "{sql}"
        );
        let asked = served.asked.lock().unwrap();
        let mut read: Vec<&String> = (asked.iter().map(|(path, _)| path))
            .filter(|path| path.contains("/data/"))
            .collect();
        read.sort();
        read.dedup();
        assert_eq!(read.len(), files, "{sql}");
    }
}

/// A table of three days, from 1 March 2026: the day that its files are picked by is the day that its
/// rows are, whatever the clock says by then.
#[test]
fn files_and_rows_are_picked_by_one_reading_of_the_clock() {
    let served = Arc::new(warehouse());
    for (day, count) in [(20_513, 300), (20_515, 100), (20_516, 0)] {
        let sql = Sql {
            now: JobTime::of_micros(day * 86_400_000_000),
            ..Sql::from("SELECT COUNT(*) FROM t WHERE at >= CURRENT_DATE")
        };
        let lake = client(&served, TOKEN);
        let answer = answer_on(&lake, &[table("t", "visits")], sql, 2).unwrap();
        assert_eq!(answer["rows"], json!([[count]]), "{day}");
    }
}

/// Once connected, a query on data that nobody has read opens no connection.
#[test]
fn a_query_finds_its_connections_open() {
    let served = Arc::new(Served {
        // Longer than it takes to ask on all of them, so that none is used twice.
        latency: Duration::from_millis(100),
        ..warehouse()
    });
    let engine = client(&served, TOKEN);
    let events = table("t", "events");
    let Version::Snapshot(snapshot) = engine.locate(&events, None, &Until::Never).unwrap() else {
        panic!("an Iceberg table of files");
    };
    engine.remote.as_ref().unwrap().connect(&snapshot).unwrap();
    let open = served.connections.load(Ordering::Relaxed);
    assert!(open > 64, "{open}");
    rows_on(&engine, &[events], "SELECT * FROM t", 4).unwrap();
    assert_eq!(served.connections.load(Ordering::Relaxed), open);
}

/// Once a query has read a table, the same one asks S3 for nothing; and a table that moved on is
/// read as it is now.
#[test]
fn a_second_query_asks_s3_for_nothing() {
    let served = Arc::new(warehouse());
    let engine = client(&served, TOKEN);
    let lake = engine.lake().unwrap();
    let sql = "SELECT COUNT(*), SUM(id) FROM t WHERE id > (SELECT AVG(id) FROM t)";
    let first = rows_on(&engine, &[table("t", "trimmed")], sql, 4).unwrap();
    let asked = lake.s3.usage().requests;
    assert!(asked > 0);
    assert_eq!(
        rows_on(&engine, &[table("t", "trimmed")], sql, 4).unwrap(),
        first
    );
    assert_eq!(lake.s3.usage().requests, asked);
    assert!(engine.remote.as_ref().unwrap().blocks.usage().hits > 0);

    let count =
        |lake: &Engine| rows_on(lake, &[table("t", "trimmed")], "SELECT COUNT(*) FROM t", 1);
    assert_ne!(count(&engine).unwrap(), json!([[299]]));
    let mut tables = served.tables.lock().unwrap();
    let events = tables["db/tables/events"].clone();
    tables.insert("db/tables/trimmed".into(), events);
    drop(tables);
    assert_eq!(count(&engine).unwrap(), json!([[299]]));
}

#[test]
fn asks_again_where_s3_was_busy() {
    let served = Arc::new(Served {
        failures: Mutex::new(3),
        ..warehouse()
    });
    let lake = client(&served, TOKEN);
    let sql = "SELECT COUNT(*) FROM t";
    assert_eq!(
        rows_on(&lake, &[table("t", "events")], sql, 1).unwrap(),
        json!([[299]])
    );

    *served.failures.lock().unwrap() = u32::MAX;
    let lake = client(&served, TOKEN);
    let failed = rows_on(&lake, &[table("t", "events")], sql, 1).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable);
    assert!(failed.as_str().contains("503"), "{failed}");
}

#[test]
fn says_why_it_cannot_read_a_table_and_never_the_token() {
    let served = Arc::new(warehouse());
    let refused = |lake: &Engine, name: &str, why: &str| {
        let failed = rows_on(lake, &[table("t", name)], "SELECT COUNT(*) FROM t", 1).unwrap_err();
        assert_eq!(failed.class(), ErrorClass::BadInput);
        assert!(failed.as_str().contains(why), "{failed}");
        assert!(!failed.as_str().contains(TOKEN));
    };
    refused(
        &client(&served, TOKEN),
        "nope",
        "table db.nope: it answered 404",
    );
    refused(
        &client(&served, "a-test-token-old"),
        "events",
        "it answered 401",
    );

    let mut gone = warehouse();
    gone.objects.retain(|path, _| !path.contains("/data/"));
    refused(
        &client(&Arc::new(gone), TOKEN),
        "events",
        "there is no such file (404",
    );
}

/// The answers are Trino's by its documentation and source, not by a run of it.
#[test]
fn answers_trinos_sql_as_trino_does() {
    let lake = client(&Arc::new(warehouse()), TOKEN);
    let cases = [
        // 2026-03-01 is a Sunday.
        (
            "visits",
            "SELECT day_of_week(at), COUNT(*) FROM t GROUP BY 1 ORDER BY 1",
            json!(["_col0", "_col1"]),
            json!([[1, 100], [2, 100], [7, 100]]),
        ),
        (
            "visits",
            "SELECT date_trunc('month', date(at)) AS Month, COUNT(*) AS n FROM t
             WHERE date(at) = DATE '2026-03-02' GROUP BY 1",
            json!(["month", "n"]),
            json!([["2026-03-01", 100]]),
        ),
        (
            "visits",
            "SELECT to_unixtime(at) FROM t WHERE id = 1",
            json!(["_col0"]),
            json!([[1_772_324_040]]),
        ),
        // A tie goes away from zero.
        (
            "visits",
            "SELECT CAST(CAST(id AS DOUBLE) / 2 AS BIGINT) AS up,
             CAST(CAST(0 - id AS DOUBLE) / 2 AS INTEGER) AS down, round(CAST(id AS DOUBLE) / 4, 1) AS r
             FROM t WHERE id IN (1, 3, 5) ORDER BY id",
            json!(["up", "down", "r"]),
            json!([[1, -1, 0.3], [2, -2, 0.8], [3, -3, 1.3]]),
        ),
        (
            "visits",
            "SELECT country, CAST(AVG(id) AS BIGINT) AS a, CAST(SUM(id) AS BIGINT) AS s FROM t
             WHERE id IN (0, 1, 4, 5) GROUP BY country ORDER BY country",
            json!(["country", "a", "s"]),
            json!([["DE", 3, 6], ["GB", 2, 4]]),
        ),
        (
            "visits",
            "SELECT CAST(a AS BIGINT) AS up FROM (SELECT AVG(id) AS a FROM t WHERE id IN (2, 3)) AS s",
            json!(["up"]),
            json!([[3]]),
        ),
        (
            "visits",
            "SELECT day_of_month(at) AS d, COUNT(*) AS n FROM t GROUP BY day_of_month(at)
             HAVING CAST(AVG(id) AS BIGINT) = 150",
            json!(["d", "n"]),
            json!([[2, 100]]),
        ),
        // From 23:06 to midnight, and from a week before to those: only whole units count.
        (
            "visits",
            "SELECT date_diff('day', a, b), date_diff('hour', b, a), date_diff('minute', b, a),
             date_diff('week', DATE '2026-02-22', a), date_diff('month', DATE '2026-02-02', b)
             FROM (SELECT MIN(at) AS a, MAX(at) AS b FROM t WHERE id IN (99, 100)) AS s",
            json!(["_col0", "_col1", "_col2", "_col3", "_col4"]),
            json!([[0, 0, -54, 1, 1]]),
        ),
        (
            "visits",
            "SELECT date_diff('minute', MIN(at), MAX(at)) AS m FROM t WHERE id IN (99, 100)",
            json!(["m"]),
            json!([[54]]),
        ),
        // Line breaks and tabs are spaces, and one that does not break is not.
        (
            "events",
            "SELECT trim(concat('\t ', country, '\r\n')) AS a, rtrim(concat(country, '\u{A0}\n')) AS b,
             trim(LEADING 'G' FROM country) AS c FROM t WHERE id = 300",
            json!(["a", "b", "c"]),
            json!([["GB", "GB\u{A0}", "B"]]),
        ),
        // A `$` is also before the last line break; each match is replaced; no match is NULL.
        (
            "events",
            "SELECT COUNT(*) FROM t WHERE regexp_like(concat(country, '\n'), '^G[A-C]$')
             AND id IN (299, 300)",
            json!(["_col0"]),
            json!([[1]]),
        ),
        (
            "events",
            "SELECT regexp_replace(user_name, '[a-z]', '<$0>') AS a, regexp_replace(user_name, 's|r') AS b,
             regexp_extract(user_name, '([a-z]+)([0-9])', 2) AS c, regexp_extract(user_name, 'x') AS d,
             regexp_count(user_name, '[a-z]') AS e, regexp_extract(country, '.') AS f
             FROM t WHERE id IN (299, 300) ORDER BY id",
            json!(["a", "b", "c", "d", "e", "f"]),
            json!([
                ["<u><s><e><r>4", "ue4", "4", null, 4, null],
                ["<u><s><e><r>0", "ue0", "0", null, 4, "G"]
            ]),
        ),
        // One NULL makes the answer NULL.
        (
            "events",
            "SELECT concat(user_name, '-', country), greatest(user_name, country), least(id, 299),
             mod(id, 10) FROM t WHERE id IN (299, 300) ORDER BY id",
            json!(["_col0", "_col1", "_col2", "_col3"]),
            json!([[null, null, 299, 9], ["user0-GB", "user0", 299, 0]]),
        ),
        (
            "events",
            "SELECT greatest(MAX(country), 'A'), greatest(MIN(id), 300) FROM t WHERE id < 200",
            json!(["_col0", "_col1"]),
            json!([[null, 300]]),
        ),
        (
            "events",
            "SELECT greatest(id, 398) AS g, COUNT(*) AS n FROM t GROUP BY greatest(id, 398) ORDER BY g",
            json!(["g", "n"]),
            json!([[398, 298], [399, 1]]),
        ),
        (
            "events",
            "SELECT approx_distinct(id) FROM t WHERE id IN (299, 300)",
            json!(["_col0"]),
            json!([[2]]),
        ),
        (
            "events",
            "SELECT ID FROM t ORDER BY id OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
            json!(["id"]),
            json!([[101], [102]]),
        ),
        (
            "events",
            "SELECT * FROM (SELECT MAX(id), COUNT(*) FROM t) AS s",
            json!(["_col0", "_col1"]),
            json!([[399, 299]]),
        ),
        (
            "events",
            "SELECT id + 1 FROM t WHERE id = 100 UNION ALL SELECT id FROM t WHERE id = 200 ORDER BY 1",
            json!(["_col0"]),
            json!([[101], [200]]),
        ),
    ];
    for workers in [1, 4] {
        for (name, text, columns, rows) in &cases {
            let dialect = Dialect::Trino;
            let got = answer_on(
                &lake,
                &[table("t", name)],
                Sql {
                    dialect,
                    ..(*text).into()
                },
                workers,
            );
            let got = got.unwrap_or_else(|why| panic!("{text}: {why}"));
            assert_eq!((&got["columns"], &got["rows"]), (columns, rows), "{text}");
        }
    }
}
