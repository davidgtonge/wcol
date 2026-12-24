//! Queries over PyIceberg's tables (`tests/fixtures/iceberg/make.py`), from a catalog and an S3 in
//! this process. The answers are those `tests/iceberg-job.test.ts` has of the Cloudflare host.

mod common;
mod warehouse;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::TOKEN;
use serde_json::{json, Value};
use warehouse::{client, expected, table, warehouse};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_server::lake::{Lake, Limits, Table};

const BUDGET: u64 = 1 << 30;

fn rows_on(lake: &Lake, tables: &[Table], sql: &str, workers: usize) -> WcolResult<Value> {
    let limits = Limits {
        scans: workers as u32,
        memory: BUDGET,
        row_cap: 0,
        ahead: 32 << 20,
        time: None,
    };
    let tables = (tables.iter().map(|table| lake.locate(table))).collect::<WcolResult<Vec<_>>>()?;
    let answer = lake.plan(&tables, sql, limits)?.run(workers)?;
    Ok(serde_json::from_str::<Value>(&answer.json).unwrap()["rows"].clone())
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

/// Once connected, a query on data that nobody has read opens no connection.
#[test]
fn a_query_finds_its_connections_open() {
    let served = Arc::new(common::Lake {
        // Longer than it takes to ask on all of them, so that none is used twice.
        latency: Duration::from_millis(100),
        ..warehouse()
    });
    let lake = client(&served, TOKEN);
    let events = table("t", "events");
    lake.connect(&lake.locate(&events).unwrap()).unwrap();
    let open = served.connections.load(Ordering::Relaxed);
    assert!(open > 64, "{open}");
    rows_on(&lake, &[events], "SELECT * FROM t", 4).unwrap();
    assert_eq!(served.connections.load(Ordering::Relaxed), open);
}

/// Once a query has read a table, the same one asks S3 for nothing; and a table that moved on is
/// read as it is now.
#[test]
fn a_second_query_asks_s3_for_nothing() {
    let served = Arc::new(warehouse());
    let lake = client(&served, TOKEN);
    let sql = "SELECT COUNT(*), SUM(id) FROM t WHERE id > (SELECT AVG(id) FROM t)";
    let first = rows_on(&lake, &[table("t", "trimmed")], sql, 4).unwrap();
    let asked = lake.s3.usage().requests;
    assert!(asked > 0);
    assert_eq!(
        rows_on(&lake, &[table("t", "trimmed")], sql, 4).unwrap(),
        first
    );
    assert_eq!(lake.s3.usage().requests, asked);
    assert!(lake.blocks.usage().hits > 0);

    let count = |lake: &Lake| rows_on(lake, &[table("t", "trimmed")], "SELECT COUNT(*) FROM t", 1);
    assert_ne!(count(&lake).unwrap(), json!([[299]]));
    let mut tables = served.tables.lock().unwrap();
    let events = tables["db/tables/events"].clone();
    tables.insert("db/tables/trimmed".into(), events);
    drop(tables);
    assert_eq!(count(&lake).unwrap(), json!([[299]]));
}

#[test]
fn asks_again_where_s3_was_busy() {
    let served = Arc::new(common::Lake {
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
    let refused = |lake: &Lake, name: &str, why: &str| {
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
