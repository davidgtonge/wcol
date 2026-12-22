//! A LIMIT with no ORDER BY. A GROUP BY under one streams at its merging finaliser: it keeps
//! the groups that land first within the limit and drops the rest as they land, while every
//! producer runs to its end. A row query's scans end once each has the rows the limit takes. The
//! run ends cleanly, within its budget, with as many rows as the limit asks, each of the whole
//! answer.

#[path = "../common/jobs.rs"]
mod jobs;

use std::collections::HashSet;
use std::fs::File;
use std::sync::Arc;
use std::time::Duration;

use jobs::{hits_subset_path, BATCH_ROWS};
use serde_json::{Map, Value};
use wcol::native_job::{footer, json_body, plan, run_job};
use wcol::run_native::{check_budget, Executor, Order, Source, Threads};
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};

/// Rows an answer may hold, so no answer is cut short.
const ROW_CAP: u32 = 100_000;

/// A hash aggregate over the sample's users: thousands of groups, sent by every reducer to one
/// finaliser.
const GROUPS: &str = "SELECT UserID, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY UserID";

const NODES: u32 = 4;

fn request<'a>(body: &'a str, footer: &Arc<Plan>) -> PlanRequest<'a> {
    PlanRequest {
        max_nodes: NODES,
        batch_rows: BATCH_ROWS,
        body,
        footers: vec![footer.clone()],
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

fn threads() -> Executor {
    Executor::Threads(Threads::new(NODES as usize))
}

/// An answer's rows, each as its JSON; none cut short.
fn rows(json: &str) -> Vec<String> {
    let value: Value = serde_json::from_str(json).unwrap();
    assert!(value.get("truncated").is_none(), "{json:.300}");
    let rows = value["rows"].as_array().unwrap();
    rows.iter().map(Value::to_string).collect()
}

#[test]
fn a_limit_without_order_ends_its_producers_cleanly() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let body = json_body("hits", GROUPS, ROW_CAP, None, &Map::new());
    let every_request = request(&body, &footer);
    let every_job = plan(&every_request).unwrap();
    let every = run_job(
        &[Source::File(&file)],
        &every_request,
        &every_job,
        threads(),
        None,
    )
    .unwrap();
    let every: HashSet<String> = rows(&every.json).into_iter().collect();
    assert!(every.len() > 1000, "{} groups", every.len());
    for (limit, want) in [(" LIMIT 5", 5), (" LIMIT 7 OFFSET 3", 7)] {
        let sql = format!("{GROUPS}{limit}");
        let body = json_body("hits", &sql, ROW_CAP, None, &Map::new());
        let request = request(&body, &footer);
        let job = plan(&request).unwrap();
        let JobPlan::Json { exec, .. } = &job else {
            panic!("{sql}: expected a JSON job");
        };
        let budget = check_budget(exec, threads(), u64::MAX).unwrap() + (64 << 20);
        let ran = run_job(
            &[Source::File(&file)],
            &request,
            &job,
            threads(),
            Some(budget),
        )
        .unwrap();
        for graph in &ran.graphs {
            let memory = graph.run.memory;
            assert!(memory.peak <= memory.budget, "{sql}: {memory:?}");
        }
        let json = &ran.json;
        let rows = rows(json);
        assert_eq!(rows.len(), want, "{sql}: {json:.300}");
        let distinct: HashSet<&String> = rows.iter().collect();
        assert_eq!(distinct.len(), want, "{sql}: each group once");
        assert!(
            rows.iter().all(|row| every.contains(row)),
            "{sql}: {json:.300}"
        );
    }
}

/// The rows of `sql`'s answer over the sample, and the rows its scans decoded into batches.
fn answer(sql: &str, footer: &Arc<Plan>, file: &File, executor: Executor) -> (Vec<String>, u64) {
    let body = json_body("hits", sql, ROW_CAP, None, &Map::new());
    let request = request(&body, footer);
    let job = plan(&request).unwrap();
    let ran = run_job(&[Source::File(file)], &request, &job, executor, None).unwrap();
    let scanned = |run: &wcol::native_job::GraphRun| run.run.pipeline.scanner.batch_rows;
    (rows(&ran.json), ran.graphs.iter().map(scanned).sum())
}

#[test]
fn a_row_limit_without_order_scans_only_until_it_has_its_rows() {
    const TABLE: u64 = 500_000;
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    // Each query, the rows of its answer, and the most its scans may decode.
    let cases = [
        ("SELECT UserID, URL FROM hits LIMIT 10", 10, 1024),
        ("SELECT UserID FROM hits LIMIT 0", 0, 0),
        // Past the first row group.
        (
            "SELECT UserID FROM hits LIMIT 10 OFFSET 200000",
            10,
            TABLE / 2,
        ),
        ("SELECT UserID FROM hits LIMIT 10 OFFSET 499995", 5, TABLE),
        // 32 rows of the sample match, so the scans read on: to the end when they are too few.
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 20",
            20,
            TABLE,
        ),
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 40",
            32,
            TABLE,
        ),
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 0 LIMIT 5",
            5,
            TABLE / 2,
        ),
    ];
    // The last two land reads late, some for scans that have ended.
    let late = Threads {
        io_jitter: Some((7, Duration::from_millis(2))),
        ..Threads::new(NODES as usize)
    };
    let orders = [Order::Tiers, Order::Seeded(3)].map(Executor::from);
    for executor in [threads(), orders[0], orders[1], late.into()] {
        for (sql, want, most) in cases {
            let (rows, scanned) = answer(sql, &footer, &file, executor);
            assert_eq!(rows.len(), want, "{sql}");
            assert!(scanned <= most, "{sql}: {scanned} rows scanned");
        }
        let counted = [
            (
                "SELECT COUNT(*) FROM (SELECT UserID FROM hits LIMIT 1000) AS t",
                1000,
            ),
            (
                "SELECT COUNT(*) FROM (SELECT UserID FROM hits LIMIT 600000) AS t",
                TABLE,
            ),
            (
                "WITH t AS (SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 30) \
                 SELECT COUNT(*) FROM t",
                30,
            ),
        ];
        for (sql, want) in counted {
            let (rows, _) = answer(sql, &footer, &file, executor);
            assert_eq!(rows, [format!("[{want}]")], "{sql}");
        }
    }
}

/// The sample's pages, one a column chunk, do not all fit a scan at once: a few whole rows of it
/// are picked by the filter's columns, then read back.
#[test]
fn a_row_limit_without_order_reads_wide_rows_late() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let few = "SELECT * FROM hits WHERE AdvEngineID = 52";
    let whole = |sql: &str| answer(sql, &footer, &file, threads()).0;
    let every: HashSet<String> = whole(&format!("{few} ORDER BY EventTime LIMIT 100"))
        .into_iter()
        .collect();
    assert_eq!(every.len(), 32);
    for (limit, want) in [
        (" LIMIT 20", 20),
        (" LIMIT 40", 32),
        (" LIMIT 5 OFFSET 30", 2),
    ] {
        let rows: HashSet<String> = whole(&format!("{few}{limit}")).into_iter().collect();
        assert_eq!(rows.len(), want, "{limit}: each row once");
        assert!(rows.is_subset(&every), "{limit}");
    }
    assert_eq!(whole("SELECT * FROM hits LIMIT 10").len(), 10);
    assert_eq!(whole("SELECT * FROM hits LIMIT 0").len(), 0);
}

/// A query that names no column still scans one, to find its rows.
#[test]
fn a_query_of_no_column_reads_the_tables_rows() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let whole = |sql: &str| answer(sql, &footer, &file, threads()).0;
    assert_eq!(whole("SELECT 1 FROM hits LIMIT 3"), ["[1]"; 3]);
    assert_eq!(whole("SELECT SUM(2) FROM hits"), ["[1000000]"]);
}
