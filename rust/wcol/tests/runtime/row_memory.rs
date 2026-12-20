//! Row queries hold no more than their tasks' floors and grants. Built with the counting
//! allocator (`alloc-track-native`), `run_native` measures each task's heap around its own calls
//! and fails one whose heap passed what it held (`NativeError::OverHeld`). Each query once
//! failed so on the hits subset: a scan copied the URLs its PLAIN pages lend with no room for
//! them, a row finaliser decoded a slot's rows to more than twice the slot and kept its
//! producers' dictionaries uncounted, and a sort's order and text were not counted.

#[path = "../common/jobs.rs"]
mod jobs;

use std::fs::File;

use jobs::hits_subset_path;
use serde_json::{Map, Value};
use wcol::native_job::{footer, json_body, plan, run_job_on, task_kind, GraphRun, Out};
use wcol::run_native::{run_native, Executor, Order, Source, Threads};
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::ExecutionPlan;

/// The native binaries' batch rows.
const BATCH_ROWS: u32 = 32_768;
const ROW_CAP: u32 = 100_000;

/// Each query and the rows its answer holds: the subset's 500,000 rows reach every limit but
/// the offset's, and the row cap cuts the last.
const QUERIES: [(&str, usize); 5] = [
    ("SELECT URL FROM hits LIMIT 5", 5),
    (
        "SELECT URL FROM hits ORDER BY WatchID LIMIT 5 OFFSET 600000",
        0,
    ),
    ("SELECT WatchID, URL FROM hits LIMIT 100000", 100_000),
    (
        "SELECT EventTime, SearchPhrase FROM hits LIMIT 100000",
        100_000,
    ),
    (
        "SELECT CounterID, RegionID, ResolutionWidth, AdvEngineID FROM hits LIMIT 200000",
        100_000,
    ),
];

/// `sql`'s answer on the hits subset, planned for `nodes` and run on `executor`, or why a graph
/// failed.
fn run(sql: &str, nodes: u32, executor: Executor) -> Result<String, String> {
    let file = File::open(hits_subset_path()).unwrap();
    let footer = footer(&file).unwrap();
    let body = json_body("hits", sql, ROW_CAP, None, &Map::new());
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows: BATCH_ROWS,
        body: &body,
        footers: vec![footer],
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).map_err(|e| e.to_string())?;
    let mut at = 0;
    let ran = run_job_on(&request, &job, |exec, _| {
        let ExecutionPlan::Graph { tasks, .. } = exec else {
            return Err("no graph".into());
        };
        let kinds: Vec<&str> = tasks.iter().map(|task| task_kind(&task.program)).collect();
        let run = run_native(exec, &[Source::File(&file)], executor, u64::MAX, |_| {
            Out::Rows(Vec::new())
        })
        .map_err(|err| format!("graph {at} {kinds:?}: {err}"))?;
        at += 1;
        Ok(GraphRun { kinds, run })
    })
    .map_err(|err| err.as_str().to_owned())?;
    Ok(ran.json)
}

/// A scan holds the list an IN subquery gives it within its floor: the list compiled, beside
/// the copy of it the scan compiles, once more than the floor held.
#[test]
fn a_scan_holds_an_in_list_within_its_floor() {
    let sql = "SELECT TraficSourceID, COUNT(*) FROM hits WHERE UserID IN \
               (SELECT UserID FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID) \
               GROUP BY TraficSourceID";
    for (nodes, executor) in [
        (1, Executor::Single(Order::Tiers)),
        (4, Executor::Threads(Threads::new(4))),
    ] {
        if let Err(why) = run(sql, nodes, executor) {
            panic!("on {nodes}: {why}");
        }
    }
}

#[test]
fn row_queries_stay_within_what_their_tasks_hold() {
    let mut failed = Vec::new();
    for (sql, rows) in QUERIES {
        for (nodes, executor) in [
            (1, Executor::Single(Order::Tiers)),
            (4, Executor::Threads(Threads::new(4))),
        ] {
            let answer = run(sql, nodes, executor).and_then(|json| {
                let answer: Value = serde_json::from_str(&json).map_err(|e| e.to_string())?;
                match answer["rows"].as_array().map(Vec::len) {
                    Some(got) if got == rows => Ok(()),
                    got => Err(format!("{got:?} rows, not {rows}")),
                }
            });
            if let Err(why) = answer {
                failed.push(format!("{sql} on {nodes}: {why}"));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
