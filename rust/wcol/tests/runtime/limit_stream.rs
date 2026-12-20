//! A GROUP BY with a LIMIT and no ORDER BY streams at its merging finaliser: it keeps the groups
//! that land first within the limit and drops the rest as they land, while every producer runs
//! to its end. On threads and on two processes the run ends cleanly, within its budget, with as
//! many rows as the limit asks, each a group of the whole answer.

#[path = "../common/jobs.rs"]
mod jobs;

use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use jobs::{hits_subset_path, BATCH_ROWS};
use serde_json::{Map, Value};
use wcol::native_job::{footer, json_body, plan, run_job, run_job_on};
use wcol::run_native::{check_budget, Executor, Source, Threads};
use wcol::run_procs::{run_procs, Procs};
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};

/// Rows an answer may hold, so no answer is cut short.
const ROW_CAP: u32 = 100_000;

/// A hash aggregate over the sample's users: thousands of groups, sent by reducers on every
/// process to one finaliser.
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
fn a_limit_without_order_ends_its_producers_cleanly_on_threads_and_processes() {
    let path = hits_subset_path();
    let file = File::open(&path).expect("hits sample");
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
    let procs = Procs {
        worker: Path::new(env!("CARGO_BIN_EXE_native_procs")),
        processes: 2,
        threads: 2,
    };
    for (limit, want) in [(" LIMIT 5", 5), (" LIMIT 7 OFFSET 3", 7)] {
        let sql = format!("{GROUPS}{limit}");
        let body = json_body("hits", &sql, ROW_CAP, None, &Map::new());
        let request = request(&body, &footer);
        let job = plan(&request).unwrap();
        let JobPlan::Json { exec, .. } = &job else {
            panic!("{sql}: expected a JSON job");
        };
        let budget = check_budget(exec, threads(), u64::MAX).unwrap() + (64 << 20);
        let on_threads = run_job(
            &[Source::File(&file)],
            &request,
            &job,
            threads(),
            Some(budget),
        )
        .unwrap();
        for graph in &on_threads.graphs {
            let memory = graph.run.memory;
            assert!(memory.peak <= memory.budget, "{sql}: {memory:?}");
        }
        let on_procs = run_job_on(&request, &job, |exec, _| {
            run_procs(exec, std::slice::from_ref(&path), &procs, budget)
                .map_err(|err| err.to_string().into())
        })
        .unwrap();
        for process in on_procs.graphs.iter().flat_map(|graph| &graph.processes) {
            let memory = process.memory;
            assert!(memory.peak <= memory.budget, "{sql}: {memory:?}");
        }
        for json in [&on_threads.json, &on_procs.json] {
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
}
