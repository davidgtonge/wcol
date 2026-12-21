//! The multiprocess host (`run_procs`) runs a graph across processes on `run_native`'s runner:
//! `run_native`'s answers to the ClickBench queries over the hits subset on 1, 2 and 4
//! processes of two workers; a process that dies mid-run fails the run with its cause; a graph
//! over its budget starts no process, and one within it runs each process within its share.

#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/temp.rs"]
mod temp;

use std::fs::File;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use jobs::{any_rows_at_limit, hits_subset_path, same_answer, BATCH_ROWS};
use serde_json::Map;
use temp::TempPath;
use wcol::native_job::{footer, json_body, plan, run_job, run_job_on};
use wcol::run_native::{check_budget, Executor, Source, Threads};
use wcol::run_procs::{placement, run_procs, start, Procs, ProcsError, ProcsRun};
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, TaskProgram};

/// Rows an answer may hold, so no answer is cut short.
const ROW_CAP: u32 = 100_000;

fn procs(processes: u32) -> Procs<'static> {
    Procs {
        worker: Path::new(env!("CARGO_BIN_EXE_native_procs")),
        processes,
        threads: 2,
    }
}

fn hits() -> (PathBuf, File, Arc<Plan>) {
    let path = hits_subset_path();
    let file = File::open(&path).expect("committed hits sample");
    let footer = footer(&file).unwrap();
    (path, file, footer)
}

fn request<'a>(body: &'a str, footer: &Arc<Plan>, nodes: u32) -> PlanRequest<'a> {
    PlanRequest {
        max_nodes: nodes,
        batch_rows: BATCH_ROWS,
        body,
        footers: vec![footer.clone()],
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// `sql`'s JSON job answered on `procs`, each graph run across its processes.
fn procs_answer(
    request: &PlanRequest<'_>,
    job: &JobPlan,
    path: &Path,
    procs: &Procs<'_>,
) -> Result<String, String> {
    let sources = [path.to_path_buf()];
    run_job_on(request, job, |exec, _| {
        run_procs(exec, &sources, procs, u64::MAX).map_err(|err| err.to_string().into())
    })
    .map(|ran| ran.json)
    .map_err(|err| err.to_string())
}

/// The graph of a JSON job.
fn graph(job: &JobPlan) -> &ExecutionPlan {
    match job {
        JobPlan::Json { exec, .. } => exec,
        _ => panic!("expected a JSON job"),
    }
}

/// Whether `sql`'s row order is checked, as the ClickBench oracle checks it
/// (`scripts/clickbench-oracle.ts`): it has an ORDER BY whose every key is an output column.
/// Rows tied on a key that is not an output may come in any order.
fn order_checked(sql: &str) -> bool {
    let sql = sql.to_lowercase();
    let Some(order) = sql.find(" order by ") else {
        return false;
    };
    let select = sql.find("select ").map_or(0, |at| at + "select ".len());
    let outputs = top_level(&sql[select..sql.find(" from ").unwrap_or(order)]);
    let keys = sql[order + " order by ".len()..]
        .split(" limit ")
        .next()
        .unwrap_or("");
    top_level(keys).into_iter().all(|key| {
        let key = key
            .trim_end_matches(" desc")
            .trim_end_matches(" asc")
            .trim();
        key.parse::<u32>().is_ok()
            || outputs.iter().any(|item| {
                *item == "*"
                    || *item == key
                    || item.starts_with(&format!("{key} as "))
                    || item.ends_with(&format!(" as {key}"))
            })
    })
}

/// `list`'s comma-separated items outside parentheses, trimmed.
fn top_level(list: &str) -> Vec<&str> {
    let (mut items, mut depth, mut start) = (Vec::new(), 0, 0);
    for (at, char) in list.char_indices() {
        match char {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                items.push(list[start..at].trim());
                start = at + 1;
            }
            _ => {}
        }
    }
    items.push(list[start..].trim());
    items
}

/// A hash aggregate whose every scan sends to reducers on every process.
const HASH: &str = "SELECT UserID, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY UserID";

#[test]
fn clickbench_answers_match_run_native_on_one_two_and_four_processes() {
    let (path, file, footer) = hits();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let (mut ran, mut differ, mut failed) = (Vec::new(), Vec::new(), Vec::new());
    for processes in [1, 2, 4] {
        let nodes = processes * 2;
        for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
            let sql = sql.trim().trim_end_matches(';');
            if any_rows_at_limit(sql) {
                continue;
            }
            let body = json_body("hits", sql, ROW_CAP, None, &Map::new());
            let request = request(&body, &footer, nodes);
            let Ok(job) = plan(&request) else {
                continue;
            };
            let threads = Executor::Threads(Threads::new(nodes as usize));
            let expected = run_job(&[Source::File(&file)], &request, &job, threads, None)
                .unwrap_or_else(|err| panic!("{label}: {err}"))
                .json;
            match procs_answer(&request, &job, &path, &procs(processes)) {
                Ok(answer) if same_answer(&answer, &expected, order_checked(sql)) => {
                    ran.push(format!("{label}@{processes}"))
                }
                Ok(answer) => differ.push(format!(
                    "{label} on {processes}: {sql}\n  procs: {answer:.400}\n  run_native: \
                     {expected:.400}"
                )),
                Err(err) => failed.push(format!("{label} on {processes}: {err}")),
            }
        }
    }
    assert!(
        failed.is_empty(),
        "{} failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 100, "{ran:?}");
}

#[test]
fn an_order_is_checked_only_when_every_key_is_an_output() {
    assert!(order_checked(
        "SELECT a, COUNT(*) AS c FROM t GROUP BY a ORDER BY c DESC LIMIT 10"
    ));
    assert!(order_checked("SELECT * FROM t ORDER BY EventTime LIMIT 10"));
    assert!(order_checked(
        "SELECT a, SUM(b) FROM t GROUP BY a ORDER BY 2, a LIMIT 3"
    ));
    assert!(!order_checked(
        "SELECT a FROM t ORDER BY EventTime LIMIT 10"
    ));
    assert!(!order_checked(
        "SELECT REPLACE(a, 'x', 'y') AS k FROM t ORDER BY a LIMIT 1"
    ));
    assert!(!order_checked("SELECT a, COUNT(*) FROM t GROUP BY a"));
}

/// A new FIFO in the temporary directory, named for `name` and this process, removed when the
/// test drops it.
fn fifo(name: &str) -> TempPath {
    let path = TempPath::new(name);
    let _ = std::fs::remove_file(&path);
    let made = Command::new("mkfifo").arg(&*path).status().unwrap();
    assert!(made.success());
    path
}

/// Process 1 dies before it can run, so it cannot have finished first however fast the run:
/// each process opens every source before it runs a task, and opening a FIFO waits for a
/// writer. Given one the plan never reads, no process runs until the test opens it, which it
/// does once process 1 is dead.
#[test]
fn a_process_that_dies_fails_the_run_with_its_cause() {
    let (path, _, footer) = hits();
    let body = json_body("hits", HASH, ROW_CAP, None, &Map::new());
    let job = plan(&request(&body, &footer, 4)).unwrap();
    let held = fifo("held");
    let sources = [path, held.to_path_buf()];
    let running = start(graph(&job), &sources, &procs(2), u64::MAX).unwrap();
    let pid = running.pids()[1];
    let killed = Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    // Process 0 runs, its link to process 1 closed before its `Bye`. Opened to read and write,
    // the test's end waits for no reader (on Linux and macOS), and stays open until process 0
    // has opened its own.
    let release = File::options().read(true).write(true).open(&held).unwrap();
    let ran = running.wait();
    drop(release);
    match ran {
        Err(ProcsError::Died { process, status }) => {
            assert_eq!(process, 1);
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        }
        other => panic!("expected process 1's death, got {:?}", other.map(|_| ())),
    }
}

/// The engine's reservations and the links' send buffers, refused apart, from `start`.
fn refused(exec: &ExecutionPlan, path: &Path, budget: u64) -> (u64, u64) {
    match start(exec, &[path.to_path_buf()], &procs(2), budget) {
        Err(ProcsError::OverBudget {
            engine,
            transport,
            budget: refused,
        }) => {
            assert_eq!(refused, budget);
            (engine, transport)
        }
        Err(other) => panic!("expected the budget's refusal, got {other}"),
        Ok(_) => panic!("a graph over its budget started"),
    }
}

#[test]
fn a_graph_over_its_budget_starts_no_process() {
    let (path, _, footer) = hits();
    let body = json_body("hits", HASH, ROW_CAP, None, &Map::new());
    let job = plan(&request(&body, &footer, 4)).unwrap();
    let exec = graph(&job);
    let (engine, transport) = refused(exec, &path, 0);
    // Each end of an edge between the processes holds its channels: two processes reserve
    // more than one does for the whole graph.
    assert!(engine > check_budget(exec, Threads::new(2), u64::MAX).unwrap());
    // Each process's send buffer on its one link, as the kernel holds it: at least what the
    // coordinator asks for.
    assert!(transport >= 2 << 20, "{transport}");
    assert_eq!(
        placement(exec, 2, u64::MAX, transport / 2)
            .unwrap()
            .transport,
        [transport / 2; 2]
    );
    assert_eq!(
        refused(exec, &path, engine + transport - 1),
        (engine, transport)
    );
}

#[test]
fn each_process_runs_its_share_of_every_tier_within_its_share_of_the_budget() {
    let (path, file, footer) = hits();
    let body = json_body("hits", HASH, ROW_CAP, None, &Map::new());
    let request = request(&body, &footer, 4);
    let job = plan(&request).unwrap();
    let exec = graph(&job);
    let floors = check_budget(exec, Threads::new(2), u64::MAX).unwrap();
    let budget = floors + (64 << 20);
    let ran: ProcsRun = run_procs(exec, &[path], &procs(2), budget).unwrap();
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        unreachable!()
    };
    let kinds = |process: u32| {
        let mut kinds = [0; 3];
        for (task, _) in tasks
            .iter()
            .zip(&ran.placement.process)
            .filter(|(_, at)| **at == process)
        {
            kinds[match task.program {
                TaskProgram::Scan(_) => 0,
                TaskProgram::Reducer(_) => 1,
                TaskProgram::Finaliser(_) | TaskProgram::Join(_) => 2,
            }] += 1;
        }
        kinds
    };
    let (zero, one) = (kinds(0), kinds(1));
    assert_eq!(zero[0] + one[0], 4, "{zero:?} {one:?}");
    assert_eq!(
        (zero[0], zero[1]),
        (one[0], one[1]),
        "scans and reducers split evenly"
    );
    assert_eq!(zero[2] + one[2], 1);
    let transport: u64 = ran.placement.transport.iter().sum();
    assert!(transport > 0);
    assert_eq!(
        ran.placement.budgets.iter().sum::<u64>() + transport,
        budget
    );
    for (process, measured) in ran.processes.iter().enumerate() {
        let memory = &measured.memory;
        assert_eq!(memory.budget, ran.placement.budgets[process]);
        assert!(
            memory.floors + memory.host <= memory.peak && memory.peak <= memory.budget,
            "{memory:?}"
        );
    }
    let frames: u64 = ran.processes.iter().map(|p| p.traffic.frames_sent).sum();
    let received: u64 = ran
        .processes
        .iter()
        .map(|p| p.traffic.frames_received)
        .sum();
    assert!(
        frames > 0 && frames == received,
        "{frames} sent, {received} received"
    );
    let threads = Executor::Threads(Threads::new(4));
    let expected = run_job(&[Source::File(&file)], &request, &job, threads, None).unwrap();
    let answer = run_job_on(&request, &job, |_, _| Ok(ran.clone())).unwrap();
    assert!(same_answer(&answer.json, &expected.json, false));
}

/// A consumer on another process that ends without reading its input fails the run at once,
/// rather than leaving its producer waiting for a credit that cannot come: here a scan given
/// another scan's output, which a scan never reads. Whether a frame reaches it before it ends
/// or after, the run fails, well within the grace the coordinator gives processes to end.
#[test]
fn a_consumer_elsewhere_that_ends_unread_fails_the_run() {
    let (path, _, footer) = hits();
    let sql = "SELECT URL, EventTime FROM hits WHERE URL <> ''";
    let body = json_body("hits", sql, ROW_CAP, None, &Map::new());
    let job = plan(&request(&body, &footer, 3)).unwrap();
    let exec = unread_elsewhere(graph(&job), 2);
    for _ in 0..5 {
        let started = Instant::now();
        let ran = run_procs(&exec, std::slice::from_ref(&path), &procs(2), u64::MAX);
        // The cause, wherever it was seen first, not the connection it closed.
        assert!(
            matches!(&ran, Err(ProcsError::Failed { error, .. })
                if !error.ends_with("closed before its end")),
            "{:?}",
            ran.map(|_| ())
        );
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}

/// `exec` with one scan's edge to the root sent to another scan on another of `processes`
/// instead, the root reading one producer fewer.
fn unread_elsewhere(exec: &ExecutionPlan, processes: u32) -> ExecutionPlan {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        panic!("expected a graph")
    };
    let root = tasks
        .iter()
        .find(|task| matches!(task.program, TaskProgram::Finaliser(_)))
        .unwrap()
        .id;
    let scans: Vec<u32> = tasks
        .iter()
        .filter(|task| matches!(task.program, TaskProgram::Scan(_)))
        .map(|task| task.id)
        .collect();
    let at = |id: u32| tasks.iter().position(|task| task.id == id).unwrap();
    let pairs = scans
        .iter()
        .flat_map(|&from| scans.iter().map(move |&to| (from, to)));
    pairs
        .filter(|(from, to)| from != to)
        .find_map(|(from, to)| {
            let mut rewired = exec.clone();
            let ExecutionPlan::Graph { tasks, edges, .. } = &mut rewired else {
                unreachable!()
            };
            let edge = edges.iter_mut().find(|e| e.from == from && e.to == root)?;
            edge.to = to;
            for task in tasks.iter_mut() {
                if let TaskProgram::Finaliser(finaliser) = &mut task.program {
                    finaliser.producer_count -= 1;
                }
            }
            let process = placement(&rewired, processes, u64::MAX, 0).unwrap().process;
            (process[at(from)] != process[at(to)]).then_some(rewired)
        })
        .expect("two scans on different processes")
}
