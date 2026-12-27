//! Where the scan time goes, query by query: each scan task of a job run alone,
//! natively, its reads answered at once from memory, split by `ScanTask::timings`.
//!
//! `cargo run --release --example scan_split -- <file.parquet> <nodes> <runs> [labels...]`,
//! labels from `scripts/clickbench-queries.tsv` (all by default). Each query's fastest run of
//! `runs` is printed, in ms: the scans' whole time, then source (decode), filter, build,
//! merge and write, summed over the job's scans.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use wcol_aggregate::CombineStats;
use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::tasks::scan::program::{ScanOutput, ScanProgram};
use wcol_exec::tasks::scan::task::{Action, ScanTask, Written};
use wcol_exec::tasks::scan::timings::Timings;
use wcol_exec::transport::port_budget::{port_bytes, OUTPUT_SLOTS};
use wcol_exec::transport::spill::Grant;
use wcol_parquet::Counters;
use wcol_plan::plan::job_plan::{job_sources, plan_next, JobPlan, JsonGraph, PlanRequest, Stage};
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan, TableFile, TaskProgram};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [path, nodes, runs, labels @ ..] = &args[..] else {
        panic!("usage: scan_split <file.parquet> <nodes> <runs> [labels...]");
    };
    let (nodes, runs): (u32, usize) = (nodes.parse().unwrap(), runs.parse().unwrap());
    let file = std::fs::read(path).unwrap();
    let footer = footer(&file);
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/clickbench-queries.tsv"
    );
    let tsv = std::fs::read_to_string(root).unwrap();
    println!(
        "query   total  source  decomp  decode  filter     key  lookup  update   flush   write  resume   frames    bytes  rows/fr  ins     upd  (ms, fastest of {runs})"
    );
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        if !labels.is_empty() && !labels.iter().any(|l| l == label) {
            continue;
        }
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        );
        // A query not timed says why, so that a total never drops one unseen.
        let skip = |why: &str| println!("{label:<5} skipped: {why}");
        let job = match job_sources(&body) {
            Ok((job, _)) => job,
            Err(error) => {
                skip(error.as_str());
                continue;
            }
        };
        let host = PlanRequest {
            max_nodes: nodes,
            batch_rows: 1024,
            job,
            files: vec![TableFile::Parquet(footer.clone())],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let (exec, late) = match plan_next(&host, &[]) {
            Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) => (exec, false),
            // A first step, such as rows picked by id then read back: only it is planned here,
            // since the next graph is planned from the rows it prints.
            Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) => (exec, true),
            Ok(_) => {
                skip("not a rows plan");
                continue;
            }
            Err(error) => {
                skip(error.as_str());
                continue;
            }
        };
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
            skip("answered without a graph");
            continue;
        };
        if late {
            println!("{label:<5} late rows: the pick graph only, not the read-back");
        }
        let scans: Vec<_> = tasks
            .iter()
            .filter_map(|task| match &task.program {
                TaskProgram::Scan(scan) => Some((scan, task.work.as_ref())),
                _ => None,
            })
            .collect();
        if scans.is_empty() {
            skip("no scans");
            continue;
        }
        let best = (0..runs)
            .map(|_| {
                scans.iter().fold(
                    (
                        0,
                        Timings::default(),
                        Counters::default(),
                        CombineStats::default(),
                    ),
                    |(total, sum, counters, stats), (scan, work)| {
                        let units = work.map_or(&[][..], |w| &w.own_units);
                        let (ns, t, c, s) = run(&file, scan, units);
                        let mut stats = stats;
                        stats.absorb(s);
                        (total + ns, add(sum, t), counters + c, stats)
                    },
                )
            })
            .min_by_key(|(total, _, _, _)| *total)
            .unwrap();
        let ms = |ns: u64| ns as f64 / 1e6;
        let (total, t, _c, s) = best;
        let rows_per = if s.sent.frames == 0 {
            0.0
        } else {
            s.sent.rows as f64 / s.sent.frames as f64
        };
        println!(
            "{label:<5} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>8} {:>8} {:>7.1} {:>7} {:>7}",
            ms(total),
            ms(t.source),
            ms(t.decompress),
            ms(t.decode),
            ms(t.filter),
            ms(t.key),
            ms(t.lookup),
            ms(t.update),
            ms(t.flush),
            ms(t.write),
            ms(t.resume),
            s.sent.frames,
            s.sent.bytes,
            rows_per,
            s.inserted,
            s.updated,
        );
    }
}

fn add(a: Timings, b: Timings) -> Timings {
    let mut sum = a;
    sum.absorb(b);
    sum
}

/// Run one scan task to its end: its whole time, its split, and kernel coverage.
fn run(file: &[u8], scan: &ScanProgram, units: &[u32]) -> (u64, Timings, Counters, CombineStats) {
    let ports = match &scan.output {
        ScanOutput::Combine(combines) => combines.iter().map(|c| c.partitions as usize).sum(),
        ScanOutput::Rows(_) => 1,
    };
    let slot_bytes = port_bytes(OUTPUT_SLOTS, ports);
    let started = Instant::now();
    let mut task = ScanTask::open(scan, slot_bytes).unwrap();
    let mut units: VecDeque<u32> = units.iter().copied().collect();
    // Each port's slot: a frame left open in one stays there until it closes.
    let mut slots = vec![vec![0; slot_bytes]; ports];
    loop {
        match task.step().unwrap() {
            Action::Read {
                ticket,
                source,
                offset,
                length,
            } => {
                if source == CLAIM_SOURCE {
                    let unit = units.pop_front().unwrap_or(NO_UNIT);
                    task.answer_claim(ticket, &unit.to_le_bytes()).unwrap();
                } else {
                    let bytes = &file[offset as usize..][..length as usize];
                    task.read_room(ticket).unwrap()[..bytes.len()].copy_from_slice(bytes);
                    task.read_landed(ticket, bytes.len()).unwrap();
                }
            }
            Action::Write { port } => {
                let written = task.write(port, &mut slots[port as usize]).unwrap();
                assert_ne!(
                    written,
                    Written::Bytes(0),
                    "a write to an empty slot took nothing"
                );
            }
            Action::Progress => {}
            Action::Wait => panic!("the scan waits, but every read was answered"),
            Action::Grow => task.grown(Grant::Granted).unwrap(),
            Action::Finished => break,
        }
    }
    let ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    (ns, task.timings(), task.counters(), task.combine_stats())
}

fn footer(file: &[u8]) -> Arc<wcol_parquet::Plan> {
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    Arc::new(wcol_parquet::plan_footer(&file[n - 8 - len..n - 8], n as u64).unwrap())
}
