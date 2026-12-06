//! Where the v2 host's scan time goes, query by query: each scan task of a v2 job run alone,
//! natively, its reads answered at once from memory, split by `ScanTask::timings`.
//!
//! `cargo run --release --example scan_split -- <file.parquet> <nodes> <runs> [labels...]`,
//! labels from `scripts/clickbench-queries.tsv` (all by default). Each query's fastest run of
//! `runs` is printed, in ms: the scans' whole time, then source (decode), filter, build,
//! merge and write, summed over the job's scans.

use std::collections::VecDeque;
use std::time::Instant;

use wcol::ops::parquet_source::{CLAIM_SOURCE, NO_UNIT};
use wcol::plan::job_plan::{job_sources, plan_job, JobFooter, JobPlan};
use wcol::plan::ExecutionPlan;
use wcol::program::stream_program::OP_SCAN_V2;
use wcol::program::PlanCursor;
use wcol_engine_v2::port_budget::{port_bytes, OUTPUT_SLOTS};
use wcol_engine_v2::scan_task::program::{decode_scan_program, ScanOutput};
use wcol_engine_v2::scan_task::task::{Action, ScanTask};
use wcol_engine_v2::scan_task::timings::Timings;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [path, nodes, runs, labels @ ..] = &args[..] else {
        panic!("usage: scan_split <file.parquet> <nodes> <runs> [labels...]");
    };
    let (nodes, runs): (u32, usize) = (nodes.parse().unwrap(), runs.parse().unwrap());
    let file = std::fs::read(path).unwrap();
    let footers = [footer(&file)];
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/clickbench-queries.tsv"
    );
    let tsv = std::fs::read_to_string(root).unwrap();
    println!("query   total  source  filter   build   merge   write  (ms, fastest of {runs})");
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        if !labels.is_empty() && !labels.iter().any(|l| l == label) {
            continue;
        }
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"host":"v2"}}"#
        );
        // A query not timed says why, so that a total never drops one unseen.
        let skip = |why: &str| println!("{label:<5} skipped: {why}");
        let request = match job_sources(&body) {
            Ok((request, _)) => request,
            Err(error) => {
                skip(&error);
                continue;
            }
        };
        let (exec, late) = match plan_job(&request, &footers, nodes, 1024, None, None, &body) {
            Ok(JobPlan::Json { exec, .. }) => (exec, false),
            // Rows picked by id, then read back: only the pick graph is planned here, since
            // the read-back is planned from the ids it prints.
            Ok(JobPlan::LateRows { exec, .. }) => (exec, true),
            Ok(_) => {
                skip("not a rows plan");
                continue;
            }
            Err(error) => {
                skip(&error);
                continue;
            }
        };
        let ExecutionPlan::Graph { tasks, .. } = exec else {
            skip("answered without a graph");
            continue;
        };
        if late {
            println!("{label:<5} late rows: the pick graph only, not the read-back");
        }
        let scans: Vec<_> = tasks
            .iter()
            .filter(|task| task.program[5] == OP_SCAN_V2)
            .collect();
        if scans.is_empty() {
            skip("no scanner v2 scans");
            continue;
        }
        let best = (0..runs)
            .map(|_| {
                scans
                    .iter()
                    .fold((0, Timings::default()), |(total, sum), task| {
                        let units = task.work.as_ref().map_or(&[][..], |w| &w.own_units);
                        let (ns, t) = run(&file, &task.program, units);
                        (total + ns, add(sum, t))
                    })
            })
            .min_by_key(|(total, _)| *total)
            .unwrap();
        let ms = |ns: u64| ns as f64 / 1e6;
        let (total, t) = best;
        println!(
            "{label:<5} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1} {:>7.1}",
            ms(total),
            ms(t.source),
            ms(t.filter),
            ms(t.build),
            ms(t.merge),
            ms(t.write)
        );
    }
}

fn add(a: Timings, b: Timings) -> Timings {
    Timings {
        source: a.source + b.source,
        filter: a.filter + b.filter,
        build: a.build + b.build,
        merge: a.merge + b.merge,
        write: a.write + b.write,
    }
}

/// Run one scan task to its end: its whole time, and its split.
fn run(file: &[u8], program: &[u8], units: &[u32]) -> (u64, Timings) {
    let scan = decode_scan_program(&mut PlanCursor::new(&program[6..])).unwrap();
    let ports = match &scan.output {
        ScanOutput::Combine(combine) => combine.partitions as usize,
        ScanOutput::Rows(_) => 1,
    };
    let slot_bytes = port_bytes(OUTPUT_SLOTS, ports);
    let started = Instant::now();
    let mut task = ScanTask::open(&scan, slot_bytes).unwrap();
    let mut units: VecDeque<u32> = units.iter().copied().collect();
    let mut slot = vec![0; slot_bytes];
    loop {
        match task.step().unwrap() {
            Action::Read {
                ticket,
                source,
                offset,
                length,
            } => {
                let bytes = match source == CLAIM_SOURCE {
                    true => units.pop_front().unwrap_or(NO_UNIT).to_le_bytes().to_vec(),
                    false => file[offset as usize..][..length as usize].to_vec(),
                };
                task.complete_read(ticket, &bytes).unwrap();
            }
            Action::Write { port } => {
                let n = task.write(port, &mut slot).unwrap();
                assert!(n > 0, "a write to an empty slot took nothing");
            }
            Action::Progress => {}
            Action::Wait => panic!("the scan waits, but every read was answered"),
            Action::Finished => break,
        }
    }
    let ns = u64::try_from(started.elapsed().as_nanos()).unwrap();
    (ns, task.timings())
}

fn footer(file: &[u8]) -> JobFooter {
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    let bytes = &file[n - 8 - len..n - 8];
    JobFooter {
        file_size: n as u64,
        plan: wcol::formats::parquet::plan_footer(bytes).unwrap(),
        footer: bytes.to_vec(),
    }
}
