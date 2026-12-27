//! Fuzz whole queries on the native host at the edge of their memory.
//!
//! ```text
//! cargo run --release -p wcol --example memory_fuzz --features native,alloc-track-native -- \
//!     [--seconds N] [--start SEED] [--jobs N]
//! cargo run ... --example memory_fuzz ... -- --seed SEED
//! ```
//! A seed names a case: a small Parquet file, a query over it, and several runs. The first run,
//! on one thread with no budget, gives the answer. Each other takes a random executor and a small
//! budget, raised by a quarter after every refusal until the query is answered, so that it is answered with
//! about the least memory it can be. A run may refuse for want of memory. It may not:
//!
//! - give another answer;
//! - fail as a bug, or as bad input the first run took: a panic, a stall, or a task whose heap
//!   passed its floor and grants (`NativeError::OverHeld`);
//! - reserve more than its budget, or hold more than it reserved;
//! - crash, hang, or hold more than [`LIVE_CAP`].
//!
//! Each case is a process of its own, so that a crash or a hang is one seed's. The first command
//! runs seeds in turn until its time is up, prints each new kind of failure with its first seed,
//! and exits 1 if there was one. The second runs one seed in this process, for a debugger.
//!
//! The first run is the engine's too: a query it answers wrongly at every budget passes here,
//! and is for the tests that hold DuckDB's answers.

#[path = "memory_fuzz/case.rs"]
mod case;
#[path = "../tests/common/jobs.rs"]
mod jobs;

use std::collections::BTreeMap;
use std::io::Read;
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol::native_job::{json_job, plan, run_job, NativeTable, Out, Runner};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_host::alloc_track;
use wcol_host::run_native::{Executor, Order, Source, Threads};
use wcol_parquet::Plan;
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::TableFile;

use case::{query, Rng, Table};

/// The most live heap a case may reach before it is stopped: far past what its data needs, and
/// little enough that the machine never notices.
const LIVE_CAP: usize = 2 << 30;
/// Longer than any case takes on a busy machine.
const TIMEOUT: Duration = Duration::from_secs(120);
const MIB: u64 = 1 << 20;
/// The least budget tried.
const LEAST_BUDGET: u64 = MIB;
/// A budget any case's floors fit, whatever its scans.
const AMPLE_BUDGET: u64 = 256 * MIB;
/// Runs of a case beside its first.
const RUNS: usize = 3;
/// Answers are compared whole, so none is cut.
const ROW_CAP: u32 = u32::MAX;

/// What ends a run's set-up in its failure's line.
const SET_UP: &str = " => ";

const USAGE: &str = "usage: memory_fuzz [--seconds N] [--start SEED] [--jobs N] | --seed SEED";

fn main() -> ExitCode {
    assert!(
        alloc_track::counting(),
        "build with --features native,alloc-track-native"
    );
    let (mut seconds, mut start, mut jobs, mut seed) = (60, 0, 2, None);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().and_then(|value| value.parse::<u64>().ok());
        let value = value.unwrap_or_else(|| panic!("{USAGE}"));
        match flag.as_str() {
            "--seconds" => seconds = value,
            "--start" => start = value,
            "--jobs" => jobs = value.max(1) as usize,
            "--seed" => seed = Some(value),
            _ => panic!("{USAGE}"),
        }
    }
    match seed {
        Some(seed) => run_seed(seed),
        None => fuzz(start, Duration::from_secs(seconds), jobs),
    }
}

// --- One case ----------------------------------------------------------------------------------

/// Run `seed`'s case: what it did to stdout, or how it failed, on the last line.
fn run_seed(seed: u64) -> ExitCode {
    stop_past_the_cap();
    let mut rng = Rng(seed);
    let table = Table::pick(&mut rng);
    let sql = query(&mut rng);
    println!("seed {seed}: {table:?}\n{sql}");
    match check(&mut rng, &table, &sql) {
        Ok(done) => {
            println!("{done}");
            ExitCode::SUCCESS
        }
        Err(why) => {
            println!("{why}");
            ExitCode::FAILURE
        }
    }
}

/// Abort the process once it holds more than [`LIVE_CAP`].
fn stop_past_the_cap() {
    std::thread::spawn(|| loop {
        let live = alloc_track::snapshot().live_bytes;
        if live > LIVE_CAP {
            println!("{live} live bytes, past the cap of {LIVE_CAP}");
            std::process::abort();
        }
        std::thread::sleep(Duration::from_millis(2));
    });
}

/// Run `sql` over `table` without a budget, then [`RUNS`] times within a small one: how those
/// ended, as [`Tally`] counts them, or what was wrong.
fn check(rng: &mut Rng, table: &Table, sql: &str) -> Result<Tally, String> {
    let file = table.parquet(rng)?;
    let footer = jobs::footer(&file);
    let run = |set_up| answer(&file, &footer, sql, set_up);
    let mut tally = Tally::default();
    let unbudgeted = SetUp {
        nodes: 1,
        batch_rows: 32_768,
        executor: Executor::Single(Order::Tiers),
        budget: None,
    };
    let first = match run(unbudgeted) {
        Ok(first) => first,
        // Past a limit of WCOL's, such as the longest key: refused whatever its memory.
        Err(err) if err.class() == ErrorClass::Refused => {
            tally.unsupported += 1;
            return Ok(tally);
        }
        Err(err) => return Err(failed("no budget", format!("{:?}: {err}", err.class()))),
    };
    first.within(None).map_err(|why| failed("no budget", why))?;

    for _ in 0..RUNS {
        let nodes = 1 + rng.below(4) as u32;
        let batch_rows = [1024, 8192, 32_768][rng.below(3)];
        let executor = executor(rng);
        let most = AMPLE_BUDGET.max(2 * u64::from(nodes) * first.reserved);
        let mut budget = match rng.one_in(4) {
            true => rng.between(LEAST_BUDGET, most),
            false => LEAST_BUDGET,
        };
        loop {
            let at =
                format!("{budget} budget, {nodes} nodes, {batch_rows} batch rows, {executor:?}");
            let set_up = SetUp {
                nodes,
                batch_rows,
                executor,
                budget: Some(budget),
            };
            match run(set_up) {
                Ok(ran) => {
                    ran.within(Some(budget)).map_err(|why| failed(&at, why))?;
                    if ran.json != first.json && !jobs::same_answer(&ran.json, &first.json, false) {
                        let why =
                            format!("wrong answer: {:.300}, not {:.300}", ran.json, first.json);
                        return Err(failed(&at, why));
                    }
                    tally.answered += 1;
                    tally.spilled += u64::from(ran.spilled > 0);
                    tally.ungranted += u64::from(ran.refusals > 0);
                    break;
                }
                Err(err) => match err.class() {
                    // Refused without a budget too: a limit only this plan's tasks meet.
                    ErrorClass::Refused
                        if budget >= most
                            && run(SetUp {
                                budget: None,
                                ..set_up
                            })
                            .is_err_and(|err| err.class() == ErrorClass::Refused) =>
                    {
                        tally.unsupported += 1;
                        break;
                    }
                    ErrorClass::Refused | ErrorClass::Retryable if budget >= most => {
                        tally.unanswered += 1;
                        println!("{at}: {err}");
                        break;
                    }
                    ErrorClass::Refused | ErrorClass::Retryable => {
                        tally.refused += 1;
                        budget = (budget + budget / 4).min(most);
                    }
                    class @ (ErrorClass::BadInput | ErrorClass::Bug) => {
                        return Err(failed(&at, format!("{class:?}: {err}")));
                    }
                },
            }
        }
    }
    Ok(tally)
}

/// A failure's line: how its run was set up, and why it failed, which alone is its [`kind`].
fn failed(at: &str, why: String) -> String {
    format!("{at}{SET_UP}{why}")
}

/// A run's answer, and its memory: the most a graph reserved, and the most heap the job held.
struct Ran {
    json: String,
    reserved: u64,
    held: u64,
    /// What the job holds past its graphs' reservations: its answer, printed and as JSON.
    answer_bytes: u64,
    spilled: u64,
    refusals: u64,
}

impl Ran {
    /// Whether no graph reserved more than `budget`, nor the job held more than was reserved.
    fn within(&self, budget: Option<u64>) -> Result<(), String> {
        if budget.is_some_and(|budget| self.reserved > budget) {
            return Err(format!("{} reserved, past the budget", self.reserved));
        }
        // An answer from the footer has no graph.
        if self.reserved > 0 && self.held > self.reserved + self.answer_bytes {
            return Err(format!(
                "{} held, past the {} reserved and {} for the answer",
                self.held, self.reserved, self.answer_bytes
            ));
        }
        Ok(())
    }
}

/// How a run is set up.
#[derive(Clone, Copy)]
struct SetUp {
    nodes: u32,
    batch_rows: u32,
    executor: Executor,
    budget: Option<u64>,
}

fn answer(file: &[u8], footer: &Arc<Plan>, sql: &str, set_up: SetUp) -> WcolResult<Ran> {
    let SetUp {
        nodes,
        batch_rows,
        executor,
        budget,
    } = set_up;
    let job = json_job(
        &[NativeTable::one("t")],
        sql,
        ROW_CAP,
        PlannerHints::native(budget),
    );
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows,
        job,
        files: vec![TableFile::Parquet(footer.clone())],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request)?;
    let sources = [Source::Memory(file)];
    let on = Runner {
        memory: budget.unwrap_or(u64::MAX),
        ..Runner::new(&sources, executor)
    };
    alloc_track::reset_peak();
    let before = alloc_track::snapshot().live_bytes;
    let ran = run_job(&on, &request, &job)?;
    let held = alloc_track::snapshot().peak_bytes.saturating_sub(before) as u64;
    let runs = || ran.graphs.iter().map(|graph| &graph.run);
    let sinks = runs().flat_map(|run| &run.sinks);
    let printed = sinks.map(|sink| match &sink.out {
        Out::Rows(rows) => rows.capacity() as u64,
        Out::Table(_) => 0,
    });
    let printed: u64 = printed.sum();
    Ok(Ran {
        reserved: runs().map(|run| run.memory.peak).max().unwrap_or(0),
        held,
        // Rows decoded whole beside the bytes they came in and the JSON they go to.
        answer_bytes: 8 * (printed + ran.json.capacity() as u64),
        spilled: runs().map(|run| run.spilled_bytes).sum(),
        refusals: runs().map(|run| run.memory.refusals).sum(),
        json: ran.json,
    })
}

fn executor(rng: &mut Rng) -> Executor {
    if rng.one_in(3) {
        return Executor::Single(Order::Seeded(rng.next()));
    }
    let jitter = Duration::from_micros(1 + rng.below(300) as u64);
    Executor::Threads(Threads {
        workers: 1 + rng.below(8),
        io: 1 + rng.below(4),
        io_places: 1 + rng.below(8),
        io_jitter: rng.one_in(2).then(|| (rng.next(), jitter)),
    })
}

// --- Many cases --------------------------------------------------------------------------------

/// How a case's runs within a budget ended. Its line is what a case's process tells the one
/// that started it.
#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    answered: u64,
    /// Of those answered, the runs that spilled, and those refused a growth.
    spilled: u64,
    ungranted: u64,
    /// Budgets too small.
    refused: u64,
    /// Runs refused even an ample budget.
    unanswered: u64,
    /// Cases and runs refused without a budget too.
    unsupported: u64,
}

impl Tally {
    fn counts(&mut self) -> [&mut u64; 6] {
        [
            &mut self.answered,
            &mut self.spilled,
            &mut self.ungranted,
            &mut self.refused,
            &mut self.unanswered,
            &mut self.unsupported,
        ]
    }

    /// Add the counts a case's last line gives, in [`Self::counts`]'s order.
    fn add(&mut self, line: &str) {
        let numbers = line.split(|c: char| !c.is_ascii_digit());
        let numbers = numbers.filter_map(|number| number.parse::<u64>().ok());
        for (count, number) in self.counts().into_iter().zip(numbers) {
            *count += number;
        }
    }
}

impl std::fmt::Display for Tally {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} runs answered ({} spilled, {} refused a growth), {} budgets too small, \
             {} runs never answered, {} unsupported",
            self.answered,
            self.spilled,
            self.ungranted,
            self.refused,
            self.unanswered,
            self.unsupported
        )
    }
}

/// A case's process, whose output a thread of its own collects, so that a full pipe never
/// stops it.
struct Case {
    seed: u64,
    child: Child,
    output: std::thread::JoinHandle<String>,
    started: Instant,
}

impl Case {
    fn start(seed: u64) -> Self {
        let this = std::env::current_exe().expect("this program's path");
        let mut child = Command::new(this)
            .args(["--seed", &seed.to_string()])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("a case's process");
        let mut out = child.stdout.take().expect("a piped output");
        let output = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = out.read_to_end(&mut bytes);
            String::from_utf8_lossy(&bytes).into_owned()
        });
        Self {
            seed,
            child,
            output,
            started: Instant::now(),
        }
    }

    /// Whether it ended, stopped if past [`TIMEOUT`], and then how: by itself, or why not.
    fn ended(&mut self) -> Option<Result<(), String>> {
        if let Some(status) = self.child.try_wait().expect("a case's status") {
            return Some(match status.code() {
                Some(0) => Ok(()),
                Some(1) => Err(String::new()),
                _ => Err(format!("crashed, {status} ")),
            });
        }
        if self.started.elapsed() < TIMEOUT {
            return None;
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        Some(Err(format!("hung for {} s ", TIMEOUT.as_secs())))
    }
}

/// Run the seeds from `start` for `time`, `jobs` at once, and report what failed.
fn fuzz(start: u64, time: Duration, jobs: usize) -> ExitCode {
    let started = Instant::now();
    let mut seeds = start..;
    let mut running: Vec<Case> = Vec::new();
    let mut tally = Tally::default();
    // Each kind of failure: its first seed, and how many had it.
    let mut failures: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut ran = 0;
    loop {
        while running.len() < jobs && started.elapsed() < time {
            running.extend(seeds.next().map(Case::start));
        }
        if running.is_empty() {
            break;
        }
        let mut at = 0;
        while at < running.len() {
            let Some(ended) = running[at].ended() else {
                at += 1;
                continue;
            };
            let case = running.swap_remove(at);
            let output = case.output.join().expect("a case's output");
            // Its result, after the lines that name the case: none if it crashed or hung.
            let last = output.lines().skip(2).last().unwrap_or("");
            ran += 1;
            match ended {
                Ok(()) => tally.add(last),
                Err(how) => {
                    let (_, count) = failures
                        .entry(kind(&format!("{how}{last}")))
                        .and_modify(|(first, _)| *first = case.seed.min(*first))
                        .or_insert_with(|| {
                            println!("FAILED {how}\n{output}");
                            (case.seed, 0)
                        });
                    *count += 1;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("{ran} cases from seed {start}: {tally}");
    for (kind, (seed, count)) in &failures {
        println!("{count} failed, first --seed {seed}: {kind}");
    }
    match failures.is_empty() {
        true => ExitCode::SUCCESS,
        false => ExitCode::FAILURE,
    }
}

/// A failure without how its run was set up or its numbers, which differ from seed to seed.
fn kind(why: &str) -> String {
    let why = why.split_once(SET_UP).map_or(why, |(_, why)| why);
    let why = why
        .split_once("wrong answer")
        .map_or(why, |_| "wrong answer");
    let mut out = String::new();
    for c in why.chars().take(300) {
        match c.is_ascii_digit() {
            true if out.ends_with('#') => {}
            true => out.push('#'),
            false => out.push(c),
        }
    }
    out
}
