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

#[path = "../tests/common/jobs.rs"]
mod jobs;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write as _};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol::alloc_track;
use wcol::native_job::{json_job, plan, run_job, NativeTable, Out};
use wcol::run_native::{Executor, Order, Source, Threads};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_data::{DictEntries, DictionaryValues, OwnedWcolBatch};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn, Plan};
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::TableFile;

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
/// Text a file holds at most, in bytes.
const TEXT_BYTES: usize = 32 << 20;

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
    let run = |nodes, batch_rows, executor, budget| {
        answer(&file, &footer, sql, nodes, batch_rows, executor, budget)
    };
    let mut tally = Tally::default();
    let first = match run(1, 32_768, Executor::Single(Order::Tiers), None) {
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
            match run(nodes, batch_rows, executor, Some(budget)) {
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
                            && run(nodes, batch_rows, executor, None)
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

fn answer(
    file: &[u8],
    footer: &Arc<Plan>,
    sql: &str,
    nodes: u32,
    batch_rows: u32,
    executor: Executor,
    budget: Option<u64>,
) -> WcolResult<Ran> {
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
    alloc_track::reset_peak();
    let before = alloc_track::snapshot().live_bytes;
    let ran = run_job(&[Source::Memory(file)], &request, &job, executor, budget)?;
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

// --- Its table ---------------------------------------------------------------------------------

/// Table `t`: `id`, unique; `k` (INT64), `j` (INT32) and `s` (text), keys with NULLs; `d`, a
/// dictionary's text; and the numbers `v` and `f`, whole and small so that a sum is exact in any
/// order.
#[derive(Debug)]
struct Table {
    rows: usize,
    group_rows: usize,
    k: Keys,
    j: Keys,
    s: Keys,
    text: Text,
    /// One key in this many is NULL; 0: none.
    null_every: usize,
}

/// How a key column's values repeat.
#[derive(Clone, Copy, Debug)]
enum Keys {
    /// Evenly, among this many.
    Among(usize),
    /// Among this many, the first far more often.
    Skewed(usize),
    /// In runs of this many rows.
    Runs(usize),
}

/// The lengths of `s`, each value's its own.
#[derive(Clone, Copy, Debug)]
enum Text {
    UpTo(usize),
    /// Short, but for one value in `every`, of up to `long` bytes.
    Tailed {
        every: usize,
        long: usize,
    },
}

impl Keys {
    fn pick(rng: &mut Rng, rows: usize) -> Self {
        // Half the time about as many as the rows, which a small table must spill.
        let least = if rng.one_in(2) { 1 } else { rows.div_ceil(4) };
        let among = rng.between(least as u64, 2 * rows as u64) as usize;
        match rng.below(3) {
            0 => Self::Among(among),
            1 => Self::Skewed(among),
            _ => Self::Runs(1 + rng.below(100)),
        }
    }

    fn at(self, rng: &mut Rng, row: usize) -> usize {
        match self {
            Self::Among(n) => rng.below(n),
            Self::Skewed(n) => rng.between(1, n as u64) as usize - 1,
            Self::Runs(rows) => row / rows,
        }
    }
}

impl Text {
    fn pick(rng: &mut Rng) -> Self {
        if rng.one_in(2) {
            return Self::UpTo(rng.between(1, 400) as usize);
        }
        Self::Tailed {
            every: rng.between(10, 10_000) as usize,
            long: rng.between(1 << 10, 1 << 20) as usize,
        }
    }

    /// Key `key`'s text: the same whenever the key comes again.
    fn push(self, key: usize, out: &mut Vec<u8>) {
        let mut rng = Rng(key as u64);
        let len = match self {
            Self::UpTo(most) => rng.below(most + 1),
            Self::Tailed { every, long } if rng.one_in(every) => rng.below(long + 1),
            Self::Tailed { .. } => rng.below(20),
        };
        // The key first, so that long texts differ early or, where cut short, are one text.
        let start = out.len();
        write!(out, "{key}-").expect("a write to memory");
        out.resize(start + len, b'a' + (key % 26) as u8);
    }
}

impl Table {
    fn pick(rng: &mut Rng) -> Self {
        let least = if rng.one_in(2) { 1 } else { 50_000 };
        let rows = rng.between(least, 400_000) as usize;
        Self {
            rows,
            group_rows: rows.div_ceil(1 + rng.below(12)),
            k: Keys::pick(rng, rows),
            j: Keys::pick(rng, rows),
            s: Keys::pick(rng, rows),
            text: Text::pick(rng),
            null_every: [0, 2, 50][rng.below(3)],
        }
    }

    fn parquet(&self, rng: &mut Rng) -> Result<Vec<u8>, String> {
        let column = |name: &str, physical| ParquetSinkColumn {
            name: name.to_string(),
            optional: ["k", "j", "s"].contains(&name),
            physical,
            type_length: 0,
            logical: wcol_data::catalog::Logical::None,
            field_id: None,
        };
        let schema = vec![
            column("id", 2),
            column("k", 2),
            column("j", 1),
            column("v", 2),
            column("f", 5),
            column("s", 6),
            column("d", 6),
        ];
        let config = ParquetEncodeConfig {
            max_row_group_rows: self.group_rows,
            ..ParquetEncodeConfig::FULL_FILE
        };
        let mut encode =
            ParquetEncode::open_typed(schema, config).map_err(|err| err.to_string())?;
        let words: Vec<String> = (0..1 + rng.below(200))
            .map(|n| format!("word {n}"))
            .collect();
        let words: Vec<&[u8]> = words.iter().map(|word| word.as_bytes()).collect();
        let (word_count, words) = (words.len(), DictEntries::byte_arrays(&words));
        let mut out = Vec::new();
        let mut text_bytes = 0;
        for start in (0..self.rows).step_by(8192) {
            let rows = start..self.rows.min(start + 8192);
            let n = rows.len();
            let mut present = || -> Vec<u8> {
                let null = |rng: &mut Rng| self.null_every > 0 && rng.one_in(self.null_every);
                (0..n).map(|_| u8::from(!null(rng))).collect()
            };
            let nulls = [present(), present(), present()];
            let [k_nulls, j_nulls, s_nulls] = nulls;
            let mut keys = |keys: Keys| -> Vec<i64> {
                rows.clone().map(|row| keys.at(rng, row) as i64).collect()
            };
            // Spread over all 64 bits, as hashes and ids are; an odd factor keeps keys apart.
            let spread = |key: i64| key.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as i64);
            let k = keys(self.k).into_iter().map(spread).collect();
            let j = keys(self.j);
            let s_keys = keys(self.s);
            let (mut offsets, mut text) = (vec![0], Vec::new());
            for (&key, &present) in s_keys.iter().zip(&s_nulls) {
                if present != 0 && text_bytes + text.len() < TEXT_BYTES {
                    self.text.push(key as usize, &mut text);
                }
                offsets.push(text.len() as u32);
            }
            text_bytes += text.len();

            let all = || vec![1; n];
            let mut batch = OwnedWcolBatch::empty();
            batch.push_i64_column(0, rows.clone().map(|row| row as i64).collect(), all());
            batch.push_i64_column(1, k, k_nulls);
            batch.push_i64_column(2, j, j_nulls);
            let v = (0..n).map(|_| rng.below(2001) as i64 - 1000).collect();
            batch.push_i64_column(3, v, all());
            let f = (0..n).map(|_| rng.below(2001) as f64 - 1000.0).collect();
            batch.push_f64_column(4, f, all());
            batch.push_utf8_column(5, offsets, text, s_nulls);
            let ids = (0..n).map(|_| rng.below(word_count) as u32).collect();
            let words = DictionaryValues {
                scope: 0,
                column: 6,
                entries: words.clone(),
            };
            batch.push_dict_id_column(6, ids, all(), words);
            batch.set_row_count(n).map_err(|err| err.to_string())?;
            encode.push_rows(&batch).map_err(|err| err.to_string())?;
            encode.take_output(&mut out);
        }
        encode.finish_file().map_err(|err| err.to_string())?;
        encode.take_output(&mut out);
        Ok(out)
    }
}

// --- Its query ---------------------------------------------------------------------------------

/// A query of one right answer, whatever order its rows come in: each LIMIT follows an ORDER BY
/// that no two rows tie on.
fn query(rng: &mut Rng) -> String {
    let filter = filter(rng);
    match rng.below(11) {
        0..=2 => {
            let keys = keys(rng);
            let aggregates = aggregates(rng);
            let tail = match rng.below(4) {
                0 => format!(" ORDER BY {keys} LIMIT {}", 1 + rng.below(1000)),
                1 => format!(" HAVING COUNT(*) > {}", 1 + rng.below(4)),
                _ => String::new(),
            };
            format!("SELECT {keys}, {aggregates} FROM t{filter} GROUP BY {keys}{tail}")
        }
        3 => format!("SELECT {} FROM t{filter}", aggregates(rng)),
        4 => {
            let key = rng.of(&["id", "s, id", "k, id", "v DESC, id"]);
            let (limit, offset) = (rng.between(1, 100_000), rng.below(3) * rng.below(10_000));
            format!(
                "SELECT id, {}, s FROM t{filter} ORDER BY {key} LIMIT {limit} OFFSET {offset}",
                rng.of(&["k", "j", "d", "f"])
            )
        }
        5 => {
            let key = rng.of(&["k", "j", "s", "d"]);
            let side = format!(
                "(SELECT {key}, {} AS a FROM t{filter} GROUP BY {key})",
                rng.of(&["COUNT(*)", "SUM(v)", "MIN(s)"])
            );
            let join = rng.of(&["JOIN", "LEFT JOIN"]);
            format!(
                "SELECT a.d, COUNT(*) AS c, SUM(a.v) AS v, MAX(b.a) AS m FROM t a \
                 {join} {side} b ON a.{key} = b.{key} GROUP BY a.d"
            )
        }
        6 => {
            let key = rng.of(&["k", "j", "s", "d"]);
            let over = format!("PARTITION BY {key} ORDER BY id");
            format!(
                "SELECT rn, COUNT(*) AS c, SUM(id) AS i, SUM(w) AS w FROM (SELECT id, \
                 ROW_NUMBER() OVER ({over}) AS rn, SUM(v) OVER ({over}) AS w FROM t{filter}) q \
                 GROUP BY rn"
            )
        }
        7 => {
            let keys = keys(rng);
            format!(
                "WITH g AS (SELECT {keys}, COUNT(*) AS c, MAX(id) AS m FROM t{filter} GROUP BY {keys}) \
                 SELECT c, COUNT(*) AS n, SUM(m) AS m FROM g GROUP BY c"
            )
        }
        8 => {
            // Rows with their text on both sides, `id` a row's own, so no more rows than the file.
            let join = rng.of(&["JOIN", "LEFT JOIN"]);
            format!(
                "SELECT a.id, a.s AS s, b.s AS t, b.v AS v FROM t a \
                 {join} (SELECT * FROM t{filter}) b ON a.id = b.id ORDER BY a.id LIMIT {}",
                rng.between(1, 100_000)
            )
        }
        9 => {
            // A few rows, long texts among them, each joined to a good part of the file.
            let few = format!(
                "(SELECT * FROM t WHERE id < {} AND LENGTH(s) > {})",
                rng.between(1, 1000),
                rng.of(&["100", "1000", "8000"])
            );
            let from = match rng.below(2) {
                0 => format!("t a LEFT JOIN {few} b"),
                _ => format!("{few} b JOIN t a"),
            };
            let on = format!("a.id % {m} = b.id % {m}", m = rng.between(1, 8));
            match rng.below(2) {
                0 => format!(
                    "SELECT a.id, b.id AS i, b.s AS s FROM {from} ON {on} \
                     ORDER BY a.id, i LIMIT {}",
                    rng.between(1, 1000)
                ),
                _ => format!(
                    "SELECT a.d, COUNT(*) AS c, SUM(LENGTH(b.s)) AS n FROM {from} \
                     ON {on} GROUP BY a.d"
                ),
            }
        }
        _ => {
            let key = rng.of(&["k", "j", "s", "id"]);
            format!(
                "SELECT d, COUNT(*) AS c, SUM(v) AS v FROM t WHERE {key} IN \
                 (SELECT {key} FROM t{filter} GROUP BY {key}) GROUP BY d"
            )
        }
    }
}

fn filter(rng: &mut Rng) -> String {
    match rng.below(6) {
        0 => format!(" WHERE v > {}", rng.below(2000) as i64 - 1000),
        1 => format!(" WHERE id % {} = 0", 2 + rng.below(50)),
        2 => " WHERE s <> ''".into(),
        _ => String::new(),
    }
}

fn keys(rng: &mut Rng) -> &'static str {
    rng.of(&[
        "k",
        "j",
        "s",
        "d",
        "id",
        "k, s",
        "k, j",
        "s, d",
        "k, j, s, d",
    ])
}

fn aggregates(rng: &mut Rng) -> String {
    const ALL: [&str; 11] = [
        "COUNT(*)",
        "COUNT(k)",
        "SUM(v)",
        "AVG(f)",
        "MIN(k)",
        "MAX(f)",
        "MIN(s)",
        "MAX(s)",
        "MAX(d)",
        "COUNT(DISTINCT k)",
        "COUNT(DISTINCT s)",
    ];
    let mut out = String::new();
    for n in 0..1 + rng.below(4) {
        let comma = if n > 0 { ", " } else { "" };
        write!(out, "{comma}{} AS a{n}", rng.of(&ALL)).expect("a write to memory");
    }
    out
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

/// SplitMix64: a seed's numbers, the same on every machine.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }

    /// From `low` to `high`, each doubling as likely as the next.
    fn between(&mut self, low: u64, high: u64) -> u64 {
        let part = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        let drawn = low as f64 * (high as f64 / low as f64).powf(part);
        (drawn.round() as u64).clamp(low, high)
    }
}
