//! Each ClickBench query in DataFusion alone, without and with its filters pushed down, and over a
//! table of WCOL's: `wcol-datafusion-bench <parquet> <queries> [runs] [query,query..]`.
//! docs/datafusion.md says how to make the file and read the table.

#![warn(clippy::unwrap_used)]

use std::error::Error;
use std::sync::Arc;
use std::time::Instant;

use cpu_time::ProcessTime;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use wcol::query::{Limits, Table, Tables};
use wcol::Threads;
use wcol_datafusion::{optimizer_rules, WcolTable};

/// DataFusion's authors measure with it, and it is faster for both than the system's.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const THREADS: usize = 4;
const LIMITS: Limits = Limits {
    scans: THREADS as u32,
    memory: 8 << 30,
};

/// Milliseconds under which a query's time swings by much of itself from run to run.
const SHORT: f64 = 20.0;

type Failed = Box<dyn Error + Send + Sync>;

/// Milliseconds of one run, or the medians of several.
#[derive(Clone, Copy)]
struct Took {
    wall: f64,
    cpu: f64,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Failed> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (file, queries, runs, only) = match args.as_slice() {
        [file, queries] => (file, queries, 5, None),
        [file, queries, runs] => (file, queries, runs.parse()?, None),
        [file, queries, runs, only] => (file, queries, runs.parse()?, Some(numbers(only)?)),
        _ => return Err("give a Parquet file and a file of queries, one a line".into()),
    };
    let contexts = [
        alone(file, false).await?,
        alone(file, true).await?,
        over_wcol(file)?,
    ];
    println!("| Query | DataFusion ms | with pushdown ms | over WCOL ms | times faster | CPU ms, the better DataFusion | CPU ms, over WCOL |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut compared = Vec::new();
    for (at, sql) in std::fs::read_to_string(queries)?.lines().enumerate() {
        if only.as_ref().is_some_and(|only| !only.contains(&at)) {
            continue;
        }
        let sql = sql.trim().trim_end_matches(';');
        let [plain, pushed, wcol] = medians(&contexts, sql, runs)
            .await
            .map_err(|why| format!("Q{at}: {why}"))?;
        let best = if pushed.wall < plain.wall {
            pushed
        } else {
            plain
        };
        println!(
            "| Q{at} | {:.1} | {:.1} | {:.1} | {:.2} | {:.1} | {:.1} |",
            plain.wall,
            pushed.wall,
            wcol.wall,
            best.wall / wcol.wall,
            best.cpu,
            wcol.cpu
        );
        compared.push((best, wcol));
    }
    println!("\n{}", summary(&compared));
    Ok(())
}

fn numbers(list: &str) -> Result<Vec<usize>, std::num::ParseIntError> {
    list.split(',').map(str::parse).collect()
}

/// ClickBench's settings for DataFusion: names as they are written, and binary columns as text.
fn config() -> SessionConfig {
    let mut config = SessionConfig::new().with_target_partitions(THREADS);
    config.options_mut().sql_parser.enable_ident_normalization = false;
    config.options_mut().execution.parquet.binary_as_string = true;
    config
}

async fn alone(file: &str, pushdown: bool) -> Result<SessionContext, Failed> {
    let mut config = config();
    let parquet = &mut config.options_mut().execution.parquet;
    (parquet.pushdown_filters, parquet.reorder_filters) = (pushdown, pushdown);
    let context = SessionContext::new_with_config(config);
    let options = Default::default();
    context.register_parquet("hits", file, options).await?;
    Ok(context)
}

fn over_wcol(file: &str) -> Result<SessionContext, Failed> {
    let state = SessionStateBuilder::new_with_default_features().with_config(config());
    let state = state.with_optimizer_rules(optimizer_rules()).build();
    let context = SessionContext::new_with_state(state);
    let hits = Table {
        name: "hits".into(),
        files: vec![file.into()],
        types: Vec::new(),
        uncut: false,
    };
    let tables = Arc::new(Tables::open(vec![hits])?);
    let table = WcolTable::new(tables, "SELECT * FROM hits", LIMITS, Threads::new(THREADS))?;
    context.register_table("hits", Arc::new(table))?;
    Ok(context)
}

/// Of `runs` runs in each context, after one not counted, and of ten times as many where that one
/// took less than [`SHORT`]. The contexts take turns, each going first
/// as often, so that a busy moment of the machine is not one context's alone.
async fn medians<const N: usize>(
    contexts: &[SessionContext; N],
    sql: &str,
    runs: usize,
) -> Result<[Took; N], Failed> {
    let (mut rows, mut first) = ([0; N], 0f64);
    for (context, rows) in contexts.iter().zip(&mut rows) {
        let (took, found) = run(context, sql).await?;
        (*rows, first) = (found, first.max(took.wall));
    }
    let runs = if first < SHORT { 10 * runs } else { runs };
    if rows.iter().any(|one| *one != rows[0]) {
        return Err(format!("the answers have {rows:?} rows").into());
    }
    let mut took = [const { Vec::new() }; N];
    for round in 0..runs.max(1) {
        for turn in 0..N {
            let at = (round + turn) % N;
            took[at].push(run(&contexts[at], sql).await?.0);
        }
    }
    Ok(took.map(|took| Took {
        wall: median(took.iter().map(|one| one.wall)),
        cpu: median(took.iter().map(|one| one.cpu)),
    }))
}

/// How long `sql` took, planning included, and the rows of its answer.
async fn run(context: &SessionContext, sql: &str) -> Result<(Took, usize), Failed> {
    let (wall, cpu) = (Instant::now(), ProcessTime::now());
    let batches = context.sql(sql).await?.collect().await?;
    let took = Took {
        wall: wall.elapsed().as_secs_f64() * 1e3,
        cpu: cpu.elapsed().as_secs_f64() * 1e3,
    };
    Ok((took, batches.iter().map(|batch| batch.num_rows()).sum()))
}

fn median(of: impl Iterator<Item = f64>) -> f64 {
    let mut of: Vec<f64> = of.collect();
    of.sort_by(f64::total_cmp);
    (of[(of.len() - 1) / 2] + of[of.len() / 2]) / 2.0
}

fn summary(compared: &[(Took, Took)]) -> String {
    let sum = |of: fn(&(Took, Took)) -> f64| compared.iter().map(of).sum::<f64>();
    let faster = compared.iter().filter(|(best, wcol)| wcol.wall < best.wall);
    let mean = sum(|(best, wcol)| (best.wall / wcol.wall).ln()) / compared.len().max(1) as f64;
    format!(
        "Over WCOL {} of {} are faster than the better DataFusion, {:.2} times by geometric mean: \
         {:.0} ms in all against {:.0}, and {:.0} ms of CPU against {:.0}.",
        faster.count(),
        compared.len(),
        mean.exp(),
        sum(|(_, wcol)| wcol.wall),
        sum(|(best, _)| best.wall),
        sum(|(_, wcol)| wcol.cpu),
        sum(|(best, _)| best.cpu),
    )
}
