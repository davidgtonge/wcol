//! Each query of a file, one a line, in DataFusion alone, without and with its filters pushed down,
//! and accelerated by WCOL:
//! `wcol-datafusion-bench <table=parquet,table=parquet..> <queries> [runs] [query,query..]`.
//! docs/datafusion.md says how to make the files and read the table.

#![warn(clippy::unwrap_used)]

use std::error::Error;
use std::sync::Arc;
use std::time::Instant;

use cpu_time::ProcessTime;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use wcol_datafusion::accelerated;

/// DataFusion's authors measure with it, and it is faster for both than the system's.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const THREADS: usize = 4;

/// Milliseconds under which a query's time swings by much of itself from run to run.
const SHORT: f64 = 20.0;

type Failed = Box<dyn Error + Send + Sync>;

/// A query in the better DataFusion and accelerated, and what else there is to say of it.
struct Compared {
    at: usize,
    best: Took,
    wcol: Took,
    rows: Rows,
    /// Why WCOL did no part of it, or `None` if it did one.
    left: Option<String>,
}

/// How the rows of the answers compare.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rows {
    Same,
    /// DataFusion's differ without and with pushdown, so its answer is not the only right one.
    DataFusionsDiffer,
    /// DataFusion's agree, and WCOL's differ from them.
    WcolsDiffer,
}

/// Milliseconds of one run, or the medians of several.
#[derive(Clone, Copy)]
struct Took {
    wall: f64,
    /// The part of `wall` until there was a plan to run.
    planning: f64,
    cpu: f64,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Failed> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (tables, queries, runs, only) = match args.as_slice() {
        [tables, queries] => (tables, queries, 5, None),
        [tables, queries, runs] => (tables, queries, runs.parse()?, None),
        [tables, queries, runs, only] => (tables, queries, runs.parse()?, Some(numbers(only)?)),
        _ => return Err("give tables as name=parquet, and a file of queries, one a line".into()),
    };
    let tables: Option<Vec<_>> = tables.split(',').map(|one| one.split_once('=')).collect();
    let tables = tables.ok_or("give each table as name=parquet")?;
    let contexts = [
        alone(&tables, false).await?,
        alone(&tables, true).await?,
        accelerated(alone(&tables, false).await?),
    ];
    println!("| Query | DataFusion ms | with pushdown ms | accelerated ms | times faster | CPU ms, the better DataFusion | CPU ms, accelerated | planning ms, the better DataFusion | planning ms, accelerated |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let mut compared = Vec::new();
    for (at, sql) in std::fs::read_to_string(queries)?.lines().enumerate() {
        if only.as_ref().is_some_and(|only| !only.contains(&at)) {
            continue;
        }
        let sql = sql.trim().trim_end_matches(';');
        // So that the first of a file may be Q1.
        if sql.is_empty() {
            continue;
        }
        let failed = |why: Failed| format!("Q{at}: {why}");
        let ([plain, pushed, wcol], rows) = medians(&contexts, sql, runs).await.map_err(failed)?;
        let left = left(&contexts[2], sql).await.map_err(failed)?;
        let best = if pushed.wall < plain.wall {
            pushed
        } else {
            plain
        };
        println!(
            "| Q{at} | {:.1} | {:.1} | {:.1} | {:.2} | {:.1} | {:.1} | {:.1} | {:.1} |",
            plain.wall,
            pushed.wall,
            wcol.wall,
            best.wall / wcol.wall,
            best.cpu,
            wcol.cpu,
            best.planning,
            wcol.planning
        );
        compared.push(Compared {
            at,
            best,
            wcol,
            rows,
            left,
        });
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

async fn alone(tables: &[(&str, &str)], pushdown: bool) -> Result<SessionContext, Failed> {
    let mut config = config();
    let parquet = &mut config.options_mut().execution.parquet;
    (parquet.pushdown_filters, parquet.reorder_filters) = (pushdown, pushdown);
    let context = SessionContext::new_with_config(config);
    for (name, file) in tables {
        let options = Default::default();
        context.register_parquet(*name, *file, options).await?;
    }
    Ok(context)
}

/// Of `runs` runs in each context, after one not counted, and of ten times as many where that one
/// took less than [`SHORT`]; and how the rows of that one compare. The contexts take
/// turns, each going first as often, so that a busy moment of the machine is not one context's
/// alone.
async fn medians(
    contexts: &[SessionContext; 3],
    sql: &str,
    runs: usize,
) -> Result<([Took; 3], Rows), Failed> {
    let (mut answers, mut first) = ([const { Vec::new() }; 3], 0f64);
    for (context, answer) in contexts.iter().zip(&mut answers) {
        let (took, batches) = run(context, sql).await?;
        (*answer, first) = (rows(&batches)?, first.max(took.wall));
        answer.sort_unstable();
    }
    let runs = if first < SHORT { 10 * runs } else { runs };
    if answers.iter().any(|one| one.len() != answers[0].len()) {
        let counts = answers.map(|one| one.len());
        return Err(format!("the answers have {counts:?} rows").into());
    }
    let [plain, pushed, wcol] = &answers;
    let rows = match (plain == pushed, plain == wcol) {
        (true, true) => Rows::Same,
        (true, false) => Rows::WcolsDiffer,
        (false, _) => Rows::DataFusionsDiffer,
    };
    let mut took = [const { Vec::new() }; 3];
    for round in 0..runs.max(1) {
        for turn in 0..contexts.len() {
            let at = (round + turn) % contexts.len();
            took[at].push(run(&contexts[at], sql).await?.0);
        }
    }
    let took = took.map(|took| Took {
        wall: median(took.iter().map(|one| one.wall)),
        planning: median(took.iter().map(|one| one.planning)),
        cpu: median(took.iter().map(|one| one.cpu)),
    });
    Ok((took, rows))
}

/// How long `sql` took, planning included, and its answer.
async fn run(context: &SessionContext, sql: &str) -> Result<(Took, Vec<RecordBatch>), Failed> {
    let (wall, cpu) = (Instant::now(), ProcessTime::now());
    let asked = context.sql(sql).await?;
    let task = Arc::new(asked.task_ctx());
    let plan = asked.create_physical_plan().await?;
    let planning = wall.elapsed().as_secs_f64() * 1e3;
    let batches = collect(plan, task).await?;
    let took = Took {
        wall: wall.elapsed().as_secs_f64() * 1e3,
        planning,
        cpu: cpu.elapsed().as_secs_f64() * 1e3,
    };
    Ok((took, batches))
}

/// The rows of `batches` as text.
fn rows(batches: &[RecordBatch]) -> Result<Vec<String>, Failed> {
    let options = FormatOptions::default();
    let mut rows = Vec::new();
    for batch in batches {
        let columns = batch.columns().iter();
        let columns = columns.map(|column| ArrayFormatter::try_new(column.as_ref(), &options));
        let columns = columns.collect::<Result<Vec<_>, _>>()?;
        rows.extend((0..batch.num_rows()).map(|row| {
            let values = columns.iter().map(|column| column.value(row).to_string());
            values.collect::<Vec<_>>().join("|")
        }));
    }
    Ok(rows)
}

/// Why the accelerator leaves all of `sql` to DataFusion, or `None` if it does not.
async fn left(context: &SessionContext, sql: &str) -> Result<Option<String>, Failed> {
    let (_, shown) = run(context, &format!("EXPLAIN VERBOSE {sql}")).await?;
    let why = |row: &String| Some(row.split_once("Left to DataFusion: ")?.1.to_owned());
    Ok(rows(&shown)?.iter().find_map(why))
}

fn median(of: impl Iterator<Item = f64>) -> f64 {
    let mut of: Vec<f64> = of.collect();
    of.sort_by(f64::total_cmp);
    (of[(of.len() - 1) / 2] + of[of.len() / 2]) / 2.0
}

fn summary(compared: &[Compared]) -> String {
    let sum = |of: fn(&Compared) -> f64| compared.iter().map(of).sum::<f64>();
    let faster = (compared.iter()).filter(|one| one.wcol.wall < one.best.wall);
    let mean = sum(|one| (one.best.wall / one.wcol.wall).ln()) / compared.len().max(1) as f64;
    let mut said = format!(
        "Accelerated, {} of {} are faster than the better DataFusion, {:.2} times by geometric mean: \
         {:.0} ms in all against {:.0}, and {:.0} ms of CPU against {:.0}. Planning takes {:.1} ms of \
         them against {:.1}.\n",
        faster.count(),
        compared.len(),
        mean.exp(),
        sum(|one| one.wcol.wall),
        sum(|one| one.best.wall),
        sum(|one| one.wcol.cpu),
        sum(|one| one.best.cpu),
        sum(|one| one.wcol.planning),
        sum(|one| one.best.planning),
    );
    let having = |rows: Rows| {
        let those = compared.iter().filter(|one| one.rows == rows);
        let those: Vec<String> = those.map(|one| format!("Q{}", one.at)).collect();
        match those.is_empty() {
            true => "none".into(),
            false => those.join(", "),
        }
    };
    said += &format!(
        "\nNot all the same rows, which may be ties or the last digits of an average:\n\n\
         - WCOL's differ from DataFusion's, whose own agree without and with pushdown: {}.\n\
         - DataFusion's own differ: {}.\n",
        having(Rows::WcolsDiffer),
        having(Rows::DataFusionsDiffer)
    );
    let left: Vec<_> = (compared.iter())
        .filter_map(|one| Some((one.at, one.left.as_ref()?)))
        .collect();
    said += &format!(
        "\nCounted above, but left to DataFusion whole: {}.\n",
        left.len()
    );
    for (at, why) in left {
        said += &format!("\n- Q{at}: {why}");
    }
    said
}
