//! The `wcol` command: run one SQL query over a Parquet file on the native host
//! (`docs/native-host.md` stage 3). The binary and the npm package's `wcol` both call [`run`].
//!
//! ```text
//! cargo run --release -p wcol -- \
//!     data/hits_subset_500k.parquet 'SELECT COUNT(*) FROM hits' [--threads N] [--nodes N] \
//!     [--table hits] [--memory BYTES] [--share N] [--row-cap N] \
//!     [--types COLUMN=TYPE,...]
//! ```
//! The query is planned for the native host on at most `--nodes` scans (default:
//! `native_job::default_scans`, one a worker up to the host's 128 input streams) and run on
//! `--threads` workers (default: one a core); `--threads 0` runs the single-thread
//! executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the
//! memory it may use, or all but 1 GiB past 4 GiB, `budget_of`): refused before any task opens
//! if its tasks' floors exceed it, and its reducers grow from the rest or spill. `--share N` says
//! that N such processes run at once: the default workers and budget are then one's share.
//!
//! `--types` reads integer columns as `DATE` (days) or `TIMESTAMP_S` (seconds), as a job's
//! source `types` do: a file such as ClickBench's stores them without a logical type. An answer
//! of more than `--row-cap` rows (default: 100,000; 0: no cap) is cut there and marked truncated.
//!
//! The answer prints as the JSON a caller gets, and then the time goes to stderr: from opening
//! the file to the answer written, so it counts reading and parsing the footer, as a process
//! that starts with nothing cached must. ClickBench's entry (`clickbench/wcol`) runs one
//! process a try and reports this time.

use std::io::Write;
use std::time::Instant;

use serde_json::{Map, Value};

use crate::alloc_track;
use crate::native_job::default_scans;
use crate::query::{Limits, Query, Table};
use crate::run_native::{Executor, Order, Threads};
use crate::usable_memory::{budget_of, usable_memory};

/// Rows an answer may hold before it is cut short and marked truncated, unless `--row-cap` says.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: wcol <file.parquet> <sql> [--threads N] [--nodes N] \
                     [--table NAME] [--memory BYTES] [--share N] [--row-cap N] \
                     [--types COLUMN=TYPE,...]";

struct Args {
    path: String,
    sql: String,
    table: String,
    threads: usize,
    nodes: u32,
    budget: u64,
    row_cap: u32,
    types: Map<String, Value>,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut threads = None;
    let mut share = 1;
    let mut nodes = None;
    let mut budget = None;
    let mut row_cap = ROW_CAP;
    let mut types = Map::new();
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--threads" => threads = Some(number(args.next(), "--threads")?),
            "--share" => share = number(args.next(), "--share")?.max(1),
            "--nodes" => nodes = Some(number(args.next(), "--nodes")? as u32),
            "--table" => table = args.next().ok_or("--table needs a name")?,
            "--memory" => budget = Some(number(args.next(), "--memory")? as u64),
            "--row-cap" => {
                row_cap = u32::try_from(number(args.next(), "--row-cap")?)
                    .map_err(|_| format!("--row-cap is at most {}", u32::MAX))?;
            }
            "--types" => types = parse_types(&args.next().ok_or("--types needs a list")?)?,
            _ => positional.push(arg),
        }
    }
    let [path, sql]: [String; 2] = positional.try_into().map_err(|_| USAGE.to_string())?;
    let cores = || std::thread::available_parallelism().map_or(1, |n| n.get());
    let threads = threads.unwrap_or_else(|| (cores() / share).max(1));
    let nodes = nodes.unwrap_or(default_scans(threads));
    if nodes == 0 {
        return Err("--nodes must be positive".into());
    }
    let budget = match budget {
        Some(budget) => budget,
        None => default_budget(share as u64)?,
    };
    Ok(Args {
        path,
        sql,
        table,
        threads,
        nodes,
        budget,
        row_cap,
        types,
    })
}

/// `EventDate=DATE,EventTime=TIMESTAMP_S` as a source's `types`, which the planner checks.
fn parse_types(list: &str) -> Result<Map<String, Value>, String> {
    let typed = |item: &str| {
        let (column, ty) = item
            .split_once('=')
            .ok_or_else(|| format!("--types takes COLUMN=TYPE, not {item:?}"))?;
        Ok((column.to_string(), Value::from(ty)))
    };
    list.split(',').map(typed).collect()
}

/// The budget unless `--memory` gives one: `budget_of` the memory this process may use.
fn default_budget(share: u64) -> Result<u64, String> {
    let usable = usable_memory().ok_or("cannot read the machine's memory: give --memory")?;
    Ok(budget_of(usable, share))
}

/// Run the query and write its answer to `out`, then its time to stderr.
fn answer(args: &Args, out: &mut impl Write) -> Result<(), String> {
    let started = Instant::now();
    let table = Table {
        name: args.table.clone(),
        files: vec![args.path.clone().into()],
        types: args.types.clone(),
    };
    let limits = Limits {
        scans: args.nodes,
        memory: args.budget,
    };
    let executor = match args.threads {
        0 => Executor::Single(Order::Tiers),
        workers => Executor::Threads(Threads::new(workers)),
    };
    let ran = Query::open(&table, &args.sql, args.row_cap, limits)
        .and_then(|query| query.json(executor))
        .map_err(|why| why.to_string())?;
    writeln!(out, "{}", ran.json)
        .and_then(|()| out.flush())
        .map_err(|err| format!("writing the answer: {err}"))?;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let tasks: usize = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
    let on = match args.threads {
        0 => "one thread".to_string(),
        workers => format!("{workers} workers"),
    };
    eprintln!("{ms:.1} ms, {tasks} tasks on {on}");
    Ok(())
}

/// Run the command with `args`, what follows its name: the process's exit code. It has the
/// process to itself, whose standard output and error it writes to.
pub fn run(args: impl Iterator<Item = String>) -> u8 {
    let ran = parse_args(args).and_then(|args| {
        alloc_track::fit_pages_to_budget(Some(args.budget));
        answer(&args, &mut std::io::stdout().lock())
    });
    match ran {
        Ok(()) => 0,
        Err(why) => {
            eprintln!("{why}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::parse_types;

    #[test]
    fn types_are_a_list_of_columns_and_their_types() {
        let types = parse_types("EventDate=DATE,EventTime=TIMESTAMP_S").unwrap();
        assert_eq!(types["EventDate"], "DATE");
        assert_eq!(types["EventTime"], "TIMESTAMP_S");
        assert!(parse_types("EventDate").is_err());
    }
}
