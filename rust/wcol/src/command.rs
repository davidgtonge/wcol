//! The `wcol` command (`docs/command.md`): run one SQL query over Parquet files on the native
//! host. The binary and the npm package's `wcol` both call [`run`].
//!
//! ```text
//! cargo run --release -p wcol -- \
//!     data/hits_subset_500k.parquet 'SELECT COUNT(*) FROM hits' [--threads N] [--nodes N] \
//!     [--table hits] [--memory BYTES] [--share N] [--row-cap N] \
//!     [--types COLUMN=TYPE,...] \
//!     [--output FILE | --output FOLDER/ [--partition-by COLUMN,...] [--target-file-bytes N]] \
//!     [--target-row-group-rows N]
//! cargo run --release -p wcol -- \
//!     --source orders=o1.parquet,o2.parquet --source customer=customer.parquet \
//!     'SELECT COUNT(*) FROM orders o JOIN customer c ON o.custkey = c.custkey' [...]
//! ```
//! `--source NAME=FILE,...` names a table and its files, of one schema, and may be given for
//! several tables; `<file.parquet>` is the one file of the table `--table` names, whose columns
//! `--types` types. A query reads either.
//!
//! The query is planned for the native host on at most `--nodes` scans (default:
//! `native_job::default_scans`, one a worker up to the host's 128 input streams; a table of more
//! files takes one a file) and run on `--threads` workers (default: one a core); `--threads 0`
//! runs the single-thread executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the
//! memory it may use, or all but 1 GiB past 4 GiB, `budget_of`): refused before any task opens
//! if its tasks' floors exceed it, and its reducers grow from the rest or spill. `--share N` says
//! that N such processes run at once: the default workers and budget are then one's share.
//!
//! `--types` reads integer columns as `DATE` (days) or `TIMESTAMP_S` (seconds), as a job's
//! source `types` do: a file such as ClickBench's stores them without a logical type. An answer
//! of more than `--row-cap` rows (default: 100,000; 0: no cap) is cut there and marked truncated.
//!
//! `--output` writes the answer as Parquet instead of printing it (`wcol::export`): to one file,
//! or to a folder of files, a name that ends in `/`. Nothing may have the name yet, and nothing
//! has it until the export is whole. `--row-cap` does not cut it. The options after it are those
//! of a job's `parquet` output (`docs/job-api.md`).
//!
//! The answer prints as the JSON a caller gets, and then the time goes to stderr: from opening
//! the file to the answer written, so it counts reading and parsing the footer, as a process
//! that starts with nothing cached must. ClickBench's entry (`clickbench/wcol`) runs one
//! process a try and reports this time. An export's rows, bytes and files follow it.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{PathBuf, MAIN_SEPARATOR};
use std::time::Instant;

use wcol_data::catalog::Logical;
use wcol_data::error::WcolResult;
use wcol_plan::plan::job::source_type;

use crate::alloc_track;
use crate::export::{Options, Target, Unfinished};
use crate::native_job::default_scans;
use crate::query::{Limits, Query, Table};
use crate::run_native::{Executor, Order, Threads};
use crate::usable_memory::{budget_of, usable_memory};

/// Rows an answer may hold before it is cut short and marked truncated, unless `--row-cap` says.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: wcol <file.parquet> | --source NAME=FILE,... <sql> \
                     [--threads N] [--nodes N] [--table NAME] [--memory BYTES] [--share N] \
                     [--row-cap N] [--types COLUMN=TYPE,...] \
                     [--output FILE | --output FOLDER/ [--partition-by COLUMN,...] \
                     [--target-file-bytes N]] [--target-row-group-rows N]";

struct Args {
    /// Each table's files, by its name.
    tables: BTreeMap<String, Vec<String>>,
    sql: String,
    table: String,
    threads: usize,
    nodes: u32,
    budget: u64,
    row_cap: u32,
    types: BTreeMap<String, Logical>,
    /// Where the answer goes as Parquet; none prints it as JSON.
    output: Option<(Target, Options)>,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut tables = BTreeMap::new();
    let mut threads = None;
    let mut share = 1;
    let mut nodes = None;
    let mut budget = None;
    let mut row_cap = ROW_CAP;
    let mut types = BTreeMap::new();
    let mut output = None;
    let mut options = Options::default();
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
            "--source" => {
                let source = args.next().ok_or("--source needs NAME=FILE,...")?;
                let (name, files) = parse_source(&source)?;
                if tables.insert(name, files).is_some() {
                    return Err(format!("--source {source}: its table is given twice"));
                }
            }
            "--types" => types = parse_types(&args.next().ok_or("--types needs a list")?)?,
            "--output" => output = Some(args.next().ok_or("--output needs a file or folder")?),
            "--partition-by" => {
                let list = args.next().ok_or("--partition-by needs a list")?;
                options.partition_by = list.split(',').map(str::to_string).collect();
            }
            "--target-file-bytes" => {
                options.target_file_bytes =
                    Some(number(args.next(), "--target-file-bytes")? as u64);
            }
            "--target-row-group-rows" => {
                let rows = number(args.next(), "--target-row-group-rows")?;
                options.target_row_group_rows = Some(
                    u32::try_from(rows)
                        .map_err(|_| format!("--target-row-group-rows is at most {}", u32::MAX))?,
                );
            }
            _ => positional.push(arg),
        }
    }
    let sql = match (<[String; 2]>::try_from(positional), tables.is_empty()) {
        (Ok([path, sql]), true) => {
            tables.insert(table.clone(), vec![path]);
            sql
        }
        (Err(positional), false) if positional.len() == 1 => positional.concat(),
        _ => return Err(USAGE.to_string()),
    };
    if !types.is_empty() && !tables.contains_key(&table) {
        return Err(format!(
            "--types types table {table}, which no --source names"
        ));
    }
    if sql.trim().is_empty() {
        return Err("the query is empty".into());
    }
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
    let output = parse_output(output, options)?;
    Ok(Args {
        tables,
        sql,
        table,
        threads,
        nodes,
        budget,
        row_cap,
        types,
        output,
    })
}

/// `orders=a.parquet,b.parquet` as a table's name and its files.
fn parse_source(source: &str) -> Result<(String, Vec<String>), String> {
    let (name, files) = source
        .split_once('=')
        .filter(|(name, files)| !name.is_empty() && !files.split(',').any(str::is_empty))
        .ok_or_else(|| format!("--source takes NAME=FILE,..., not {source:?}"))?;
    Ok((name.into(), files.split(',').map(str::to_string).collect()))
}

/// Where `--output` sends the answer: a folder if its name ends in a separator or its files are
/// split by `--partition-by`, else one file.
fn parse_output(
    output: Option<String>,
    options: Options,
) -> Result<Option<(Target, Options)>, String> {
    let Some(name) = output else {
        return match options {
            Options {
                target_file_bytes: None,
                target_row_group_rows: None,
                partition_by,
            } if partition_by.is_empty() => Ok(None),
            _ => Err("--partition-by and the --target options are --output's".into()),
        };
    };
    if options.target_file_bytes == Some(0) || options.target_row_group_rows == Some(0) {
        return Err("--target-file-bytes and --target-row-group-rows must be positive".into());
    }
    let folder = name.ends_with(['/', MAIN_SEPARATOR]) || !options.partition_by.is_empty();
    if !folder && options.target_file_bytes.is_some() {
        return Err(
            "--target-file-bytes is for a folder of files: end --output's name in /".into(),
        );
    }
    let target = match folder {
        true => Target::Folder(name.into()),
        false => Target::File(name.into()),
    };
    Ok(Some((target, options)))
}

/// `EventDate=DATE,EventTime=TIMESTAMP_S` as a source's `types`.
fn parse_types(list: &str) -> Result<BTreeMap<String, Logical>, String> {
    let typed = |item: &str| {
        let (column, ty) = item
            .split_once('=')
            .ok_or_else(|| format!("--types takes COLUMN=TYPE, not {item:?}"))?;
        let ty = source_type(ty)
            .ok_or_else(|| format!("--types: {column} must be DATE or TIMESTAMP_S"))?;
        Ok((column.to_string(), ty))
    };
    list.split(',').map(typed).collect()
}

/// The budget unless `--memory` gives one: `budget_of` the memory this process may use.
fn default_budget(share: u64) -> Result<u64, String> {
    let usable = usable_memory().ok_or("cannot read the machine's memory: give --memory")?;
    Ok(budget_of(usable, share))
}

/// Run the query and write its answer to `out`, or as Parquet where `--output` says, then its
/// time to stderr.
fn answer(args: &Args, out: &mut impl Write) -> Result<(), String> {
    let started = Instant::now();
    let table = |(name, files): (&String, &Vec<String>)| Table {
        name: name.clone(),
        files: files.iter().map(PathBuf::from).collect(),
        types: match *name == args.table {
            true => args.types.clone().into_iter().collect(),
            false => Vec::new(),
        },
    };
    let tables: Vec<Table> = args.tables.iter().map(table).collect();
    let limits = Limits {
        scans: args.nodes,
        memory: args.budget,
    };
    let query = Query::open(&tables, &args.sql, limits).map_err(|why| why.to_string())?;
    let executor = match args.threads {
        0 => Executor::Single(Order::Tiers),
        workers => Executor::Threads(Threads::new(workers)),
    };
    let (tasks, wrote) = match &args.output {
        None => {
            let ran = query.json(args.row_cap, executor);
            let ran = ran.map_err(|why| why.to_string())?;
            writeln!(out, "{}", ran.json)
                .and_then(|()| out.flush())
                .map_err(|err| format!("writing the answer: {err}"))?;
            let tasks = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
            (tasks, String::new())
        }
        Some((target, options)) => {
            let ran = query.export(target, options, executor, || begin(target));
            let ran = ran.map_err(|why| why.to_string())?;
            let wrote = ran.written;
            let s = if wrote.files == 1 { "" } else { "s" };
            let wrote = format!(
                ", {} rows, {} bytes, {} file{s}",
                wrote.rows, wrote.bytes, wrote.files
            );
            (ran.tasks, wrote)
        }
    };
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let on = match args.threads {
        0 => "one thread".to_string(),
        workers => format!("{workers} workers"),
    };
    eprintln!("{ms:.1} ms, {tasks} tasks on {on}{wrote}");
    Ok(())
}

/// Begin the export to `target`, of which nothing is left if the process is stopped.
fn begin(target: &Target) -> WcolResult<Unfinished> {
    #[cfg(unix)]
    let signals = hold_signals();
    let to = Unfinished::begin(target.clone())?;
    #[cfg(unix)]
    if let Some(signals) = signals {
        remove_if_stopped(signals, to.folder().to_path_buf());
    }
    Ok(to)
}

/// Block the signals that stop the process, as Ctrl-C does, in this thread and those it starts:
/// what [`remove_if_stopped`] waits for. None if the process ignores them all.
///
/// One it ignores, as SIGHUP under `nohup`, stops nothing and is not held: Linux keeps a blocked
/// signal for `sigwait` even then.
#[cfg(unix)]
fn hold_signals() -> Option<libc::sigset_t> {
    let stops = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];
    let mut stops = stops.into_iter().filter(|&stop| !ignored(stop)).peekable();
    stops.peek()?;
    // SAFETY: an all-zero `sigset_t` is a valid place for `sigemptyset` to fill, and the calls
    // touch only the set and this thread's mask.
    unsafe {
        let mut signals: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut signals);
        for signal in stops {
            libc::sigaddset(&mut signals, signal);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut());
        Some(signals)
    }
}

/// Whether the process ignores `signal`, as whatever started it may have set.
#[cfg(unix)]
fn ignored(signal: libc::c_int) -> bool {
    // SAFETY: an all-zero `sigaction` is a valid place for the call to fill, and with no new
    // action it changes nothing.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        libc::sigaction(signal, std::ptr::null(), &mut action);
        action.sa_sigaction == libc::SIG_IGN
    }
}

/// Have the first of `signals`, which every thread holds, remove `folder`, an unfinished export's,
/// and then stop the process as it would have.
#[cfg(unix)]
fn remove_if_stopped(signals: libc::sigset_t, folder: PathBuf) {
    std::thread::spawn(move || {
        let mut signal = 0;
        // SAFETY: `signals` holds valid signals, and `signal` takes the one that came.
        if unsafe { libc::sigwait(&signals, &mut signal) } != 0 {
            return;
        }
        // Its tasks still write, so it may gain a file while it is removed.
        const TRIES: usize = 100;
        let _ = (0..TRIES).any(|_| std::fs::remove_dir_all(&folder).is_ok() || !folder.exists());
        // SAFETY: the signal, no longer blocked here, ends the process.
        unsafe {
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &signals, std::ptr::null_mut());
            libc::raise(signal);
        }
    });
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
    use super::{parse_source, parse_types, source_type};

    #[test]
    fn a_source_is_a_table_and_its_files() {
        let files = vec!["a.parquet".to_string(), "b=1/c.parquet".to_string()];
        let source = parse_source("orders=a.parquet,b=1/c.parquet");
        assert_eq!(source, Ok(("orders".to_string(), files)));
        for wrong in ["orders", "=a.parquet", "orders=", "orders=a.parquet,"] {
            assert!(parse_source(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn types_are_a_list_of_columns_and_their_types() {
        let types = parse_types("EventDate=DATE,EventTime=TIMESTAMP_S").unwrap();
        assert_eq!(types["EventDate"], source_type("DATE").unwrap());
        assert_eq!(types["EventTime"], source_type("TIMESTAMP_S").unwrap());
        assert!(parse_types("EventDate").is_err());
        assert!(parse_types("EventDate=TIME").is_err());
    }
}
