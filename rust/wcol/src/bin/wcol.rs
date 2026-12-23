//! Run one SQL query over Parquet files on the native host (`docs/native-host.md` stage 3).
//!
//! ```text
//! cargo run --release -p wcol -- \
//!     data/hits_subset_500k.parquet 'SELECT COUNT(*) FROM hits' [--threads N] [--nodes N] \
//!     [--table hits] [--memory BYTES] [--share N] [--row-cap N] \
//!     [--timeout SECONDS] [--types COLUMN=TYPE,...] \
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
//! files takes one a file) and run on `--threads` workers (default: one a core); `--threads 0` runs the single-thread
//! executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the
//! memory it may use, or all but 1 GiB past 4 GiB, `budget_of`): refused before any task opens
//! if its tasks' floors exceed it, and its reducers grow from the rest or spill. `--share N` says
//! that N such processes run at once: the default workers and budget are then one's share.
//!
//! `--types` reads integer columns as `DATE` (days) or `TIMESTAMP_S` (seconds), as a job's
//! source `types` do: a file such as ClickBench's stores them without a logical type. An answer
//! of more than `--row-cap` rows (default: 100,000; 0: no cap) is cut there and marked truncated.
//!
//! `--timeout` ends the process, with an error, once it has run that many seconds (default: no
//! limit): a small file can claim billions of rows.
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
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf, MAIN_SEPARATOR};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use wcol::alloc_track;
use wcol::export::{self, parquet_job, run_export, Options, Target, Unfinished};
use wcol::native_job::{default_scans, footer, json_job, plan, run_job, NativeTable};
use wcol::run_native::{Executor, Order, Source, Threads};
use wcol_data::catalog::Logical;
use wcol_plan::plan::job::{check_table_names, source_type, PlannerHints};
use wcol_plan::plan::job_plan::PlanRequest;

/// mimalloc, which `native_bench` measures; built with `alloc-track-native`, the counting
/// allocator that wraps it (`wcol::alloc_track`) is the global one instead.
#[cfg(not(feature = "alloc-track-native"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Rows of a JSON job's batches, as Workers have them (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold before it is cut short and marked truncated, unless `--row-cap` says.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: wcol <file.parquet> | --source NAME=FILE,... <sql> \
                     [--threads N] [--nodes N] [--table NAME] [--memory BYTES] [--share N] \
                     [--row-cap N] [--timeout SECONDS] [--types COLUMN=TYPE,...] \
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
    /// How long the process may run, if it is limited.
    timeout: Option<Duration>,
    types: BTreeMap<String, Logical>,
    /// Where the answer goes as Parquet; none prints it as JSON.
    output: Option<(Target, Options)>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut tables = BTreeMap::new();
    let mut threads = None;
    let mut share = 1;
    let mut nodes = None;
    let mut budget = None;
    let mut row_cap = ROW_CAP;
    let mut timeout = None;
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
            "--timeout" => {
                let seconds = number(args.next(), "--timeout")? as u64;
                if seconds == 0 {
                    return Err("--timeout must be positive".into());
                }
                timeout = Some(Duration::from_secs(seconds));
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
    check_table_names(tables.keys().map(String::as_str))?;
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
        timeout,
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

/// The budget unless `--memory` gives one: `budget_of` the memory this process may use, the
/// machine's physical memory or its cgroups' `memory.max` where that is less.
fn default_budget(share: u64) -> Result<u64, String> {
    let physical = physical_memory().ok_or("cannot read the machine's memory: give --memory")?;
    Ok(budget_of(
        cgroup_limit().map_or(physical, |limit| limit.min(physical)),
        share,
    ))
}

/// The machine's physical memory in bytes, or `None` where the system does not say.
#[cfg(unix)]
fn physical_memory() -> Option<u64> {
    // SAFETY: `sysconf` only reads the system's configuration.
    let (pages, page) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let bytes = u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(page).ok()?)?;
    (bytes > 0).then_some(bytes)
}

#[cfg(windows)]
fn physical_memory() -> Option<u64> {
    /// `MEMORYSTATUSEX`: its size, the percentage in use, then seven sizes in bytes, physical
    /// memory's first.
    #[repr(C)]
    struct MemoryStatus {
        size: u32,
        load: u32,
        bytes: [u64; 7],
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatus) -> i32;
    }
    let mut status = MemoryStatus {
        size: std::mem::size_of::<MemoryStatus>() as u32,
        load: 0,
        bytes: [0; 7],
    };
    // SAFETY: the call only fills the struct, whose layout and size are what it expects.
    let filled = unsafe { GlobalMemoryStatusEx(&mut status) } != 0;
    filled.then_some(status.bytes[0])
}

/// The budget of each of `share` processes that run at once within `limit`: for one alone,
/// three quarters of `limit`, or all but 1 GiB of it where that is more (past 4 GiB). The rest is
/// for what the budget does not count (stacks, the allocator's free pages and huge pages, the
/// footer), the page cache that holds the file, and the OS: under cgroup limits that came to at
/// most about 125 MiB up to 4 GiB, and huge pages added 100–200 MiB past it, so a fixed 1 GiB
/// covers a large machine without leaving a quarter of it idle. Each process past the first adds
/// what its own budget does not count, 128 MiB.
fn budget_of(limit: u64, share: u64) -> u64 {
    let limit = limit.saturating_sub((share - 1) * (128 << 20));
    (limit / 4 * 3).max(limit.saturating_sub(1 << 30)) / share
}

/// The least cgroup v2 `memory.max` this process is held to: `None` on cgroup v1, outside Linux,
/// or where every one it can see is `max`. A container may see no cgroup above its own.
fn cgroup_limit() -> Option<u64> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroups.lines().find_map(|line| line.strip_prefix("0::/"))?;
    least_limit(Path::new(path), |cgroup| {
        let max = Path::new("/sys/fs/cgroup").join(cgroup).join("memory.max");
        std::fs::read_to_string(max).ok()
    })
}

/// The least limit of the cgroup at `path` and of those it lies in, which hold it too, as
/// `max_of` reads each one's `memory.max`. One that reads `max`, or has none, sets no limit.
fn least_limit(path: &Path, max_of: impl Fn(&Path) -> Option<String>) -> Option<u64> {
    path.ancestors()
        .filter_map(|cgroup| max_of(cgroup)?.trim().parse().ok())
        .min()
}

/// Run the query and write its answer to `out`, or as Parquet where `--output` says, then its
/// time to stderr. An export's folder is noted in `unfinished` once it is there.
fn run(args: &Args, out: &mut impl Write, unfinished: &OnceLock<PathBuf>) -> Result<(), String> {
    let started = Instant::now();
    let open = |path: &String| File::open(path).map_err(|err| format!("{path}: {err}"));
    let paths = || args.tables.values().flatten();
    let files = paths().map(open).collect::<Result<Vec<File>, _>>()?;
    let footers = (paths().zip(&files))
        .map(|(path, file)| footer(file).map_err(|why| format!("{path}: {why}")))
        .collect::<Result<_, _>>()?;
    let types = args.types.clone().into_iter().collect::<Vec<_>>();
    let tables: Vec<_> = (args.tables.iter())
        .map(|(name, files)| NativeTable {
            name,
            files: files.len(),
            types: match *name == args.table {
                true => types.clone(),
                false => Vec::new(),
            },
        })
        .collect();
    let (sql, memory) = (&args.sql, Some(args.budget));
    let hints = PlannerHints::native(memory);
    let (job, batch_rows) = match &args.output {
        None => (json_job(&tables, sql, args.row_cap, hints), BATCH_ROWS),
        Some((target, options)) => {
            let job = parquet_job(&tables, sql, target, options, hints);
            (job, export::BATCH_ROWS)
        }
    };
    let request = PlanRequest {
        max_nodes: args.nodes,
        batch_rows,
        job,
        footers,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let executor = match args.threads {
        0 => Executor::Single(Order::Tiers),
        workers => Executor::Threads(Threads::new(workers)),
    };
    let job = plan(&request).map_err(|why| why.to_string())?;
    let sources: Vec<_> = files.iter().map(Source::File).collect();
    let (tasks, wrote) = match &args.output {
        None => {
            let ran = run_job(&sources, &request, &job, executor, memory)
                .map_err(|why| why.to_string())?;
            writeln!(out, "{}", ran.json)
                .and_then(|()| out.flush())
                .map_err(|err| format!("writing the answer: {err}"))?;
            let tasks = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
            (tasks, String::new())
        }
        Some((target, _)) => {
            #[cfg(unix)]
            let signals = hold_signals();
            let to = Unfinished::begin(target.clone()).map_err(|why| why.to_string())?;
            unfinished.get_or_init(|| to.folder().to_path_buf());
            #[cfg(unix)]
            if let Some(signals) = signals {
                remove_if_stopped(signals, to.folder().to_path_buf());
            }
            let ran = run_export(&sources, &request, &job, executor, memory, to)
                .map_err(|why| why.to_string())?;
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

/// End the process with an error once `limit` has passed, and remove the folder of an export
/// that is `unfinished`; the system deletes a run's temporary files however it ends. A thread of
/// its own does it, rather than the run being cancelled, so that the limit also holds while a
/// file is opened, its footer read or the query planned, and in a step that never returns.
fn end_after(limit: Duration, unfinished: Arc<OnceLock<PathBuf>>) -> Result<(), String> {
    let end = move || {
        // It starts before an export holds them, and one that came here would end the process
        // before [`remove_if_stopped`] saw it.
        #[cfg(unix)]
        hold_signals();
        std::thread::sleep(limit);
        if let Some(folder) = unfinished.get() {
            remove_unfinished(folder);
        }
        eprintln!("the query took longer than --timeout {}", limit.as_secs());
        std::process::exit(1);
    };
    (std::thread::Builder::new().spawn(end))
        .map(drop)
        .map_err(|why| format!("start a thread: {why}"))
}

/// Remove `folder`, an unfinished export's, whose tasks still write: it may gain a file while it
/// is removed.
fn remove_unfinished(folder: &Path) {
    const TRIES: usize = 100;
    let _ = (0..TRIES).any(|_| std::fs::remove_dir_all(folder).is_ok() || !folder.exists());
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
        remove_unfinished(&folder);
        // SAFETY: the signal, no longer blocked here, ends the process.
        unsafe {
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &signals, std::ptr::null_mut());
            libc::raise(signal);
        }
    });
}

fn main() {
    let ran = parse_args().and_then(|args| {
        let unfinished = Arc::new(OnceLock::new());
        if let Some(limit) = args.timeout {
            end_after(limit, Arc::clone(&unfinished))?;
        }
        alloc_track::fit_pages_to_budget(Some(args.budget));
        run(&args, &mut std::io::stdout().lock(), &unfinished)
    });
    if let Err(why) = ran {
        eprintln!("{why}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{budget_of, least_limit, parse_source, parse_types, source_type};

    const GIB: u64 = 1 << 30;

    #[test]
    fn budget_is_three_quarters_up_to_4_gib_then_all_but_1_gib() {
        assert_eq!(budget_of(GIB, 1), 3 * GIB / 4);
        assert_eq!(budget_of(2 * GIB, 1), 3 * GIB / 2);
        assert_eq!(budget_of(4 * GIB, 1), 3 * GIB);
        assert_eq!(budget_of(8 * GIB, 1), 7 * GIB);
        assert_eq!(budget_of(32 * GIB, 1), 31 * GIB);
        assert_eq!(budget_of(0, 1), 0);
    }

    #[test]
    fn processes_that_run_at_once_split_what_128_mib_for_each_past_the_first_leaves() {
        assert_eq!(budget_of(32 * GIB, 4), (31 * GIB - 3 * GIB / 8) / 4);
        assert_eq!(budget_of(2 * GIB, 4), (2 * GIB - 3 * GIB / 8) / 4 * 3 / 4);
        assert_eq!(budget_of(GIB / 4, 4), 0);
    }

    #[test]
    fn a_source_is_a_table_and_its_files() {
        let files = vec!["a.parquet".to_string(), "b=1/c.parquet".to_string()];
        let source = parse_source("orders=a.parquet,b=1/c.parquet");
        assert_eq!(source, Ok(("orders".to_string(), files)));
        for wrong in ["orders", "=a.parquet", "orders=", "orders=a.parquet,"] {
            assert!(parse_source(wrong).is_err(), "{wrong}");
        }
    }

    /// A cgroup without a limit is held to those above it, and one with its own to the least.
    #[test]
    fn a_cgroup_is_held_to_every_limit_above_it() {
        let max_of = |cgroup: &Path| {
            let max = match cgroup.to_str()? {
                "job" => "1000\n",
                "job/wide" => "2000\n",
                "job/narrow" => "500\n",
                "job/open" => "max\n",
                _ => return None,
            };
            Some(max.to_string())
        };
        let limit = |path| least_limit(Path::new(path), max_of);
        assert_eq!(limit("job/open"), Some(1000));
        assert_eq!(limit("job/open/no-controller"), Some(1000));
        assert_eq!(limit("job/wide"), Some(1000));
        assert_eq!(limit("job/narrow"), Some(500));
        assert_eq!(limit("other"), None);
        assert_eq!(limit(""), None);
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
