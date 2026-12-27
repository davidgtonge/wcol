//! The `wcol` command (`docs/command.md`): run one SQL query over Parquet or CSV files on the
//! native host. A file whose name ends in `.csv` or `.tsv` is read as CSV (`docs/csv.md`). The
//! binary and the npm package's `wcol` both call [`run`].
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
//! `--types` types. A query reads either. A table of CSV has one file. A Parquet file may be in S3
//! (`s3://bucket/key`) or at a URL (`remote`).
//!
//! The query is planned for the native host on at most `--nodes` scans (default:
//! [`Tables::scans`], one a worker up to the host's 128 input streams, and more of files that are
//! elsewhere) and run on `--threads` workers (default: one a core); `--threads 0` runs the
//! single-thread executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the memory it may
//! use, or all but 1 GiB past 4 GiB, `budget_of`): refused before any task opens if its tasks'
//! floors exceed it, and its reducers grow from the rest or spill. `--share N` says that N such
//! processes run at once: the default workers and budget are then one's share.
//!
//! `--types` reads integer columns as `DATE` (days) or `TIMESTAMP_S` (seconds), as a job's
//! source `types` do: a file such as ClickBench's stores them without a logical type. It reads a
//! column of a CSV file as `VARCHAR`, where the rows sampled make it another type. An answer of
//! more than `--row-cap` rows (default: 100,000; 0: no cap) is cut there and marked truncated.
//!
//! `--timeout` ends the process, with an error, once it has run that many seconds (default: no
//! limit): a small file can claim billions of rows.
//!
//! `--output` writes the answer as Parquet instead of printing it (`wcol::export`): to one file,
//! or to a folder of files, a name that ends in `/`. Nothing may have the name yet, and nothing
//! has it until the export is whole. `--row-cap` does not cut it. The options after it are those
//! of a job's `parquet` output (`docs/transform.md`).
//!
//! The answer prints as the JSON a caller gets, and then the time goes to stderr: from opening
//! the file to the answer written, so it counts reading and parsing the footer, as a process
//! that starts with nothing cached must. ClickBench's entry (`clickbench/wcol`) runs one
//! process a try and reports this time. An export's rows, bytes and files follow it, and then the
//! requests and bytes that files elsewhere took.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io::Write;
#[cfg(unix)]
use std::io::{PipeReader, Read};
#[cfg(unix)]
use std::os::fd::IntoRawFd;
use std::path::{Path, PathBuf, MAIN_SEPARATOR};
#[cfg(unix)]
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::export::{Options, Progress, Target, Unfinished};
use crate::query::{is_elsewhere, Limits, Query, Table, Tables};
use wcol_host::alloc_track;
use wcol_host::file_at::storage_failed;
use wcol_host::run_native::{Executor, Order};
use wcol_host::usable_memory::{budget_of, usable_memory};

/// Rows an answer may hold before it is cut short and marked truncated, unless `--row-cap` says.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: wcol <file.parquet | file.csv> | --source NAME=FILE,... <sql> \
                     [--threads N] [--nodes N] [--table NAME] [--memory BYTES] [--share N] \
                     [--row-cap N] [--timeout SECONDS] [--types COLUMN=TYPE,...] \
                     [--output FILE | --output FOLDER/ [--partition-by COLUMN,...] \
                     [--target-file-bytes N]] [--target-row-group-rows N]
       wcol --help | --version";
/// The release's tag, which its workflow gives the build: no file here holds a version.
const VERSION: &str = match option_env!("WCOL_VERSION") {
    Some(tag) => tag,
    None => "development build",
};

struct Args {
    /// Each table's files, by its name.
    tables: BTreeMap<String, Vec<PathBuf>>,
    sql: String,
    table: String,
    /// None is this process's share of the cores.
    threads: Option<usize>,
    /// How many such processes run at once: at least one.
    share: usize,
    /// None is as many as suit the files ([`Tables::scans`]).
    nodes: Option<u32>,
    /// None is this process's share of the memory.
    memory: Option<u64>,
    row_cap: u32,
    /// How long the process may run, if it is limited.
    timeout: Option<Duration>,
    types: BTreeMap<String, Logical>,
    /// Where the answer goes as Parquet; none prints it as JSON.
    output: Option<(Target, Options)>,
}

impl Args {
    /// Whether a CSV file is read as one split: `--nodes 1` asks for it, one thread does not.
    fn uncut(&self) -> bool {
        self.nodes == Some(1)
    }
}

/// What a query takes of the machine.
#[derive(Debug, PartialEq, Eq)]
struct Takes {
    /// Its workers; 0 runs the single-thread executor.
    threads: usize,
    /// Bytes each of its graphs runs within.
    budget: u64,
}

/// What `args` take of the machine: what they ask for, or else their share of its cores and of
/// `budget_of` the memory this process may use. The machine is asked only what they do not say.
fn takes(args: &Args) -> WcolResult<Takes> {
    let cores = || thread::available_parallelism().map_or(1, |n| n.get());
    let budget = match args.memory {
        Some(bytes) => bytes,
        None => {
            let why = "cannot read the machine's memory: give --memory";
            let unknown = || WcolError::new(ErrorClass::BadInput, why);
            budget_of(usable_memory().ok_or_else(unknown)?, args.share as u64)
        }
    };
    Ok(Takes {
        threads: (args.threads).unwrap_or_else(|| (cores() / args.share).max(1)),
        budget,
    })
}

/// The answer when `args` ask of the command itself.
fn about(args: &[OsString]) -> Option<String> {
    let [flag] = args else {
        return None;
    };
    match flag.to_str() {
        Some("--help" | "-h") => Some(USAGE.into()),
        Some("--version") => Some(format!("wcol {VERSION}")),
        _ => None,
    }
}

/// The arguments, of which the name of a file may be any bytes, as on Unix it may, and no other.
fn parse_args(mut args: impl Iterator<Item = OsString>) -> Result<Args, String> {
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut tables = BTreeMap::new();
    let mut threads = None;
    let mut share = 1;
    let mut nodes = None;
    let mut memory = None;
    let mut row_cap = ROW_CAP;
    let mut timeout = None;
    let mut types = BTreeMap::new();
    let mut output = None;
    let mut options = Options::default();
    let number = |value: Option<OsString>, flag: &str| {
        value
            .and_then(|v| v.to_str()?.parse::<usize>().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    let small = |value: Option<OsString>, flag: &str| {
        u32::try_from(number(value, flag)?).map_err(|_| format!("{flag} is at most {}", u32::MAX))
    };
    while let Some(arg) = args.next() {
        match arg.to_str().unwrap_or_default() {
            "--threads" => threads = Some(number(args.next(), "--threads")?),
            "--share" => share = number(args.next(), "--share")?.max(1),
            "--nodes" => nodes = Some(small(args.next(), "--nodes")?),
            "--table" => table = text(args.next().ok_or("--table needs a name")?)?,
            "--memory" => memory = Some(number(args.next(), "--memory")? as u64),
            "--row-cap" => row_cap = small(args.next(), "--row-cap")?,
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
                if tables.insert(name.clone(), files).is_some() {
                    return Err(format!("--source: table {name} is given twice"));
                }
            }
            "--types" => {
                types = parse_types(&text(args.next().ok_or("--types needs a list")?)?)?;
            }
            "--output" => output = Some(args.next().ok_or("--output needs a file or folder")?),
            "--partition-by" => {
                let list = text(args.next().ok_or("--partition-by needs a list")?)?;
                options.partition_by = list.split(',').map(str::to_string).collect();
            }
            "--target-file-bytes" => {
                options.target_file_bytes =
                    Some(number(args.next(), "--target-file-bytes")? as u64);
            }
            "--target-row-group-rows" => {
                options.target_row_group_rows =
                    Some(small(args.next(), "--target-row-group-rows")?);
            }
            _ => positional.push(arg),
        }
    }
    let mut positional = positional.into_iter();
    let given = [positional.next(), positional.next(), positional.next()];
    let sql = text(match (given, tables.is_empty()) {
        ([Some(path), Some(sql), None], true) => {
            tables.insert(table.clone(), vec![path.into()]);
            sql
        }
        ([Some(sql), None, None], false) => sql,
        _ => return Err(USAGE.to_string()),
    })?;
    if !types.is_empty() && !tables.contains_key(&table) {
        return Err(format!(
            "--types types table {table}, which no --source names"
        ));
    }
    if sql.trim().is_empty() {
        return Err("the query is empty".into());
    }
    if nodes == Some(0) {
        return Err("--nodes must be positive".into());
    }
    Ok(Args {
        tables,
        sql,
        table,
        threads,
        share,
        nodes,
        memory,
        row_cap,
        timeout,
        types,
        output: parse_output(output, options)?,
    })
}

/// An argument that is no file's name.
fn text(arg: OsString) -> Result<String, String> {
    arg.into_string()
        .map_err(|arg| format!("not UTF-8: {}", arg.display()))
}

/// `text` cut at each `at` into at most `most` parts, as [`str::splitn`] cuts one.
#[expect(unsafe_code, reason = "std cuts no `OsStr`")]
fn cut(text: &OsStr, most: usize, at: char) -> impl Iterator<Item = &OsStr> {
    assert!(at.is_ascii());
    let parts = text
        .as_encoded_bytes()
        .splitn(most, move |byte| char::from(*byte) == at);
    // SAFETY: an `OsStr`'s encoding may be cut before and after a character of ASCII, whose byte
    // is no part of another.
    parts.map(|part| unsafe { OsStr::from_encoded_bytes_unchecked(part) })
}

/// `orders=a.parquet,b.parquet` as a table's name and its files. A failure does not say what was
/// given, which may be a signed URL.
fn parse_source(source: &OsStr) -> Result<(String, Vec<PathBuf>), String> {
    let mut parts = cut(source, 2, '=');
    let name = parts.next().and_then(OsStr::to_str);
    let name = name.filter(|name| !name.is_empty() && !name.contains("://"));
    let files = parts.next().map(|files| cut(files, usize::MAX, ','));
    let files: Vec<PathBuf> = files.into_iter().flatten().map(PathBuf::from).collect();
    match name {
        Some(name) if !files.is_empty() && files.iter().all(|file| *file != *"") => {
            Ok((name.into(), files))
        }
        _ => Err("--source takes NAME=FILE,...: a table's name, then its files".into()),
    }
}

/// Where `--output` sends the answer: a folder if its name ends in a separator or its files are
/// split by `--partition-by`, else one file.
fn parse_output(
    output: Option<OsString>,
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
    if is_elsewhere(Path::new(&name)) {
        return Err("--output writes to this machine only, not to S3 or a URL".into());
    }
    if options.target_file_bytes == Some(0) || options.target_row_group_rows == Some(0) {
        return Err("--target-file-bytes and --target-row-group-rows must be positive".into());
    }
    let end = name.as_encoded_bytes().last().copied().map(char::from);
    let ends_a_folder = end.is_some_and(|end| end == '/' || end == MAIN_SEPARATOR);
    let folder = ends_a_folder || !options.partition_by.is_empty();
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
        let ty =
            source_type(ty).ok_or_else(|| format!("--types: {column} must be {SOURCE_TYPES}"))?;
        Ok((column.to_string(), ty))
    };
    list.split(',').map(typed).collect()
}

/// Run the query and write its answer to `out`, or as Parquet where `--output` says, then its
/// time to stderr, on what it `takes` of the machine. `export` is told of an export's folder once
/// it is there.
fn answer(args: &Args, takes: &Takes, out: &mut impl Write, export: &Progress) -> WcolResult<()> {
    let started = Instant::now();
    let table = |(name, files): (&String, &Vec<PathBuf>)| Table {
        name: name.clone(),
        files: files.clone(),
        types: match *name == args.table {
            true => args.types.clone().into_iter().collect(),
            false => Vec::new(),
        },
        uncut: args.uncut(),
    };
    let (tables, asked) = open(args.tables.iter().map(table).collect())?;
    let scans = || tables.scans(takes.threads, takes.budget);
    let limits = Limits {
        scans: args.nodes.unwrap_or_else(scans),
        memory: takes.budget,
    };
    let executor = match takes.threads {
        0 => Executor::Single(Order::Tiers),
        workers => Executor::Threads(tables.threads(workers)),
    };
    let query = Query {
        tables: Arc::new(tables),
        sql: args.sql.clone(),
        limits,
    };
    let (tasks, wrote) = match &args.output {
        None => {
            let ran = query.json(args.row_cap, executor)?;
            writeln!(out, "{}", ran.json)
                .and_then(|()| out.flush())
                .map_err(|err| storage_failed("writing the answer", err))?;
            let tasks = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
            (tasks, String::new())
        }
        Some((target, options)) => {
            let ran = query.export(target, options, executor, || begin(target, export))?;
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
    let on = match takes.threads {
        0 => "one thread".to_string(),
        workers => format!("{workers} workers"),
    };
    eprintln!("{ms:.1} ms, {tasks} tasks on {on}{wrote}{}", asked());
    Ok(())
}

/// Open `tables`, and what then says how much was asked of servers for them, if anything.
#[cfg(feature = "remote")]
fn open(tables: Vec<Table>) -> WcolResult<(Tables, impl Fn() -> String)> {
    let (tables, stores) = crate::remote::open(tables)?;
    let asked = move || match stores.usage() {
        Some(usage) => {
            let s = if usage.requests == 1 { "" } else { "s" };
            let again = match usage.repeats {
                0 => String::new(),
                repeats => format!(", {repeats} of them for the rest of a slow answer"),
            };
            format!(
                ", {} request{s} for {} bytes{again}",
                usage.requests, usage.bytes
            )
        }
        None => String::new(),
    };
    Ok((tables, asked))
}

#[cfg(not(feature = "remote"))]
fn open(tables: Vec<Table>) -> WcolResult<(Tables, impl Fn() -> String)> {
    Ok((Tables::open(tables)?, String::new))
}

/// Wait for the process's end if a thread is ending it, which removes the folder of `export` if
/// there is one: what the command then lacks is no failure of its own to tell of.
fn unless_ending(export: &Progress) {
    while export.is_ending() {
        thread::park();
    }
}

/// Begin the export to `target`, of which nothing is left if the process is stopped, or out of
/// time ([`end_after`]): `export` has its folder for them from when it is there.
fn begin(target: &Target, export: &Progress) -> WcolResult<Unfinished> {
    #[cfg(unix)]
    let stopped = hold_signals().map_err(|err| storage_failed("handling signals", err))?;
    let to = Unfinished::begin(target.clone(), export)?;
    #[cfg(unix)]
    remove_if_stopped(stopped, export.clone())?;
    Ok(to)
}

/// End the process with an error once `limit` has passed, and remove the folder of an `export`
/// that is unfinished; the system deletes a run's temporary files however it ends. A thread of
/// its own does it, rather than the run being cancelled, so that the limit also holds while a
/// file is opened, its footer read or the query planned, and in a step that never returns.
#[cfg_attr(
    unix,
    expect(unsafe_code, reason = "the OS call that ends the process")
)]
fn end_after(limit: Duration, export: Progress) -> WcolResult<()> {
    let end = move || {
        thread::sleep(limit);
        remove_unfinished(&export);
        eprintln!("the query took longer than --timeout {}", limit.as_secs());
        // The limit is one that a query within it would not meet: refused, as one over its
        // memory is.
        let code = exit_code(ErrorClass::Refused).into();
        // At once: `exit` has Node.js close down what its other threads still use.
        // SAFETY: it only ends the process.
        #[cfg(unix)]
        unsafe {
            libc::_exit(code)
        };
        #[cfg(not(unix))]
        std::process::exit(code);
    };
    start("keeps --timeout", end)
}

/// Start a thread, which `does` what its failure to start says, and which nothing waits for.
fn start(does: &str, run: impl FnOnce() + Send + 'static) -> WcolResult<()> {
    let started = thread::Builder::new().spawn(run);
    let failed = |why| storage_failed(format!("the thread that {does} did not start"), why);
    started.map(drop).map_err(failed)
}

/// Have the process be ending, and remove the folder of an `export` that is unfinished, whose
/// tasks still write. It first gets another name, under which they make no file: one made in it
/// as it is removed would keep it there, and the export could end whole with files gone.
fn remove_unfinished(export: &Progress) {
    let Some(folder) = export.end() else {
        return;
    };
    let mut ending = folder.clone().into_os_string();
    ending.push(".ending");
    // Windows renames no folder that has a file open: there it is removed where it is, which
    // may take more than one try, each after a pause in which a task may close its file. The
    // process ends within a second of them all.
    const TRIES: usize = 100;
    const PAUSE: Duration = Duration::from_millis(10);
    let folder = match std::fs::rename(&folder, &ending) {
        Ok(()) => PathBuf::from(ending),
        Err(_) => folder,
    };
    let removed = || std::fs::remove_dir_all(&folder).is_ok() || !folder.exists();
    let _ = retried(TRIES, PAUSE, removed);
}

/// Whether `done` says so within `tries` tries, `pause` apart: without one a try that fails as
/// the last did only spins.
fn retried(tries: usize, pause: Duration, mut done: impl FnMut() -> bool) -> bool {
    (0..tries).any(|tried| {
        if tried > 0 {
            thread::sleep(pause);
        }
        done()
    })
}

/// The pipe that [`tell`] writes to.
#[cfg(unix)]
static TOLD: AtomicI32 = AtomicI32::new(-1);

/// Handle a signal by writing its number to a pipe, which a handler may do.
#[expect(unsafe_code, reason = "a signal handler writes one byte to a pipe")]
#[cfg(unix)]
extern "C" fn tell(signal: libc::c_int) {
    let number = signal as u8;
    // SAFETY: it reads the one byte of `number`. The pipe is never closed.
    unsafe { libc::write(TOLD.load(Ordering::Acquire), (&raw const number).cast(), 1) };
}

/// Have the signals that stop the process, as Ctrl-C does, tell the pipe this returns instead:
/// what [`remove_if_stopped`] waits for. One the process ignores, as SIGHUP under `nohup`, still
/// stops nothing.
///
/// They have a handler and are not blocked for `sigwait`, because under Node.js they may come to
/// threads that this one did not start.
#[expect(unsafe_code, reason = "the OS calls that set signal handlers")]
#[cfg(unix)]
fn hold_signals() -> std::io::Result<PipeReader> {
    let (stopped, told) = std::io::pipe()?;
    TOLD.store(told.into_raw_fd(), Ordering::Release);
    for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        // SAFETY: `tell` is a handler of a signal's number, and does only what one may.
        unsafe {
            if libc::signal(signal, libc::SIG_IGN) != libc::SIG_IGN {
                libc::signal(signal, tell as *const () as libc::sighandler_t);
            }
        }
    }
    Ok(stopped)
}

/// Have the first signal that `stopped` tells of remove the folder of `export`, if unfinished, and
/// then stop the process as it would have.
#[expect(
    unsafe_code,
    reason = "the OS calls that restore a signal and raise it"
)]
#[cfg(unix)]
fn remove_if_stopped(mut stopped: PipeReader, export: Progress) -> WcolResult<()> {
    start("waits for a signal", move || {
        let mut signal = [0];
        if stopped.read_exact(&mut signal).is_err() {
            return;
        }
        remove_unfinished(&export);
        // SAFETY: the signal, no longer handled, ends the process. Were it blocked on this
        // thread, a command that waits for its end would wait for ever: then it ends with the
        // status a shell gives for the signal.
        unsafe {
            libc::signal(signal[0].into(), libc::SIG_DFL);
            libc::raise(signal[0].into());
            libc::_exit(128 + i32::from(signal[0]));
        }
    })
}

/// The exit code of a command that failed with an error of `class` (`docs/command.md`, "Errors"),
/// so that a script can tell a failure worth another try from one that fails again. What the
/// user gave is 1, as any failure was before the classes had codes. A signal's is the shell's
/// ([`remove_if_stopped`]), and a panic's is Rust's, 101, unless it is in a task on the pool of
/// threads, which is caught and is a [`ErrorClass::Bug`].
fn exit_code(class: ErrorClass) -> u8 {
    match class {
        ErrorClass::BadInput => 1,
        ErrorClass::Refused => 2,
        ErrorClass::Retryable => 3,
        ErrorClass::Bug => 4,
    }
}

/// Run the command with `args`, what follows its name: the process's exit code, 0 for an answer
/// or else its failure's ([`exit_code`]). It has the process to itself, whose standard output and
/// error it writes to.
pub fn run(args: impl Iterator<Item = impl Into<OsString>>) -> u8 {
    let args: Vec<OsString> = args.map(Into::into).collect();
    let export = Progress::default();
    let ran = match about(&args) {
        Some(told) => say(&mut std::io::stdout().lock(), &told),
        None => query(args, &export),
    };
    match ran {
        Ok(()) => 0,
        Err(why) => {
            unless_ending(&export);
            eprintln!("{why}");
            exit_code(why.class())
        }
    }
}

/// Print what the command says of itself. A pipe that is closed fails it as it fails an answer,
/// where `println!` would panic.
fn say(out: &mut impl Write, told: &str) -> WcolResult<()> {
    writeln!(out, "{told}").map_err(|err| storage_failed("writing to standard output", err))
}

/// Parse `args` and print the query's answer, or write its export, whose progress is `export`'s.
fn query(args: Vec<OsString>, export: &Progress) -> WcolResult<()> {
    // Arguments that do not parse are the user's to put right.
    let parsed = parse_args(args.into_iter());
    let args = parsed.map_err(|why| WcolError::new(ErrorClass::BadInput, why))?;
    if let Some(limit) = args.timeout {
        end_after(limit, export.clone())?;
    }
    let takes = takes(&args)?;
    alloc_track::fit_pages(Some(takes.budget));
    if args.output.is_some() {
        alloc_track::free_at_once(takes.budget);
    }
    answer(&args, &takes, &mut std::io::stdout().lock(), export)
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;

    /// A place to print that takes nothing, as a pipe whose reader has gone.
    struct Closed;

    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn each_class_of_failure_has_its_own_exit_code_and_none_is_an_answers() {
        let codes = [
            (ErrorClass::BadInput, 1),
            (ErrorClass::Refused, 2),
            (ErrorClass::Retryable, 3),
            (ErrorClass::Bug, 4),
        ];
        for (class, code) in codes {
            assert_eq!(exit_code(class), code, "{class:?}");
        }
    }

    /// `wcol --help | head -0`, which panicked and so exited with 101.
    #[test]
    fn help_into_a_closed_pipe_fails_as_an_answer_does() {
        let why = say(&mut Closed, USAGE).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Retryable);
        assert_eq!(exit_code(why.class()), 3);
        assert_eq!(why.as_str(), "writing to standard output: closed");
        let mut printed = Vec::new();
        say(&mut printed, "wcol 1").unwrap();
        assert_eq!(printed, b"wcol 1\n");
    }

    #[test]
    fn an_answer_that_cannot_be_printed_may_be_tried_again() {
        let rows = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/rows/billions_of_rows.parquet"
        );
        let args = [rows, "SELECT COUNT(*) FROM hits", "--memory", "268435456"];
        let args = parse_args(args.map(OsString::from).into_iter()).unwrap();
        let takes = takes(&args).unwrap();
        let why = answer(&args, &takes, &mut Closed, &Progress::default()).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Retryable);
        assert_eq!(why.as_str(), "writing the answer: closed");
    }

    #[test]
    fn parsing_asks_the_machine_nothing_and_what_is_asked_for_is_taken() {
        let parse = |more: &[&str]| {
            let args = [&["a.parquet", "SELECT 1"], more].concat();
            parse_args(args.into_iter().map(OsString::from)).unwrap()
        };
        let unsaid = parse(&["--share", "4"]);
        assert_eq!(
            (unsaid.threads, unsaid.share, unsaid.memory),
            (None, 4, None)
        );
        assert!(!unsaid.uncut());

        let said = parse(&["--threads", "3", "--memory", "1000", "--nodes", "1"]);
        let taken = Takes {
            threads: 3,
            budget: 1000,
        };
        assert_eq!(takes(&said).unwrap(), taken);
        assert!(said.uncut());
        // No process shares with fewer than itself.
        assert_eq!(parse(&["--share", "0"]).share, 1);
    }

    #[test]
    fn a_try_that_fails_is_made_again_after_a_pause_and_not_past_the_last() {
        let pause = Duration::from_millis(5);
        let mut tries = 0;
        let started = Instant::now();
        let done = retried(9, pause, || {
            tries += 1;
            tries == 3
        });
        assert!(done);
        assert_eq!(tries, 3);
        assert!(started.elapsed() >= 2 * pause, "{:?}", started.elapsed());

        let mut tries = 0;
        let never = retried(4, Duration::ZERO, || {
            tries += 1;
            false
        });
        assert!(!never);
        assert_eq!(tries, 4);
    }

    #[test]
    fn a_count_past_32_bits_is_refused() {
        for flag in ["--nodes", "--row-cap", "--target-row-group-rows"] {
            let args = ["a.parquet", "SELECT 1", flag, "4294967297"].map(OsString::from);
            let why = parse_args(args.into_iter()).err();
            assert_eq!(why, Some(format!("{flag} is at most 4294967295")));
        }
    }

    #[test]
    fn a_source_is_a_table_and_its_files() {
        let files = ["a.parquet", "b=1/c.parquet"].map(PathBuf::from).to_vec();
        let source = parse_source(OsStr::new("orders=a.parquet,b=1/c.parquet"));
        assert_eq!(source, Ok(("orders".to_string(), files)));
        for wrong in ["orders", "=a.parquet", "orders=", "orders=a.parquet,"] {
            assert!(parse_source(OsStr::new(wrong)).is_err(), "{wrong}");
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
