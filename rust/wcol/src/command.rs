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

mod args;
mod ending;

use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::export::Progress;
use crate::query::{Limits, Query, Table, Tables};
use args::{about, parse_args, takes, Args, Takes};
use ending::{begin, end_after, unless_ending};
use wcol_host::alloc_track;
use wcol_host::file_at::storage_failed;
use wcol_host::run_native::{Executor, Order};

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

/// The exit code of a command that failed with an error of `class` (`docs/command.md`, "Errors"),
/// so that a script can tell a failure worth another try from one that fails again. What the
/// user gave is 1, as any failure was before the classes had codes. A signal's is the shell's
/// (`ending`), and a panic's is Rust's, 101, unless it is in a task on the pool of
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

    use super::args::USAGE;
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
}
