//! The `wcol` command: one SQL query over Parquet or CSV files on the native host. What it takes,
//! what it prints and how it exits are in `docs/command.md`. The binary and the npm package's
//! `wcol` both call [`run`].
//!
//! The time it tells is from opening the files to the answer written, so it counts reading and
//! parsing the footer, as a process that starts with nothing cached must. ClickBench's entry
//! (`clickbench/wcol`) runs one process a try and reports this time.

mod args;
mod ending;

use std::ffi::OsString;
use std::fmt::Display;
use std::io::{self, ErrorKind, Write};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::export::Progress;
use crate::native_job::NEVER;
use crate::query::{Limits, Query, Table, Tables};
use args::{about, parse_args, takes, Args, Takes};
pub use args::{parse_source, parse_types};
use ending::{begin, within};
use wcol_host::alloc_track;
use wcol_host::file_at::storage_failed;
use wcol_host::run_native::{Executor, Order};

/// Run the query and write its answer to `out`, or as Parquet where `--output` says, on what it
/// `takes` of the machine: what to say of the time it took. `export` is told of an export's folder
/// once it is there.
fn answer(
    args: &Args,
    takes: &Takes,
    out: &mut impl Write,
    export: &Progress,
) -> Result<String, Failed> {
    let started = Instant::now();
    let table = |(name, files): (&String, &Vec<PathBuf>)| Table {
        name: name.clone(),
        files: files.clone(),
        types: match *name == args.table {
            true => args.types.clone().into_iter().collect(),
            false => Vec::new(),
        },
        uncut: args.settings.uncut(),
    };
    let (tables, asked) = open(args.tables.iter().map(table).collect())?;
    let scans = || tables.scans(takes.threads, takes.budget);
    let limits = Limits {
        scans: args.settings.nodes.map_or_else(scans, NonZeroU32::get),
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
            let ran = query.json(args.settings.row_cap, executor)?;
            writeln!(out, "{}", ran.json)
                .and_then(|()| out.flush())
                .map_err(|err| unprinted("writing the answer", err))?;
            let tasks = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
            (tasks, String::new())
        }
        Some((target, options)) => {
            let ran = query.export(target.clone(), options, executor, &NEVER, |target| {
                begin(target, export)
            })?;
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
    let asked = asked();
    Ok(format!("{ms:.1} ms, {tasks} tasks on {on}{wrote}{asked}"))
}

/// Open `tables`, and what then says how much was asked of servers for them, if anything.
#[cfg(feature = "remote")]
fn open(tables: Vec<Table>) -> WcolResult<(Tables, impl Fn() -> String)> {
    let stores = crate::remote::Stores::default();
    let tables = stores.open(tables, &wcol_data::stop::Until::Never)?;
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
/// or else its failure's (`docs/command.md`, "Errors"). It has the process to itself, whose standard
/// output and error it writes to.
pub fn run(args: impl Iterator<Item = impl Into<OsString>>) -> u8 {
    let args: Vec<OsString> = args.map(Into::into).collect();
    let ran = match about(&args) {
        Some(told) => say(&mut std::io::stdout().lock(), &told),
        None => query(args),
    };
    let Err(failed) = ran else {
        return 0;
    };
    match failed {
        Failed::Why(why) => {
            report(&why);
            exit_code(why.class())
        }
        Failed::Unread => exit_code(ErrorClass::Retryable),
    }
}

/// Why there is no answer.
#[derive(Debug, PartialEq, Eq)]
enum Failed {
    Why(WcolError),
    /// Nobody reads standard output any more, as `head` does not past its last line: there is no
    /// one to say it to.
    Unread,
}

impl From<WcolError> for Failed {
    fn from(why: WcolError) -> Self {
        Self::Why(why)
    }
}

/// Why `what`, which prints, failed.
fn unprinted(what: &str, err: io::Error) -> Failed {
    match err.kind() {
        ErrorKind::BrokenPipe => Failed::Unread,
        _ => storage_failed(what, err).into(),
    }
}

/// Print what the command says of itself.
fn say(out: &mut impl Write, told: &str) -> Result<(), Failed> {
    writeln!(out, "{told}").map_err(|err| unprinted("writing to standard output", err))
}

/// Say `what` on standard error, as everything there is said: where nobody reads that, it is lost,
/// and `eprintln!` would panic.
fn report(what: impl Display) {
    let _ = writeln!(io::stderr(), "{what}");
}

/// Parse `args` and print the query's answer, or write its export, then say how long that took:
/// what `--timeout` limits is the first alone.
fn query(args: Vec<OsString>) -> Result<(), Failed> {
    // Arguments that do not parse are the user's to put right.
    let parsed = parse_args(args.into_iter());
    let args = parsed.map_err(|why| WcolError::new(ErrorClass::BadInput, why))?;
    let export = Progress::default();
    let time = within(args.settings.timeout, &export, || {
        let takes = takes(&args.settings)?;
        alloc_track::fit_pages(Some(takes.budget));
        if args.output.is_some() {
            alloc_track::free_at_once(takes.budget);
        }
        answer(&args, &takes, &mut io::stdout().lock(), &export)
    })??;
    report(time);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::args::USAGE;
    use super::*;

    /// A place to print that takes nothing, for this reason: a pipe whose reader has gone, or a
    /// full disk.
    struct Shut(ErrorKind);

    impl Write for Shut {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(self.0, "shut"))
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

    fn retryable<T>(why: &'static str) -> Result<T, Failed> {
        Err(WcolError::new(ErrorClass::Retryable, why).into())
    }

    /// What failed is said, unless nobody reads: `wcol --help | head -0`.
    #[test]
    fn help_that_cannot_be_printed_fails_as_an_answer_does() {
        let into = |kind| say(&mut Shut(kind), USAGE);
        assert_eq!(into(ErrorKind::BrokenPipe), Err(Failed::Unread));
        let why = retryable("writing to standard output: shut");
        assert_eq!(into(ErrorKind::StorageFull), why);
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
        let takes = takes(&args.settings).unwrap();
        let into = |kind| answer(&args, &takes, &mut Shut(kind), &Progress::default());
        assert_eq!(into(ErrorKind::BrokenPipe), Err(Failed::Unread));
        let why = retryable("writing the answer: shut");
        assert_eq!(into(ErrorKind::StorageFull), why);
    }
}
