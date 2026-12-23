//! A query on its own thread. It tells the JavaScript side what happens as calls of one function,
//! the first argument saying which:
//!
//! - `"columns"`, their names and types as JSON ([`values::describe`]): once, before any batch;
//! - `"batch"`, its count of rows, then three arguments a column ([`values::column`]);
//! - `"failed"`, a code and a message, or `"ended"`: last.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread::available_parallelism;

use serde::Deserialize;
use wcol::native_job::default_scans;
use wcol::query::{Answer, Limits, Query};
use wcol::run_native::Threads;
use wcol::usable_memory::usable_memory;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::connection::Connection;
use crate::gate::Gate;
use crate::napi::{Callback, Js};
use crate::values::{column, describe, Form};

/// What `index.js` asks of a connection.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    sql: String,
    /// Threads that run it: a core each, if not said.
    threads: Option<usize>,
    memory: Memory,
    /// How its answer goes to JavaScript.
    form: Form,
}

/// The memory a query runs within.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Memory {
    Bytes(u64),
    /// One of so many parts of what the process may use.
    Part(u64),
}

/// Run `request`'s query of `connection`, telling `to` its events, as far as `gate` lets it.
pub fn run(connection: &Connection, request: Request, gate: &Gate, to: &Callback) {
    let ran = catch_unwind(AssertUnwindSafe(|| answer(connection, request, gate, to)));
    let ran = ran.unwrap_or_else(|_| Err("a panic, whose message is on stderr".into()));
    to.call(match ran {
        Ok(()) => vec![Js::from("ended")],
        Err(why) => vec![
            "failed".into(),
            code(why.class()).into(),
            why.as_str().into(),
        ],
    });
}

fn code(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::Refused => "WCOL_REFUSED",
        ErrorClass::BadInput => "WCOL_BAD_INPUT",
        ErrorClass::Retryable => "WCOL_RETRYABLE",
        ErrorClass::Bug => "WCOL_BUG",
    }
}

fn answer(connection: &Connection, request: Request, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let cores = || available_parallelism().map_or(1, usize::from);
    let threads = Threads::new(request.threads.unwrap_or_else(cores));
    let query = Query {
        tables: connection.tables()?,
        sql: request.sql,
        limits: Limits {
            scans: default_scans(threads.workers),
            memory: match request.memory {
                Memory::Bytes(bytes) => bytes,
                Memory::Part(of) => usable()? / of,
            },
        },
    };
    let mut columns = Vec::new();
    query.rows(threads, gate.stopped(), |answer| {
        match answer {
            Answer::Columns(named) => {
                to.call(vec!["columns".into(), Js::Text(describe(&named))]);
                columns = named;
            }
            Answer::Rows(batch) => {
                if !gate.pass() {
                    return Err("stopped by its reader".into());
                }
                let mut event = vec!["batch".into(), Js::Number(batch.rows as f64)];
                for (values, named) in batch.columns.into_iter().zip(&columns) {
                    let values = column(values, named.ty, request.form);
                    event.extend(
                        values.map_err(|why| why.context(format!("column {}", named.name)))?,
                    );
                }
                to.call(event);
            }
        }
        Ok(())
    })
}

fn usable() -> WcolResult<u64> {
    let unknown = || {
        let why = "cannot read the machine's memory: give `memory`";
        WcolError::new(ErrorClass::BadInput, why)
    };
    usable_memory().ok_or_else(unknown)
}
