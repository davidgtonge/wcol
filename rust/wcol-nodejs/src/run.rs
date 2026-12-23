//! A query on its own thread. It tells the JavaScript side what happens as calls of one function,
//! the first argument saying which:
//!
//! - `"columns"`, their names and types as JSON ([`values::describe`]): once, before any batch;
//! - `"batch"`, its count of rows, then three arguments a column ([`values::column`]);
//! - `"failed"`, a code and a message, or `"ended"`: last.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::thread::available_parallelism;

use serde::Deserialize;
use wcol::native_job::default_scans;
use wcol::query::{Answer, Limits, Query, Table};
use wcol::run_native::Threads;
use wcol::usable_memory::usable_memory;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::gate::Gate;
use crate::napi::{Callback, Js};
use crate::values::{column, describe, Form};

/// What `index.js` asks for, its own defaults left out.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Request {
    /// By name.
    tables: BTreeMap<String, Files>,
    sql: String,
    /// Threads that run it: a core each, if not said.
    threads: Option<usize>,
    /// Bytes it runs within ([`default_memory`], if not said).
    memory: Option<u64>,
    /// How its answer goes to JavaScript.
    form: Form,
}

/// A table's files, and what their columns hold, by name ([`source_type`]).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Files {
    files: Vec<PathBuf>,
    types: BTreeMap<String, String>,
}

/// Run `request`'s query, telling `to` its events, as far as `gate` lets it.
pub fn run(request: &Request, gate: &Gate, to: &Callback) {
    let ran = catch_unwind(AssertUnwindSafe(|| answer(request, gate, to)));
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

fn answer(request: &Request, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let tables = request.tables.iter().map(table);
    let tables = tables.collect::<WcolResult<Vec<Table>>>()?;
    let cores = || available_parallelism().map_or(1, usize::from);
    let threads = Threads::new(request.threads.unwrap_or_else(cores));
    let limits = Limits {
        scans: default_scans(threads.workers),
        memory: match request.memory {
            Some(bytes) => bytes,
            None => default_memory()?,
        },
    };
    let query = Query::open(&tables, &request.sql, limits)?;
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

fn table((name, Files { files, types }): (&String, &Files)) -> WcolResult<Table> {
    let typed = |(column, ty): (&String, &String)| {
        let unknown = || {
            let why = format!("{name}.types.{column} must be {SOURCE_TYPES}");
            WcolError::new(ErrorClass::BadInput, why)
        };
        Ok((column.clone(), source_type(ty).ok_or_else(unknown)?))
    };
    Ok(Table {
        name: name.clone(),
        files: files.clone(),
        types: types.iter().map(typed).collect::<WcolResult<_>>()?,
        uncut: false,
    })
}

/// The memory of a query that is not told: a quarter of what the process may use, which the query
/// shares with a program and with other queries.
fn default_memory() -> WcolResult<u64> {
    let unknown = || {
        let why = "cannot read the machine's memory: give `memory`";
        WcolError::new(ErrorClass::BadInput, why)
    };
    Ok(usable_memory().ok_or_else(unknown)? / 4)
}
