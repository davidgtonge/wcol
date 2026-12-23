//! A query on its own thread. It tells the JavaScript side what happens as calls of one function,
//! the first argument saying which:
//!
//! - `"columns"`, their names and types as JSON ([`values::describe`]): once, before any batch;
//! - `"batch"`, its count of rows, then three arguments a column ([`values::column`]);
//! - `"failed"`, a code and a message, or `"ended"`: last.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;

use serde::Deserialize;
use wcol::package::{code, limits, table};
use wcol::query::{Answer, Query};
use wcol_data::error::WcolResult;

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
    /// Threads that run it, and bytes it runs within ([`limits`]).
    threads: Option<usize>,
    memory: Option<u64>,
    /// How its answer goes to JavaScript.
    form: Form,
}

/// A table's files, and what their integer columns hold, by name ([`table`]).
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

/// A query's memory, if it is not told: a quarter of what the process may use.
const PARTS: u64 = 4;

fn answer(request: &Request, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let tables = request.tables.iter();
    let tables = tables.map(|(name, given)| table(name, given.files.clone(), &given.types));
    let tables = tables.collect::<WcolResult<Vec<_>>>()?;
    let (threads, limits) = limits(request.threads, request.memory, PARTS)?;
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
