//! A query on its own thread. It tells the JavaScript side what happens as calls of one function,
//! the first argument saying which:
//!
//! - `"columns"`, their names and types as JSON ([`values::describe`]): once, before any batch;
//! - `"batch"`, its count of rows, then three arguments a column ([`values::column`]);
//! - `"failed"`, a code and a message, or `"ended"`: last.

use std::panic::{catch_unwind, AssertUnwindSafe};

use serde::Deserialize;
use wcol::native_job::default_scans;
use wcol::package::{code, part_of_memory, threads, Connection};
use wcol::query::{Batch, Limits, Query};
use wcol_data::error::WcolResult;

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

fn answer(connection: &Connection, request: Request, gate: &Gate, to: &Callback) -> WcolResult<()> {
    let threads = threads(request.threads);
    let query = Query {
        tables: connection.tables()?,
        sql: request.sql,
        limits: Limits {
            scans: default_scans(threads.workers),
            memory: match request.memory {
                Memory::Bytes(bytes) => bytes,
                Memory::Part(of) => part_of_memory(of)?,
            },
        },
    };
    query.rows(threads, gate.stopped(), |columns| {
        to.call(vec!["columns".into(), Js::Text(describe(&columns))]);
        Ok(move |batch: Batch| {
            if !gate.pass() {
                return Err("stopped by its reader".into());
            }
            let mut event = vec!["batch".into(), Js::Number(batch.rows as f64)];
            for (values, named) in batch.columns.into_iter().zip(&columns) {
                let values = column(values, named.ty, request.form);
                event.extend(values.map_err(|why| why.context(format!("column {}", named.name)))?);
            }
            to.call(event);
            Ok(())
        })
    })
}
