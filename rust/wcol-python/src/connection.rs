//! Tables, and the queries that read them one at a time.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::Poll;
use std::thread::{current, ThreadId};
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use wcol::package;
use wcol::query::{Query, Table, Tables};
use wcol_data::error::WcolResult;

use crate::answer::{Answer, Reading};
use crate::failure::{Failure, WcolError};
use crate::rest::rest;
use crate::wait::{attend, wait};

/// The tables a program names, and how their queries run.
#[pyclass(frozen, module = "wcol._native")]
pub struct Connection {
    tables: Vec<Table>,
    threads: Option<usize>,
    memory: Option<u64>,
    /// Of what the process may use, one of so many parts is a query's `memory` if it has none.
    parts: u64,
    turns: Arc<Turns>,
    closed: AtomicBool,
}

#[pymethods]
impl Connection {
    /// `tables` are each a name, its files, and what its integer columns hold.
    #[new]
    fn new(
        tables: Vec<(String, Vec<PathBuf>, BTreeMap<String, String>)>,
        threads: Option<usize>,
        memory: Option<u64>,
        parts: u64,
    ) -> PyResult<Self> {
        let table = |(name, files, types): (String, _, _)| package::table(&name, files, &types);
        let tables = tables.into_iter().map(table).collect::<WcolResult<_>>();
        Ok(Self {
            tables: tables.map_err(Failure::Query)?,
            threads,
            memory,
            parts,
            turns: Arc::default(),
            closed: AtomicBool::new(false),
        })
    }

    /// Run `sql` once it is its turn, and wait for its first batch. Most of what can fail has
    /// failed by then, and can still be raised as what it is: a library that reads the rest raises
    /// an error of its own.
    fn ask(&self, py: Python<'_>, sql: String) -> PyResult<Reading> {
        if self.closed.load(Ordering::Relaxed) {
            let why = "The connection is closed.".into();
            return Err(WcolError::with("WCOL_CLOSED", why));
        }
        if self.turns.is_mine() {
            return Err(PyRuntimeError::new_err(
                "This thread is still reading another answer of this connection, which runs one \
                 query at a time. Read that one to its end or close its reader first (`close()` \
                 of the iterator or of pyarrow's reader), or use `wcol.query()` for one of them.",
            ));
        }
        let turn = wait(py, |time| self.turns.take(time))?;
        let stop = Arc::new(AtomicBool::new(false));
        let query = || {
            let (threads, limits) = package::limits(self.threads, self.memory, self.parts)?;
            let query = Query {
                tables: Arc::new(Tables::open(self.tables.clone())?),
                sql,
                limits,
            };
            let mut batches = query.record_batches(threads, Arc::clone(&stop))?;
            let first = batches.next().transpose();
            Ok((batches, first))
        };
        let panicked = || Err("a panic, whose message is on stderr".into());
        let asked = attend(py, &stop, query)?.unwrap_or_else(panicked);
        let (batches, first) = asked.map_err(Failure::Query)?;
        let answer = Answer::new(first.map_err(Failure::of)?, batches, turn);
        Ok(Reading::new(answer))
    }

    /// Take no more queries.
    fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }
}

/// Who reads an answer of a connection: at most one thread, as one query runs at a time.
#[derive(Default)]
struct Turns {
    /// The thread that asked for the answer that is being read.
    reader: Mutex<Option<ThreadId>>,
    ended: Condvar,
}

impl Turns {
    fn is_mine(&self) -> bool {
        *self.reader.lock().unwrap_or_else(PoisonError::into_inner) == Some(current().id())
    }

    /// The calling thread's turn, if it comes within `time`.
    fn take(self: &Arc<Self>, time: Duration) -> Poll<Turn> {
        let reader = self.reader.lock().unwrap_or_else(PoisonError::into_inner);
        let taken = |reader: &mut Option<ThreadId>| reader.is_some();
        let waited = self.ended.wait_timeout_while(reader, time, taken);
        let (mut reader, _) = waited.unwrap_or_else(PoisonError::into_inner);
        if reader.is_some() {
            return Poll::Pending;
        }
        *reader = Some(current().id());
        Poll::Ready(Turn(Arc::clone(self)))
    }
}

/// The right to run a query, until it is dropped: once the query has ended, so that the next one
/// has the whole machine.
pub struct Turn(Arc<Turns>);

impl Turn {
    /// Whether the calling thread is the one that asked for the answer.
    pub fn is_mine(&self) -> bool {
        self.0.is_mine()
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        *self.0.reader.lock().unwrap_or_else(PoisonError::into_inner) = None;
        self.0.ended.notify_one();
        rest();
    }
}
