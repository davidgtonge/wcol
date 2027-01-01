//! Tables, and the queries that read them one at a time.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::Poll;
use std::thread::{current, ThreadId};
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use wcol::export::{Progress, Target, Unfinished, Written};
use wcol::package::{self, part_of_memory, Files, Named, CLOSED, PANICKED};
use wcol::query::{check_written_here, is_elsewhere, Query};
use wcol::remote::Stores;
use wcol::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError as Why};
use wcol_data::stop::Until;

use crate::answer::{Answer, Reading};
use crate::failure::{Failure, WcolError};
use crate::rest::rest;
use crate::wait::{attend, wait};

/// The tables a program names, and how their queries run.
#[pyclass(frozen, module = "wcol._native")]
pub struct Connection {
    tables: package::Connection,
    threads: Option<usize>,
    memory: Option<u64>,
    /// Of what the process may use, one of so many parts is a query's `memory` if it has none.
    parts: u64,
    turns: Arc<Turns>,
    closed: AtomicBool,
}

#[pymethods]
impl Connection {
    #[new]
    fn new(
        tables: Vec<Named>,
        threads: Option<usize>,
        memory: Option<u64>,
        parts: u64,
        s3: bool,
    ) -> PyResult<Self> {
        let mut names = tables.iter().flat_map(|(_, files, _)| files);
        let files = match s3 {
            true => Files::HereOrS3(Stores::of_s3()),
            false if names.any(|name| is_elsewhere(name)) => {
                // Without its name, as a URL's query may be a signature.
                let why = "files are read on this machine and, if you give `s3=True`, in S3; copy \
                           a file at a URL to either first";
                return Err(Failure::from(Why::new(ErrorClass::Refused, why)).into());
            }
            false => Files::Here,
        };
        Ok(Self {
            tables: package::Connection::new(tables, files),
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
        let turn = self.turn(py)?;
        let stop = Arc::new(AtomicBool::new(false));
        let (batches, first) = self.run(py, sql, &stop, |query, threads| {
            let mut batches = wcol_arrow::record_batches(query, threads, Arc::clone(&stop))?;
            let first = batches.next().transpose().map_err(Failure::of)?;
            Ok((batches, first))
        })?;
        Ok(Reading::new(Answer::new(first, batches, turn)))
    }

    /// Run `sql` once it is its turn, and write its answer as Parquet to `to`, a file, or a folder
    /// if it ends in a separator: the rows, bytes and files written.
    fn export(&self, py: Python<'_>, sql: String, to: PathBuf) -> PyResult<(u64, u64, usize)> {
        check_written_here(&to).map_err(Failure::from)?;
        let _turn = self.turn(py)?;
        let stop = Arc::new(AtomicBool::new(false));
        let exported = self.run(py, sql, &stop, |query, threads| {
            let begin = |target| Unfinished::begin(target, &Progress::default());
            let on = Executor::Threads(threads);
            Ok(query.export(Target::named(to), None, on, &stop, begin)?)
        })?;
        let Written {
            rows, bytes, files, ..
        } = exported.written;
        Ok((rows, bytes, files))
    }

    /// Take no more queries, and close the files once the one that reads them has ended.
    fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        self.tables.close();
    }
}

impl Connection {
    /// Wait for the calling thread's turn.
    fn turn(&self, py: Python<'_>) -> PyResult<Turn> {
        if self.closed.load(Ordering::Relaxed) {
            let why = "The connection is closed.".into();
            return Err(WcolError::with(CLOSED, why));
        }
        if self.turns.is_mine() {
            return Err(PyRuntimeError::new_err(
                "This thread is still reading another answer of this connection, which runs one \
                 query at a time. Read that one to its end or close its reader first (`close()` \
                 of the iterator or of pyarrow's reader), or use `wcol.query()` for one of them.",
            ));
        }
        wait(py, |time| self.turns.take(time))
    }

    /// What `run` makes of `sql` as a query of the tables, on a thread of its own. A signal sets
    /// `stop`, which must end it soon.
    fn run<T: Send>(
        &self,
        py: Python<'_>,
        sql: String,
        stop: &Arc<AtomicBool>,
        run: impl FnOnce(Query, Threads) -> Result<T, Failure> + Send,
    ) -> PyResult<T> {
        let query = || {
            let memory = self.memory.map_or_else(|| part_of_memory(self.parts), Ok);
            let until = Until::from(Arc::clone(stop));
            let (query, threads) = self.tables.query(sql, self.threads, memory, &until)?;
            // Closed as this query waited its turn, it keeps no file that this one opened.
            if self.closed.load(Ordering::Relaxed) {
                self.tables.close();
            }
            run(query, threads)
        };
        let panicked = || Err(Failure::Query(PANICKED.into()));
        let ran = attend(py, stop, query).and_then(|ran| Ok(ran.unwrap_or_else(panicked)?));
        // The exception's traceback may hold this connection for long: it must not hold the files.
        if ran.is_err() {
            self.tables.close();
        }
        ran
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_is_one_threads_until_it_is_dropped() {
        const SOON: Duration = Duration::from_millis(1);
        let turns = Arc::new(Turns::default());
        assert!(!turns.is_mine());
        let Poll::Ready(turn) = turns.take(SOON) else {
            panic!("nobody has the turn");
        };
        assert!(turn.is_mine() && turns.is_mine());
        std::thread::scope(|scope| {
            let other = scope.spawn(|| (turn.is_mine(), turns.take(SOON).is_pending()));
            assert_eq!(other.join().unwrap(), (false, true));
        });
        drop(turn);
        assert!(!turns.is_mine());
        std::thread::scope(|scope| {
            let other = scope.spawn(|| turns.take(SOON).map(|turn| turn.is_mine()));
            assert_eq!(other.join().unwrap(), Poll::Ready(true));
        });
        assert!(turns.take(SOON).is_ready());
    }
}
