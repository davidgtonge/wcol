//! An answer that its reader takes a batch at a time, over [`Query::rows`], which gives each to a
//! function: the query runs on threads of its own, and waits for the reader.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::task::Poll;
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::query::{Batch, Column, Planned, Query};
use wcol_host::run_native::Threads;

/// What is said of a query that panicked, in place of the query's own error.
#[doc(hidden)]
pub const PANICKED: &str = "a panic, whose message is on stderr";

impl Query {
    /// Run it on `threads` as its answer is read, and one more that hands the batches over, each
    /// as `make` makes it, on the thread that made the batch. The answer is here once its columns
    /// are known: the steps before the last graph, such as a subquery's, have then run. `stop` is
    /// this query's alone: set, from any thread, it ends the answer with an error. So does an error
    /// of `make`'s: give it a class by [`WcolError::new`], as a bare message has that of a fault in
    /// WCOL, [`ErrorClass::Bug`].
    pub fn answer<T: Send + 'static>(
        self,
        threads: Threads,
        stop: Arc<AtomicBool>,
        make: impl Fn(&[Column], Batch) -> WcolResult<T> + Send + Sync + 'static,
    ) -> WcolResult<Answer<T>> {
        Asked::Query(self).answer(threads, stop, make)
    }
}

impl Planned {
    /// As [`Query::answer`], from its plan. It may run more than once.
    pub fn answer<T: Send + 'static>(
        self: Arc<Self>,
        threads: Threads,
        stop: Arc<AtomicBool>,
        make: impl Fn(&[Column], Batch) -> WcolResult<T> + Send + Sync + 'static,
    ) -> WcolResult<Answer<T>> {
        Asked::Planned(self).answer(threads, stop, make)
    }
}

/// What an answer's thread runs.
enum Asked {
    Query(Query),
    Planned(Arc<Planned>),
}

impl Asked {
    fn answer<T: Send + 'static>(
        self,
        threads: Threads,
        stop: Arc<AtomicBool>,
        make: impl Fn(&[Column], Batch) -> WcolResult<T> + Send + Sync + 'static,
    ) -> WcolResult<Answer<T>> {
        let (tell, told) = sync_channel(1);
        let stopped = Arc::clone(&stop);
        let run = move || {
            let (query, first) = match &self {
                Self::Query(query) => (query, None),
                Self::Planned(planned) => (&planned.query, planned.first.as_ref()),
            };
            query.rows_from(first, threads, &stopped, |columns, ahead| {
                let gone = || WcolError::from("an answer's reader is gone");
                let (to, batches) = sync_channel(ahead);
                tell.send((columns.clone(), batches)).map_err(|_| gone())?;
                Ok(move |batch| to.send(make(&columns, batch)?).map_err(|_| gone()))
            })
        };
        let thread = Builder::new().name("wcol query".into()).spawn(run);
        let query = thread.map_err(|err| WcolError::new(ErrorClass::Retryable, err.to_string()))?;
        match told.recv() {
            Ok((columns, batches)) => Ok(Answer {
                columns,
                running: Some(Running {
                    batches,
                    query,
                    stop,
                }),
            }),
            Err(_) => Err(ended(query)
                .err()
                .unwrap_or_else(|| "an answer without columns".into())),
        }
    }
}

/// A query's answer, made as far ahead of its reader as its memory has room for. An error is its
/// last item. Dropped early, it stops the query, and waits until its threads and files are gone.
#[derive(Debug)]
pub struct Answer<T = Batch> {
    columns: Vec<Column>,
    /// `None` once the query has ended.
    running: Option<Running<T>>,
}

#[derive(Debug)]
struct Running<T> {
    batches: Receiver<T>,
    query: JoinHandle<WcolResult<()>>,
    stop: Arc<AtomicBool>,
}

fn ended(query: JoinHandle<WcolResult<()>>) -> WcolResult<()> {
    query.join().unwrap_or_else(|_| Err(PANICKED.into()))
}

impl<T> Answer<T> {
    /// The answer's columns, known before its rows.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// As `next`, but `Pending` once `time` has passed with nothing to give: for a reader that has
    /// something else to look at while it waits.
    pub fn next_within(&mut self, time: Duration) -> Poll<Option<WcolResult<T>>> {
        let running = self.running.as_ref();
        match running.map(|running| running.batches.recv_timeout(time)) {
            Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
            Some(Err(RecvTimeoutError::Timeout)) => Poll::Pending,
            // The query has ended, and `next` says how.
            Some(Err(RecvTimeoutError::Disconnected)) | None => Poll::Ready(self.next()),
        }
    }
}

impl<T> Iterator for Answer<T> {
    type Item = WcolResult<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Ok(batch) = self.running.as_ref()?.batches.recv() {
            return Some(Ok(batch));
        }
        ended(self.running.take()?.query).err().map(Err)
    }
}

impl<T> Drop for Answer<T> {
    fn drop(&mut self) {
        if let Some(running) = self.running.take() {
            running.stop.store(true, Ordering::Relaxed);
            // A query that waits to hand over a batch then fails to.
            drop(running.batches);
            let _ = running.query.join();
        }
    }
}
