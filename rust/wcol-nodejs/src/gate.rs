//! What a query's threads and its JavaScript reader share.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use crate::napi::Js;

/// Batches a query makes before its reader has taken any: one to read and one on its way.
const AHEAD: usize = 2;

/// A batch as JavaScript gets it: its count of rows, then three values a column
/// ([`column`](crate::values::column)), or the bytes of an Arrow IPC stream
/// ([`arrow::stream`](crate::arrow::stream)), which has its columns in it.
pub type Values = Vec<Js>;

/// How far a query may run, and the batches its reader has not taken. It waits here before each
/// batch until there is room for it, so a slow reader holds it at [`AHEAD`] batches, and leaves
/// early once its reader stops it.
pub struct Gate {
    /// Nobody reads on: the run ends at its next step, and waits for no server.
    stopped: Arc<AtomicBool>,
    between: Mutex<Between>,
    changed: Condvar,
}

struct Between {
    /// Batches the reader has room for.
    room: usize,
    /// Those it has not taken, the first one made first.
    made: VecDeque<Values>,
}

impl Gate {
    pub fn new() -> Self {
        Self {
            stopped: Arc::default(),
            between: Mutex::new(Between {
                room: AHEAD,
                made: VecDeque::new(),
            }),
            changed: Condvar::new(),
        }
    }

    fn between(&self) -> MutexGuard<'_, Between> {
        self.between.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Set once nobody reads on: what the run is wanted until.
    pub fn stopped(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopped)
    }

    /// The first batch its reader has not taken, which makes room for another.
    pub fn take(&self) -> Option<Values> {
        let mut between = self.between();
        let batch = between.made.pop_front()?;
        between.room += 1;
        self.changed.notify_all();
        Some(batch)
    }

    pub fn stop(&self) {
        // Set under the lock, so that a thread about to wait sees it.
        let mut between = self.between();
        self.stopped.store(true, Ordering::Relaxed);
        between.made.clear();
        self.changed.notify_all();
    }

    /// Wait for room for a batch, and take it: `false` once the query is stopped.
    pub fn pass(&self) -> bool {
        let full =
            |between: &mut Between| between.room == 0 && !self.stopped.load(Ordering::Relaxed);
        let waited = self.changed.wait_while(self.between(), full);
        let mut between = waited.unwrap_or_else(PoisonError::into_inner);
        if self.stopped.load(Ordering::Relaxed) {
            return false;
        }
        between.room -= 1;
        true
    }

    /// Leave `batch`, which [`Gate::pass`] made room for, to the reader.
    pub fn put(&self, batch: Values) {
        let mut between = self.between();
        if !self.stopped.load(Ordering::Relaxed) {
            between.made.push_back(batch);
        }
    }
}

/// A query as its JavaScript reader holds it: once that is garbage, nobody reads on.
pub struct Reader(pub Arc<Gate>);

impl Drop for Reader {
    fn drop(&mut self) {
        self.0.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(n: usize) -> Values {
        vec![Js::Number(n as f64)]
    }

    #[test]
    fn a_query_waits_for_room_and_leaves_once_stopped() {
        let gate = Gate::new();
        let made = std::thread::scope(|scope| {
            let query = scope.spawn(|| {
                let passed = (0..).take_while(|_| gate.pass());
                passed.map(|n| gate.put(batch(n))).count()
            });
            for n in 0..3 {
                let taken = std::iter::repeat_with(|| gate.take()).find_map(|batch| batch);
                assert_eq!(taken.unwrap()[0].number(), n as f64);
            }
            while gate.between().made.len() < AHEAD {
                std::thread::yield_now();
            }
            gate.stop();
            query.join().unwrap()
        });
        assert_eq!(made, 3 + AHEAD);
        assert!(!gate.pass());
    }

    #[test]
    fn a_stopped_query_keeps_no_batch() {
        let gate = Gate::new();
        gate.put(batch(0));
        gate.stop();
        gate.put(batch(1));
        assert!(gate.take().is_none());
    }
}
