//! What a query's threads and its JavaScript reader share.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

use wcol_data::stop::Until;

/// Batches a query makes before its reader has taken any: one to read and one on its way.
const AHEAD: usize = 2;

/// How far a query may run. It waits here before each batch until there is room for it, so a slow
/// reader holds it at [`AHEAD`] batches, and leaves early once its reader stops it.
pub struct Gate {
    /// Nobody reads on: the run ends at its next step, and waits for no server.
    stopped: Arc<AtomicBool>,
    /// Batches the reader has room for.
    room: Mutex<usize>,
    changed: Condvar,
}

impl Gate {
    pub fn new() -> Self {
        Self {
            stopped: Arc::default(),
            room: Mutex::new(AHEAD),
            changed: Condvar::new(),
        }
    }

    /// What the run is wanted until.
    pub fn until(&self) -> Until {
        Until::from(Arc::clone(&self.stopped))
    }

    pub fn grant(&self) {
        *self.room.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.changed.notify_all();
    }

    pub fn stop(&self) {
        // Set under the lock, so that a thread about to wait sees it.
        let _room = self.room.lock().unwrap_or_else(PoisonError::into_inner);
        self.stopped.store(true, Ordering::Relaxed);
        self.changed.notify_all();
    }

    /// Wait for room for a batch, and take it: `false` once the query is stopped.
    pub fn pass(&self) -> bool {
        let room = self.room.lock().unwrap_or_else(PoisonError::into_inner);
        let full = |room: &mut usize| *room == 0 && !self.stopped.load(Ordering::Relaxed);
        let waited = self.changed.wait_while(room, full);
        let mut room = waited.unwrap_or_else(PoisonError::into_inner);
        if self.stopped.load(Ordering::Relaxed) {
            return false;
        }
        *room -= 1;
        true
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

    #[test]
    fn a_query_waits_for_room_and_leaves_once_stopped() {
        let gate = Gate::new();
        let passed = std::thread::scope(|scope| {
            let query = scope.spawn(|| (0..).take_while(|_| gate.pass()).count());
            for _ in 0..3 {
                gate.grant();
            }
            while *gate.room.lock().unwrap() > 0 {
                std::thread::yield_now();
            }
            gate.stop();
            query.join().unwrap()
        });
        assert_eq!(passed, AHEAD + 3);
        assert!(!gate.pass());
    }
}
