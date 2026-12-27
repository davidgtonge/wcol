//! When the memory that heavy queries freed goes back to the system. The allocator keeps it for the
//! next ones, as much as a query may use, and for as long as the server is idle.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::sleep;
use std::time::{Duration, Instant};

use wcol_host::alloc_track;

/// How long after the last heavy query: a next one that comes at once finds the memory there.
const REST: Duration = Duration::from_secs(1);
/// How often it is looked whether that is over.
const LOOK: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct Rest(Mutex<State>);

#[derive(Default)]
struct State {
    /// Heavy queries that run.
    running: usize,
    /// When the last one ended, until what it freed goes back.
    ended: Option<Instant>,
}

/// A heavy query that runs until this is dropped, however it ends.
pub struct Running<'a>(&'a Rest);

impl Rest {
    pub fn begin(&self) -> Running<'_> {
        self.lock().running += 1;
        Running(self)
    }

    /// Give memory back after each last heavy query, for as long as the process lives.
    pub fn keep(&self) -> ! {
        alloc_track::init_thread();
        loop {
            sleep(LOOK);
            if self.is_over(Instant::now()) {
                alloc_track::give_back_freed();
            }
        }
    }

    /// Whether the rest after the last heavy query is over by `now`: said once.
    pub(crate) fn is_over(&self, now: Instant) -> bool {
        let mut state = self.lock();
        let none_runs = state.running == 0;
        let rested = |ended: &mut Instant| none_runs && now.duration_since(*ended) >= REST;
        state.ended.take_if(rested).is_some()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.running -= 1;
        state.ended = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_goes_back_once_when_no_heavy_query_has_run_for_the_rest() {
        let rest = Rest::default();
        let later = || Instant::now() + REST;
        assert!(!rest.is_over(later()));

        let (first, second) = (rest.begin(), rest.begin());
        drop(first);
        assert!(!rest.is_over(later()));
        drop(second);
        assert!(!rest.is_over(Instant::now()));
        assert!(rest.is_over(later()));
        assert!(!rest.is_over(later()));

        // One that begins meanwhile puts it off to its own end.
        drop(rest.begin());
        let next = rest.begin();
        assert!(!rest.is_over(later()));
        drop(next);
        assert!(rest.is_over(later()));
    }
}
