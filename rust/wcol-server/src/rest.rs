//! When the memory that queries freed goes back to the system. The allocator keeps it for the next
//! ones, as much as a query may use, and for as long as the server is idle. What it keeps of one is
//! no part of another's budget: on a small machine the two together are more than there is.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::sleep;
use std::time::{Duration, Instant};

use wcol_host::alloc_track;
use wcol_host::usable_memory::{held_memory, usable_memory};

/// How long after the last heavy query: a next one that comes at once finds the memory there.
const REST: Duration = Duration::from_secs(1);
/// How often it is looked whether that is over.
const LOOK: Duration = Duration::from_secs(1);

pub struct Rest {
    state: Mutex<State>,
    /// The most the process may hold as a query begins, where the machine's memory is known.
    most_held: Option<u64>,
}

#[derive(Default)]
struct State {
    /// Heavy queries that run.
    running: usize,
    /// When the last one ended, until what it freed goes back.
    ended: Option<Instant>,
}

/// A heavy query that runs until this is dropped, however it ends.
pub struct Running<'a>(&'a Rest);

/// What the process may hold beside a query that may use `query` bytes, of the `usable` ones. An
/// eighth is left for what no budget counts, such as stacks and the files' pages.
fn most_held(usable: u64, query: u64) -> u64 {
    (usable - usable / 8).saturating_sub(query)
}

impl Rest {
    /// For queries that may use `query` bytes each.
    pub fn new(query: u64) -> Self {
        Self {
            state: Mutex::default(),
            most_held: usable_memory().map(|usable| most_held(usable, query)),
        }
    }

    /// Give memory back if a query that is about to run may not have room beside it. Not before
    /// every query, as a short one takes up to twice as long without it.
    pub fn make_room(&self) {
        let held = self.most_held.and_then(|most| Some(held_memory()? > most));
        if held == Some(true) {
            alloc_track::give_back_freed();
        }
    }

    /// A heavy query runs from now.
    pub fn begin(&self) -> Running<'_> {
        self.lock().running += 1;
        Running(self)
    }

    /// Give memory back after each last heavy query, for as long as the process lives.
    pub fn keep(&self) -> ! {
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
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
    fn a_query_has_room_beside_what_is_held_and_an_eighth() {
        assert_eq!(most_held(512, 336), 112);
        assert_eq!(most_held(2048, 264), 1528);
        assert_eq!(most_held(512, 500), 0);
    }

    #[test]
    fn memory_goes_back_once_when_no_heavy_query_has_run_for_the_rest() {
        let rest = Rest::new(0);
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
