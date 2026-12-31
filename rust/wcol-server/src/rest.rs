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

/// The most that is left beside what queries may use, for what no budget counts, such as stacks and
/// the files' pages. A budget leaves twice this of a large machine.
const MOST_SPARE: u64 = 512 << 20;

pub struct Rest {
    state: Mutex<State>,
    /// Where the machine's memory is known.
    room: Option<Room>,
}

#[derive(Default)]
struct State {
    /// Queries that run, heavy or not.
    running: usize,
    /// Heavy queries that run.
    heavy: usize,
    /// When the last heavy one ended, until what it freed goes back.
    ended: Option<Instant>,
    /// What was held after memory last went back with no query running: what the server always
    /// holds, which none can give back.
    always: u64,
}

/// The process's memory as a query begins.
#[derive(Clone, Copy)]
struct Room {
    /// What it may hold beside the query.
    most_held: u64,
    /// What must have come to what it always holds for giving back to be worth it.
    spare: u64,
}

/// A query that runs until this is dropped, however it ends.
pub struct Running<'a>(&'a Rest);

/// A heavy one, which is counted as [`Running`] too.
pub struct HeavyRunning<'a>(&'a Rest);

impl Room {
    /// Beside a query that may use `query` bytes, of the `usable` ones: all but an eighth, or
    /// [`MOST_SPARE`] if that is less.
    fn new(usable: u64, query: u64) -> Self {
        let spare = MOST_SPARE.min(usable / 8);
        Self {
            most_held: (usable - spare).saturating_sub(query),
            spare,
        }
    }

    /// Whether memory goes back when the process holds `held`, of which it `always` holds a part.
    fn is_short(self, held: u64, always: u64) -> bool {
        held > self.most_held.max(always.saturating_add(self.spare))
    }
}

impl Rest {
    /// For queries that may use `query` bytes each.
    pub fn new(query: u64) -> Self {
        Self {
            state: Mutex::default(),
            room: usable_memory().map(|usable| Room::new(usable, query)),
        }
    }

    /// A query runs from now. Memory goes back first if the query may not have room beside it. Not
    /// before every query, as a short one takes up to twice as long without that memory.
    pub fn begin(&self) -> Running<'_> {
        let mut state = self.lock();
        let is_short = |room: Room| Some(room.is_short(held_memory()?, state.always));
        if self.room.and_then(is_short) == Some(true) {
            alloc_track::give_back_freed();
            if state.running == 0 {
                state.always = held_memory().unwrap_or(0);
            }
        }
        state.running += 1;
        Running(self)
    }

    /// A heavy query runs from now, which has begun as any does.
    pub fn begin_heavy(&self) -> HeavyRunning<'_> {
        self.lock().heavy += 1;
        HeavyRunning(self)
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
        let none_runs = state.heavy == 0;
        let rested = |ended: &mut Instant| none_runs && now.duration_since(*ended) >= REST;
        state.ended.take_if(rested).is_some()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.lock().running -= 1;
    }
}

impl Drop for HeavyRunning<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.heavy -= 1;
        state.ended = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;

    #[test]
    fn a_query_has_room_beside_what_is_held() {
        let most_held = |usable, query| Room::new(usable, query).most_held;
        assert_eq!(most_held(512 * MIB, 336 * MIB), 112 * MIB);
        assert_eq!(most_held(2 * GIB, 264 * MIB), 1528 * MIB);
        // One query at once on a large machine has all but 1 GiB, and half of that is left.
        for usable in [16 * GIB, 64 * GIB] {
            assert_eq!(most_held(usable, usable - GIB), 512 * MIB);
        }
        assert_eq!(most_held(64 * GIB, 64 * GIB), 0);
    }

    #[test]
    fn memory_goes_back_only_where_much_has_come_to_what_is_always_held() {
        let small = Room::new(512 * MIB, 336 * MIB);
        assert!(!small.is_short(112 * MIB, 0));
        assert!(small.is_short(113 * MIB, 0));
        // A server that always holds more than there is room for does not try each time.
        assert!(!small.is_short(264 * MIB, 200 * MIB));
        assert!(small.is_short(265 * MIB, 200 * MIB));

        let whole = Room::new(64 * GIB, 64 * GIB);
        assert!(!whole.is_short(512 * MIB, 0));
        assert!(whole.is_short(513 * MIB, 0));
    }

    #[test]
    fn memory_goes_back_once_when_no_heavy_query_has_run_for_the_rest() {
        let rest = Rest::new(0);
        let later = || Instant::now() + REST;
        assert!(!rest.is_over(later()));

        let (first, second) = (rest.begin_heavy(), rest.begin_heavy());
        drop(first);
        assert!(!rest.is_over(later()));
        drop(second);
        assert!(!rest.is_over(Instant::now()));
        assert!(rest.is_over(later()));
        assert!(!rest.is_over(later()));

        // One that begins meanwhile puts it off to its own end.
        drop(rest.begin_heavy());
        let next = rest.begin_heavy();
        assert!(!rest.is_over(later()));
        drop(next);
        assert!(rest.is_over(later()));
    }
}
