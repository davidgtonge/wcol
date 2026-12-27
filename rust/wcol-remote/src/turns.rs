//! A bound on how much of something runs at once, whose turns go in the order they were asked for.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use wcol_data::stop::LOOK;

pub struct Turns {
    state: Mutex<State>,
}

struct State {
    /// None while any wait.
    free: usize,
    /// Who waits, longest first. One that is no longer here was given a turn.
    waiting: VecDeque<(u64, Thread)>,
    asked: u64,
}

/// A turn, which ends when it is dropped.
pub struct Turn<'a>(&'a Turns);

impl Turns {
    pub fn new(at_once: usize) -> Self {
        Self {
            state: Mutex::new(State {
                free: at_once,
                waiting: VecDeque::new(),
                asked: 0,
            }),
        }
    }

    /// A turn, if one comes within `most`.
    pub fn wait_for(&self, most: Duration) -> Option<Turn<'_>> {
        self.wait(most, most, || false)
    }

    /// A turn, if one comes within `most` and before it is `given_up`.
    pub fn wait_unless(&self, most: Duration, given_up: impl Fn() -> bool) -> Option<Turn<'_>> {
        self.wait(most, LOOK, given_up)
    }

    /// [`Self::wait_unless`], which looks `every` so often whether it is given up.
    fn wait(
        &self,
        most: Duration,
        every: Duration,
        given_up: impl Fn() -> bool,
    ) -> Option<Turn<'_>> {
        let started = Instant::now();
        let mut state = self.lock();
        if state.free > 0 {
            state.free -= 1;
            return Some(Turn(self));
        }
        state.asked += 1;
        let id = state.asked;
        state.waiting.push_back((id, thread::current()));
        loop {
            drop(state);
            thread::park_timeout(most.saturating_sub(started.elapsed()).min(every));
            state = self.lock();
            let Some(at) = state.waiting.iter().position(|(other, _)| *other == id) else {
                return Some(Turn(self));
            };
            if started.elapsed() >= most || given_up() {
                state.waiting.remove(at);
                return None;
            }
        }
    }

    /// How many wait.
    pub fn waiting(&self) -> usize {
        self.lock().waiting.len()
    }

    /// The state, which every holder leaves whole.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        match state.waiting.pop_front() {
            // Its turn now: nobody who asks later can take it first.
            Some((_, next)) => next.unpark(),
            None => state.free += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use super::Turns;

    #[test]
    fn turns_go_in_order_and_no_more_at_once() {
        let (turns, order) = (Turns::new(1), Mutex::new(Vec::new()));
        let first = turns.wait_for(Duration::ZERO).unwrap();
        thread::scope(|scope| {
            for at in 0..5 {
                let (turns, order) = (&turns, &order);
                scope.spawn(move || {
                    let _turn = turns.wait_for(Duration::MAX).unwrap();
                    order.lock().unwrap().push(at);
                });
                while turns.waiting() <= at {
                    thread::yield_now();
                }
            }
            drop(first);
        });
        assert_eq!(order.into_inner().unwrap(), [0, 1, 2, 3, 4]);

        let (turns, now) = (Turns::new(3), AtomicUsize::new(0));
        thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| {
                    for _ in 0..200 {
                        let _turn = turns.wait_for(Duration::MAX).unwrap();
                        assert!(now.fetch_add(1, Ordering::SeqCst) < 3);
                        thread::yield_now();
                        now.fetch_sub(1, Ordering::SeqCst);
                    }
                });
            }
        });
        assert_eq!(turns.lock().free, 3);
    }

    #[test]
    fn one_that_gives_up_leaves_its_place() {
        let turns = Turns::new(1);
        let turn = turns.wait_for(Duration::ZERO).unwrap();
        assert!(turns.wait_for(Duration::from_millis(5)).is_none());
        assert!(turns.wait_unless(Duration::MAX, || true).is_none());
        assert_eq!(turns.waiting(), 0);
        drop(turn);
        assert!(turns.wait_for(Duration::ZERO).is_some());
    }
}
