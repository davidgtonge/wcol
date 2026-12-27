//! What a client has asked for and been given, and whether one answer has fallen far behind the
//! others.
//!
//! Now and then a server sends one answer at a trickle, or stops in the middle of it, while the
//! others come at full speed. A query then waits for that one, though the same bytes asked for
//! again come at once. "Far behind" is measured against the other requests of the same host in the
//! same time, and never a speed: on a slow line, or from a slow server, all are slow and none is
//! behind.
//!
//! Each host has its own turns too, so that one that says nothing holds up no request of another.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::client::Usage;
use crate::turns::Turns;

/// How many times as much the others are given in the time of an answer that has fallen behind.
/// Connections that share a line get parts of it that differ, but seldom by so much.
const FAR_BEHIND: f64 = 8.0;
/// The fewest others that say how fast answers come.
const FEWEST_OTHERS: u64 = 4;
/// An answer that was given less is taken to have this: a TLS record is there whole or not at all.
const RECORD: u64 = 16 << 10;
/// Times the rest of an answer is asked for again. The last goes on to its end however slow it is,
/// so no query fails that would have finished.
const REPEATS: u32 = 2;

/// All of a client's requests so far, by host. The client has the only one. It keeps each host for
/// good: they are those of the files that whoever runs this names, or their catalog does, and of
/// where those redirect.
pub(crate) struct Traffic {
    /// The most requests of a host at once.
    at_once: usize,
    hosts: Mutex<BTreeMap<String, Arc<Host>>>,
}

pub(crate) struct Host {
    /// Of requests for its files, held until each has given all its bytes. One that it redirects
    /// keeps its turn here.
    pub turns: Turns,
    sums: Mutex<Sums>,
}

#[derive(Clone, Copy)]
struct Sums {
    asked: Usage,
    /// Requests whose answers are not here in full.
    open: u32,
    /// How long each request was open, in sum, up to `at`.
    waited: Duration,
    at: Instant,
}

/// A request of `host`, open until it is dropped.
pub(crate) struct Open {
    host: Arc<Host>,
    /// The host's sums as it was sent, without it.
    before: Sums,
    /// The bytes of its answer so far.
    pub given: u64,
}

/// What an answer has given since its first byte, and what is yet to come.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Progress {
    pub given: u64,
    pub left: u64,
    pub took: Duration,
    /// Times that its rest was asked for again before.
    pub repeats: u32,
}

/// The other requests of its host, in the time that one has been open.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Others {
    requests: u64,
    given: u64,
    /// How long each was open, in sum.
    waited: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    GoOn,
    /// Ask for the rest again: another answer should give it sooner.
    AskAgain,
}

impl Progress {
    /// What to do about an answer that has come so far, given how the `others` did. None is judged
    /// in its first `slow`, nor one that will be done in another.
    pub fn next(self, others: Others, slow: Duration) -> Next {
        let may = self.repeats < REPEATS && others.requests >= FEWEST_OTHERS;
        // Others that were open for no time the clock tells give no rate: any answer would be
        // far behind one that is without bound.
        if !may || self.took < slow || others.waited.is_zero() {
            return Next::GoOn;
        }
        let took = self.took.as_secs_f64();
        let usual = others.given as f64 / others.waited.as_secs_f64() * took;
        let is_behind = usual > FAR_BEHIND * self.given.max(RECORD) as f64;
        let ends_soon = self.left as f64 * took <= self.given as f64 * slow.as_secs_f64();
        match is_behind && !ends_soon {
            true => Next::AskAgain,
            false => Next::GoOn,
        }
    }
}

impl Traffic {
    pub fn new(at_once: usize) -> Self {
        Self {
            at_once,
            hosts: Mutex::default(),
        }
    }

    /// Of all hosts.
    pub fn usage(&self) -> Usage {
        let hosts = unpoisoned(&self.hosts);
        (hosts.values()).fold(Usage::default(), |sum, host| {
            sum + unpoisoned(&host.sums).asked
        })
    }

    pub fn of(&self, host: String) -> Arc<Host> {
        let mut hosts = unpoisoned(&self.hosts);
        let host = hosts.entry(host).or_insert_with(|| {
            Arc::new(Host {
                turns: Turns::new(self.at_once),
                sums: Mutex::new(Sums::from(Instant::now())),
            })
        });
        Arc::clone(host)
    }
}

impl Host {
    /// Count a request of it that is sent now.
    pub fn open(self: Arc<Self>) -> Open {
        let before = self.with(|sums| {
            let before = *sums;
            sums.asked.requests += 1;
            sums.open += 1;
            before
        });
        Open {
            host: self,
            before,
            given: 0,
        }
    }

    /// `f` of its sums up to now.
    fn with<T>(&self, f: impl FnOnce(&mut Sums) -> T) -> T {
        let mut sums = unpoisoned(&self.sums);
        let sums = &mut *sums;
        let now = Instant::now();
        sums.waited += now.saturating_duration_since(sums.at) * sums.open;
        sums.at = now;
        f(sums)
    }
}

/// Each holder leaves what it locks whole.
fn unpoisoned<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Sums {
    fn from(at: Instant) -> Self {
        Self {
            asked: Usage::default(),
            open: 0,
            waited: Duration::ZERO,
            at,
        }
    }
}

impl Open {
    /// Count `bytes` more of its answer.
    pub fn give(&mut self, bytes: u64) {
        self.given += bytes;
        self.host.with(|sums| sums.asked.bytes += bytes);
    }

    /// Count that the rest of its answer is asked for again.
    pub fn repeated(&self) {
        self.host.with(|sums| sums.asked.repeats += 1);
    }

    /// How the others did since it was sent.
    pub fn others(&self) -> Others {
        let (before, now) = (&self.before, self.host.with(|sums| *sums));
        let open = now.at.saturating_duration_since(before.at);
        Others {
            // Those that were open as it was sent, and those sent after it.
            requests: u64::from(before.open) + (now.asked.requests - before.asked.requests - 1),
            given: now.asked.bytes - before.asked.bytes - self.given,
            waited: (now.waited - before.waited).saturating_sub(open),
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.host.with(|sums| sums.open -= 1);
    }
}

#[cfg(test)]
mod tests {
    use std::thread;
    use std::time::Duration;

    use super::{Next, Others, Progress, Traffic, REPEATS};

    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    const SLOW: Duration = Duration::from_secs(1);

    fn answer(given: u64, left: u64, took: f64) -> Progress {
        Progress {
            given,
            left,
            took: Duration::from_secs_f64(took),
            repeats: 0,
        }
    }

    fn others(requests: u64, given: u64, waited: f64) -> Others {
        Others {
            requests,
            given,
            waited: Duration::from_secs_f64(waited),
        }
    }

    /// As was seen: 1.5 MiB that took 17 s, in a query whose 230 others came in three.
    #[test]
    fn a_trickle_among_fast_answers_is_asked_for_again() {
        let fast = others(60, 80 * MIB, 40.0);
        let trickle = answer(100 * KIB, 1400 * KIB, 1.1);
        assert_eq!(trickle.next(fast, SLOW), Next::AskAgain);
        // One that stopped, among small answers too, which mostly wait for their first byte, and
        // among few that a near server gave in no time.
        let (small, near) = (others(200, 3 * MIB, 20.0), others(4, 64 * KIB, 0.02));
        for others in [fast, small, near] {
            assert_eq!(answer(0, 16 * KIB, 1.0).next(others, SLOW), Next::AskAgain);
        }
    }

    #[test]
    fn it_is_asked_for_so_many_times_and_then_goes_on() {
        let next = |repeats| {
            let trickle = answer(100 * KIB, MIB, 9.0);
            Progress { repeats, ..trickle }.next(others(60, 80 * MIB, 40.0), SLOW)
        };
        assert_eq!(next(REPEATS - 1), Next::AskAgain);
        assert_eq!(next(REPEATS), Next::GoOn);
    }

    /// 64 share a line of 9 MiB/s, or one of 1 MiB/s, and one of them has a quarter of its part.
    #[test]
    fn slow_as_the_others_is_not_behind() {
        for (line, given) in [(9 * MIB, 360 * KIB), (9 * MIB, 1440 * KIB), (MIB, 40 * KIB)] {
            let slow = answer(given, MIB, 10.0);
            assert_eq!(slow.next(others(63, line * 10, 640.0), SLOW), Next::GoOn);
        }
        // So slow a line that some have nothing yet.
        let first = answer(0, MIB, 1.0);
        assert_eq!(first.next(others(63, MIB, 64.0), SLOW), Next::GoOn);
        // The line is gone, for all.
        let gone = answer(0, MIB, 5.0);
        assert_eq!(gone.next(others(63, 0, 300.0), SLOW), Next::GoOn);
    }

    #[test]
    fn one_goes_on_with_nothing_to_compare_it_to_or_little_to_gain() {
        let fast = others(60, 80 * MIB, 40.0);
        let trickle = answer(100 * KIB, MIB, 2.0);
        assert_eq!(trickle.next(fast, SLOW), Next::AskAgain);
        assert_eq!(trickle.next(others(3, 80 * MIB, 40.0), SLOW), Next::GoOn);
        assert_eq!(trickle.next(others(0, 0, 0.0), SLOW), Next::GoOn);
        for (early, why) in [
            (answer(0, MIB, 0.9), "too soon"),
            (answer(100 * KIB, 40 * KIB, 2.0), "nearly done"),
        ] {
            assert_eq!(early.next(fast, SLOW), Next::GoOn, "{why}");
        }
    }

    /// As when the others were open for less than the clock tells apart: no time is no rate.
    #[test]
    fn others_that_waited_no_time_are_nothing_to_compare_it_to() {
        let at_once = others(4, 64 * KIB, 0.0);
        assert_eq!(answer(0, MIB, 1.0).next(at_once, SLOW), Next::GoOn);
        assert_eq!(answer(100 * KIB, MIB, 2.0).next(at_once, SLOW), Next::GoOn);
    }

    #[test]
    fn an_answer_is_told_of_the_others_of_its_host_in_its_own_time() {
        let traffic = Traffic::new(1);
        let open = |host: &str| traffic.of(host.into()).open();
        let mut before = open("lake");
        before.give(1000);
        drop(before);
        let mut there = open("lake");
        let mut one = open("lake");
        there.give(20);
        let mut later = open("lake");
        later.give(3);
        let mut elsewhere = open("sea");
        elsewhere.give(7);
        thread::sleep(Duration::from_millis(20));
        drop(later);
        one.give(500);
        let others = one.others();
        assert_eq!((others.requests, others.given), (2, 23));
        // Two, for as long as the sleep at least, and itself not counted.
        assert!(others.waited >= Duration::from_millis(40), "{others:?}");
        assert_eq!(elsewhere.others().requests, 0);
        let usage = traffic.usage();
        assert_eq!((usage.requests, usage.bytes), (5, 1530));
    }
}
