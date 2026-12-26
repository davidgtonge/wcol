//! The single-thread executor (`docs/native-host.md` section 8): one runnable task at a time,
//! picked by tier priority or at random from a seed, with reads, spill ops and growths'
//! answers completed in process, after a seeded delay in a seeded run. A seed names one
//! interleaving: proposal §15's simulator.

use std::collections::VecDeque;
use std::io::Write;
use std::time::Duration;

use wcol_exec::transport::spill::{Grant, GrowPlan};

use super::claims::Claims;
use super::io::{run_io, Completion, Io};
use super::measure::Ended;
use super::memory::{Memory, Pool};
use super::pick::{earliest_tier, SplitMix};
use super::run::{idle, BadTransition, Idle, Outstanding, Passed, Taken};
use super::task::{ended, waiting, Host, Slot, Table};
use wcol_data::error::WcolResult;

use super::{NativeError, Source};

/// The most steps a seeded run delays a read or spill op.
const MAX_IO_DELAY: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// The runnable task of the earliest tier, then the first in plan order.
    Tiers,
    /// A runnable task chosen at random, with each read and spill op delayed at random.
    Seeded(u64),
}

/// Run the tasks in `slots`, each unopened or parked, to their end, each ended as it finishes,
/// and its memory credited to `pool` then: the tasks, and what the pool did.
pub(super) fn run<W: Write>(
    slots: Vec<Slot<W>>,
    claims: Claims,
    pool: Pool,
    sources: &[Source],
    order: Order,
) -> Result<(Vec<Ended<W>>, Memory), NativeError> {
    let mut sched = Sched {
        tiers: slots.iter().map(Slot::tier).collect(),
        table: Table::new(slots, claims, pool),
        sources,
        pending: Vec::new(),
        clock: 0,
        pick: match order {
            Order::Tiers => None,
            Order::Seeded(seed) => Some(SplitMix(seed)),
        },
    };
    loop {
        sched.deliver_due()?;
        let Some(index) = sched.next_ready() else {
            let out = Outstanding {
                running: 0,
                io: sched.pending.len(),
                held: 0,
            };
            let table = &mut sched.table;
            match idle(table.unfinished(), table.pool.growths_wait(), out) {
                Idle::Done => {
                    let (slots, pool) = sched.table.into_slots();
                    return Ok((ended(slots)?, pool.memory()));
                }
                // Only a completion due later can wake a task: go on to the first.
                Idle::Wait => {
                    let due = sched.pending.iter().map(|io| io.due).min();
                    sched.clock = due.unwrap_or(sched.clock);
                }
                Idle::RefuseGrowths => {
                    table.refuse_growths()?;
                }
                Idle::Stalled => {
                    let waiting = waiting(table.slots());
                    return Err(NativeError::Stalled { waiting });
                }
            }
            continue;
        };
        sched.clock += 1;
        let Some((at, task)) = sched.table.start(index)? else {
            continue;
        };
        let mut task = match task {
            Taken::Open(task) => task,
            Taken::Unopened(unopened) => {
                let session = unopened.session()?;
                unopened.opened(session)
            }
        };
        loop {
            let finished = task.run_until_blocked(at, &mut sched)?;
            match sched.table.passed(at, finished)?.0 {
                Passed::Again => continue,
                Passed::Park => sched.table.park(at, task)?,
                Passed::End => {
                    let end = task.end()?;
                    sched.table.ended(at, |held| Ended { held, ..end })?;
                }
            }
            break;
        }
    }
}

/// The scheduling state, which the one thread owns.
struct Sched<'a, W> {
    table: Table<W>,
    tiers: Vec<u32>,
    sources: &'a [Source<'a>],
    pending: Vec<Pending>,
    /// Task runs so far.
    clock: u64,
    /// `None` in tier order.
    pick: Option<SplitMix>,
}

/// A completion due once the clock reaches `due`.
struct Pending {
    due: u64,
    task: usize,
    completion: Completion,
}

impl<W> Sched<'_, W> {
    /// Where in the ready queue the task to run next is.
    fn next_ready(&mut self) -> Option<usize> {
        let ready = self.table.ready();
        match &mut self.pick {
            _ if ready.is_empty() => None,
            None => earliest_tier(ready, &self.tiers),
            Some(rng) => Some(rng.below(ready.len() as u64) as usize),
        }
    }

    /// Queue `completion` for task `at`, which runs: now, or after a seeded delay.
    fn complete(&mut self, at: usize, completion: Completion) -> Result<(), BadTransition> {
        let delay = match &mut self.pick {
            None => 0,
            Some(rng) => rng.below(MAX_IO_DELAY + 1),
        };
        if delay == 0 {
            return self.table.answer(at, completion);
        }
        self.pending.push(Pending {
            due: self.clock + delay,
            task: at,
            completion,
        });
        Ok(())
    }

    fn deliver_due(&mut self) -> Result<(), BadTransition> {
        let clock = self.clock;
        let (due, later): (Vec<Pending>, Vec<Pending>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|io| io.due <= clock);
        self.pending = later;
        for io in due {
            // A read that lands for a task that has ended is dropped here.
            self.table.landed(io.task, io.completion)?;
        }
        Ok(())
    }
}

impl<W> Host for Sched<'_, W> {
    fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        self.table.completions(at)
    }

    fn wake(&mut self, tasks: &[usize]) {
        for &at in tasks {
            self.table.wake(at);
        }
    }

    fn claim(&mut self, task: u32) -> WcolResult<Option<u32>> {
        self.table.claims.next(task)
    }

    /// One thread has no submission queue to fill.
    // Nothing outside a run on one thread reads how far it has got.
    fn progressed(&mut self) {}

    fn reserve(&mut self, _at: usize) -> bool {
        true
    }

    fn submit(&mut self, at: usize, job: Io) -> Result<(), BadTransition> {
        let completion = run_io(self.sources, job);
        self.complete(at, completion)
    }

    fn spilled(&mut self, at: usize) -> Result<(), BadTransition> {
        let waited = Duration::ZERO;
        self.complete(at, Completion::Spilled { waited })
    }

    fn grow(&mut self, at: usize, plan: GrowPlan) -> Result<(), BadTransition> {
        match self.table.pool.grow(at, plan) {
            Some(ok) => self.complete(at, Completion::Grown(Grant::of(ok))),
            // It waits for room, and is answered from the pool.
            None => Ok(()),
        }
    }

    fn grown(&mut self, at: usize) -> Result<(), BadTransition> {
        self.table.pool.grown(at);
        self.table.grant_growths().map(drop)
    }

    fn cancelled(&self) -> bool {
        false
    }
}
