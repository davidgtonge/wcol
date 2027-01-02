//! The single-thread executor (`docs/native-host.md` section 8): one runnable task at a time,
//! picked by tier priority or at random from a seed, with reads, spill ops and growths'
//! answers completed in process, after a seeded delay in a seeded run. A seed names one
//! interleaving: proposal §15's simulator.

use std::collections::VecDeque;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};

use wcol_exec::transport::spill::GrowPlan;

use super::io::{run_io, Completion, Io};
use super::measure::Ended;
use super::memory::Memory;
use super::pick::{earliest_tier, SplitMix};
use super::run::{BadTransition, Idle, Passed, Taken};
use super::spill::Grown;
use super::table::{ReadyPlace, Started};
use super::task::{ended, waiting, Host, Slot, Submitted, Table};
use wcol_data::error::WcolResult;

use super::{NativeError, Prepared, Source};

/// The most steps a seeded run delays a read or spill op.
const MAX_IO_DELAY: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// The runnable task of the earliest tier, then the first in plan order.
    Tiers,
    /// A runnable task chosen at random, with each read and spill op delayed at random.
    Seeded(u64),
}

/// Run the tasks of `prepared`, each unopened or parked, to their end, each ended as it finishes,
/// and its memory credited to the pool then: the tasks, and what the pool did. Once `stop` is set
/// the run fails when the task that runs ends its pass.
pub(super) fn run<W: Write>(
    prepared: Prepared<W, Order>,
    sources: &[Source],
    stop: &AtomicBool,
) -> Result<(Vec<Ended<W>>, Memory), NativeError> {
    let Prepared {
        tasks,
        waits,
        claims,
        pool,
        executor: order,
    } = prepared;
    let mut sched = Sched {
        tiers: tasks.iter().map(Slot::tier).collect(),
        table: Table::new(tasks, waits, claims, pool),
        sources,
        stop,
        pending: Vec::new(),
        clock: 0,
        pick: match order {
            Order::Tiers => None,
            Order::Seeded(seed) => Some(SplitMix(seed)),
        },
    };
    loop {
        sched.deliver_due()?;
        let Some(place) = sched.next_ready() else {
            let table = &mut sched.table;
            match table.idle(sched.pending.len(), 0) {
                Idle::Done => {
                    let (slots, pool) = sched.table.into_slots();
                    return Ok((ended(slots)?, pool.memory()));
                }
                // Only a completion due later can wake a task: go on to the first.
                Idle::Wait => {
                    let due = sched.pending.iter().map(|io| io.due).min();
                    sched.clock = due.unwrap_or(sched.clock);
                }
                Idle::RefuseGrowths => table.refuse_growths()?,
                Idle::Stalled => {
                    let waiting = waiting(table.slots());
                    return Err(NativeError::Stalled { waiting });
                }
            }
            continue;
        };
        sched.clock += 1;
        let Some(Started { at, task, room }) = sched.table.start(place)? else {
            continue;
        };
        let mut task = match task {
            Taken::Open(task) => task,
            Taken::Unopened(mut unopened) => {
                let session = unopened.session(room)?;
                unopened.opened(session)
            }
        };
        loop {
            let ran = task.run_until_blocked(at, &mut sched);
            if sched.cancelled() {
                return Err(NativeError::Cancelled);
            }
            match sched.table.passed(at, task, ran?)?.0 {
                Passed::Again(again) => task = again,
                Passed::Parked => break,
                Passed::End(task) => {
                    let (freed, end) = task.end()?;
                    sched.table.ended(at, freed, end)?;
                    break;
                }
            }
        }
    }
}

/// The scheduling state, which the one thread owns.
struct Sched<'a, W> {
    table: Table<W>,
    tiers: Vec<u32>,
    sources: &'a [Source<'a>],
    stop: &'a AtomicBool,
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
    /// Where the ready task to run next is.
    fn next_ready(&mut self) -> Option<ReadyPlace> {
        let ready = self.table.ready();
        match &mut self.pick {
            _ if ready.is_empty() => None,
            None => earliest_tier(ready, &self.tiers),
            Some(rng) => Some(ReadyPlace(rng.below(ready.len() as u64) as usize)),
        }
    }

    /// Give `completion` back to task `at`, which runs, or have it land after a seeded delay.
    fn complete(&mut self, at: usize, completion: Completion) -> Option<Completion> {
        let delay = match &mut self.pick {
            None => 0,
            Some(rng) => rng.below(MAX_IO_DELAY + 1),
        };
        if delay == 0 {
            return Some(completion);
        }
        self.pending.push(Pending {
            due: self.clock + delay,
            task: at,
            completion,
        });
        None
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
        self.table.claim(task)
    }

    // Nothing outside a run on one thread reads how far it has got.
    fn progressed(&mut self) {}

    /// One thread has no submission queue to fill.
    fn submit(&mut self, at: usize, make: impl FnOnce() -> WcolResult<Io>) -> Submitted {
        let completion = match make() {
            Ok(io) => run_io(self.sources, io),
            Err(error) => Completion::Failed(error),
        };
        match self.complete(at, completion) {
            Some(done) => Submitted::Done(done),
            None => Submitted::Out,
        }
    }

    fn grow(&mut self, at: usize, plan: GrowPlan) -> Option<Completion> {
        let answer = Completion::to_growth(self.table.grow(at, plan))?;
        self.complete(at, answer)
    }

    fn grown(&mut self, at: usize, grown: Grown) -> Result<(), BadTransition> {
        self.table.grown(at, grown)
    }

    fn cancelled(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::super::claims::Claims;
    use super::super::memory::tests::budget;
    use super::super::memory::{Floor, Pool, ScanFloor};
    use super::super::spill::tests::grown;
    use super::super::tests::{parked, passing};
    use super::*;

    /// The memory a task gives back once it has grown is granted to a growth that waits for it,
    /// before the task ends.
    #[test]
    fn a_growth_that_waits_has_what_another_gives_back() {
        let plan = |extra_bytes, temporary_bytes| GrowPlan {
            extra_bytes,
            temporary_bytes,
            or_spill_rows: false,
        };
        let scan = Floor {
            scan: Some(ScanFloor::default()),
            ..Floor::default()
        };
        let pool = Pool::new(budget(10), vec![scan; 2]).unwrap();
        let tasks = vec![parked(passing(1, true)), parked(passing(2, true))];
        let mut sched = Sched {
            tiers: vec![0; 2],
            table: Table::new(tasks, None, Claims::new(&[]), pool),
            sources: &[],
            stop: &AtomicBool::new(false),
            pending: Vec::new(),
            clock: 0,
            pick: None,
        };
        assert!(sched.grow(0, plan(2, 8)).is_some());
        assert!(sched.grow(1, plan(8, 0)).is_none(), "it waits");
        assert!(sched.completions(1).is_empty());
        sched.grown(0, grown()).unwrap();
        assert_eq!(sched.completions(1).len(), 1);
    }
}
