//! The single-thread executor (`docs/native-host.md` section 8): one runnable task at a time,
//! picked by tier priority or at random from a seed, with reads, spill ops and growths'
//! answers completed in process, after a seeded delay in a seeded run. A seed names one
//! interleaving: proposal §15's simulator.

use std::collections::VecDeque;
use std::io::Write;
use std::time::Duration;

use wcol_exec::transport::spill::GrowPlan;

use super::claims::Claims;
use super::io::{run_io, Completion, Io};
use super::measure::Ended;
use super::memory::{Memory, Pool};
use super::pick::{earliest_tier, SplitMix};
use super::run::{finish, park, start, wake, Enqueue};
use super::task::{ended, Host, Slot};
use super::{NativeError, Run, Source, Wait};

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
    mut slots: Vec<Slot<W>>,
    claims: Claims,
    pool: Pool,
    sources: &[Source],
    order: Order,
) -> Result<(Vec<Ended<W>>, Memory), NativeError> {
    let mut sched = Sched {
        run: vec![Run::Idle; slots.len()],
        tiers: slots.iter().map(Slot::tier).collect(),
        completions: slots.iter().map(|_| VecDeque::new()).collect(),
        sources,
        claims,
        pool,
        ready: Vec::new(),
        pending: Vec::new(),
        clock: 0,
        pick: match order {
            Order::Tiers => None,
            Order::Seeded(seed) => Some(SplitMix(seed)),
        },
    };
    sched.wake(&(0..slots.len()).collect::<Vec<_>>());
    loop {
        sched.deliver_due();
        let Some(at) = sched.next_ready() else {
            if let Some(due) = sched.pending.iter().map(|io| io.due).min() {
                sched.clock = due;
                continue;
            }
            let refused = sched.pool.refuse_waiting();
            if !refused.is_empty() {
                sched.answer_waiting(refused, false);
                continue;
            }
            let waiting: Vec<(u32, Wait)> = slots
                .iter()
                .filter_map(|slot| match slot {
                    Slot::Parked(task) => Some((task.id, task.wait())),
                    // Queued until it first runs, so never what a stall waits on.
                    Slot::Unopened(_) | Slot::Running | Slot::Ended(_) => None,
                })
                .collect();
            if waiting.is_empty() {
                return Ok((ended(slots)?, sched.pool.memory()));
            }
            return Err(NativeError::Stalled { waiting });
        };
        sched.clock += 1;
        if !sched.pool.open(at) {
            // Queued again once a task ends.
            continue;
        }
        sched.run[at] = start(sched.run[at])?;
        let mut task = slots[at].take_task()?;
        loop {
            let finished = task.run_until_blocked(at, &mut sched)?;
            let run = sched.run[at];
            let next = if finished { finish(run)? } else { park(run)? };
            sched.run[at] = next;
            if next != Run::Running {
                break;
            }
        }
        slots[at] = match sched.run[at] {
            Run::Finished => {
                let mut end = task.end()?;
                end.held = sched.pool.ended(at);
                sched.ready.extend(sched.pool.woken());
                sched.grant_waiting();
                Slot::Ended(end)
            }
            _ => Slot::Parked(task),
        };
    }
}

/// The scheduling state, which the one thread owns.
struct Sched<'a> {
    run: Vec<Run>,
    tiers: Vec<u32>,
    completions: Vec<VecDeque<Completion>>,
    sources: &'a [Source<'a>],
    claims: Claims,
    pool: Pool,
    ready: Vec<usize>,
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

impl Sched<'_> {
    fn next_ready(&mut self) -> Option<usize> {
        let index = match &mut self.pick {
            _ if self.ready.is_empty() => return None,
            None => earliest_tier(&self.ready, &self.tiers)?,
            Some(rng) => rng.below(self.ready.len() as u64) as usize,
        };
        Some(self.ready.swap_remove(index))
    }

    /// Queue `completion` for task `at`: now, or after a seeded delay.
    fn complete(&mut self, at: usize, completion: Completion) {
        let delay = match &mut self.pick {
            None => 0,
            Some(rng) => rng.below(MAX_IO_DELAY + 1),
        };
        if delay == 0 {
            self.completions[at].push_back(completion);
        } else {
            self.pending.push(Pending {
                due: self.clock + delay,
                task: at,
                completion,
            });
        }
    }

    /// Answer the growths of `tasks`, which waited.
    fn answer_waiting(&mut self, tasks: Vec<usize>, ok: bool) {
        for &at in &tasks {
            let waited = Duration::ZERO;
            self.completions[at].push_back(Completion::Spill { ok, waited });
        }
        self.wake(&tasks);
    }

    /// Grant the waiting growths that memory given back has room for.
    fn grant_waiting(&mut self) {
        let granted = self.pool.granted();
        self.answer_waiting(granted, true);
    }

    fn deliver_due(&mut self) {
        let clock = self.clock;
        let (due, later): (Vec<Pending>, Vec<Pending>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|io| io.due <= clock);
        self.pending = later;
        for io in due {
            self.completions[io.task].push_back(io.completion);
            self.wake(&[io.task]);
        }
    }
}

impl Host for Sched<'_> {
    fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        std::mem::take(&mut self.completions[at])
    }

    fn wake(&mut self, tasks: &[usize]) {
        for &at in tasks {
            let (run, enqueue) = wake(self.run[at]);
            self.run[at] = run;
            if enqueue == Enqueue::Yes {
                self.ready.push(at);
            }
        }
    }

    fn claim(&mut self, task: u32) -> Result<Option<u32>, String> {
        self.claims.next(task)
    }

    /// One thread has no submission queue to fill.
    // Nothing outside a run on one thread reads how far it has got.
    fn progressed(&mut self) {}

    fn reserve(&mut self, _at: usize) -> bool {
        true
    }

    fn submit(&mut self, at: usize, job: Io) {
        let completion = run_io(self.sources, job);
        self.complete(at, completion);
    }

    fn spilled(&mut self, at: usize) {
        let waited = Duration::ZERO;
        self.complete(at, Completion::Spill { ok: true, waited });
    }

    fn grow(&mut self, at: usize, plan: GrowPlan) {
        if let Some(ok) = self.pool.grow(at, plan) {
            let waited = Duration::ZERO;
            self.complete(at, Completion::Spill { ok, waited });
        }
    }

    fn grown(&mut self, at: usize) {
        self.pool.grown(at);
        self.grant_waiting();
    }

    fn cancelled(&self) -> bool {
        false
    }
}
