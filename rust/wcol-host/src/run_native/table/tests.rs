//! Every sequence of events an executor can send a table of two or three tasks that share a
//! pool with room for one growth, up to a length. After each: no task is queued twice or
//! ready when its slot does not say so, no wake or completion is left with a task that nothing
//! will run, a finished task holds nothing and never starts, the pool stays within its budget,
//! no growth waits that there is room for, each growth is answered once, and the run can still
//! end with every task ended.

use std::time::Duration;

use wcol_exec::transport::spill::{Grant, GrowPlan};

use super::super::memory::{Floor, ScanFloor, Turns};
use super::super::run::{idle, Idle, Outstanding, Run};
use super::*;

const FLOOR: u64 = 10;
const GROWTH: GrowPlan = GrowPlan {
    extra_bytes: 6,
    temporary_bytes: 2,
    or_spill_rows: false,
};

#[derive(Clone, Copy, Debug)]
enum Event {
    /// The executor takes the task at this place in the ready queue and begins a pass of it.
    Start(usize),
    /// An edge of the task moved.
    Wake(usize),
    /// The running task asks to grow.
    Grow(usize),
    /// The running task submits a read, and one of its reads lands.
    Read(usize),
    Land(usize),
    /// The running task's pass is over: blocked, or done.
    Blocked(usize),
    Finished(usize),
    /// Its worker has freed the finished task.
    Freed(usize),
    /// No task is ready and none runs: the executor's idle decision.
    Idle,
}

/// What the task has asked of its executor, beside the table.
#[derive(Clone, Copy, Debug, Default)]
struct Asked {
    growths: u32,
    answers: u32,
    reads_out: usize,
    /// An event came since its last pass began.
    unseen: bool,
}

struct Model {
    table: Table<(), (), ()>,
    tasks: Vec<Asked>,
    /// How the run ended.
    over: Option<Idle>,
}

impl Model {
    /// `tasks` tasks: scans, whose growths wait for room, and last a task whose growth is
    /// refused where it does not fit.
    fn new(tasks: usize) -> Self {
        let scan = Some(ScanFloor {
            asks: GROWTH.bytes(),
            turns: Turns::Never,
        });
        let floor = |at| Floor {
            bytes: FLOOR,
            outputs: 2,
            scan: scan.filter(|_| at + 1 < tasks),
        };
        let budget = tasks as u64 * FLOOR + GROWTH.bytes() + GROWTH.extra_bytes;
        let pool = Pool::new(budget, 0, (0..tasks).map(floor).collect()).unwrap();
        let slots = (0..tasks).map(|_| Life::Unopened(())).collect();
        Self {
            table: Table::new(slots, Claims::new(&[]), pool),
            tasks: vec![Asked::default(); tasks],
            over: None,
        }
    }

    fn copy(&self) -> Self {
        let life = |life: &Life<(), (), ()>| match *life {
            Life::Unopened(()) => Life::Unopened(()),
            Life::Parked { task: (), queued } => Life::Parked { task: (), queued },
            Life::Running { woken } => Life::Running { woken },
            Life::Ending => Life::Ending,
            Life::Ended { end: (), held } => Life::Ended { end: (), held },
        };
        let completion = |completion: &Completion| match completion {
            Completion::Grown(grant) => Completion::Grown(*grant),
            Completion::Spilled { waited } => Completion::Spilled { waited: *waited },
            Completion::Read { .. } | Completion::Failed(_) => unreachable!("not in the model"),
        };
        let table = &self.table;
        Self {
            table: Table {
                slots: table.slots.iter().map(life).collect(),
                ready: table.ready.clone(),
                completions: (table.completions.iter())
                    .map(|queue| queue.iter().map(completion).collect())
                    .collect(),
                claims: Claims::new(&[]),
                pool: table.pool.clone(),
                unfinished: table.unfinished,
            },
            tasks: self.tasks.clone(),
            over: self.over,
        }
    }

    fn run(&self, at: usize) -> Run {
        self.table.slots[at].run()
    }

    fn runs(&self, at: usize) -> bool {
        matches!(self.table.slots[at], Life::Running { .. })
    }

    fn growth_out(&self, at: usize) -> bool {
        self.tasks[at].growths > self.tasks[at].answers
    }

    fn enabled(&self, event: Event) -> bool {
        let quiet = || {
            self.table
                .slots
                .iter()
                .all(|life| !matches!(life, Life::Running { .. } | Life::Ending))
        };
        self.over.is_none()
            && match event {
                Event::Start(index) => index < self.table.ready.len(),
                Event::Wake(_) => true,
                Event::Grow(at) | Event::Finished(at) => self.runs(at) && !self.growth_out(at),
                Event::Read(at) => self.runs(at) && self.tasks[at].reads_out == 0,
                Event::Land(at) => self.tasks[at].reads_out > 0,
                Event::Blocked(at) => self.runs(at),
                Event::Freed(at) => matches!(self.table.slots[at], Life::Ending),
                Event::Idle => self.table.ready.is_empty() && quiet(),
            }
    }

    /// The task begins a pass: it applies what has come for it, and gives back a granted
    /// growth's temporary bytes once it has grown.
    fn pass(&mut self, at: usize) {
        self.tasks[at].unseen = false;
        for completion in self.table.completions(at) {
            if let Completion::Grown(grant) = completion {
                self.tasks[at].answers += 1;
                if grant == Grant::Granted {
                    self.table.pool.grown(at);
                    self.table.grant_growths();
                }
            }
        }
    }

    fn apply(&mut self, event: Event) {
        let table = &mut self.table;
        match event {
            Event::Start(index) => {
                let taken = table.start(index).unwrap().expect("no scan takes turns");
                self.pass(taken.at);
            }
            Event::Wake(at) => {
                table.wake(at);
                self.tasks[at].unseen = self.run(at) != Run::Finished;
            }
            Event::Grow(at) => {
                self.tasks[at].growths += 1;
                if let Some(ok) = table.pool.grow(at, GROWTH) {
                    let answer = table.answer(at, Completion::Grown(Grant::of(ok)));
                    assert!(matches!(answer, Landed::Waits(Enqueue::No)), "it runs");
                    self.pass(at);
                }
            }
            Event::Read(at) => self.tasks[at].reads_out += 1,
            Event::Land(at) => {
                self.tasks[at].reads_out -= 1;
                let read = Completion::Spilled {
                    waited: Duration::ZERO,
                };
                match table.landed(at, read) {
                    Landed::Waits(_) => self.tasks[at].unseen = true,
                    Landed::Late(_) => assert_eq!(self.run(at), Run::Finished, "dropped"),
                }
            }
            Event::Blocked(at) => match table.passed(at, false).unwrap().0 {
                Passed::Again => self.pass(at),
                Passed::Park => table.park(at, ()).unwrap(),
                Passed::End => panic!("a blocked task ended"),
            },
            Event::Finished(at) => {
                assert_eq!(table.passed(at, true).unwrap().0, Passed::End);
            }
            Event::Freed(at) => {
                table.ended(at, ()).unwrap();
            }
            Event::Idle => {
                let out = Outstanding {
                    running: 0,
                    io: self.tasks.iter().map(|task| task.reads_out).sum(),
                    held: 0,
                };
                match idle(table.unfinished(), table.pool.growths_wait(), out) {
                    Idle::Wait => {}
                    Idle::RefuseGrowths => assert!(!table.refuse_growths().tasks.is_empty()),
                    over @ (Idle::Done | Idle::Stalled) => {
                        let unanswered = (0..self.tasks.len()).any(|at| self.growth_out(at));
                        assert!(!unanswered, "over with a growth unanswered");
                        self.over = Some(over);
                    }
                }
            }
        }
    }

    fn check(&self, trace: &[Event]) {
        let table = &self.table;
        let mut ready = table.ready.clone();
        ready.sort_unstable();
        let queued: Vec<usize> = (0..self.tasks.len())
            .filter(|&at| self.run(at) == Run::Queued)
            .collect();
        assert_eq!(ready, queued, "the queue and the slots disagree: {trace:?}");
        for (at, asked) in self.tasks.iter().enumerate() {
            let waiting = !table.completions[at].is_empty();
            match self.run(at) {
                Run::Idle => assert!(!asked.unseen && !waiting, "{at} lost a wake: {trace:?}"),
                Run::Finished => assert!(!waiting, "{at} ended holding: {trace:?}"),
                Run::Queued | Run::Running | Run::Notified => {}
            }
            let out = asked.growths - asked.answers;
            assert!(out <= 1, "{at} answered twice, or asked twice: {trace:?}");
        }
        let memory = table.pool.memory();
        assert!(memory.peak <= memory.budget, "{memory:?}: {trace:?}");
        let room_for = table.pool.clone().granted();
        assert!(
            room_for.is_empty(),
            "{room_for:?} wait with room: {trace:?}"
        );
        let ended = (table.slots.iter()).filter(|life| matches!(life, Life::Ended { .. }));
        assert_eq!(
            table.unfinished(),
            self.tasks.len() - ended.count(),
            "{trace:?}"
        );
    }

    /// From here the run ends, unless it has stalled, every task blocked with nothing out: every read lands, every task is woken and finishes at its next
    /// pass unless a growth of its own is out, and the idle decision refuses what waits.
    fn ends(mut self, trace: &[Event]) {
        let tasks = 0..self.tasks.len();
        if self.over == Some(Idle::Stalled) {
            return;
        }
        tasks.clone().for_each(|at| self.apply(Event::Wake(at)));
        let each = |event: fn(usize) -> Event| tasks.clone().map(event);
        let events = each(Event::Land)
            .chain(each(Event::Freed))
            .chain(each(Event::Finished))
            .chain(each(Event::Blocked))
            .chain([Event::Start(0), Event::Idle]);
        for step in 0.. {
            assert!(step < 64 * self.tasks.len(), "it never ends: {trace:?}");
            match events.clone().find(|&event| self.enabled(event)) {
                Some(event) => self.apply(event),
                None => break,
            }
        }
        assert_eq!(self.over, Some(Idle::Done), "{trace:?}");
        for (at, asked) in self.tasks.iter().enumerate() {
            assert_eq!(asked.growths, asked.answers, "{at}'s growth: {trace:?}");
            assert!(
                matches!(self.table.slots[at], Life::Ended { .. }),
                "{trace:?}"
            );
        }
    }
}

/// Check every sequence of `depth` more events: how many states were checked.
fn explore(model: &Model, trace: &mut Vec<Event>, depth: usize) -> usize {
    model.check(trace);
    model.copy().ends(trace);
    if depth == 0 {
        return 1;
    }
    let tasks = 0..model.tasks.len();
    let each = |event: fn(usize) -> Event| tasks.clone().map(event);
    let events = each(Event::Start)
        .chain(each(Event::Wake))
        .chain(each(Event::Grow))
        .chain(each(Event::Read))
        .chain(each(Event::Land))
        .chain(each(Event::Blocked))
        .chain(each(Event::Finished))
        .chain(each(Event::Freed))
        .chain([Event::Idle]);
    let mut states = 1;
    for event in events.filter(|&event| model.enabled(event)) {
        let mut next = model.copy();
        next.apply(event);
        trace.push(event);
        states += explore(&next, trace, depth - 1);
        trace.pop();
    }
    states
}

#[test]
fn no_sequence_of_events_breaks_the_table_of_two_tasks_or_three() {
    for (tasks, depth, least) in [(2, 7, 300_000), (3, 5, 30_000)] {
        let states = explore(&Model::new(tasks), &mut Vec::new(), depth);
        assert!(states > least, "{tasks} tasks: only {states} states");
    }
}

/// A completion, a read that landed or a waiting growth's refusal alike, waits for a task in any
/// state but finished, and a finished task's comes back: none is kept that nothing will apply.
/// It wakes its task, which then is never parked and blocked with one waiting. An answer to
/// what a task asked as it runs wakes nothing: the pass goes on to apply it.
#[test]
fn a_completion_waits_for_any_task_but_one_that_has_finished() {
    let states = || {
        [
            Life::Unopened(()),
            Life::Parked {
                task: (),
                queued: true,
            },
            Life::Parked {
                task: (),
                queued: false,
            },
            Life::Running { woken: false },
            Life::Running { woken: true },
            Life::Ending,
            Life::Ended { end: (), held: 0 },
        ]
    };
    let floors = vec![Floor::default(); states().len()];
    let pool = Pool::new(u64::MAX, 0, floors).unwrap();
    let mut table = Table::new(states().into(), Claims::new(&[]), pool);
    for (at, state) in states().into_iter().enumerate() {
        let (before, refusal) = (state.run(), || Completion::Grown(Grant::Refused));
        let finished = before == Run::Finished;
        let landed = table.landed(at, refusal());
        assert_eq!(matches!(landed, Landed::Late(_)), finished, "{before:?}");
        let queues = matches!(landed, Landed::Waits(Enqueue::Yes));
        assert_eq!(queues, before == Run::Idle, "{before:?}");
        assert_ne!(table.slots()[at].run(), Run::Idle, "{before:?}");
        let answer = table.answer(at, refusal());
        assert!(!matches!(answer, Landed::Waits(Enqueue::Yes)), "{before:?}");
        assert_eq!(table.completions(at).len(), 2 * usize::from(!finished));
    }
}
