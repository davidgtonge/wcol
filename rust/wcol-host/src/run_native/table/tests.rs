//! Every sequence of events an executor can send a table of two or three tasks that share a
//! pool, however long: every state they reach is checked once, found by the fewest events that
//! lead there. In each: no task is queued twice or ready when its slot does not say so, no wake
//! or completion is left with a task that nothing will run, a finished task holds nothing and
//! never starts, the floors and grants held stay within the budget, no growth waits that there
//! is room for, each growth asked has one answer, and the run can still end with every task
//! ended.

use std::collections::{HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};

use wcol_exec::transport::spill::GrowPlan;

use super::super::memory::{Floor, ScanFloor, Turns};
use super::super::run::{idle, Idle, Outstanding, State};
use super::*;

const FLOOR: u64 = 10;
/// The part of a floor that stays counted once its task has ended.
const OUTPUTS: u64 = 2;
const GROWTH: GrowPlan = GrowPlan {
    extra_bytes: 6,
    temporary_bytes: 2,
    or_spill_rows: false,
};

const BLOCKED: State = Life::Parked {
    task: (),
    queued: false,
};

#[derive(Clone, Copy, Debug)]
enum Event {
    /// The executor takes the task at this place in the ready queue and begins a pass of it.
    Start(usize),
    /// An edge of the task moved.
    Wake(usize),
    /// The running task asks to grow, and, granted, has grown.
    Grow(usize),
    Grown(usize),
    /// The running task submits a read, and its read lands.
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

/// The tasks of a model, all but the last `others` of them scans, and the budget they share.
#[derive(Clone, Copy, Debug)]
struct Shape {
    tasks: usize,
    others: usize,
    turns: Turns,
    budget: u64,
    /// The most a task asks of each: growths, and reads.
    asks: u32,
}

/// How far a task is with its growth.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Growth {
    #[default]
    None,
    Asked,
    Granted,
}

/// What the task has asked of its executor, beside the table.
#[derive(Clone, Copy, Debug, Default)]
struct Asked {
    growth: Growth,
    growths: u32,
    reads: u32,
    read_out: bool,
    /// An event came since its last pass began.
    unseen: bool,
    /// It found no room to open, and no task has ended since.
    waits_its_turn: bool,
    /// What it holds of the budget past its floor.
    grown: u64,
}

#[derive(Clone)]
struct Model {
    shape: Shape,
    table: Table<(), (), ()>,
    tasks: Vec<Asked>,
    /// How the run ended.
    over: Option<Idle>,
    trace: Vec<Event>,
}

impl Clone for Table<(), (), ()> {
    /// A copy with flags of its own.
    fn clone(&self) -> Self {
        let flag = |flag: &AtomicBool| AtomicBool::new(flag.load(Ordering::Relaxed));
        Self {
            slots: self.slots.clone(),
            ready: self.ready.clone(),
            completions: self.completions.clone(),
            pending: self.pending.iter().map(flag).collect(),
            claims: self.claims.clone(),
            pool: self.pool.clone(),
            unfinished: self.unfinished,
        }
    }
}

impl Model {
    fn new(shape: Shape) -> Self {
        let scan = ScanFloor {
            asks: GROWTH.bytes(),
            turns: shape.turns,
        };
        let floor = |at| Floor {
            bytes: FLOOR,
            outputs: OUTPUTS,
            scan: (at + shape.others < shape.tasks).then_some(scan),
        };
        let floors = (0..shape.tasks).map(floor).collect();
        let pool = Pool::new(shape.budget, 0, floors).unwrap();
        Self {
            shape,
            table: Table::new(
                vec![Life::Unopened(()); shape.tasks],
                Claims::new(&[]),
                pool,
            ),
            tasks: vec![Asked::default(); shape.tasks],
            over: None,
            trace: Vec::new(),
        }
    }

    /// What tells the state from others: all of it but the way here and the ready queue's order,
    /// as any ready task may start.
    fn key(&self) -> u64 {
        let table = &self.table;
        let mut ready = table.ready.clone();
        ready.sort_unstable();
        let state = (&table.slots, ready, &table.completions, &table.pool);
        let mut hasher = DefaultHasher::new();
        format!("{state:?}{:?}{:?}", self.tasks, self.over).hash(&mut hasher);
        hasher.finish()
    }

    fn life(&self, at: usize) -> State {
        self.table.slots[at]
    }

    fn runs(&self, at: usize) -> bool {
        matches!(self.life(at), Life::Running { .. })
    }

    fn finished(&self, at: usize) -> bool {
        matches!(self.life(at), Life::Ending | Life::Ended(()))
    }

    fn enabled(&self, event: Event) -> bool {
        let quiet =
            || (0..self.tasks.len()).all(|at| !self.runs(at) && self.life(at) != Life::Ending);
        let done = |at: usize| self.runs(at) && self.tasks[at].growth == Growth::None;
        self.over.is_none()
            && match event {
                Event::Start(index) => index < self.table.ready.len(),
                Event::Wake(_) => true,
                Event::Grow(at) => done(at) && self.tasks[at].growths < self.shape.asks,
                Event::Grown(at) => self.runs(at) && self.tasks[at].growth == Growth::Granted,
                Event::Read(at) => {
                    let Asked {
                        read_out, reads, ..
                    } = self.tasks[at];
                    self.runs(at) && !read_out && reads < self.shape.asks
                }
                Event::Land(at) => self.tasks[at].read_out,
                Event::Blocked(at) => self.runs(at) && self.tasks[at].growth != Growth::Granted,
                Event::Finished(at) => done(at),
                Event::Freed(at) => self.life(at) == Life::Ending,
                Event::Idle => self.table.ready.is_empty() && quiet(),
            }
    }

    /// The task begins a pass: it applies what has come for it.
    fn pass(&mut self, at: usize) {
        self.tasks[at].unseen = false;
        for completion in self.table.completions(at) {
            if let Completion::Grown(grant) = completion {
                let asked = &mut self.tasks[at];
                assert_eq!(asked.growth, Growth::Asked, "{at} was answered twice");
                asked.growth = match grant {
                    Grant::Granted => Growth::Granted,
                    Grant::Refused => Growth::None,
                };
                asked.grown += match grant {
                    Grant::Granted => GROWTH.bytes(),
                    Grant::Refused => 0,
                };
            }
        }
    }

    fn apply(&mut self, event: Event) {
        self.trace.push(event);
        let table = &mut self.table;
        match event {
            Event::Start(index) => {
                let at = table.ready[index];
                match table.start(index).unwrap() {
                    Some((taken, _)) => {
                        assert_eq!(taken, at);
                        self.pass(at);
                    }
                    None => self.tasks[at].waits_its_turn = true,
                }
            }
            Event::Wake(at) => {
                table.wake(at);
                self.tasks[at].unseen = !self.finished(at);
            }
            Event::Grow(at) => {
                self.tasks[at].growth = Growth::Asked;
                self.tasks[at].growths += 1;
                if let Some(ok) = table.pool.grow(at, GROWTH) {
                    let answer = Completion::Grown(Grant::of(ok));
                    table.answer(at, answer).unwrap();
                    // The pass goes on, and applies it.
                    self.pass(at);
                }
            }
            Event::Grown(at) => {
                self.tasks[at].growth = Growth::None;
                self.tasks[at].grown -= GROWTH.temporary_bytes;
                table.pool.grown(at);
                table.grant_growths().unwrap();
            }
            Event::Read(at) => {
                self.tasks[at].read_out = true;
                self.tasks[at].reads += 1;
            }
            Event::Land(at) => {
                self.tasks[at].read_out = false;
                match table.landed(at, read()).unwrap() {
                    Landed::Waits(_) => self.tasks[at].unseen = true,
                    Landed::Late(_) => assert!(self.finished(at), "dropped"),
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
                table.ended(at, drop).unwrap();
                self.tasks[at].grown = 0;
                (self.tasks.iter_mut()).for_each(|asked| asked.waits_its_turn = false);
            }
            Event::Idle => {
                let out = Outstanding {
                    running: 0,
                    io: self.tasks.iter().filter(|asked| asked.read_out).count(),
                    held: 0,
                };
                match idle(table.unfinished(), table.pool.growths_wait(), out) {
                    Idle::Wait => {}
                    Idle::RefuseGrowths => {
                        assert!(table.refuse_growths().unwrap() > 0);
                    }
                    over @ (Idle::Done | Idle::Stalled) => self.over = Some(over),
                }
            }
        }
    }

    fn check(&self) {
        let (table, trace) = (&self.table, &self.trace);
        let mut held = 0;
        let mut waiting = table.pool.clone();
        let waiting = waiting.refuse_waiting();
        for (at, asked) in self.tasks.iter().enumerate() {
            let life = self.life(at);
            let ready = table.ready.iter().filter(|&&ready| ready == at).count();
            let says_ready = match life {
                Life::Unopened(()) => !asked.waits_its_turn,
                Life::Parked { queued, .. } => queued,
                Life::Running { .. } | Life::Ending | Life::Ended(()) => false,
            };
            assert_eq!(
                ready,
                usize::from(says_ready),
                "{at} in the queue: {trace:?}"
            );

            let come = &table.completions[at];
            let pending = table.pending[at].load(Ordering::Relaxed);
            assert_eq!(pending, !come.is_empty(), "{at}'s flag: {trace:?}");
            let lost = life == BLOCKED && (asked.unseen || !come.is_empty());
            assert!(!lost, "{at} lost a wake: {trace:?}");
            let kept = self.finished(at) && !come.is_empty();
            assert!(!kept, "{at} ended holding: {trace:?}");

            let answers = (come.iter()).filter(|come| matches!(come, Completion::Grown(_)));
            let waits = waiting.iter().filter(|&&waiting| waiting == at);
            assert_eq!(
                answers.count() + waits.count(),
                usize::from(asked.growth == Growth::Asked),
                "{at}'s growth is not answered once: {trace:?}"
            );

            let granted = |come: &&Completion| matches!(come, Completion::Grown(Grant::Granted));
            held += asked.grown + come.iter().filter(granted).count() as u64 * GROWTH.bytes();
            held += match life {
                // One that takes turns holds nothing yet.
                Life::Unopened(()) if self.shape.turns == Turns::Allowed => 0,
                Life::Ended(()) => OUTPUTS,
                Life::Unopened(()) | Life::Parked { .. } | Life::Running { .. } | Life::Ending => {
                    FLOOR
                }
            };
        }
        let budget = self.shape.budget;
        assert!(held <= budget, "{held} held of {budget}: {trace:?}");
        let room_for = table.pool.clone().granted();
        assert!(
            room_for.is_empty(),
            "{room_for:?} wait with room: {trace:?}"
        );
        let ended = (table.slots.iter()).filter(|life| matches!(life, Life::Ended(())));
        let unfinished = self.tasks.len() - ended.count();
        assert_eq!(table.unfinished(), unfinished, "{trace:?}");
    }

    fn each(&self, event: fn(usize) -> Event) -> impl Iterator<Item = Event> {
        (0..self.tasks.len()).map(event)
    }

    /// From here the run ends, unless it has stalled, every task blocked with nothing out:
    /// every read lands, every task is woken and finishes at its next pass unless a growth of
    /// its own is out, and the idle decision refuses what waits.
    fn ends(mut self) {
        if self.over == Some(Idle::Stalled) {
            return;
        }
        let tasks = 0..self.tasks.len();
        tasks.clone().for_each(|at| self.apply(Event::Wake(at)));
        let events: Vec<Event> = (self.each(Event::Land))
            .chain(self.each(Event::Freed))
            .chain(self.each(Event::Grown))
            .chain(self.each(Event::Finished))
            .chain(self.each(Event::Blocked))
            .chain([Event::Start(0), Event::Idle])
            .collect();
        for step in 0.. {
            assert!(step < 64 * self.tasks.len(), "never ends: {:?}", self.trace);
            match events.iter().find(|&&event| self.enabled(event)) {
                Some(&event) => self.apply(event),
                None => break,
            }
        }
        assert_eq!(self.over, Some(Idle::Done), "{:?}", self.trace);
        self.check();
    }
}

/// A read that landed.
fn read() -> Completion {
    Completion::Read {
        ticket: 0,
        buf: Box::default(),
        len: 0,
    }
}

/// Check every state the model reaches: how many there are, and the most events one is from the
/// start.
fn explore(shape: Shape) -> (usize, usize) {
    let mut seen = HashSet::new();
    let mut furthest = 0;
    let mut next = VecDeque::from([Model::new(shape)]);
    while let Some(model) = next.pop_front() {
        furthest = model.trace.len();
        model.check();
        model.clone().ends();
        let events = (model.each(Event::Start))
            .chain(model.each(Event::Wake))
            .chain(model.each(Event::Grow))
            .chain(model.each(Event::Grown))
            .chain(model.each(Event::Read))
            .chain(model.each(Event::Land))
            .chain(model.each(Event::Blocked))
            .chain(model.each(Event::Finished))
            .chain(model.each(Event::Freed))
            .chain([Event::Idle]);
        for event in events.filter(|&event| model.enabled(event)) {
            let mut then = model.clone();
            then.apply(event);
            if seen.insert(then.key()) {
                next.push_back(then);
            }
        }
    }
    (seen.len(), furthest)
}

/// Two tasks that each grow and read twice, and three that do once: scans whose growths wait
/// for room beside a task whose growth is refused where it does not fit, the budget with room
/// for one growth, and scans that take turns, the budget with room for one at a time.
#[test]
fn no_sequence_of_events_breaks_the_table_of_two_tasks_or_three() {
    let shape = |tasks, others, turns, budget, asks| Shape {
        tasks,
        others,
        turns,
        budget,
        asks,
    };
    let shapes = [
        shape(2, 1, Turns::Never, 34, 2),
        shape(2, 0, Turns::Allowed, 18, 2),
        shape(3, 1, Turns::Never, 44, 1),
        shape(3, 1, Turns::Allowed, 28, 1),
    ];
    for shape in shapes {
        let began = std::time::Instant::now();
        let (states, furthest) = explore(shape);
        println!(
            "{shape:?}: {states} states, {furthest} events, {:?}",
            began.elapsed()
        );
    }
}

/// A completion that lands waits for a task that will apply it, and wakes it, so that none is
/// blocked with one waiting. A read that lands for a finished task comes back; any other
/// completion for one, or one for a task not opened yet, which has asked for nothing, is a
/// scheduler bug and is not kept.
#[test]
fn a_completion_waits_only_for_a_task_that_will_apply_it() {
    let parked = |queued| Life::Parked { task: (), queued };
    let states = [
        Life::Unopened(()),
        parked(true),
        parked(false),
        Life::Running { woken: false },
        Life::Running { woken: true },
        Life::Ending,
        Life::Ended(()),
    ];
    let pool = Pool::new(u64::MAX, 0, vec![Floor::default(); states.len()]).unwrap();
    let mut table = Table::new(states.into(), Claims::new(&[]), pool);
    for (at, from) in states.into_iter().enumerate() {
        let asks = matches!(from, Life::Parked { .. } | Life::Running { .. });
        let finished = matches!(from, Life::Ending | Life::Ended(()));
        let bad = |to| BadTransition { from, to };
        let refusal = || Completion::Grown(Grant::Refused);
        match table.answer(at, refusal()) {
            Ok(()) => assert!(matches!(from, Life::Running { .. }), "{from:?}"),
            Err(error) => assert_eq!(error, bad("take an answer")),
        }
        assert_eq!(table.slots()[at], from, "an answer wakes nothing");
        table.completions(at);
        match table.landed(at, read()) {
            Ok(Landed::Waits(Enqueue::Yes)) => assert_eq!(from, BLOCKED),
            Ok(Landed::Waits(Enqueue::No)) => assert!(asks && from != BLOCKED, "{from:?}"),
            Ok(Landed::Late(_)) => assert!(finished, "{from:?}"),
            Err(error) => assert_eq!((error, asks || finished), (bad("take a completion"), false)),
        }
        match table.landed(at, refusal()) {
            Ok(landed) => assert!(asks && matches!(landed, Landed::Waits(Enqueue::No))),
            Err(error) => assert_eq!((error, asks), (bad("take a completion"), false)),
        }
        assert_ne!(table.slots()[at], BLOCKED);
        assert_eq!(
            table.completions(at).len(),
            2 * usize::from(asks),
            "{from:?}"
        );
    }
}
