//! Every sequence of events an executor can send a table of two or three tasks that share a
//! pool, however long: a task asks to grow any number of times and has one read out at a time,
//! so the states they reach are finite, and each is checked once, found by the fewest events
//! that lead there. In each: no task is queued twice, or ready when its slot does not say so,
//! no wake or completion is left with a task that nothing will run, a finished task never
//! starts, the floors and grants held stay within the budget, no growth waits that there is
//! room for, each growth asked has one answer, and the run can still end with every task ended.

use std::collections::{HashMap, HashSet, VecDeque};

use wcol_exec::transport::spill::GrowPlan;

use super::super::memory::tests::{budget, freed, PoolKey, Standing};
use super::super::memory::{Floor, ScanFloor, Turns};
use super::super::pick::SplitMix;
use super::super::run::{Idle, State};
use super::super::spill::tests::grown;
use super::*;

const FLOOR: u64 = 10;
/// The part of a floor that stays counted once its task has ended.
const OUTPUTS: u64 = 2;
const GROWTH: GrowPlan = GrowPlan {
    extra_bytes: 6,
    temporary_bytes: 2,
    or_spill_rows: false,
};

/// What a run takes of a task that spills.
const RUN: u64 = 6;

/// Not open yet, and on the ready queue.
const QUEUED: State = Life::Unopened {
    task: (),
    queued: true,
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
    /// The running task's pass is over once the run is, as another task failed.
    Stopped(usize),
    /// Its worker has freed the finished task.
    Freed(usize),
    /// The executor takes the task at this place in the ready queue, and it fails to open. The run
    /// is then over: no task is taken again, but those that run go on.
    FailsToOpen(usize),
    /// The running task fails in its pass, and the run with it. One task fails at most, by either
    /// event, and only of two, to keep the states few.
    Failed(usize),
    /// No task is ready: the decision of a worker with nothing to run, others running or not.
    Idle,
}

/// The tasks of a model, all but the last `others` of them scans, and the budget they share.
/// The first `readers` read, and the others' growths, refused, make them spill rows.
#[derive(Clone, Copy, Debug)]
struct Shape {
    tasks: usize,
    readers: usize,
    others: usize,
    turns: Turns,
    budget: u64,
}

impl Shape {
    fn scans(self, at: usize) -> bool {
        at + self.others < self.tasks
    }
}

/// How far a task is with its growth.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Growth {
    #[default]
    None,
    Asked,
    Granted,
}

/// What the task has asked of its executor, beside the table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Task {
    growth: Growth,
    read_out: bool,
    /// An event came since its last pass began, and it is not queued to see it.
    unseen: bool,
    /// It found no room to open, or failed to, and no task has ended since.
    waits_its_turn: bool,
    /// It failed, or stopped as another had: it is kept in its slot until the run has stopped, and
    /// no pass sees what comes.
    kept: bool,
    /// What it holds of the budget past its floor.
    grown: u64,
}

/// [`Model::key`].
#[derive(PartialEq, Eq, Hash)]
struct Key {
    slots: Vec<State>,
    ready: Vec<usize>,
    completions: Vec<Vec<u8>>,
    pool: PoolKey,
    tasks: Vec<Task>,
    over: Option<Idle>,
}

#[derive(Clone)]
struct Model {
    shape: Shape,
    table: Table<(), (), ()>,
    tasks: Vec<Task>,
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
            queued: self.queued,
            completions: self.completions.clone(),
            pending: self.pending.iter().map(flag).collect(),
            waits: self.waits.clone(),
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
            run: if shape.scans(at) { 0 } else { RUN },
            scan: shape.scans(at).then_some(scan),
        };
        let floors = (0..shape.tasks).map(floor).collect();
        let pool = Pool::new(budget(shape.budget), floors).unwrap();
        Self {
            shape,
            table: Table::new(vec![QUEUED; shape.tasks], None, Claims::new(&[]), pool),
            tasks: vec![Task::default(); shape.tasks],
            over: None,
            trace: Vec::new(),
        }
    }

    /// What tells the state from others: all that a later event depends on, so not the way here,
    /// nor the ready queue's order, as any ready task may start.
    fn key(&self) -> Key {
        let table = &self.table;
        let mut ready = table.ready.clone();
        ready.sort_unstable();
        let kind = |come: &Completion| match come {
            Completion::Read { .. } => 0,
            Completion::Grown(Grant::Granted) => 1,
            Completion::Grown(Grant::Refused) => 2,
            Completion::Spilled { .. } | Completion::Failed(_) => unreachable!("not in the model"),
        };
        Key {
            slots: table.slots.clone(),
            ready,
            completions: (table.completions.iter())
                .map(|come| come.iter().map(kind).collect())
                .collect(),
            pool: table.pool.key(),
            tasks: self.tasks.clone(),
            over: self.over,
        }
    }

    fn life(&self, at: usize) -> State {
        self.table.slots[at]
    }

    fn runs(&self, at: usize) -> bool {
        matches!(self.life(at), Life::Running { .. })
    }

    /// Whether an event may come unseen by the task: one queued sees it when it starts.
    fn may_miss(&self, at: usize) -> bool {
        self.runs(at) || self.life(at) == BLOCKED
    }

    fn finished(&self, at: usize) -> bool {
        matches!(self.life(at), Life::Ending | Life::Ended(()))
    }

    /// Whether a task has failed, and with it the run: a worker asks before it takes a task.
    fn has_failed(&self) -> bool {
        self.tasks.iter().any(|task| task.kept)
    }

    fn enabled(&self, event: Event) -> bool {
        let goes_on = |at: usize| self.runs(at) && !self.has_failed();
        let done = |at: usize| self.runs(at) && self.tasks[at].growth == Growth::None;
        let takes = |index: usize| index < self.table.ready.len() && !self.has_failed();
        let may_fail = self.shape.tasks == 2 && !self.has_failed();
        self.over.is_none()
            && match event {
                Event::Start(index) => takes(index),
                Event::FailsToOpen(index) => {
                    may_fail && takes(index) && {
                        let at = self.table.ready[index];
                        self.life(at) == QUEUED && self.table.pool.clone().open(at).is_some()
                    }
                }
                Event::Failed(at) => self.runs(at) && may_fail,
                Event::Wake(_) => true,
                Event::Grow(at) => done(at),
                Event::Finished(at) => done(at) && goes_on(at),
                Event::Stopped(at) => self.runs(at) && self.has_failed(),
                Event::Grown(at) => self.runs(at) && self.tasks[at].growth == Growth::Granted,
                // Applied before the next, so that they do not pile up.
                Event::Read(at) => {
                    at < self.shape.readers
                        && self.runs(at)
                        && !self.tasks[at].read_out
                        && self.table.completions[at].is_empty()
                }
                Event::Land(at) => self.tasks[at].read_out,
                Event::Blocked(at) => goes_on(at) && self.tasks[at].growth != Growth::Granted,
                Event::Freed(at) => self.life(at) == Life::Ending,
                Event::Idle => self.table.ready.is_empty() && !self.has_failed(),
            }
    }

    /// The pool's answer reaches the task.
    fn answer(&mut self, at: usize, grant: Grant) {
        let task = &mut self.tasks[at];
        assert_eq!(task.growth, Growth::Asked, "{at} was answered twice");
        match grant {
            Grant::Granted => {
                task.growth = Growth::Granted;
                task.grown += GROWTH.bytes();
            }
            Grant::Refused => task.growth = Growth::None,
        }
    }

    /// The task begins a pass, and applies what has come for it.
    fn pass(&mut self, at: usize) {
        self.tasks[at].unseen = false;
        for completion in self.table.completions(at) {
            match completion {
                Completion::Grown(grant) => self.answer(at, grant),
                Completion::Read { .. } => {}
                Completion::Spilled { .. } | Completion::Failed(_) => panic!("not in the model"),
            }
        }
    }

    fn apply(&mut self, event: Event) {
        self.trace.push(event);
        let busy = (0..self.tasks.len()).any(|at| self.runs(at) || self.life(at) == Life::Ending);
        let table = &mut self.table;
        let (ready, queued) = (table.ready.len(), table.queued);
        match event {
            Event::Start(index) => {
                let at = table.ready[index];
                match table.start(ReadyPlace(index)).unwrap() {
                    Some(started) => {
                        assert_eq!(started.at, at);
                        self.pass(at);
                    }
                    None => self.tasks[at].waits_its_turn = true,
                }
            }
            Event::Wake(at) => {
                table.wake(at);
                self.tasks[at].unseen = self.may_miss(at);
            }
            Event::Grow(at) => {
                self.tasks[at].growth = Growth::Asked;
                let plan = GrowPlan {
                    or_spill_rows: !self.shape.scans(at),
                    ..GROWTH
                };
                if let Some(grant) = table.grow(at, plan).unwrap() {
                    self.answer(at, grant);
                }
            }
            Event::Grown(at) => {
                self.tasks[at].growth = Growth::None;
                self.tasks[at].grown -= GROWTH.temporary_bytes;
                table.grown(at, grown()).unwrap();
            }
            Event::Read(at) => self.tasks[at].read_out = true,
            Event::Land(at) => {
                self.tasks[at].read_out = false;
                match table.landed(at, read()).unwrap() {
                    Landed::Waits => self.tasks[at].unseen = self.may_miss(at),
                    Landed::Late(_) => assert!(self.finished(at), "dropped"),
                }
            }
            Event::Blocked(at) => match table.passed(at, (), Ran::Blocked).unwrap().0 {
                Passed::Again(()) => self.pass(at),
                Passed::Parked => {}
                Passed::End(()) => panic!("a blocked task ended"),
            },
            Event::Finished(at) => {
                let passed = table.passed(at, (), Ran::Finished).unwrap().0;
                assert_eq!(passed, Passed::End(()));
            }
            Event::Stopped(at) => {
                let passed = table.passed(at, (), Ran::Stopped).unwrap().0;
                assert_eq!(passed, Passed::Parked);
                self.tasks[at].kept = true;
            }
            Event::Freed(at) => {
                table.ended(at, freed(), drop).unwrap();
                self.tasks[at].grown = 0;
                (self.tasks.iter_mut()).for_each(|asked| asked.waits_its_turn = false);
            }
            Event::FailsToOpen(index) => {
                let at = table.ready[index];
                let started = table.start(ReadyPlace(index)).unwrap();
                let started = started.expect("there is room");
                table.failed(at, started.task).unwrap();
                self.tasks[at].kept = true;
                self.tasks[at].waits_its_turn = true;
            }
            Event::Failed(at) => {
                table.failed(at, Taken::Open(())).unwrap();
                self.tasks[at].kept = true;
            }
            Event::Idle => {
                let io = self.tasks.iter().filter(|asked| asked.read_out).count();
                let idle = table.idle(io, 0);
                assert!(!busy || idle == Idle::Wait, "{idle:?}: {:?}", self.trace);
                match idle {
                    Idle::Wait => {}
                    Idle::RefuseGrowths => {
                        table.refuse_growths().unwrap();
                        assert!(!table.ready.is_empty(), "{:?}", self.trace);
                    }
                    Idle::Done => self.over = Some(Idle::Done),
                    Idle::Stalled => {
                        // A task waits for an edge to move, and holds the room that any not
                        // open yet wait for: a stall names it. None waits for memory.
                        assert!(table.slots.contains(&BLOCKED), "{:?}", self.trace);
                        let asks = |task: &Task| task.growth != Growth::None;
                        assert!(!self.tasks.iter().any(asks), "{:?}", self.trace);
                        self.over = Some(Idle::Stalled);
                    }
                }
            }
        }
        // An executor tells a worker of each task queued, by this count.
        let taken = usize::from(matches!(event, Event::Start(_) | Event::FailsToOpen(_)));
        let table = &self.table;
        assert_eq!(
            table.ready.len() + taken - ready,
            table.queued - queued,
            "{:?}",
            self.trace
        );
    }

    fn place(&self, at: usize) -> Place {
        let table = &self.table;
        Place {
            life: self.life(at),
            ready: table.ready.contains(&at),
            come: !table.completions[at].is_empty(),
            pending: table.pending[at].load(Ordering::Relaxed),
        }
    }

    fn check(&self) {
        let (table, trace) = (&self.table, &self.trace);
        let mut held = 0;
        let mut waiting = table.pool.clone();
        let waiting = waiting.refuse_waiting();
        for (at, asked) in self.tasks.iter().enumerate() {
            let life = self.life(at);
            let place = self.place(at);
            let legal = place.legal() || (asked.kept && place.left_by_a_failure());
            assert!(legal, "{at} is at {place:?}: {trace:?}");
            let ready = table.ready.iter().filter(|&&ready| ready == at).count();
            assert!(ready <= 1, "{at} is queued twice: {trace:?}");
            let turned_away = matches!(life, Life::Unopened { queued: false, .. });
            assert_eq!(turned_away, asked.waits_its_turn, "{at}'s turn: {trace:?}");
            let lost = life == BLOCKED && asked.unseen && !asked.kept;
            assert!(!lost, "{at} lost a wake: {trace:?}");

            let come = &table.completions[at];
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
                Life::Unopened { .. } if self.shape.turns == Turns::Allowed && !asked.kept => 0,
                Life::Ended(()) => OUTPUTS,
                Life::Unopened { .. }
                | Life::Parked { .. }
                | Life::Running { .. }
                | Life::Ending => FLOOR,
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

    /// Each event an executor can send now.
    fn events(&self) -> impl Iterator<Item = Event> + '_ {
        let of_a_task = [
            Event::Start,
            Event::Wake,
            Event::Grow,
            Event::Grown,
            Event::Read,
            Event::Land,
            Event::Blocked,
            Event::Finished,
            Event::Stopped,
            Event::Freed,
            Event::FailsToOpen,
            Event::Failed,
        ];
        (of_a_task.into_iter())
            .flat_map(|event| (0..self.tasks.len()).map(event))
            .chain([Event::Idle])
            .filter(|&event| self.enabled(event))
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

/// Where one task is, as the table has it: its slot, and whether it is on the ready queue,
/// completions wait for it, and its flag says so.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Place {
    life: State,
    ready: bool,
    come: bool,
    pending: bool,
}

impl Place {
    /// Whether the table may hold a task there.
    fn legal(self) -> bool {
        let Place {
            life,
            ready,
            come,
            pending,
        } = self;
        let there = match life {
            // None has asked for anything.
            Life::Unopened { queued, .. } => ready == queued && !come,
            Life::Parked { queued, .. } => ready == queued && (queued || !come),
            // What comes as it runs wakes it.
            Life::Running { woken } => !ready && (woken || !come),
            Life::Ending | Life::Ended(()) => !ready && !come,
        };
        there && pending == come
    }

    /// Whether a task that failed, or stopped as another did, may be there besides: blocked, with
    /// what came for it as it ran.
    fn left_by_a_failure(self) -> bool {
        self.life == BLOCKED && !self.ready && self.come && self.pending
    }

    fn all() -> impl Iterator<Item = Place> {
        let flags = [false, true];
        lives().into_iter().flat_map(move |life| {
            (0..8).map(move |bits: usize| Place {
                life,
                ready: flags[bits & 1],
                come: flags[bits >> 1 & 1],
                pending: flags[bits >> 2],
            })
        })
    }
}

/// Every state of a task's slot.
fn lives() -> [State; 8] {
    let unopened = |queued| Life::Unopened { task: (), queued };
    let parked = |queued| Life::Parked { task: (), queued };
    [
        unopened(true),
        unopened(false),
        parked(true),
        parked(false),
        Life::Running { woken: false },
        Life::Running { woken: true },
        Life::Ending,
        Life::Ended(()),
    ]
}

/// Check every state the model reaches, and that from each the run can still end, unless it
/// has failed, or stalled, every task blocked with nothing out. Gives where each task was to
/// `places`, and what the pool held for it to `standings`.
fn explore(shape: Shape, places: &mut HashSet<Place>, standings: &mut HashSet<Standing>) {
    let first = Model::new(shape);
    let mut seen = HashMap::from([(first.key(), 0)]);
    // Each state's way there, and the states one event before it.
    let mut ways = vec![Vec::new()];
    let mut before = vec![Vec::new()];
    let mut ends = Vec::new();
    let mut next = VecDeque::from([first]);
    let mut from = 0;
    while let Some(model) = next.pop_front() {
        model.check();
        let went_on = (0..shape.tasks).filter(|&at| !model.tasks[at].kept);
        places.extend(went_on.map(|at| model.place(at)));
        standings.extend((0..shape.tasks).map(|at| model.table.pool.standing(at)));
        if model.over == Some(Idle::Done) {
            ends.push(from);
        }
        for event in model.events() {
            let mut then = model.clone();
            then.apply(event);
            let to = *seen.entry(then.key()).or_insert_with(|| {
                ways.push(then.trace.clone());
                before.push(Vec::new());
                next.push_back(then);
                ways.len() - 1
            });
            before[to].push(from);
        }
        from += 1;
    }
    let mut can_end = vec![false; ways.len()];
    while let Some(state) = ends.pop() {
        if !std::mem::replace(&mut can_end[state], true) {
            ends.extend(&before[state]);
        }
    }
    for (key, state) in seen {
        let failed = key.tasks.iter().any(|task| task.kept);
        let ends = can_end[state] || failed || key.over == Some(Idle::Stalled);
        assert!(ends, "never ends: {:?}", ways[state]);
    }
}

/// Two tasks that read, then three, one of which reads where they take turns. Scans whose
/// growths wait for room, beside a task whose growth is refused where it does not fit, the
/// budget with room for one growth; scans that take turns, the budget with room for one at a
/// time; and two tasks that spill beside a scan, each keeping room for the other's run.
#[test]
fn no_sequence_of_events_breaks_the_table_of_two_tasks_or_three() {
    let shape = |tasks, readers, others, turns, budget| Shape {
        tasks,
        readers,
        others,
        turns,
        budget,
    };
    let shapes = [
        shape(2, 2, 1, Turns::Never, 34),
        shape(2, 2, 0, Turns::Allowed, 18),
        shape(3, 0, 1, Turns::Never, 44),
        shape(3, 1, 1, Turns::Allowed, 28),
        shape(3, 0, 2, Turns::Never, 54),
    ];
    let (mut places, mut standings) = (HashSet::new(), HashSet::new());
    for shape in shapes {
        explore(shape, &mut places, &mut standings);
    }
    let legal: HashSet<Place> = Place::all().filter(|place| place.legal()).collect();
    assert_eq!((Place::all().count(), legal.len()), (64, 10));
    assert_eq!(
        places, legal,
        "a task was where it may not be, or never where it may"
    );
    assert_eq!(standings, Standing::legal(), "as much, of the pool");
}

/// A large scan that small ones leave too little room for is passed over each time one of them
/// ends, however the ready tasks are picked, and still opens: every end tries it again, no scan
/// comes back once it has ended, and alone it always fits.
#[test]
fn each_scan_that_waits_its_turn_opens_in_the_end() {
    const SMALL: usize = 6;
    let scan = |bytes| Floor {
        bytes,
        scan: Some(ScanFloor {
            asks: 0,
            turns: Turns::Allowed,
        }),
        ..Floor::default()
    };
    // Two small ones fit at once, and the large one beside none.
    let floors: Vec<Floor> = std::iter::once(scan(90))
        .chain((0..SMALL).map(|_| scan(40)))
        .collect();
    let mut passed_over = HashSet::new();
    for seed in 0..200 {
        let pool = Pool::new(budget(100), floors.clone()).unwrap();
        let mut table: Table<(), (), ()> =
            Table::new(vec![QUEUED; floors.len()], None, Claims::new(&[]), pool);
        let mut pick = SplitMix(seed);
        let (mut running, mut opened, mut turned_away) = (VecDeque::new(), Vec::new(), 0);
        while table.unfinished() > 0 {
            // Every worker is busy, or none has a task it can open: the oldest ends.
            if running.len() == 2 || table.ready().is_empty() {
                let at = running.pop_front().expect("one runs while any waits");
                table.passed(at, (), Ran::Finished).unwrap();
                table.ended(at, freed(), drop).unwrap();
                continue;
            }
            let index = pick.below(table.ready().len() as u64) as usize;
            let at = table.ready()[index];
            match table.start(ReadyPlace(index)).unwrap() {
                Some(_) => {
                    running.push_back(at);
                    opened.push(at);
                }
                None => turned_away += usize::from(at == 0),
            }
        }
        opened.sort_unstable();
        assert!(opened.into_iter().eq(0..floors.len()), "seed {seed}");
        passed_over.insert(turned_away);
    }
    // Before the first end, and after every other's but the last.
    assert_eq!(passed_over.iter().max(), Some(&SMALL), "{passed_over:?}");
}

/// A task that waits for others opens once each of them has ended, and not before, whichever is
/// picked first; any other opens as if none waited.
#[test]
fn a_task_that_waits_for_others_opens_once_they_have_ended() {
    const TASKS: usize = 6;
    let waits = Waits {
        ends: 0..2,
        tasks: 2..5,
    };
    for seed in 0..200 {
        let pool = Pool::new(budget(u64::MAX), vec![Floor::default(); TASKS]).unwrap();
        let (slots, claims) = (vec![QUEUED; TASKS], Claims::new(&[]));
        let mut table: Table<(), (), ()> = Table::new(slots, Some(waits.clone()), claims, pool);
        let mut pick = SplitMix(seed);
        let (mut running, mut ended) = (Vec::new(), HashSet::new());
        while table.unfinished() > 0 {
            let ready = table.ready().len() as u64;
            let next = pick.below(ready + running.len() as u64) as usize;
            if let Some(ends) = next.checked_sub(ready as usize) {
                let at = running.swap_remove(ends);
                table.passed(at, (), Ran::Finished).unwrap();
                table.ended(at, freed(), drop).unwrap();
                ended.insert(at);
                continue;
            }
            let at = table.ready()[next];
            let may_open = !waits.tasks.contains(&at) || ended.contains(&0) && ended.contains(&1);
            let has_opened = table.start(ReadyPlace(next)).unwrap().is_some();
            assert_eq!(has_opened, may_open, "task {at} after {ended:?}");
            if has_opened {
                running.push(at);
            }
        }
        assert_eq!(ended.len(), TASKS, "seed {seed}");
    }
}

/// A completion that lands waits for a task that will apply it, and wakes it, so that none is
/// blocked with one waiting. A read that lands, or fails, for a finished task comes back; any other
/// completion for one, or one for a task not opened yet, which has asked for nothing, is a
/// scheduler bug and is not kept.
#[test]
fn a_completion_waits_only_for_a_task_that_will_apply_it() {
    let states = lives();
    let pool = Pool::new(budget(u64::MAX), vec![Floor::default(); states.len()]).unwrap();
    let mut table = Table::new(states.into(), None, Claims::new(&[]), pool);
    for (at, from) in states.into_iter().enumerate() {
        let asks = matches!(from, Life::Parked { .. } | Life::Running { .. });
        let finished = matches!(from, Life::Ending | Life::Ended(()));
        let bad = |asked| BadTransition { from, asked };
        let refusal = || Completion::Grown(Grant::Refused);
        let queued = table.queued();
        match table.landed(at, read()) {
            Ok(Landed::Waits) => assert!(asks, "{from:?}"),
            Ok(Landed::Late(_)) => assert!(finished, "{from:?}"),
            Err(error) => assert_eq!((error, asks || finished), (bad(Asked::Land), false)),
        }
        // Late, a failure is no more than a read is.
        let failed = Completion::Failed("gone".into());
        assert_eq!(
            matches!(table.landed(at, failed), Ok(Landed::Late(_))),
            finished
        );
        match table.landed(at, refusal()) {
            Ok(landed) => assert!(asks && matches!(landed, Landed::Waits)),
            Err(error) => assert_eq!((error, asks), (bad(Asked::Land), false)),
        }
        assert_ne!(table.slots()[at], BLOCKED);
        assert_eq!(table.queued() - queued, usize::from(from == BLOCKED));
        assert_eq!(
            table.completions(at).len(),
            3 * usize::from(asks),
            "{from:?}"
        );
    }
}
