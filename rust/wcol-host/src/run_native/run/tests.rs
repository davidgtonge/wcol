use super::*;

const BLOCKED: State = Life::Parked {
    task: (),
    queued: false,
};

fn all() -> [State; 8] {
    let unopened = |queued| Life::Unopened { task: (), queued };
    let parked = |queued| Life::Parked { task: (), queued };
    let running = |woken| Life::Running { woken };
    [
        unopened(true),
        unopened(false),
        parked(true),
        parked(false),
        running(false),
        running(true),
        Life::Ending,
        Life::Ended(()),
    ]
}

#[derive(Clone, Copy, Debug)]
enum Event {
    /// Work arrives for the task.
    Wake,
    /// The executor takes it from the ready queue.
    Start,
    /// The executor takes it from the ready queue, not open yet, and there is no room.
    TurnedAway,
    /// Memory came back, for a task that waits its turn.
    TryAgain,
    /// The pass it runs is over, and it is blocked.
    Blocked,
    /// The pass it runs is over, and it is done.
    Finished,
    /// It failed to open, or in its pass, and is put back.
    Failed(Taken<(), ()>),
    /// Its worker has freed it.
    Freed,
}

/// One task under an executor that keeps the queue as the transitions say.
#[derive(Clone, Copy)]
struct Model {
    life: State,
    queued: u32,
    /// Work that arrived after the task's pass began, which no pass has seen.
    unseen: bool,
    starts_after_finish: u32,
    /// The task failed, which ends the run: no task is taken again, as each worker asks first
    /// whether the run is over. Events come still, from those that run others.
    failed: bool,
}

impl Model {
    fn new() -> Self {
        Self {
            life: Life::Unopened {
                task: (),
                queued: true,
            },
            queued: 1,
            unseen: false,
            starts_after_finish: 0,
            failed: false,
        }
    }

    fn finished(&self) -> bool {
        matches!(self.life, Life::Ending | Life::Ended(()))
    }

    /// The model after `event`, or `None` when an executor could not send it now.
    fn apply(&self, event: Event) -> Option<Self> {
        let mut next = *self;
        let running = matches!(self.life, Life::Running { .. });
        match event {
            Event::Wake => {
                next.queued += u32::from(next.life.wake() == Enqueue::Yes);
                next.unseen = !next.finished();
            }
            Event::Start if self.queued > 0 && !self.failed => {
                next.queued -= 1;
                next.starts_after_finish += u32::from(self.finished());
                next.life.start().unwrap();
                next.unseen = false;
            }
            Event::TurnedAway
                if matches!(self.life, Life::Unopened { queued: true, .. }) && !self.failed =>
            {
                next.queued -= 1;
                next.life.turned_away().unwrap();
            }
            Event::TryAgain => {
                next.queued += u32::from(next.life.try_again() == Enqueue::Yes);
            }
            Event::Blocked if running => match next.life.passed((), false).unwrap() {
                // It runs again, and sees what woke it.
                Passed::Again(()) => next.unseen = false,
                Passed::Parked => {}
                Passed::End(()) => panic!("a blocked task ended"),
            },
            Event::Finished if running => {
                assert_eq!(next.life.passed((), true), Ok(Passed::End(())));
                next.unseen = false;
            }
            Event::Failed(task) if running => {
                next.life.failed(task).unwrap();
                next.failed = true;
            }
            Event::Freed if matches!(self.life, Life::Ending) => {
                next.life.ended(|| ()).unwrap();
            }
            Event::Start
            | Event::TurnedAway
            | Event::Blocked
            | Event::Finished
            | Event::Failed(_)
            | Event::Freed => return None,
        }
        Some(next)
    }

    fn check(&self, trace: &[Event]) {
        assert!(self.queued <= 1, "queued twice: {trace:?}");
        let says_queued = match self.life {
            Life::Unopened { queued, .. } | Life::Parked { queued, .. } => queued,
            Life::Running { .. } | Life::Ending | Life::Ended(()) => false,
        };
        assert_eq!(
            self.queued == 1,
            says_queued,
            "queue and state disagree: {trace:?}"
        );
        let lost = self.life == BLOCKED && self.unseen && !self.failed;
        assert!(!lost, "a wakeup was lost: {trace:?}");
        assert_eq!(
            self.starts_after_finish, 0,
            "ran after finishing: {trace:?}"
        );
    }
}

/// Check every sequence of `depth` events an executor could send; the states seen.
fn explore(model: &Model, trace: &mut Vec<Event>, depth: usize, seen: &mut Vec<State>) {
    model.check(trace);
    if !seen.contains(&model.life) {
        seen.push(model.life);
    }
    if depth == 0 {
        return;
    }
    let events = [
        Event::Wake,
        Event::Start,
        Event::TurnedAway,
        Event::TryAgain,
        Event::Blocked,
        Event::Finished,
        Event::Failed(Taken::Unopened(())),
        Event::Failed(Taken::Open(())),
        Event::Freed,
    ];
    for event in events {
        if let Some(next) = model.apply(event) {
            trace.push(event);
            explore(&next, trace, depth - 1, seen);
            trace.pop();
        }
    }
}

#[test]
fn no_sequence_of_events_queues_twice_loses_a_wakeup_or_runs_a_finished_task() {
    let mut seen = Vec::new();
    explore(&Model::new(), &mut Vec::new(), 10, &mut seen);
    assert_eq!(seen.len(), all().len(), "states reached: {seen:?}");
}

/// What each state makes of every event, all 64 pairs: a pair the table in [`super`] leaves
/// empty is a scheduler bug, named by the state it found, which it leaves as it was.
#[test]
fn every_state_takes_the_events_the_table_allows_and_refuses_the_rest() {
    type Event = (Option<Asked>, fn(&mut State) -> Result<(), BadTransition>);
    // A refusal gives the task back.
    fn pass(life: &mut State, finished: bool) -> Result<(), BadTransition> {
        let passed = life.passed((), finished);
        passed.map(drop).map_err(|(bad, ())| bad)
    }
    fn fail(life: &mut State, task: Taken<(), ()>) -> Result<(), BadTransition> {
        life.failed(task).map_err(|(bad, back)| {
            assert_eq!(back, task);
            bad
        })
    }
    let events: [Event; 8] = [
        (None, |life| {
            life.wake();
            Ok(())
        }),
        (Some(Asked::Start), |life| life.start().map(drop)),
        (Some(Asked::TurnAway), State::turned_away),
        (Some(Asked::Pass), |life| pass(life, false)),
        (Some(Asked::Pass), |life| pass(life, true)),
        (Some(Asked::Fail), |life| fail(life, Taken::Unopened(()))),
        (Some(Asked::Fail), |life| fail(life, Taken::Open(()))),
        (Some(Asked::End), |life| life.ended(|| ())),
    ];
    let [unopened, waits, queued, blocked, running, woken, ending, ended] = all();
    let no = None;
    // What each event above makes of the state, in the same order.
    let table = [
        (
            unopened,
            [
                Some(unopened),
                Some(running),
                Some(waits),
                no,
                no,
                no,
                no,
                no,
            ],
        ),
        (waits, [Some(waits), no, no, no, no, no, no, no]),
        (
            queued,
            [Some(queued), Some(running), no, no, no, no, no, no],
        ),
        (blocked, [Some(queued), no, no, no, no, no, no, no]),
        (
            running,
            [
                Some(woken),
                no,
                no,
                Some(blocked),
                Some(ending),
                Some(waits),
                Some(blocked),
                no,
            ],
        ),
        (
            woken,
            [
                Some(woken),
                no,
                no,
                Some(running),
                Some(ending),
                Some(waits),
                Some(blocked),
                no,
            ],
        ),
        (ending, [Some(ending), no, no, no, no, no, no, Some(ended)]),
        (ended, [Some(ended), no, no, no, no, no, no, no]),
    ];
    for (from, row) in table {
        for ((asked, event), next) in events.into_iter().zip(row) {
            let mut life = from;
            let done = event(&mut life);
            let expected = match next {
                Some(next) => (Ok(()), next),
                None => {
                    let asked = asked.expect("a wake is always taken");
                    (Err(BadTransition { from, asked }), from)
                }
            };
            assert_eq!((done, life), expected, "{from:?}: {asked:?}");
        }
    }
}

/// Memory that comes back queues a task that waits its turn to open, and no other: one on the
/// queue already is not put there twice.
#[test]
fn only_a_task_that_waits_its_turn_is_tried_again() {
    let unopened = |queued| Life::Unopened { task: (), queued };
    for life in all() {
        let mut after = life;
        let tried = after.try_again() == Enqueue::Yes;
        let waits = life == unopened(false);
        assert_eq!(tried, waits, "{life:?}");
        assert_eq!(after, if waits { unopened(true) } else { life });
    }
}

/// Only a wake of a blocked task enqueues it, and what a pass's end asks of its worker is as
/// the task was woken or finished.
#[test]
fn a_wake_enqueues_only_a_blocked_task_and_one_woken_as_it_runs_runs_again() {
    for mut life in all() {
        let enqueues = life == BLOCKED;
        assert_eq!(life.wake() == Enqueue::Yes, enqueues, "{life:?}");
    }
    let passed = |woken, finished| {
        let mut life: State = Life::Running { woken };
        life.passed((), finished).unwrap()
    };
    assert_eq!(passed(false, false), Passed::Parked);
    assert_eq!(passed(true, false), Passed::Again(()));
    assert_eq!(passed(false, true), Passed::End(()));
    assert_eq!(passed(true, true), Passed::End(()));
}

/// A run with no ready task is done once no task is left. It waits while a task runs or I/O is
/// out; with neither, it refuses the growths that wait, as no memory comes back for them; and
/// with none of those it is stalled, unless a crossing end is held that may still wake a task.
#[test]
fn an_idle_run_is_done_waits_refuses_growths_or_is_stalled() {
    let nothing = Outstanding {
        running: 0,
        io: 0,
        held: 0,
    };
    let held = Outstanding { held: 1, ..nothing };
    let busy = [
        Outstanding {
            running: 1,
            ..nothing
        },
        Outstanding { io: 1, ..nothing },
        Outstanding {
            running: 1,
            io: 1,
            held: 1,
        },
    ];
    for growths_wait in [false, true] {
        for out in busy.into_iter().chain([nothing, held]) {
            assert_eq!(idle(0, growths_wait, out), Idle::Done, "{out:?}");
        }
        for out in busy {
            assert_eq!(idle(1, growths_wait, out), Idle::Wait, "{out:?}");
        }
    }
    assert_eq!(idle(1, true, nothing), Idle::RefuseGrowths);
    assert_eq!(idle(1, true, held), Idle::RefuseGrowths);
    assert_eq!(idle(1, false, held), Idle::Wait);
    assert_eq!(idle(1, false, nothing), Idle::Stalled);
}
