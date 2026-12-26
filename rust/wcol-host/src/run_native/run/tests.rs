use super::*;

/// A task's life with nothing in it.
type Bare = Life<(), (), ()>;

fn all() -> [Bare; 7] {
    let parked = |queued| Life::Parked { task: (), queued };
    let running = |woken| Life::Running { woken };
    [
        Life::Unopened(()),
        parked(true),
        parked(false),
        running(false),
        running(true),
        Life::Ending,
        Life::Ended { end: (), held: 0 },
    ]
}

#[derive(Clone, Copy, Debug)]
enum Event {
    /// Work arrives for the task.
    Wake,
    /// The executor takes it from the ready queue.
    Start,
    /// The pass it runs is over, and it is blocked.
    Blocked,
    /// The pass it runs is over, and it is done.
    Finished,
    /// Its worker has freed it.
    Freed,
}

/// One task under an executor that keeps the queue as the transitions say.
struct Model {
    life: Bare,
    queued: u32,
    /// Work that arrived after the task's pass began, which no pass has seen.
    unseen: bool,
    starts_after_finish: u32,
}

impl Model {
    fn new() -> Self {
        Self {
            life: Life::Unopened(()),
            queued: 1,
            unseen: false,
            starts_after_finish: 0,
        }
    }

    fn copy(&self) -> Self {
        let life = match self.life {
            Life::Unopened(()) => Life::Unopened(()),
            Life::Parked { task: (), queued } => Life::Parked { task: (), queued },
            Life::Running { woken } => Life::Running { woken },
            Life::Ending => Life::Ending,
            Life::Ended { end: (), held } => Life::Ended { end: (), held },
        };
        Self { life, ..*self }
    }

    /// The model after `event`, or `None` when an executor could not send it now.
    fn apply(&self, event: Event) -> Option<Self> {
        let mut next = self.copy();
        let running = matches!(self.life, Life::Running { .. });
        match event {
            Event::Wake => {
                next.queued += u32::from(wake(&mut next.life) == Enqueue::Yes);
                next.unseen = next.life.run() != Run::Finished;
            }
            Event::Start if self.queued > 0 => {
                next.queued -= 1;
                next.starts_after_finish += u32::from(self.life.run() == Run::Finished);
                start(&mut next.life).ok()?;
                next.unseen = false;
            }
            Event::Blocked if running => match passed(&mut next.life, false).unwrap() {
                // It runs again, and sees what woke it.
                Passed::Again => next.unseen = false,
                Passed::Park => park(&mut next.life, ()).unwrap(),
                Passed::End => panic!("a blocked task ended"),
            },
            Event::Finished if running => {
                assert_eq!(passed(&mut next.life, true), Ok(Passed::End));
                next.unseen = false;
            }
            Event::Freed if matches!(self.life, Life::Ending) => {
                ended(&mut next.life, (), 0).unwrap();
            }
            Event::Start | Event::Blocked | Event::Finished | Event::Freed => return None,
        }
        Some(next)
    }

    fn check(&self, trace: &[Event]) {
        let run = self.life.run();
        assert!(self.queued <= 1, "queued twice: {trace:?}");
        assert_eq!(
            self.queued == 1,
            run == Run::Queued,
            "queue and state disagree: {trace:?}"
        );
        assert!(
            !(run == Run::Idle && self.unseen),
            "a wakeup was lost: {trace:?}"
        );
        assert_eq!(
            self.starts_after_finish, 0,
            "ran after finishing: {trace:?}"
        );
    }
}

/// Check every sequence of `depth` events an executor could send; the states seen.
fn explore(model: &Model, trace: &mut Vec<Event>, depth: usize, seen: &mut Vec<String>) {
    model.check(trace);
    let state = format!(
        "{:?}",
        (std::mem::discriminant(&model.life), model.life.run())
    );
    if !seen.contains(&state) {
        seen.push(state);
    }
    if depth == 0 {
        return;
    }
    let events = [
        Event::Wake,
        Event::Start,
        Event::Blocked,
        Event::Finished,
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

#[test]
fn wake_enqueues_only_a_parked_task_not_queued_and_marks_a_running_one() {
    for mut life in all() {
        let before = life.run();
        let enqueue = wake(&mut life);
        assert_eq!(enqueue == Enqueue::Yes, before == Run::Idle, "{before:?}");
        let expected = match before {
            Run::Idle => Run::Queued,
            Run::Running => Run::Notified,
            other => other,
        };
        assert_eq!(life.run(), expected);
    }
}

/// Only a queued task starts, only a running one's pass ends, and only one whose pass finished
/// it ends: any other is a scheduler bug, named by the state it found, which it leaves alone.
#[test]
fn a_transition_its_state_does_not_allow_is_refused_and_changes_nothing() {
    for (at, mut life) in all().into_iter().enumerate() {
        let before = life.run();
        let running = matches!(before, Run::Running | Run::Notified);
        let ending = matches!(life, Life::Ending);
        let bad = |to| Err(BadTransition { from: before, to });
        if before != Run::Queued {
            assert_eq!(start(&mut life).map(drop), bad("start"), "{before:?}");
        }
        if !running {
            assert_eq!(passed(&mut life, false).map(drop), bad("park"));
            assert_eq!(passed(&mut life, true).map(drop), bad("finish"));
            assert_eq!(park(&mut life, ()), bad("park"), "{before:?}");
            assert_eq!(unopen(&mut life, ()), bad("open"), "{before:?}");
        }
        if !ending {
            assert_eq!(ended(&mut life, (), 0), bad("end"), "{before:?}");
        }
        let same = std::mem::discriminant(&life) == std::mem::discriminant(&all()[at]);
        assert!(same && life.run() == before, "{before:?} changed");
    }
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
