use super::*;

const ALL: [Run; 5] = [
    Run::Idle,
    Run::Queued,
    Run::Running,
    Run::Notified,
    Run::Finished,
];

#[derive(Clone, Copy, Debug)]
enum Event {
    /// Work arrives for the task.
    Wake,
    /// The executor takes it from the ready queue.
    Start,
    /// The task it runs is blocked.
    Park,
    /// The task it runs is done.
    Finish,
}

/// One task under an executor that keeps the queue as `wake` and `park` say.
#[derive(Clone, Copy, Debug)]
struct Model {
    run: Run,
    queued: u32,
    /// Work that arrived after the task last started running, which no run has seen.
    unseen: bool,
    runs_after_finish: u32,
}

impl Model {
    const NEW: Self = Self {
        run: Run::Idle,
        queued: 0,
        unseen: false,
        runs_after_finish: 0,
    };

    /// The model after `event`, or `None` when an executor could not send it now.
    fn apply(mut self, event: Event) -> Option<Self> {
        match event {
            Event::Wake => {
                let (run, enqueue) = wake(self.run);
                self.queued += u32::from(enqueue == Enqueue::Yes);
                self.unseen = run != Run::Finished;
                self.run = run;
            }
            Event::Start => {
                if self.queued == 0 {
                    return None;
                }
                self.queued -= 1;
                if self.run == Run::Finished {
                    self.runs_after_finish += 1;
                }
                self.run = start(self.run).unwrap();
                self.unseen = false;
            }
            Event::Park => {
                if !matches!(self.run, Run::Running | Run::Notified) {
                    return None;
                }
                self.run = park(self.run).unwrap();
                if self.run == Run::Running {
                    // It runs again, and sees what woke it.
                    self.unseen = false;
                }
            }
            Event::Finish => {
                if !matches!(self.run, Run::Running | Run::Notified) {
                    return None;
                }
                self.run = finish(self.run).unwrap();
                self.unseen = false;
            }
        }
        Some(self)
    }

    fn check(&self, trace: &[Event]) {
        assert!(self.queued <= 1, "queued twice: {trace:?}");
        assert_eq!(
            self.queued == 1,
            self.run == Run::Queued,
            "queue and state disagree: {trace:?}"
        );
        assert!(
            !(self.run == Run::Idle && self.unseen),
            "a wakeup was lost: {trace:?}"
        );
        assert_eq!(self.runs_after_finish, 0, "ran after finishing: {trace:?}");
    }
}

/// Check every sequence of `depth` events an executor could send; the states seen.
fn explore(model: Model, trace: &mut Vec<Event>, depth: usize, seen: &mut Vec<Run>) {
    model.check(trace);
    if !seen.contains(&model.run) {
        seen.push(model.run);
    }
    if depth == 0 {
        return;
    }
    for event in [Event::Wake, Event::Start, Event::Park, Event::Finish] {
        if let Some(next) = model.apply(event) {
            trace.push(event);
            explore(next, trace, depth - 1, seen);
            trace.pop();
        }
    }
}

#[test]
fn no_sequence_of_events_queues_twice_loses_a_wakeup_or_runs_a_finished_task() {
    let mut seen = Vec::new();
    explore(Model::NEW, &mut Vec::new(), 10, &mut seen);
    assert_eq!(seen.len(), ALL.len(), "states reached: {seen:?}");
}

#[test]
fn wake_enqueues_only_an_idle_task() {
    for run in ALL {
        let (next, enqueue) = wake(run);
        assert_eq!(enqueue == Enqueue::Yes, run == Run::Idle, "{run:?}");
        let expected = match run {
            Run::Idle => Run::Queued,
            Run::Running => Run::Notified,
            other => other,
        };
        assert_eq!(next, expected);
    }
}

#[test]
fn only_a_queued_task_starts_and_only_a_running_one_parks_or_finishes() {
    for run in ALL {
        assert_eq!(start(run).is_ok(), run == Run::Queued, "start {run:?}");
        let running = matches!(run, Run::Running | Run::Notified);
        assert_eq!(park(run).is_ok(), running, "park {run:?}");
        assert_eq!(finish(run).is_ok(), running, "finish {run:?}");
    }
    assert_eq!(park(Run::Notified), Ok(Run::Running));
    assert_eq!(park(Run::Running), Ok(Run::Idle));
    assert_eq!(
        start(Run::Finished),
        Err(BadTransition {
            from: Run::Finished,
            to: "start"
        })
    );
}

/// A run with no ready task refuses the growths that wait once no task runs and no I/O is out,
/// and is stalled once no crossing end is held either.
#[test]
fn a_run_is_stalled_only_with_nothing_running_out_or_held() {
    let nothing = Outstanding {
        running: 0,
        io: 0,
        held: 0,
    };
    assert!(nothing.frees_no_memory() && nothing.wakes_no_task());
    let held = Outstanding { held: 1, ..nothing };
    assert!(held.frees_no_memory() && !held.wakes_no_task());
    for busy in [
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
    ] {
        assert!(!busy.frees_no_memory() && !busy.wakes_no_task(), "{busy:?}");
    }
}
