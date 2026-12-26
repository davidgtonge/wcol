//! Queries started through Athena's API and answered here, by the names their clients know them by:
//! what has come of each, and those that wait to hear.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use serde_json::Value;

use super::result_set::ResultSet;

/// Queries that run or wait at once.
const RUNNING: usize = 128;
/// Of those that ended, the most that are kept, and the most bytes of their rows. The oldest go
/// first.
const ENDED: usize = 10_000;
const ENDED_BYTES: usize = 256 << 20;
/// The most bytes of one's rows.
pub const ROWS_BYTES: usize = ENDED_BYTES / 4;

#[derive(Clone)]
pub enum Outcome {
    Running,
    Answered {
        rows: Arc<ResultSet>,
        /// The file they were left in.
        output: Option<String>,
    },
    /// Athena runs it, under this name.
    Delegated(String),
    /// Athena would not start it, and said so with this status.
    Refused(u16, Value),
    Cancelled,
}

#[derive(Clone)]
pub struct Execution {
    /// What started it.
    pub request: Arc<Value>,
    pub started: SystemTime,
    pub ended: Option<SystemTime>,
    pub outcome: Outcome,
    /// Set to have it stop.
    pub stop: Arc<AtomicBool>,
}

pub enum Begun {
    New(Arc<AtomicBool>),
    /// Its client asked before, under this name.
    Before(String),
    /// Too many run.
    Full,
}

#[derive(Default)]
pub struct Executions {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    all: HashMap<String, Execution>,
    /// By the token of each one's request, if it had one.
    tokens: HashMap<String, String>,
    /// Those that ended, oldest first.
    ended: VecDeque<String>,
    ended_bytes: usize,
}

impl Executions {
    /// Name what `request` starts `id`, unless it was started before.
    pub fn begin(&self, id: &str, request: Arc<Value>) -> Begun {
        let mut state = self.lock();
        let token = token(&request);
        if let Some(before) = token.and_then(|token| state.tokens.get(token)) {
            return Begun::Before(before.clone());
        }
        if state.all.len() - state.ended.len() >= RUNNING {
            return Begun::Full;
        }
        if let Some(token) = token {
            state.tokens.insert(token.into(), id.into());
        }
        let stop = Arc::new(AtomicBool::new(false));
        let execution = Execution {
            request,
            started: SystemTime::now(),
            ended: None,
            outcome: Outcome::Running,
            stop: Arc::clone(&stop),
        };
        state.all.insert(id.into(), execution);
        Begun::New(stop)
    }

    /// `id`, once it ended or `most` has passed. `None` if it is none of these.
    pub fn wait(&self, id: &str, most: Duration) -> Option<Execution> {
        let runs = |state: &mut State| {
            let execution = state.all.get(id);
            execution.is_some_and(|execution| matches!(execution.outcome, Outcome::Running))
        };
        let waited = self.changed.wait_timeout_while(self.lock(), most, runs);
        let (state, _) = waited.unwrap_or_else(PoisonError::into_inner);
        state.all.get(id).cloned()
    }

    pub fn runs(&self, id: &str) -> bool {
        let execution = self.wait(id, Duration::ZERO);
        execution.is_some_and(|execution| matches!(execution.outcome, Outcome::Running))
    }

    /// Say what came of `id`: `false` if it was stopped first.
    pub fn end(&self, id: &str, outcome: Outcome) -> bool {
        let mut state = self.lock();
        let Some(execution) = state.all.get_mut(id) else {
            return false;
        };
        if !matches!(execution.outcome, Outcome::Running) {
            return false;
        }
        let bytes = rows_bytes(&outcome);
        execution.outcome = outcome;
        execution.ended = Some(SystemTime::now());
        state.ended.push_back(id.into());
        state.ended_bytes += bytes;
        while state.ended.len() > ENDED || state.ended_bytes > ENDED_BYTES {
            state.drop_oldest();
        }
        drop(state);
        self.changed.notify_all();
        true
    }

    /// Have `id` stop, if it runs.
    pub fn stop(&self, id: &str) {
        if self.end(id, Outcome::Cancelled) {
            if let Some(execution) = self.lock().all.get(id) {
                execution.stop.store(true, Ordering::Relaxed);
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn drop_oldest(&mut self) {
        let oldest = self.ended.pop_front();
        if let Some(gone) = oldest.and_then(|id| self.all.remove(&id)) {
            self.ended_bytes -= rows_bytes(&gone.outcome);
            if let Some(token) = token(&gone.request) {
                self.tokens.remove(token);
            }
        }
    }
}

fn token(request: &Value) -> Option<&str> {
    request["ClientRequestToken"].as_str()
}

fn rows_bytes(outcome: &Outcome) -> usize {
    match outcome {
        Outcome::Answered { rows, .. } => rows.bytes(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;

    use super::{Begun, Executions, Outcome, ENDED, RUNNING};

    fn begin(all: &Executions, id: &str) -> Begun {
        all.begin(id, Arc::new(json!({ "ClientRequestToken": id })))
    }

    #[test]
    fn one_that_is_asked_for_again_is_the_same() {
        let all = Executions::default();
        assert!(matches!(begin(&all, "a"), Begun::New(_)));
        let again = all.begin("b", Arc::new(json!({ "ClientRequestToken": "a" })));
        assert!(matches!(again, Begun::Before(id) if id == "a"));
        assert!(all.wait("b", Duration::ZERO).is_none());
    }

    #[test]
    fn what_comes_of_one_that_was_stopped_is_not_heard() {
        let all = Executions::default();
        let Begun::New(stop) = begin(&all, "a") else {
            panic!("it is new")
        };
        all.stop("a");
        assert!(stop.load(Ordering::Relaxed));
        assert!(!all.end("a", Outcome::Delegated("x".into())));
        let ended = all.wait("a", Duration::MAX).unwrap();
        assert!(matches!(ended.outcome, Outcome::Cancelled));
    }

    #[test]
    fn so_many_run_and_so_many_are_kept() {
        let all = Executions::default();
        for id in 0..RUNNING {
            assert!(matches!(begin(&all, &id.to_string()), Begun::New(_)));
        }
        assert!(matches!(begin(&all, "more"), Begun::Full));
        for id in 0..ENDED + RUNNING {
            let id = id.to_string();
            begin(&all, &id);
            assert!(all.end(&id, Outcome::Cancelled), "{id}");
        }
        let kept = |id: usize| all.wait(&id.to_string(), Duration::ZERO).is_some();
        assert!(!kept(0) && !kept(RUNNING - 1) && kept(RUNNING));
        assert_eq!(all.lock().tokens.len(), ENDED);
    }
}
