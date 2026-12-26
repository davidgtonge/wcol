//! Queries started through Athena's API and answered here, by the names their clients know them by:
//! what has come of each, and those that wait to hear.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use serde_json::Value;

use super::result_set::ResultSet;
use crate::stop::{Stop, Why};

/// Queries that run or wait at once.
const RUNNING: usize = 128;
/// Of those that ended, the most that are kept. The oldest go first.
const ENDED: usize = 10_000;

/// A query's request, as it came: read again when it is asked for, as what was read of it may take
/// many times its bytes.
#[derive(Clone)]
pub struct Asked(Arc<str>);

impl Asked {
    pub fn new(request: &str) -> Self {
        Self(request.into())
    }

    pub fn read(&self) -> Value {
        serde_json::from_str(&self.0).unwrap_or_default()
    }
}

#[derive(Clone)]
pub enum Outcome {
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
pub enum Phase {
    Running(Arc<Stop>),
    Ended { at: SystemTime, outcome: Outcome },
}

#[derive(Clone)]
pub struct Execution {
    /// What started it.
    pub asked: Asked,
    /// By which its client starts it once, however often it asks.
    token: Option<String>,
    pub started: SystemTime,
    pub phase: Phase,
}

pub enum Begun {
    New(Arc<Stop>),
    /// Its client asked before, under this name.
    Before(String),
    /// Its client asked for another query by the same token.
    Other,
    /// Too many run.
    Full,
}

pub struct Executions {
    all: Mutex<All>,
    changed: Condvar,
}

/// The queries, of which there is one for each name, each token and each place among those that ended.
struct All {
    named: HashMap<String, Execution>,
    /// The names of those that a client would start again by a token.
    tokens: HashMap<String, String>,
    /// Those that ended, oldest first.
    ended: VecDeque<String>,
    /// What those take, and the most that they may.
    ended_bytes: usize,
    most_bytes: usize,
}

impl Executions {
    /// Of which those that ended take at most `most_bytes`.
    pub fn new(most_bytes: usize) -> Self {
        Self {
            all: Mutex::new(All {
                named: HashMap::new(),
                tokens: HashMap::new(),
                ended: VecDeque::new(),
                ended_bytes: 0,
                most_bytes,
            }),
            changed: Condvar::new(),
        }
    }

    /// Name the query of `asked` `id`, unless `token` started one before.
    pub fn begin(&self, id: &str, asked: Asked, token: Option<&str>) -> Begun {
        self.lock().begin(id, asked, token)
    }

    /// `id`, once it ended or `most` has passed. `None` if it is none of these.
    pub fn wait(&self, id: &str, most: Duration) -> Option<Execution> {
        let runs = |all: &mut All| {
            let execution = all.named.get(id);
            execution.is_some_and(|execution| matches!(execution.phase, Phase::Running(_)))
        };
        let waited = self.changed.wait_timeout_while(self.lock(), most, runs);
        let (all, _) = waited.unwrap_or_else(PoisonError::into_inner);
        all.named.get(id).cloned()
    }

    /// Say what came of `id`: `false` if it was stopped first.
    pub fn end(&self, id: &str, outcome: Outcome) -> bool {
        let ended = self.lock().end(id, outcome).is_some();
        self.changed.notify_all();
        ended
    }

    /// Have `id` stop, if it runs.
    pub fn stop(&self, id: &str) {
        if let Some(stop) = self.lock().end(id, Outcome::Cancelled) {
            stop.set(Why::Cancelled);
        }
        self.changed.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, All> {
        self.all.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl All {
    fn begin(&mut self, id: &str, asked: Asked, token: Option<&str>) -> Begun {
        let before = token.and_then(|token| self.tokens.get(token));
        if let Some((name, before)) = before.and_then(|name| self.named.get_key_value(name)) {
            // A client may write the same request in another order.
            let same = before.asked.0 == asked.0 || before.asked.read() == asked.read();
            return match same {
                true => Begun::Before(name.clone()),
                false => Begun::Other,
            };
        }
        if self.named.len() - self.ended.len() >= RUNNING {
            return Begun::Full;
        }
        if let Some(token) = token {
            self.tokens.insert(token.into(), id.into());
        }
        let stop = Arc::new(Stop::default());
        let execution = Execution {
            asked,
            token: token.map(str::to_owned),
            started: SystemTime::now(),
            phase: Phase::Running(Arc::clone(&stop)),
        };
        self.named.insert(id.into(), execution);
        Begun::New(stop)
    }

    /// End `id` so, if it runs, and return what stops it.
    fn end(&mut self, id: &str, outcome: Outcome) -> Option<Arc<Stop>> {
        let execution = self.named.get_mut(id)?;
        let Phase::Running(stop) = &execution.phase else {
            return None;
        };
        let stop = Arc::clone(stop);
        // Nothing was started, so its client may ask again.
        if matches!(outcome, Outcome::Refused(..)) {
            if let Some(token) = execution.token.take() {
                self.tokens.remove(&token);
            }
        }
        let at = SystemTime::now();
        execution.phase = Phase::Ended { at, outcome };
        self.ended_bytes += execution.bytes();
        self.ended.push_back(id.into());
        while self.ended.len() > ENDED || self.ended_bytes > self.most_bytes {
            self.drop_oldest();
        }
        Some(stop)
    }

    fn drop_oldest(&mut self) {
        let oldest = self.ended.pop_front();
        if let Some(gone) = oldest.and_then(|id| self.named.remove(&id)) {
            self.ended_bytes -= gone.bytes();
            if let Some(token) = gone.token {
                self.tokens.remove(&token);
            }
        }
    }
}

impl Execution {
    /// What came of it, once it has ended.
    pub fn outcome(&self) -> Option<&Outcome> {
        match &self.phase {
            Phase::Running(_) => None,
            Phase::Ended { outcome, .. } => Some(outcome),
        }
    }

    /// What it takes, near enough.
    fn bytes(&self) -> usize {
        let came = match self.outcome() {
            Some(Outcome::Answered { rows, .. }) => rows.bytes(),
            _ => 0,
        };
        size_of::<Self>() + self.asked.0.len() + came
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::{Asked, Begun, Executions, Outcome, ENDED, RUNNING};
    use crate::stop::Why;

    const MOST: usize = 256 << 20;

    fn begin(all: &Executions, id: &str) -> Begun {
        all.begin(id, Asked::new("{}"), Some(id))
    }

    #[test]
    fn one_that_is_asked_for_again_is_the_same() {
        let all = Executions::new(MOST);
        let ask = |id, request| all.begin(id, Asked::new(request), Some("token"));
        assert!(matches!(ask("a", r#"{"a": 1, "b": 2}"#), Begun::New(_)));
        let again = ask("b", r#"{"b": 2, "a": 1}"#);
        assert!(matches!(again, Begun::Before(id) if id == "a"));
        assert!(matches!(ask("b", r#"{"a": 1}"#), Begun::Other));
        assert!(all.wait("b", Duration::ZERO).is_none());
    }

    #[test]
    fn one_that_was_not_started_may_be_asked_for_again() {
        let all = Executions::new(MOST);
        begin(&all, "a");
        assert!(all.end("a", Outcome::Refused(400, json!({}))));
        let again = all.begin("b", Asked::new("{}"), Some("a"));
        assert!(matches!(again, Begun::New(_)));
        // The first of them goes, and leaves the token to the second.
        all.lock().drop_oldest();
        let again = all.begin("c", Asked::new("{}"), Some("a"));
        assert!(matches!(again, Begun::Before(id) if id == "b"));
    }

    #[test]
    fn what_comes_of_one_that_was_stopped_is_not_heard() {
        let all = Executions::new(MOST);
        let Begun::New(stop) = begin(&all, "a") else {
            panic!("it is new")
        };
        all.stop("a");
        assert_eq!(stop.why(), Some(Why::Cancelled));
        assert!(!all.end("a", Outcome::Delegated("x".into())));
        let ended = all.wait("a", Duration::MAX).unwrap();
        assert!(matches!(ended.outcome(), Some(Outcome::Cancelled)));
    }

    #[test]
    fn so_many_run_and_so_many_are_kept() {
        let all = Executions::new(MOST);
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

    #[test]
    fn their_requests_count_among_what_is_kept() {
        let all = Executions::new(10_000);
        for id in ["a", "b", "c"] {
            all.begin(id, Asked::new(&"x".repeat(4000)), None);
            all.end(id, Outcome::Cancelled);
        }
        let kept = |id| all.wait(id, Duration::ZERO).is_some();
        assert_eq!([kept("a"), kept("b"), kept("c")], [false, true, true]);
        all.lock().drop_oldest();
        all.lock().drop_oldest();
        assert_eq!(all.lock().ended_bytes, 0);
    }
}
