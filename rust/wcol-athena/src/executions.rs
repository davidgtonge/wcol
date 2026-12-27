//! Queries started through Athena's API and answered here, by the names their clients know them by:
//! what has come of each, and those that wait to hear.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use ring::digest::{digest, SHA256};
use serde_json::Value;
use wcol_data::error::WcolResult;
use wcol_remote::sign::hex;

use wcol_request::stop::{Stop, Why};

use crate::client::token;
use crate::request::Asked;
use crate::result_set::ResultSet;

/// Queries that run or wait at once.
const RUNNING: usize = 128;
/// Of those that ended, the most that are kept. The oldest go first.
const ENDED: usize = 10_000;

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

/// Athena's name for a query that it was to start, or the status and the body with which it did not.
pub type Started = Result<String, (u16, Value)>;

impl From<Started> for Outcome {
    fn from(started: Started) -> Self {
        match started {
            Ok(theirs) => Self::Delegated(theirs),
            Err((status, why)) => Self::Refused(status, why),
        }
    }
}

/// A query as it is now.
pub struct Execution {
    /// What started it.
    pub asked: Asked,
    pub started: SystemTime,
    /// When it ended, and what came of it.
    pub ended: Option<(SystemTime, Outcome)>,
}

pub enum Begun {
    New(Arc<Stop>),
    /// Its client asked before.
    Before,
    /// Its client asked for another query by the same token.
    Other,
    /// Too many run.
    Full,
}

pub struct Executions {
    all: Mutex<All>,
    changed: Condvar,
    /// Which makes the names of queries out of their tokens, so that nobody else can.
    secret: String,
}

/// The queries by their names, each of which is in one of the two.
struct All {
    running: HashMap<String, Running>,
    ended: HashMap<String, Ended>,
    /// Those that ever ended.
    count: u64,
    /// What those in `ended` take, and the most that they may.
    ended_bytes: usize,
    most_bytes: usize,
}

struct Running {
    asked: Asked,
    started: SystemTime,
    stop: Arc<Stop>,
}

struct Ended {
    asked: Asked,
    started: SystemTime,
    at: SystemTime,
    outcome: Outcome,
    /// How many ended before it.
    number: u64,
}

impl Executions {
    /// Of which those that ended take at most `most_bytes`.
    pub fn new(most_bytes: usize) -> WcolResult<Self> {
        Ok(Self {
            all: Mutex::new(All {
                running: HashMap::new(),
                ended: HashMap::new(),
                count: 0,
                ended_bytes: 0,
                most_bytes,
            }),
            changed: Condvar::new(),
            secret: token()?,
        })
    }

    /// The name of a query, written as Athena writes its own: always the same for one `token`, by
    /// which a client starts a query once, however often it asks.
    pub fn name(&self, token: Option<&str>) -> WcolResult<String> {
        let mut name = match token {
            Some(token) => {
                let of = format!("{} {token}", self.secret);
                hex(digest(&SHA256, of.as_bytes()).as_ref())
            }
            None => self::token()?,
        };
        name.truncate(32);
        for at in [20, 16, 12, 8] {
            name.insert(at, '-');
        }
        Ok(name)
    }

    /// Begin query `id` of `asked`, unless it was begun before.
    pub fn begin(&self, id: &str, asked: Asked) -> Begun {
        self.lock().begin(id, asked)
    }

    /// `id`, once it ended or `most` has passed. `None` if it is none of these.
    pub fn wait(&self, id: &str, most: Duration) -> Option<Execution> {
        let runs = |all: &mut All| all.running.contains_key(id);
        let waited = self.changed.wait_timeout_while(self.lock(), most, runs);
        let (all, _) = waited.unwrap_or_else(PoisonError::into_inner);
        all.get(id)
    }

    /// Say what came of `id`, which `stop` stops: `false` if it was stopped first.
    pub fn end(&self, id: &str, stop: &Stop, outcome: Outcome) -> bool {
        let mut all = self.lock();
        // Another may have its name by now, if it was stopped and is long forgotten.
        let own = (all.running.get(id)).is_some_and(|running| std::ptr::eq(&*running.stop, stop));
        if own {
            all.end(id, outcome);
        }
        drop(all);
        self.changed.notify_all();
        own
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
    fn get(&self, id: &str) -> Option<Execution> {
        if let Some(running) = self.running.get(id) {
            return Some(Execution {
                asked: running.asked.clone(),
                started: running.started,
                ended: None,
            });
        }
        self.ended.get(id).map(|ended| Execution {
            asked: ended.asked.clone(),
            started: ended.started,
            ended: Some((ended.at, ended.outcome.clone())),
        })
    }

    fn begin(&mut self, id: &str, asked: Asked) -> Begun {
        if let Some(before) = self.get(id) {
            if !before.asked.is_same(&asked) {
                return Begun::Other;
            }
            if !matches!(before.outcome(), Some(Outcome::Refused(..))) {
                return Begun::Before;
            }
        }
        if self.running.len() >= RUNNING {
            return Begun::Full;
        }
        // One that was refused started nothing, so its client may ask again.
        self.forget(id);
        let stop = Arc::new(Stop::default());
        let running = Running {
            asked,
            started: SystemTime::now(),
            stop: Arc::clone(&stop),
        };
        self.running.insert(id.into(), running);
        Begun::New(stop)
    }

    /// End `id` so, if it runs, and return what stops it.
    fn end(&mut self, id: &str, outcome: Outcome) -> Option<Arc<Stop>> {
        let (id, running) = self.running.remove_entry(id)?;
        let ended = Ended {
            asked: running.asked,
            started: running.started,
            at: SystemTime::now(),
            outcome,
            number: self.count,
        };
        self.count += 1;
        self.ended_bytes += ended.bytes();
        self.ended.insert(id, ended);
        while self.ended.len() > ENDED || self.ended_bytes > self.most_bytes {
            self.forget_oldest();
        }
        Some(running.stop)
    }

    fn forget_oldest(&mut self) {
        let oldest = self.ended.iter().min_by_key(|(_, ended)| ended.number);
        if let Some(id) = oldest.map(|(id, _)| id.clone()) {
            self.forget(&id);
        }
    }

    /// Forget `id`, if it has ended.
    fn forget(&mut self, id: &str) {
        if let Some(gone) = self.ended.remove(id) {
            self.ended_bytes -= gone.bytes();
        }
    }
}

impl Execution {
    /// What came of it, once it has ended.
    pub fn outcome(&self) -> Option<&Outcome> {
        self.ended.as_ref().map(|(_, outcome)| outcome)
    }
}

impl Ended {
    /// What it takes, near enough.
    fn bytes(&self) -> usize {
        let came = match &self.outcome {
            Outcome::Answered { rows, .. } => rows.bytes(),
            Outcome::Delegated(_) | Outcome::Refused(..) | Outcome::Cancelled => 0,
        };
        size_of::<Self>() + self.asked.bytes() + came
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;

    use super::{Asked, Begun, Executions, Outcome, ENDED, RUNNING};
    use wcol_request::stop::{Stop, Why};

    const MOST: usize = 256 << 20;

    fn asked(sql: &str) -> Asked {
        Asked::read(&json!({ "QueryString": sql }).to_string()).unwrap()
    }

    fn new(all: &Executions, id: &str, sql: &str) -> Arc<Stop> {
        match all.begin(id, asked(sql)) {
            Begun::New(stop) => stop,
            _ => panic!("{id} is not new"),
        }
    }

    fn end(all: &Executions, id: &str, outcome: Outcome) {
        let stop = new(all, id, "");
        assert!(all.end(id, &stop, outcome), "{id}");
    }

    #[test]
    fn a_name_is_its_tokens() {
        let all = Executions::new(MOST).unwrap();
        let name = |of| all.name(of).unwrap();
        assert_eq!(name(Some("a")), name(Some("a")));
        assert_ne!(name(Some("a")), name(Some("b")));
        assert_ne!(name(None), name(None));
        let elsewhere = Executions::new(MOST).unwrap();
        assert_ne!(name(Some("a")), elsewhere.name(Some("a")).unwrap());
        let parts: Vec<_> = name(None).split('-').map(str::len).collect();
        assert_eq!(parts, [8, 4, 4, 4, 12]);
    }

    #[test]
    fn one_that_is_asked_for_again_is_the_same() {
        let all = Executions::new(MOST).unwrap();
        let ask = |request| all.begin("a", Asked::read(request).unwrap());
        assert!(matches!(
            ask(r#"{"QueryString": "1", "b": 2}"#),
            Begun::New(_)
        ));
        assert!(matches!(
            ask(r#"{"b": 2, "QueryString": "1"}"#),
            Begun::Before
        ));
        assert!(matches!(ask(r#"{"QueryString": "1"}"#), Begun::Other));
    }

    #[test]
    fn one_that_was_not_started_may_be_asked_for_again() {
        let all = Executions::new(MOST).unwrap();
        end(&all, "a", Outcome::Refused(400, json!({})));
        end(&all, "a", Outcome::Cancelled);
        assert_eq!(all.lock().ended.len(), 1);
        assert!(matches!(all.begin("a", asked("")), Begun::Before));
    }

    #[test]
    fn what_comes_of_one_that_was_stopped_is_not_heard() {
        let all = Executions::new(MOST).unwrap();
        let stop = new(&all, "a", "");
        all.stop("a");
        assert_eq!(stop.why(), Some(Why::Cancelled));
        assert!(!all.end("a", &stop, Outcome::Delegated("x".into())));
        let ended = all.wait("a", Duration::MAX).unwrap();
        assert!(matches!(ended.outcome(), Some(Outcome::Cancelled)));
        // Nor of one that has its name since.
        all.lock().forget_oldest();
        new(&all, "a", "");
        assert!(!all.end("a", &stop, Outcome::Delegated("x".into())));
    }

    #[test]
    fn so_many_run_and_so_many_are_kept() {
        let all = Executions::new(MOST).unwrap();
        let stops: Vec<_> = (0..RUNNING)
            .map(|id| new(&all, &id.to_string(), ""))
            .collect();
        assert!(matches!(all.begin("more", asked("")), Begun::Full));
        for (id, stop) in stops.iter().enumerate() {
            assert!(all.end(&id.to_string(), stop, Outcome::Cancelled));
        }
        for id in RUNNING..ENDED + RUNNING {
            end(&all, &id.to_string(), Outcome::Cancelled);
        }
        let kept = |id: usize| all.wait(&id.to_string(), Duration::ZERO).is_some();
        assert!(!kept(0) && !kept(RUNNING - 1) && kept(RUNNING));
    }

    #[test]
    fn their_requests_count_among_what_is_kept() {
        let all = Executions::new(10_000).unwrap();
        for id in ["a", "b", "c"] {
            let stop = new(&all, id, &"x".repeat(2000));
            all.end(id, &stop, Outcome::Cancelled);
        }
        let kept = |id| all.wait(id, Duration::ZERO).is_some();
        assert_eq!([kept("a"), kept("b"), kept("c")], [false, true, true]);
        all.lock().forget_oldest();
        all.lock().forget_oldest();
        assert_eq!(all.lock().ended_bytes, 0);
    }
}
