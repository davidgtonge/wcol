//! What Athena is handed, and how much went where.

use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::iceberg_table::tables_alone;
use wcol_remote::s3::S3;
use wcol_remote::turns::Turns;

use crate::client::{Athena, CATALOG};
use crate::executions::Executions;
use crate::output::Workgroups;

/// Queries that wait for Athena at once. Each holds a connection, of which half are left for those
/// answered here.
const DELEGATED: usize = 128;
/// The most of a reason that a header gives.
const REASON_CHARS: usize = 200;

/// Athena, and what has gone there.
pub struct Beside {
    pub(crate) athena: Athena,
    /// Where answers are written, as Athena writes them.
    pub(crate) s3: Arc<S3>,
    pub(crate) workgroups: Workgroups,
    /// Started through its API.
    pub(crate) executions: Executions,
    /// How long a request to start a query, or after one that runs, waits for its end.
    pub(crate) hold: Duration,
    turns: Turns,
    /// Queries answered here.
    kept: AtomicU64,
    pub(crate) delegated: AtomicU64,
    /// Bytes Athena scanned for those.
    scanned: AtomicU64,
}

/// What came of a query that Athena was handed.
pub struct Handed {
    /// Where it was answered and why, for the reply's headers.
    pub headers: Vec<(&'static str, String)>,
    /// `None` where too many wait for Athena already.
    pub answer: Option<WcolResult<String>>,
}

impl Beside {
    /// A request of Athena's API to start a query, or after one that runs, waits for its end as
    /// long as `hold`.
    pub fn new(athena: Athena, s3: Arc<S3>, hold: Duration) -> Self {
        Self {
            athena,
            s3,
            workgroups: Workgroups::default(),
            executions: Executions::default(),
            hold,
            turns: Turns::new(DELEGATED),
            kept: AtomicU64::new(0),
            delegated: AtomicU64::new(0),
            scanned: AtomicU64::new(0),
        }
    }

    /// `sql` with each table that it names in Athena's database named alone.
    pub fn alone<'a>(&self, sql: &'a str) -> WcolResult<Cow<'a, str>> {
        tables_alone(sql, &[CATALOG, &self.athena.database])
    }

    /// Count a query as answered here.
    pub fn count_kept(&self) {
        self.kept.fetch_add(1, Ordering::Relaxed);
    }

    /// Athena's answer to `sql`, which was not answered here, for `why`.
    pub fn delegate(&self, sql: &str, row_cap: u32, why: &WcolError) -> Handed {
        show_fault(why);
        let mut headers = vec![
            ("x-wcol-engine", "athena".into()),
            ("x-wcol-reason", header_text(why.as_str())),
        ];
        let Some(_turn) = self.turns.wait_for(Duration::ZERO) else {
            return Handed {
                headers,
                answer: None,
            };
        };
        self.delegated.fetch_add(1, Ordering::Relaxed);
        let answer = self.athena.run(sql, row_cap).map(|answer| {
            self.scanned.fetch_add(answer.scanned, Ordering::Relaxed);
            headers.push(("x-wcol-athena-query", header_text(&answer.id)));
            headers.push(("x-wcol-athena-scanned", answer.scanned.to_string()));
            answer.json
        });
        Handed {
            headers,
            answer: Some(answer),
        }
    }

    /// How many queries went where.
    pub fn status(&self) -> Value {
        let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
        json!({
            "wcol": count(&self.kept),
            "athena": count(&self.delegated),
            "athena_scanned": count(&self.scanned),
        })
    }
}

/// Print a fault of the engine, which Athena's answer would hide.
pub fn show_fault(why: &WcolError) {
    if why.class() == ErrorClass::Bug {
        eprintln!("a fault of the engine: {}", why.as_str());
    }
}

/// `text` as a header may give it.
pub fn header_text(text: &str) -> String {
    let safe = |c: char| match c.is_ascii_graphic() || c == ' ' {
        true => c,
        false => '?',
    };
    text.chars().take(REASON_CHARS).map(safe).collect()
}
