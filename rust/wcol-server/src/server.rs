//! Queries over HTTP:
//!
//! - `POST /query`: the body is the SQL, the answer its JSON, and `server-timing` where its time
//!   went. A failure is `{"error": why}`: 400 where the same query would fail again, 503 where it
//!   may not, 500 for a fault of the engine.
//! - `GET /health`: `ok`, once queries are answered.
//! - `GET /status`: how current each table is, and what was read.
//!
//! A bounded number of queries run at once, each within its own share of the memory, in the order
//! they came. Of heavy ones, which scan much, only half as many run at once, and in the
//! background, so that others always have a turn to wait for and cores to run on. One that waits too
//! long for its turn is answered 503, so that a crowd is told to come back rather than all being
//! slow. There is no authentication: a proxy's job.

use std::io::Read;
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_http::{Connections, Method, Reply, Request};

use crate::background;
use crate::lake::{Answer, Lake, Limits, Table};
use crate::turns::{Turn, Turns};
use crate::versions::Versions;

/// Each has a thread, and at most one query that runs or waits.
const CONNECTIONS: Connections = Connections {
    most: 256,
    idle: Some(Duration::from_secs(60)),
};
const SQL_BYTES: u64 = 1 << 20;
/// How often the store's connections are used, that it may not close them. R2 leaves an idle one
/// open for over 240 s.
const RECONNECT: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// Queries that run at once.
    pub at_once: usize,
    /// Each one's.
    pub limits: Limits,
    pub workers: usize,
    /// Bytes scanned past which a query is a heavy one, of which half as many run at once.
    pub heavy: u64,
    /// How long a query waits for its turn.
    pub wait: Duration,
    /// How often the catalog is asked for the tables' versions.
    pub refresh: Duration,
    /// How long after it last answered they still are read.
    pub stale: Duration,
}

pub struct Server {
    lake: Lake,
    versions: Versions,
    turns: Turns,
    /// The heavy queries' own, each taken before one of `turns`.
    heavy: Turns,
    settings: Settings,
}

enum Failed {
    /// No turn came in time.
    Crowded,
    Query(WcolError),
}

impl From<WcolError> for Failed {
    fn from(why: WcolError) -> Self {
        Self::Query(why)
    }
}

impl Server {
    /// Of `tables`, each of which is read once now, so that a mistake shows at the start.
    pub fn new(lake: Lake, tables: Vec<Table>, settings: Settings) -> WcolResult<Self> {
        let versions = Versions::of(&lake, tables, settings.stale)?;
        versions.connect(&lake);
        Ok(Self {
            versions,
            lake,
            turns: Turns::new(settings.at_once),
            heavy: Turns::new(settings.at_once.div_ceil(2)),
            settings,
        })
    }

    /// Answer `listener`'s connections, for as long as the process lives.
    pub fn serve(self, listener: TcpListener) {
        let server = Arc::new(self);
        let refreshing = Arc::clone(&server);
        thread::spawn(move || {
            let mut connected = Instant::now();
            loop {
                thread::sleep(refreshing.settings.refresh);
                // Each table keeps its own failure, for its queries and `/status`.
                let _ = refreshing.versions.refresh(&refreshing.lake);
                if connected.elapsed() >= RECONNECT {
                    refreshing.versions.connect(&refreshing.lake);
                    connected = Instant::now();
                }
            }
        });
        wcol_http::serve(&listener, CONNECTIONS, move |request| {
            server.handle(request)
        });
    }

    fn handle(&self, request: Request<'_>) -> Reply {
        let path = request.target.split('?').next().unwrap_or_default();
        match (request.method, path) {
            (Method::Post, "/query") => self.query(request.body),
            (Method::Get, "/health") => Reply::Text(200, "ok".into()),
            (Method::Get, "/status") => self.status(),
            _ => failed(404, "POST /query, GET /health or GET /status"),
        }
    }

    fn query(&self, body: &mut dyn Read) -> Reply {
        let mut sql = String::new();
        if let Err(why) = body.take(SQL_BYTES + 1).read_to_string(&mut sql) {
            return failed(400, &format!("the query: {why}"));
        }
        if sql.len() as u64 > SQL_BYTES {
            return failed(413, "the query is over 1 MiB");
        }
        match self.answer(&sql) {
            Ok((waited, answer)) => {
                let timing = server_timing(waited, &answer);
                Reply::Json(200, vec![("server-timing", timing)], answer.json)
            }
            Err(Failed::Crowded) => {
                let why = error("too many queries at once");
                Reply::Json(503, vec![("retry-after", "1".into())], why)
            }
            Err(Failed::Query(why)) => failed(status_of(&why), why.as_str()),
        }
    }

    /// The answer to `sql`, and how long it waited for its turns.
    fn answer(&self, sql: &str) -> Result<(Duration, Answer), Failed> {
        let mut waited = Duration::ZERO;
        let turn = self.turn(&self.turns, &mut waited)?;
        // Its version is chosen now, not when it came.
        let versions = self.versions.named_in(sql)?;
        let planned = self.lake.plan(&versions, sql, self.settings.limits)?;
        let workers = self.settings.workers;
        if planned.scanned() <= self.settings.heavy {
            return Ok((waited, planned.run(workers)?));
        }
        // Never hold a turn while waiting for a heavy one's: others could run in it.
        drop(turn);
        let _heavy = self.turn(&self.heavy, &mut waited)?;
        let _turn = self.turn(&self.turns, &mut waited)?;
        let ran = background::run(|| planned.run(background::workers(workers)));
        let answer = ran.map_err(|why| {
            let why = format!("run a heavy query at a low priority: {why}");
            WcolError::new(ErrorClass::Retryable, why)
        })??;
        Ok((waited, answer))
    }

    /// One of `turns`, for a query that has `waited` so long already.
    fn turn<'a>(&self, turns: &'a Turns, waited: &mut Duration) -> Result<Turn<'a>, Failed> {
        let asked = Instant::now();
        let turn = turns.wait_for(self.settings.wait.saturating_sub(*waited));
        *waited += asked.elapsed();
        turn.ok_or(Failed::Crowded)
    }

    fn status(&self) -> Reply {
        let tables: serde_json::Map<_, _> = (self.versions.status())
            .map(|status| {
                let age = status.age.map(|age| age.as_secs_f64());
                let failed = status.failed.as_ref().map(WcolError::as_str);
                (status.table.into(), json!({ "age": age, "error": failed }))
            })
            .collect();
        let (blocks, s3) = (self.lake.blocks.usage(), self.lake.s3.usage());
        let status = json!({
            "tables": tables,
            "waiting": self.turns.waiting() + self.heavy.waiting(),
            "cache": { "hits": blocks.hits, "unwritten": blocks.unwritten },
            "s3": { "requests": s3.requests, "bytes": s3.bytes },
        });
        Reply::Json(200, Vec::new(), status.to_string())
    }
}

fn status_of(why: &WcolError) -> u16 {
    match why.class() {
        ErrorClass::BadInput | ErrorClass::Refused => 400,
        ErrorClass::Retryable => 503,
        ErrorClass::Bug => 500,
    }
}

fn error(why: &str) -> String {
    json!({ "error": why }).to_string()
}

fn failed(code: u16, why: &str) -> Reply {
    Reply::Json(code, Vec::new(), error(why))
}

fn server_timing(waited: Duration, answer: &Answer) -> String {
    let times = answer.times;
    let parts = [
        ("wait", waited),
        ("metadata", times.metadata),
        ("footers", times.footers),
        ("plan", times.plan),
        ("run", times.run),
    ];
    let part =
        |(name, time): (&str, Duration)| format!("{name};dur={:.1}", time.as_secs_f64() * 1000.0);
    parts.map(part).join(", ")
}
