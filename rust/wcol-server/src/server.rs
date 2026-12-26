//! Queries over HTTP:
//!
//! - `POST /query`: the body is the SQL, the answer its JSON, and `server-timing` where its time
//!   went. A failure is `{"error": why}`: 400 where the same query would fail again, 503 where it
//!   may not, 500 for a fault of the engine.
//! - `POST /`: Athena's API, where there is an Athena beside it.
//! - `GET /health`: `ok`, once queries are answered.
//! - `GET /status`: how current each table is, and what was read.
//!
//! A bounded number of queries run at once, each within its own share of the memory, in the order
//! they came. Of heavy ones, which scan much, only half as many run at once, and in the
//! background, so that others always have a turn to wait for and cores to run on. One that waits too
//! long for its turn is answered 503, so that a crowd is told to come back rather than all being
//! slow. There is no authentication: a proxy's job.
//!
//! With an Athena beside it (`wcol-athena`), every query that is not answered here goes
//! there: one that the engine refuses or fails, that comes when no turn is free, or that Athena may
//! read otherwise, whose SQL is Trino's. So does what is no query, a write among them.
//! `x-wcol-engine` says which of the two answered, and `x-wcol-reason` why it was not this one.

use std::borrow::Cow;
use std::io::Read;
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use wcol_athena::{Athena, Beside, Here};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_http::{Connections, Method, Reply, Request};
use wcol_plan::plan::job::{Dialect, Sql};
use wcol_remote::turns::{Turn, Turns};

use crate::background;
use crate::engine::{Answer, Engine, Limits};
use crate::tables::Table;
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
    /// Whose SQL the queries are.
    pub dialect: Dialect,
    /// Queries that run at once.
    pub at_once: usize,
    /// Each one's.
    pub limits: Limits,
    /// Bytes scanned past which a query is a heavy one, of which half as many run at once.
    pub heavy: u64,
    /// How long a query waits for its turn.
    pub wait: Duration,
    /// How long a request of Athena's API to start a query, or after one that runs, waits for its
    /// end. Clients ask only every second or so, and hear at once of one that has ended by then.
    pub hold: Duration,
    /// How often the catalog is asked for the tables' versions.
    pub refresh: Duration,
    /// How long after it last answered they still are read.
    pub stale: Duration,
}

/// Which tables' queries are answered here.
pub enum Tables {
    /// These, each of which is read once at the start, so that a mistake shows then.
    Named(Vec<Table>),
    /// Any of Athena's database, from the first query of one on: that goes to Athena.
    Learned,
}

pub struct Server {
    engine: Engine,
    versions: Versions,
    /// When the store's connections were opened, if they were at the start.
    connected: Option<Instant>,
    turns: Turns,
    /// The heavy queries' own, each taken before one of `turns`.
    heavy: Turns,
    settings: Settings,
    athena: Option<Arc<Beside>>,
}

enum Failed {
    /// No turn came in time.
    Crowded,
    Query(WcolError),
}

impl From<Failed> for WcolError {
    fn from(failed: Failed) -> Self {
        match failed {
            Failed::Crowded => Self::new(ErrorClass::Retryable, "no turn was free"),
            Failed::Query(why) => why,
        }
    }
}

impl From<WcolError> for Failed {
    fn from(why: WcolError) -> Self {
        Self::Query(why)
    }
}

impl Server {
    /// Of `tables`. What it does not answer goes to `athena`, if there is one.
    pub fn new(
        engine: Engine,
        tables: Tables,
        settings: Settings,
        athena: Option<Athena>,
    ) -> WcolResult<Self> {
        if athena.is_some() && settings.dialect != Dialect::Trino {
            let why = "Athena answers Trino's SQL: the queries must be of it";
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
        let versions = match (tables, &athena) {
            (Tables::Named(tables), athena) => {
                if let Some(athena) = athena {
                    check_names(&tables, &athena.database)?;
                }
                Versions::of(&engine, tables, settings.stale)?
            }
            (Tables::Learned, Some(athena)) => {
                Versions::learned(athena.database.clone(), settings.stale)
            }
            (Tables::Learned, None) => {
                let why = "without Athena there is no first answer to learn a table by";
                return Err(WcolError::new(ErrorClass::BadInput, why));
            }
        };
        let connected = connect(&engine, &versions);
        let beside = |athena| {
            let s3 = Arc::clone(&engine.lake()?.s3);
            Ok::<_, WcolError>(Arc::new(Beside::new(athena, s3, settings.hold)))
        };
        Ok(Self {
            athena: athena.map(beside).transpose()?,
            versions,
            engine,
            connected,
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
            let mut connected = refreshing.connected;
            loop {
                thread::sleep(refreshing.settings.refresh);
                // Each table keeps its own failure, for its queries and `/status`.
                let _ = refreshing.versions.refresh(&refreshing.engine);
                if connected.is_none_or(|at| at.elapsed() >= RECONNECT) {
                    connected = connect(&refreshing.engine, &refreshing.versions);
                }
            }
        });
        wcol_http::serve(&listener, CONNECTIONS, move |request| {
            server.handle(request)
        });
    }

    fn handle(self: &Arc<Self>, request: Request<'_>) -> Reply {
        let path = request.target.split('?').next().unwrap_or_default();
        if let (Method::Post, "/", Some(beside)) = (request.method, path, &self.athena) {
            let target = request
                .header("x-amz-target")
                .unwrap_or_default()
                .to_owned();
            return match read(request.body) {
                Ok(body) => {
                    let here: Arc<dyn Here> = self.clone();
                    beside.api(here, &target, &body)
                }
                Err((status, why)) => failed(status, &why),
            };
        }
        match (request.method, path) {
            (Method::Post, "/query") => match read(request.body) {
                Ok(sql) => self.query(&sql),
                Err((status, why)) => failed(status, &why),
            },
            (Method::Get, "/health") => Reply::Text(200, "ok".into()),
            (Method::Get, "/status") => self.status(),
            _ => failed(404, "POST /query, GET /health or GET /status"),
        }
    }

    fn query(&self, sql: &str) -> Reply {
        let answered = self.answer(sql, &AtomicBool::new(false));
        match (answered, &self.athena) {
            (Ok((waited, answer)), beside) => {
                let mut headers = vec![("server-timing", server_timing(waited, &answer))];
                if let Some(beside) = beside {
                    beside.count_kept();
                    headers.push(("x-wcol-engine", "wcol".into()));
                }
                Reply::Json(200, headers, answer.json)
            }
            (Err(why), Some(beside)) => {
                let handed = beside.delegate(sql, self.settings.limits.row_cap, &why.into());
                match handed.answer {
                    Some(Ok(answer)) => Reply::Json(200, handed.headers, answer),
                    Some(Err(why)) => {
                        Reply::Json(status_of(&why), handed.headers, error(why.as_str()))
                    }
                    None => crowded(handed.headers),
                }
            }
            (Err(Failed::Crowded), None) => crowded(Vec::new()),
            (Err(Failed::Query(why)), None) => failed(status_of(&why), why.as_str()),
        }
    }

    /// The answer to `sql`, unless `stop` is set, and how long it waited for its turns.
    fn answer(&self, sql: &str, stop: &AtomicBool) -> Result<(Duration, Answer), Failed> {
        let mut waited = Duration::ZERO;
        let turn = self.turn(&self.turns, &mut waited)?;
        let alone = match &self.athena {
            Some(beside) => beside.alone(sql)?,
            None => Cow::Borrowed(sql),
        };
        // Its version is chosen now, not when it came.
        let versions = self.versions.named_in(&alone)?;
        let sql = Sql {
            text: &alone,
            dialect: self.settings.dialect,
        };
        let planned = self.engine.plan(&versions, sql, self.settings.limits)?;
        let workers = self.settings.limits.workers;
        if planned.scanned() <= self.settings.heavy {
            return Ok((waited, planned.run(workers, stop)?));
        }
        // Never hold a turn while waiting for a heavy one's: others could run in it.
        drop(turn);
        let _heavy = self.turn(&self.heavy, &mut waited)?;
        let _turn = self.turn(&self.turns, &mut waited)?;
        let ran = background::run(|| planned.run(background::workers(workers), stop));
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
        let tables: serde_json::Map<_, _> = (self.versions.status().into_iter())
            .map(|status| {
                let age = status.age.map(|age| age.as_secs_f64());
                let failed = status.failed.as_ref().map(WcolError::as_str);
                (status.table, json!({ "age": age, "error": failed }))
            })
            .collect();
        let mut status = json!({
            "tables": tables,
            "waiting": self.turns.waiting() + self.heavy.waiting(),
        });
        if let Some(remote) = &self.engine.remote {
            let (blocks, asked) = (remote.blocks.usage(), remote.usage());
            status["cache"] = json!({ "hits": blocks.hits, "unwritten": blocks.unwritten });
            status["fetched"] = json!({
                "requests": asked.requests, "bytes": asked.bytes, "repeats": asked.repeats,
            });
        }
        if let Some(beside) = &self.athena {
            status["answered"] = beside.status();
        }
        Reply::Json(200, Vec::new(), status.to_string())
    }
}

impl Here for Server {
    fn answer(&self, sql: &str, stop: &AtomicBool) -> WcolResult<wcol_athena::Answer> {
        let (_, Answer { json, types, .. }) = Server::answer(self, sql, stop)?;
        Ok(wcol_athena::Answer { json, types })
    }
}

/// That the SQL's names are the same tables' in Athena's `database`.
fn check_names(tables: &[Table], database: &str) -> WcolResult<()> {
    for table in tables {
        let Table::Iceberg { name, of: iceberg } = table else {
            let why = format!("table {} is of files: Athena has none such", table.name());
            return Err(WcolError::new(ErrorClass::BadInput, why));
        };
        if iceberg.namespace != [database] || iceberg.table != *name {
            let why = format!(
                "table {name} is {}.{} in the catalog: Athena would read {database}.{name}",
                iceberg.namespace.join("."),
                iceberg.table,
            );
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
    }
    Ok(())
}

/// Open the connections to the store ahead of the queries, and say when, if there is one and it is
/// known where to.
fn connect(engine: &Engine, versions: &Versions) -> Option<Instant> {
    let remote = engine.remote.as_ref()?;
    versions.connect(remote).then(Instant::now)
}

/// A request's body, or the status and the reason that it is not read.
fn read(body: &mut dyn Read) -> Result<String, (u16, String)> {
    let mut text = String::new();
    if let Err(why) = body.take(SQL_BYTES + 1).read_to_string(&mut text) {
        return Err((400, format!("the query: {why}")));
    }
    match text.len() as u64 > SQL_BYTES {
        true => Err((413, "the query is over 1 MiB".into())),
        false => Ok(text),
    }
}

fn crowded(mut headers: Vec<(&'static str, String)>) -> Reply {
    headers.push(("retry-after", "1".into()));
    Reply::Json(503, headers, error("too many queries at once"))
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
