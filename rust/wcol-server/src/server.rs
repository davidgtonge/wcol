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
//! they came. Of heavy ones, which scan much, only half as many run at once, and in the background,
//! so that others always have a turn to wait for and cores to run on. One that waits too long for
//! its turn is answered 503, so that a crowd is told to come back rather than all being slow. One
//! stops at its time limit, or once its client has gone ([`stop`](wcol_request::stop)), and an
//! answer is held only while there is [`room`](wcol_request::room). There is no authentication: a
//! proxy's job. A web page is not heard, though ([`callers`](crate::callers)).
//!
//! With an Athena beside it (`wcol-athena`), every query that is not answered here goes
//! there: one that the engine refuses or fails, that comes when no turn is free, or that Athena may
//! read otherwise, whose SQL is Trino's. So does what is no query, a write among them. Not so one
//! whose answer is over the limit, or finds no room: Athena's would be held to the same.
//! `x-wcol-engine` says which of the two answered, and `x-wcol-reason` why it was not this one.

use std::cell::OnceCell;
use std::io::Read;
use std::net::TcpListener;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use wcol::native_job::clock;
use wcol_athena::{Athena, Beside, Here, Times};
use wcol_data::error::{ErrorClass, TooLarge, WcolError, WcolResult};
use wcol_http::{Connections, Method, Reply, Request};
use wcol_plan::plan::job::{Dialect, Sql};
use wcol_remote::turns::{Turn, Turns};
use wcol_request::room::{held, NoRoom, Room, Share};
use wcol_request::stop::{Stop, Watch, Why};
use wcol_tables::engine::Engine;
use wcol_tables::tables::Table;

use crate::background::Cores;
use crate::callers::Callers;
use crate::heavy_texts::HeavyTexts;
use crate::query::{Answer, Limits, Opened};
use crate::rest::Rest;
use crate::versions::Versions;

/// Each has a thread, and at most one query that runs or waits.
pub(crate) const CONNECTIONS: Connections = Connections {
    most: 256,
    idle: Some(Duration::from_secs(60)),
    request: Some(Duration::from_secs(30)),
    reply: Some(Duration::from_secs(300)),
    left: SQL_BYTES,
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
    /// How long each may work, `None` for as long as it takes.
    pub time: Option<Duration>,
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

/// Whose queries come here.
pub enum Mode {
    /// Of these tables, each of which is read once at the start, so that a mistake shows then.
    Alone(Vec<Table>),
    /// Athena's: it answers those that are not answered here.
    Beside(Box<Athena>, Tables),
}

/// Which of Athena's tables have their queries answered here.
pub enum Tables {
    /// These, read at the start.
    Named(Vec<Table>),
    /// Any of its database, from the first query of one on: that goes to Athena.
    Learned,
}

pub struct Server {
    engine: Engine,
    versions: Versions,
    /// When the store's connections were opened, if they were at the start: before it listens.
    connected: Option<Instant>,
    turns: Turns,
    /// The heavy queries' own, each taken before one of `turns`.
    heavy: Turns,
    /// The queries that wait for a heavy turn before they are planned.
    heavy_texts: HeavyTexts,
    rest: Rest,
    cores: Cores,
    room: Arc<Room>,
    settings: Settings,
    athena: Option<Arc<Beside>>,
}

/// A query's answer, and the room it has until it is sent.
struct Answered {
    answer: Answer,
    share: Share,
    /// How long the query waited for its turns.
    waited: Duration,
}

enum Failed {
    /// No turn came in time.
    Crowded,
    /// It ran, and there is no room for its answer while others are sent.
    Unheld,
    /// Its answer is over the limit of one.
    TooLarge(WcolError),
    Query(WcolError),
}

impl From<Failed> for WcolError {
    fn from(failed: Failed) -> Self {
        match failed {
            Failed::Crowded => Self::new(ErrorClass::Retryable, "no turn was free"),
            Failed::Unheld => NoRoom::Now.into(),
            Failed::TooLarge(why) | Failed::Query(why) => why,
        }
    }
}

impl From<WcolError> for Failed {
    fn from(why: WcolError) -> Self {
        Self::Query(why)
    }
}

impl From<NoRoom> for Failed {
    fn from(why: NoRoom) -> Self {
        match why {
            NoRoom::Now => Self::Unheld,
            NoRoom::Ever(most) => TooLarge(most).into(),
        }
    }
}

impl From<TooLarge> for Failed {
    fn from(why: TooLarge) -> Self {
        Self::TooLarge(why.into())
    }
}

impl Server {
    pub fn new(engine: Engine, mode: Mode, settings: Settings) -> WcolResult<Self> {
        let wrong = |why| WcolError::new(ErrorClass::BadInput, why);
        let room = Arc::new(Room::new(settings.limits.answer));
        let (versions, athena) = match mode {
            Mode::Alone(tables) => (Versions::of(&engine, tables, settings.stale)?, None),
            Mode::Beside(athena, tables) => {
                if settings.dialect != Dialect::Trino {
                    let why = "Athena answers Trino's SQL: the queries must be of it";
                    return Err(wrong(why));
                }
                let s3 = Arc::clone(&engine.lake()?.s3);
                let versions = match tables {
                    Tables::Named(tables) => {
                        check_names(&tables, &athena.database)?;
                        Versions::of(&engine, tables, settings.stale)?
                    }
                    Tables::Learned => Versions::learned(athena.database.clone(), settings.stale),
                };
                let times = Times {
                    hold: settings.hold,
                    work: settings.time,
                    room: settings.wait,
                };
                let beside = Beside::new(*athena, s3, Arc::clone(&room), times)?;
                (versions, Some(Arc::new(beside)))
            }
        };
        let cores = Cores::new().map_err(|why| {
            let why = format!("the processors that it may run on: {why}");
            WcolError::new(ErrorClass::Retryable, why)
        })?;
        let connected = connect(&engine, &versions);
        Ok(Self {
            athena,
            versions,
            engine,
            connected,
            turns: Turns::new(settings.at_once),
            heavy: Turns::new(settings.at_once.div_ceil(2)),
            heavy_texts: HeavyTexts::default(),
            rest: Rest::new(settings.limits.memory),
            cores,
            room,
            settings,
        })
    }

    /// Answer the connections of `callers` to `listener`, for as long as the process lives.
    pub fn serve(self, listener: TcpListener, callers: Callers) {
        let mut connected = self.connected;
        let server = Arc::new(self);
        let refreshing = Arc::clone(&server);
        thread::spawn(move || {
            (refreshing.versions).keep(&refreshing.engine, refreshing.settings.refresh);
        });
        // On its own, as a store that nothing is heard of holds it up.
        let connecting = Arc::clone(&server);
        thread::spawn(move || loop {
            thread::sleep(connecting.settings.refresh);
            if connected.is_none_or(|at| at.elapsed() >= RECONNECT) {
                connected = connect(&connecting.engine, &connecting.versions);
            }
        });
        let resting = Arc::clone(&server);
        thread::spawn(move || resting.rest.keep());
        wcol_http::serve(&listener, CONNECTIONS, move |request| {
            server.handle(&callers, request)
        });
    }

    fn handle(self: &Arc<Self>, callers: &Callers, request: Request<'_>) -> Reply {
        let path = request.target.split('?').next().unwrap_or_default();
        // For whoever watches the server, by whatever name: it tells nothing else.
        if (request.method, path) == (Method::Get, "/health") {
            return Reply::Text(200, "ok".into());
        }
        if let Err(why) = callers.check(request.header("host"), request.header("origin")) {
            return failed(403, &why);
        }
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
                Ok(sql) => self.query(&sql, request.is_gone),
                Err((status, why)) => failed(status, &why),
            },
            (Method::Get, "/status") => self.status(),
            _ => failed(404, "POST /query, GET /health or GET /status"),
        }
    }

    fn query(&self, sql: &str, is_gone: &(dyn Fn() -> bool + Sync)) -> Reply {
        let stop = Stop::default();
        let mut watch = Watch::new(&stop, self.settings.time, is_gone);
        // What a panic leaves is dropped with its query, or whole: turns, shares and locks.
        let answered = catch_unwind(AssertUnwindSafe(|| self.answer(sql, &mut watch)));
        let answered = answered.unwrap_or_else(|_| {
            let why = "a fault while the query ran";
            Err(WcolError::new(ErrorClass::Bug, why).into())
        });
        let why = match answered {
            Ok(answered) => {
                let mut headers = vec![("server-timing", server_timing(&answered))];
                if let Some(beside) = &self.athena {
                    beside.count_kept();
                    headers.push(("x-wcol-engine", "wcol".into()));
                }
                return Reply::Json(
                    200,
                    headers,
                    held(Box::new(answered.answer.json), answered.share),
                );
            }
            Err(why) => why,
        };
        match (why, &self.athena) {
            // Athena's answer would need the same room, under the same limit, and be paid for.
            (why @ (Failed::Unheld | Failed::TooLarge(_)), _) => refused(why.into()),
            // Nobody is there to read what Athena would be paid for.
            (why, Some(beside)) if stop.why() != Some(Why::Left) => {
                let most = self.settings.limits.row_cap;
                let handed = beside.delegate(sql, most, &why.into(), is_gone);
                match handed.answer {
                    Some(Ok(answer)) => Reply::Json(200, handed.headers, answer),
                    Some(Err(why)) => {
                        let why_not = Box::new(error(why.as_str()));
                        Reply::Json(status_of(&why), handed.headers, why_not)
                    }
                    None => crowded(handed.headers),
                }
            }
            (Failed::Crowded, _) => crowded(Vec::new()),
            (why @ Failed::Query(_), _) => refused(why.into()),
        }
    }

    /// The answer to `sql`, unless `watch` stops it.
    fn answer(&self, sql: &str, watch: &mut Watch<'_>) -> Result<Answered, Failed> {
        let mut waited = Duration::ZERO;
        let expected = match self.heavy_texts.has(sql) {
            true => Some(self.turn(&self.heavy, &mut waited, watch)?),
            false => None,
        };
        let turn = self.turn(&self.turns, &mut waited, watch)?;
        // One that is not known for a heavy one is a short one until it is planned.
        let short = expected.is_none().then(|| self.cores.short());
        let home = (self.athena.as_ref()).map_or(&[][..], |beside| &beside.home);
        let limits = self.settings.limits;
        // Out here, as what is planned borrows it.
        let opened = OnceCell::new();
        let planned = watch.over(|until| {
            // Its version is chosen now, not when it came.
            let versions = self.versions.named_in(sql, home)?;
            let sql = Sql {
                text: sql,
                dialect: self.settings.dialect,
                home,
                now: clock(),
                params: None,
            };
            let query = Opened::new(&self.engine, &versions, sql, limits, until)?;
            opened.get_or_init(|| query).plan()
        })?;
        if planned.scanned() <= self.settings.heavy {
            self.heavy_texts.remove(sql);
            drop(expected);
            let _short = short.unwrap_or_else(|| self.cores.short());
            let _running = self.rest.begin();
            let answer = watch.over(|until| planned.run(limits.workers, until))??;
            return self.with_room(answer, waited);
        }
        drop(short);
        self.heavy_texts.add(sql);
        let _turns = match expected {
            Some(heavy) => (heavy, turn),
            None => {
                // Never hold a turn while waiting for a heavy one's: others could run in it.
                drop(turn);
                let heavy = self.turn(&self.heavy, &mut waited, watch)?;
                (heavy, self.turn(&self.turns, &mut waited, watch)?)
            }
        };
        let _running = self.rest.begin();
        let _heavy = self.rest.begin_heavy();
        let answer = watch.over(|until| {
            let ran = (self.cores).run(limits.workers, |workers| planned.run(workers, until));
            ran.map_err(|why| {
                let why = format!("run a heavy query at a low priority: {why}");
                WcolError::new(ErrorClass::Retryable, why)
            })?
        })??;
        self.with_room(answer, waited)
    }

    /// `answer` if there is room for it, before its query gives up its turn.
    fn with_room(&self, answer: Answer, waited: Duration) -> Result<Answered, Failed> {
        let mut share = self.room.share();
        share.grow(answer.json.len() as u64, Duration::ZERO)?;
        Ok(Answered {
            answer,
            share,
            waited,
        })
    }

    /// One of `turns`, for a query that has `waited` so long already, unless `watch` stops it first.
    fn turn<'a>(
        &self,
        turns: &'a Turns,
        waited: &mut Duration,
        watch: &Watch<'_>,
    ) -> Result<Turn<'a>, Failed> {
        let asked = Instant::now();
        let most = self.settings.wait.saturating_sub(*waited);
        let turn = turns.wait_unless(most, || watch.is_over());
        *waited += asked.elapsed();
        watch.check()?;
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
            status["cache"] = json!({
                "hits": blocks.hits, "unwritten": blocks.unwritten, "unread": blocks.unread,
            });
            status["fetched"] = json!({
                "requests": asked.requests, "bytes": asked.bytes, "repeats": asked.repeats,
            });
        }
        if let Some(beside) = &self.athena {
            status["answered"] = beside.status();
        }
        Reply::Json(200, Vec::new(), Box::new(status.to_string()))
    }
}

impl Here for Server {
    fn answer(&self, sql: &str, watch: &mut Watch<'_>) -> WcolResult<wcol_athena::Answer> {
        let Answered { answer, share, .. } = Server::answer(self, sql, watch)?;
        let Answer { json, types, .. } = answer;
        Ok(wcol_athena::Answer { json, types, share })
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
    Reply::Json(503, headers, Box::new(error("too many queries at once")))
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

fn refused(why: WcolError) -> Reply {
    failed(status_of(&why), why.as_str())
}

fn failed(code: u16, why: &str) -> Reply {
    let headers = match code {
        503 => vec![("retry-after", "1".into())],
        _ => Vec::new(),
    };
    Reply::Json(code, headers, Box::new(error(why)))
}

fn server_timing(answered: &Answered) -> String {
    let times = answered.answer.times;
    let parts = [
        ("wait", answered.waited),
        ("metadata", times.metadata),
        ("footers", times.footers),
        ("plan", times.plan),
        ("run", times.run),
    ];
    let part =
        |(name, time): (&str, Duration)| format!("{name};dur={:.1}", time.as_secs_f64() * 1000.0);
    parts.map(part).join(", ")
}

#[cfg(test)]
mod tests {
    use wcol::query;

    use super::*;

    const SETTINGS: Settings = Settings {
        dialect: Dialect::DuckDb,
        at_once: 2,
        limits: Limits {
            workers: 1,
            memory: 1 << 30,
            row_cap: 0,
            answer: 1 << 20,
            ahead: 0,
        },
        time: None,
        // Any that reads a column.
        heavy: 0,
        wait: Duration::from_secs(3600),
        hold: Duration::ZERO,
        refresh: Duration::from_secs(3600),
        stale: Duration::from_secs(3600),
    };

    const LIGHT: &str = "SELECT COUNT(*) FROM t";
    const HEAVY: &str = "SELECT SUM(e) FROM t WHERE n <> 7";

    /// Of one table, `t`.
    fn server(settings: Settings) -> Server {
        let file = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/ranges/duckdb_ranges.parquet"
        );
        let table = Table::Files(query::Table::new("t", vec![file.into()]));
        Server::new(Engine { remote: None }, Mode::Alone(vec![table]), settings).unwrap()
    }

    fn answer(server: &Server, sql: &str) -> Result<Answered, Failed> {
        let stop = Stop::default();
        server.answer(sql, &mut Watch::new(&stop, None, &|| false))
    }

    /// While both turns and the only heavy one are taken: it stands in no light query's way.
    #[test]
    fn a_query_that_was_heavy_waits_for_its_heavy_turn_before_any_other() {
        let server = server(SETTINGS);
        assert!(answer(&server, HEAVY).is_ok());
        let taken = [&server.turns, &server.turns, &server.heavy];
        let taken = taken.map(|turns| turns.wait_for(Duration::ZERO).unwrap());
        thread::scope(|scope| {
            let again = scope.spawn(|| answer(&server, HEAVY).is_ok());
            while server.heavy.waiting() + server.turns.waiting() == 0 {
                thread::yield_now();
            }
            assert_eq!((server.heavy.waiting(), server.turns.waiting()), (1, 0));
            drop(taken);
            assert!(again.join().unwrap());
        });
    }

    /// Which is what a crowd does, and goes to Athena where there is one.
    #[test]
    fn a_query_that_was_heavy_is_turned_away_when_no_heavy_turn_comes() {
        let server = server(Settings {
            wait: Duration::ZERO,
            ..SETTINGS
        });
        assert!(answer(&server, HEAVY).is_ok());
        let _taken = server.heavy.wait_for(Duration::ZERO).unwrap();
        assert!(matches!(answer(&server, HEAVY), Err(Failed::Crowded)));
        assert!(answer(&server, LIGHT).is_ok());
    }

    #[test]
    fn a_query_that_turns_out_light_is_no_longer_taken_for_a_heavy_one() {
        let server = server(SETTINGS);
        server.heavy_texts.add(LIGHT);
        assert!(answer(&server, LIGHT).is_ok());
        assert!(!server.heavy_texts.has(LIGHT));
    }

    #[test]
    fn a_fault_while_a_query_runs_is_told_and_leaves_its_turn() {
        let one = Settings {
            at_once: 1,
            wait: Duration::ZERO,
            ..SETTINGS
        };
        let server = server(one);
        let status = |is_gone: &(dyn Fn() -> bool + Sync)| {
            let Reply::Json(status, ..) = server.query(LIGHT, is_gone) else {
                panic!("no JSON");
            };
            status
        };
        assert_eq!(status(&|| panic!("a fault")), 500);
        assert_eq!(status(&|| false), 200);
    }

    #[test]
    fn memory_goes_back_after_a_heavy_query_that_was_answered_or_failed_and_no_light_one() {
        let server = server(SETTINGS);
        let gives_back = |sql: &str, is_answered: bool| {
            assert_eq!(answer(&server, sql).is_ok(), is_answered, "{sql}");
            let later = Instant::now() + Duration::from_secs(60);
            [server.rest.is_over(later), server.rest.is_over(later)]
        };
        assert_eq!(gives_back(LIGHT, true), [false, false]);
        assert_eq!(gives_back(HEAVY, true), [true, false]);
        assert_eq!(
            gives_back("SELECT CAST(s AS INTEGER) FROM t", false),
            [true, false]
        );
    }
}
