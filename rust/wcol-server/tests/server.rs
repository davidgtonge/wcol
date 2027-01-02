//! Queries over HTTP, from a server in this process over `warehouse`'s tables.

#[path = "../../wcol-athena/tests/fake/mod.rs"]
mod fake_athena;
#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../../wcol-remote/tests/server/mod.rs"]
mod site;
mod warehouse;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fake_athena::Says;
use serde_json::{json, Value};
use warehouse::{client, table, warehouse};
use warehouse::{Served, TOKEN};
use wcol_athena::Athena;
use wcol_plan::plan::job::Dialect;
use wcol_remote::config::{Config, Credentials};
use wcol_server::callers::Callers;
use wcol_server::query::Limits;
use wcol_server::server::{Mode, Server, Settings, Tables};
use wcol_tables::engine::Engine;
use wcol_tables::remote::STORE_REQUESTS;
use wcol_tables::tables::Table;

/// Longer than any test. One that is about a limit sets its own, so that no other fails where it
/// only runs slowly.
const NEVER: Duration = Duration::from_secs(3600);
const SETTINGS: Settings = Settings {
    dialect: Dialect::DuckDb,
    at_once: 2,
    limits: Limits {
        workers: 2,
        memory: 1 << 30,
        row_cap: 0,
        answer: 64 << 20,
        ahead: 32 << 20,
    },
    time: None,
    heavy: 1 << 30,
    wait: NEVER,
    hold: Duration::from_secs(2),
    refresh: Duration::from_millis(20),
    stale: NEVER,
};
const COUNT: &str = "SELECT COUNT(*) FROM events";
/// It reads rows, where the count is in the metadata.
const SUM: &str = "SELECT SUM(id) FROM events WHERE id <> 7";

/// The Athena at `endpoint`.
fn beside(endpoint: &str) -> Athena {
    let key = Credentials {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    let config = Config {
        endpoint: endpoint.into(),
        service: "athena",
        region: "eu-west-1".into(),
        identity: Some(key.into()),
    };
    Athena::new(config, "db".into()).unwrap()
}

/// The address of a server of `events` and `trimmed`.
fn start(served: &Arc<Served>, settings: Settings) -> String {
    start_beside(served, settings, None)
}

/// The address of one that hands `athena`, if there is one, what it does not answer.
fn start_beside(
    served: &Arc<Served>,
    settings: Settings,
    athena: Option<&Arc<fake_athena::Athena>>,
) -> String {
    let dialect = match athena {
        Some(_) => Dialect::Trino,
        None => settings.dialect,
    };
    let settings = Settings {
        dialect,
        ..settings
    };
    let tables = vec![table("events", "events"), table("trimmed", "trimmed")];
    let mode = match athena {
        Some(athena) => {
            let endpoint = format!("http://{}", fake_athena::serve(Arc::clone(athena)));
            Mode::Beside(Box::new(beside(&endpoint)), Tables::Named(tables))
        }
        None => Mode::Alone(tables),
    };
    start_of(served, mode, settings)
}

fn start_of(served: &Arc<Served>, mode: Mode, settings: Settings) -> String {
    start_with(client(served, TOKEN), mode, settings)
}

fn start_with(engine: Engine, mode: Mode, settings: Settings) -> String {
    let server = Server::new(engine, mode, settings).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let callers = Callers::of(vec!["wcol.internal".into()]).unwrap();
    thread::spawn(move || server.serve(listener, callers));
    address
}

struct Got {
    status: u16,
    retry_after: Option<String>,
    timing: Option<String>,
    engine: Option<String>,
    reason: Option<String>,
    body: Value,
}

fn got(sent: Result<ureq::http::Response<ureq::Body>, ureq::Error>) -> Got {
    let response = sent.unwrap();
    let header = |name: &str| {
        let value = response.headers().get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    Got {
        status: response.status().as_u16(),
        retry_after: header("retry-after"),
        timing: header("server-timing"),
        engine: header("x-wcol-engine"),
        reason: header("x-wcol-reason"),
        body: serde_json::from_reader(response.into_body().into_reader()).unwrap(),
    }
}

/// A request of the server's, whose answer is one whatever its status.
fn post(url: &str) -> ureq::RequestBuilder<ureq::typestate::WithBody> {
    (ureq::post(url).config().http_status_as_error(false)).build()
}

fn get(url: &str) -> ureq::RequestBuilder<ureq::typestate::WithoutBody> {
    (ureq::get(url).config().http_status_as_error(false)).build()
}

fn ask(address: &str, sql: &str) -> Got {
    got(post(&format!("{address}/query")).send(sql))
}

/// Wait until `sql` is answered as `wanted` says.
fn until(address: &str, sql: &str, wanted: impl Fn(&Got) -> bool) -> Got {
    let started = Instant::now();
    loop {
        let got = ask(address, sql);
        if wanted(&got) {
            return got;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{}", got.body);
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn answers_and_says_what_is_wrong() {
    let address = start(&Arc::new(warehouse()), SETTINGS);
    let count = ask(&address, COUNT);
    assert_eq!((count.status, &count.body["rows"]), (200, &json!([[299]])));
    assert!(count.timing.unwrap().contains("run;dur="));
    let sql = "SELECT COUNT(*) FROM events e JOIN trimmed t ON e.id = t.id";
    let joined = ask(&address, sql);
    assert_eq!(joined.status, 200, "{}", joined.body);

    let refused = [
        ("SELECT COUNT(*) FROM nope", "none of the tables here"),
        ("SELECT COUNT(*) FROM events, nope", "nope"),
        ("SELECT nope FROM events", "unknown column"),
        ("SELEC", "not supported"),
        ("", "not supported"),
        ("SELECT 1", "none of the tables here"),
    ];
    for (sql, why) in refused {
        let got = ask(&address, sql);
        assert_eq!(got.status, 400, "{sql}: {}", got.body);
        assert!(
            got.body["error"].as_str().unwrap().contains(why),
            "{sql}: {}",
            got.body
        );
    }
    // Neither is a query's SQL without bound.
    let long = format!(
        "SELECT COUNT(*) FROM events WHERE id > 0{}",
        " ".repeat(1 << 20)
    );
    assert_eq!(ask(&address, &long).status, 413);
    let deep = format!(
        "SELECT {}1{} FROM events",
        "(".repeat(100_000),
        ")".repeat(100_000)
    );
    assert_eq!(ask(&address, &deep).status, 400);
    assert_eq!(got(get(&format!("{address}/query")).call()).status, 404);
    // And it still answers.
    assert_eq!(ask(&address, COUNT).status, 200);
    let status = got(get(&format!("{address}/status")).call()).body;
    assert!(status["tables"]["events"]["age"].is_number(), "{status}");
    assert!(status["tables"]["events"]["error"].is_null(), "{status}");
}

/// A query reads what a table is now a moment after it moves, asks S3 for none of its metadata,
/// and keeps its answer while the catalog is gone, but not for ever.
#[test]
fn follows_a_table_beside_its_queries() {
    let served = Arc::new(warehouse());
    let settings = Settings {
        stale: Duration::from_secs(1),
        ..SETTINGS
    };
    let address = start(&served, settings);
    served.asked.lock().unwrap().clear();
    assert_eq!(ask(&address, COUNT).body["rows"], json!([[299]]));
    assert!(served.asked.lock().unwrap().is_empty());

    let before = served.tables.lock().unwrap().clone();
    let trimmed = before["db/tables/trimmed"].clone();
    served
        .tables
        .lock()
        .unwrap()
        .insert("db/tables/events".into(), trimmed);
    until(&address, COUNT, |got| got.body["rows"] != json!([[299]]));

    served.tables.lock().unwrap().clear();
    assert_eq!(ask(&address, COUNT).status, 200);
    let lost = until(&address, COUNT, |got| got.status != 200);
    assert_eq!(lost.status, 503);
    assert!(
        lost.body["error"].as_str().unwrap().contains("404"),
        "{}",
        lost.body
    );
    *served.tables.lock().unwrap() = before;
    until(&address, COUNT, |got| got.body["rows"] == json!([[299]]));
}

#[test]
fn turns_a_crowd_away_and_stops_what_takes_too_long() {
    let slow = || {
        Arc::new(Served {
            latency: Duration::from_millis(400),
            ..warehouse()
        })
    };
    let one = Settings {
        at_once: 1,
        wait: Duration::from_millis(30),
        ..SETTINGS
    };
    let address = start(&slow(), one);
    let answers: Vec<Got> = thread::scope(|scope| {
        let asked: Vec<_> = (0..4).map(|_| scope.spawn(|| ask(&address, SUM))).collect();
        asked
            .into_iter()
            .map(|asked| asked.join().unwrap())
            .collect()
    });
    let (answered, away): (Vec<_>, Vec<_>) = answers.iter().partition(|got| got.status == 200);
    assert_eq!((answered.len(), away.len()), (1, 3));
    assert!(away
        .iter()
        .all(|got| got.status == 503 && got.retry_after.is_some()));

    let mut hasty = SETTINGS;
    hasty.time = Some(Duration::from_millis(50));
    let got = ask(&start(&slow(), hasty), SUM);
    assert_eq!(got.status, 400);
    assert!(
        got.body["error"].as_str().unwrap().contains("time limit"),
        "{}",
        got.body
    );
}

/// However long the store says nothing.
#[test]
fn a_time_limit_holds_while_the_store_is_silent() {
    let served = Arc::new(warehouse());
    let mut settings = SETTINGS;
    settings.time = Some(Duration::from_millis(500));
    let address = start(&served, settings);
    let silent = served.failures.lock().unwrap();
    let asked = Instant::now();
    let got = ask(&address, SUM);
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(got.status, 400, "{}", got.body);
    assert!(got.body["error"].as_str().unwrap().contains("time limit"));
    drop(silent);
    assert_eq!(ask(&address, SUM).status, 200);
}

/// It leaves its turn to others, and Athena is not paid for it.
#[test]
fn a_query_whose_client_left_stops() {
    let served = Arc::new(warehouse());
    let athena = Arc::new(fake_athena::Athena::default());
    let one = Settings {
        at_once: 1,
        ..SETTINGS
    };
    let address = start_beside(&served, one, Some(&athena));
    let silent = served.failures.lock().unwrap();
    let mut client = TcpStream::connect(address.strip_prefix("http://").unwrap()).unwrap();
    let length = SUM.len();
    let head = format!("POST /query HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {length}");
    write!(client, "{head}\r\n\r\n{SUM}").unwrap();
    // It runs, and has the one turn.
    thread::sleep(Duration::from_millis(200));
    let asked = Instant::now();
    drop(client);
    by(ask(&address, COUNT), "wcol", "");
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "{:?}",
        asked.elapsed()
    );
    assert!(athena.started.lock().unwrap().is_empty());
    drop(silent);
}

/// One whose new version nothing is heard of holds up no other.
#[test]
fn each_table_is_looked_at_by_itself() {
    let served = Arc::new(warehouse());
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("beside-a-silent-one.csv");
    let write = |rows: &str| {
        let next = path.with_extension("next");
        std::fs::write(&next, format!("id\n{rows}")).unwrap();
        std::fs::rename(&next, &path).unwrap();
    };
    write("1\n");
    let here = Table::Files(wcol::query::Table::new("here", vec![path.clone()]));
    let mode = Mode::Alone(vec![table("events", "events"), here]);
    let address = start_of(&served, mode, SETTINGS);
    let silent = served.failures.lock().unwrap();
    let mut tables = served.tables.lock().unwrap();
    let other = tables["db/tables/trimmed"].clone();
    tables.insert("db/tables/events".into(), other);
    drop(tables);
    thread::sleep(Duration::from_millis(200));
    for rows in 2..5 {
        write(&"1\n".repeat(rows));
        let wanted = json!([[rows]]);
        let sql = "SELECT COUNT(*) FROM here";
        until(&address, sql, |got| got.body["rows"] == wanted);
    }
    drop(silent);
}

/// A site with a file at every path, which says nothing while it is `silent`.
#[derive(Default)]
struct Site {
    silent: AtomicBool,
    /// Requests that hear nothing.
    held: AtomicUsize,
}

impl Site {
    fn serve(self: &Arc<Self>) -> String {
        let site = Arc::clone(self);
        let bytes = std::fs::read(warehouse::fixtures().join("partitioned/data-1.parquet"));
        let bytes = bytes.unwrap();
        let address = site::serve("127.0.0.1:0", move |request| {
            site.held.fetch_add(1, Ordering::Relaxed);
            while site.silent.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(5));
            }
            site.held.fetch_sub(1, Ordering::Relaxed);
            site::Reply::bytes(request, &bytes, "\"1\"")
        });
        format!("http://{}", address.unwrap())
    }
}

/// However many requests wait for the silent one.
#[test]
fn a_site_that_says_nothing_holds_up_no_other() {
    let [silent, other] = [(); 2].map(|()| Arc::new(Site::default()));
    let (at, elsewhere) = (silent.serve(), other.serve());
    let table = |name: &str, at: &str, files: usize| {
        let files = (0..files).map(|file| format!("{at}/{name}/{file}.parquet").into());
        Table::Files(wcol::query::Table::new(name, files.collect()))
    };
    // Looking at these alone takes all the requests that a store may have at once.
    let mut tables: Vec<Table> = (["a", "b", "c", "d"].iter())
        .map(|name| table(name, &at, STORE_REQUESTS / 4))
        .collect();
    tables.push(table("other", &elsewhere, 1));
    let settings = Settings {
        at_once: 3,
        ..SETTINGS
    };
    let address = start_with(warehouse::remote(None), Mode::Alone(tables), settings);

    silent.silent.store(true, Ordering::Relaxed);
    thread::scope(|scope| {
        let held = ["a", "b"].map(|name| {
            let sql = format!("SELECT SUM(id) FROM {name}");
            let address = &address;
            scope.spawn(move || ask(address, &sql).status)
        });
        let began = Instant::now();
        while silent.held.load(Ordering::Relaxed) < STORE_REQUESTS {
            assert!(
                began.elapsed() < Duration::from_secs(10),
                "too few requests"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let asked = Instant::now();
        let got = ask(&address, "SELECT SUM(id) FROM other");
        let took = asked.elapsed();
        silent.silent.store(false, Ordering::Relaxed);
        assert_eq!(got.status, 200, "{}", got.body);
        assert!(took < Duration::from_secs(3), "{took:?}");
        assert_eq!(held.map(|held| held.join().unwrap()), [200, 200]);
    });
}

#[test]
fn an_answer_over_the_limit_is_refused() {
    let mut settings = SETTINGS;
    settings.limits.answer = 1000;
    let address = start(&Arc::new(warehouse()), settings);
    let got = ask(&address, "SELECT id FROM events");
    assert_eq!(got.status, 400, "{}", got.body);
    assert!(got.body["error"].as_str().unwrap().contains("1000 bytes"));
    assert_eq!(ask(&address, "SELECT id FROM events LIMIT 9").status, 200);
}

/// Some 4 MB, which is more than a connection holds that nobody reads.
fn large() -> String {
    format!("SELECT '{}' AS t FROM events", "x".repeat(14_000))
}

/// Have the system keep little of what comes to `client` before it is read. On some machines its
/// buffers grow until they hold a whole [`large`] answer, which is then sent though nobody reads it.
#[cfg(unix)]
fn keep_little(client: &TcpStream) {
    use std::os::fd::AsRawFd;

    let bytes: libc::c_int = 16 << 10;
    // SAFETY: the socket is open as long as `client` is, and the call reads one `c_int` at `bytes`.
    let set = unsafe {
        libc::setsockopt(
            client.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            (&raw const bytes).cast(),
            size_of_val(&bytes) as libc::socklen_t,
        )
    };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
}

/// `request`'s connection once its answer has begun, of which no more is read: its status.
fn unread(address: &str, head: &str, body: &str) -> (TcpStream, String) {
    let mut client = TcpStream::connect(address.strip_prefix("http://").unwrap()).unwrap();
    #[cfg(unix)]
    keep_little(&client);
    let length = body.len();
    let head = format!("POST {head}\r\nHost: 127.0.0.1\r\nContent-Length: {length}");
    write!(client, "{head}\r\n\r\n{body}").unwrap();
    let mut line = [0; 12];
    client.read_exact(&mut line).unwrap();
    (client, String::from_utf8_lossy(&line[9..]).into_owned())
}

/// They are told to come back, at once, and small answers find room beside them.
#[test]
fn slow_readers_hold_up_nobody() {
    let mut settings = SETTINGS;
    settings.limits.answer = 5 << 20;
    let address = start(&Arc::new(warehouse()), settings);
    let slow: Vec<_> = (0..5)
        .map(|_| unread(&address, "/query HTTP/1.1", &large()))
        .collect();
    for (_, status) in &slow {
        assert_eq!(status, "200");
    }
    // It would never come if it waited for room.
    let crowded = ask(&address, &large());
    assert_eq!(crowded.status, 503);
    assert_eq!(crowded.retry_after.as_deref(), Some("1"));
    assert_eq!(ask(&address, COUNT).status, 200);
    drop(slow);
    until(&address, &large(), |got| got.status == 200);
}

#[test]
fn a_web_page_from_elsewhere_is_not_heard() {
    let address = start(&Arc::new(warehouse()), SETTINGS);
    let asked = |header, value| {
        let asked = post(&format!("{address}/query")).header(header, value);
        got(asked.send(COUNT)).status
    };
    assert_eq!(asked("Origin", "https://evil.example"), 403);
    assert_eq!(asked("Host", "evil.example"), 403);
    assert_eq!(asked("Host", "wcol.internal:8080"), 200);
    let health = get(&format!("{address}/health")).header("Host", "a-probe");
    assert_eq!(health.call().unwrap().status(), 200);
}

/// Of heavy queries half as many run at once, and those that wait for one hold no turn of others.
#[test]
fn heavy_queries_leave_turns_for_others() {
    let served = Arc::new(warehouse());
    let settings = Settings {
        heavy: 0,
        ..SETTINGS
    };
    let address = start(&served, settings);
    // From here on it is answered from metadata that is kept, and asks the store for nothing.
    assert_eq!(ask(&address, COUNT).status, 200);
    let ids = (100..400).filter(|id| *id != 150).sum::<i64>();
    thread::scope(|scope| {
        let silent = served.failures.lock().unwrap();
        let heavy = [(); 4].map(|()| scope.spawn(|| ask(&address, SUM)));
        let began = Instant::now();
        // The other one runs, until the store answers it.
        while got(get(&format!("{address}/status")).call()).body["waiting"] != 3 {
            assert!(
                began.elapsed() < Duration::from_secs(10),
                "never one alone runs"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(ask(&address, COUNT).status, 200);
        drop(silent);
        for asked in heavy {
            assert_eq!(asked.join().unwrap().body["rows"], json!([[ids]]));
        }
    });
}

fn some(cells: &[&str]) -> Vec<Option<String>> {
    cells.iter().map(|cell| Some((*cell).into())).collect()
}

/// The answer of the engine named `engine`, for a reason that holds `why`.
fn by(got: Got, engine: &str, why: &str) -> Value {
    assert_eq!(
        got.engine.as_deref(),
        Some(engine),
        "{:?}: {}",
        got.reason,
        got.body
    );
    assert!(got.reason.unwrap_or_default().contains(why), "{why}");
    got.body
}

#[test]
fn athena_answers_what_is_not_answered_here() {
    let halves = "SELECT id / 2 AS half FROM events WHERE id = 105";
    let shown = "SHOW TABLES";
    let athena = Arc::new(fake_athena::Athena::default());
    athena.answers.lock().unwrap().extend([
        (
            halves.to_owned(),
            Says::Rows(vec![("half", "bigint")], vec![some(&["52"])]),
        ),
        (
            "SELECT * FROM other".to_owned(),
            Says::Rows(
                vec![("Name", "varchar"), ("n", "double")],
                vec![some(&["", "1.50"]), vec![None, None]],
            ),
        ),
        (
            "SELECT nope FROM events".to_owned(),
            Says::Fails("COLUMN_NOT_FOUND: nope"),
        ),
        (
            shown.to_owned(),
            Says::Rows(vec![("tab_name", "string")], Vec::new()),
        ),
    ]);
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));

    // Its columns are named as Athena would.
    let body = by(ask(&address, COUNT), "wcol", "");
    assert_eq!(body, json!({ "columns": ["_col0"], "rows": [[299]] }));
    assert!(athena.started.lock().unwrap().is_empty());

    let body = by(ask(&address, halves), "athena", "a division");
    assert_eq!(body, json!({ "columns": ["half"], "rows": [[52]] }));
    let body = by(
        ask(&address, "SELECT * FROM other"),
        "athena",
        "none of the tables here",
    );
    assert_eq!(
        body,
        json!({ "columns": ["name", "n"], "rows": [["", 1.5], [null, null]] })
    );
    let body = by(ask(&address, shown), "athena", "not supported");
    assert_eq!(body["rows"], json!([]));

    // What is wrong with a query, Athena says.
    let wrong = ask(&address, "SELECT nope FROM events");
    assert_eq!(wrong.status, 400);
    let body = by(wrong, "athena", "unknown column");
    assert!(body["error"].as_str().unwrap().contains("COLUMN_NOT_FOUND"));

    let status = got(get(&format!("{address}/status")).call()).body;
    let answered = json!({ "wcol": 1, "athena": 4, "athena_scanned": 3000 });
    assert_eq!(status["answered"], answered);
}

/// How a query writes a table's name decides nothing but which table it is: one of the database is
/// read here, and all else is Athena's, which gets the client's own text.
#[test]
fn a_table_is_the_databases_however_it_is_named() {
    let count = |from: &str| format!("SELECT COUNT(*) FROM {from}");
    let one = "WITH events AS (SELECT id FROM db.events WHERE id = 200)";
    let greatest = |column: &str, from: &str| format!("{one} SELECT MAX({column}) FROM {from}");
    let apart = "db.events e LEFT JOIN events ON events.id = e.id";
    let renamed = "db.events LEFT JOIN events w ON w.id = db.events.id";
    let alike = "db.events LEFT JOIN events ON events.id = db.events.id";
    let ours = [
        (count("events"), 299),
        (count(r#""db"."events""#), 299),
        (count("DB . Events"), 299),
        (count(r#""AwsDataCatalog"."db"."events""#), 299),
        (count("awsdatacatalog.db.EVENTS AS e WHERE e.id > 397"), 2),
        // A column with as much of its table's name as the query likes.
        ("SELECT MAX(db.events.id) FROM events".into(), 399),
        ("SELECT MAX(events.id) FROM db.events".into(), 399),
        (
            "SELECT MAX(db.events.id) FROM awsdatacatalog.db.events".into(),
            399,
        ),
        (
            "SELECT MAX(awsdatacatalog.db.events.id) FROM db.events".into(),
            399,
        ),
        // One table under two names.
        (count("events a JOIN db.events b ON a.id = b.id"), 299),
        (
            count("events WHERE id > (SELECT MAX(id) - 1 FROM db.events)"),
            1,
        ),
        // Two tables, one named alone.
        (count("events e JOIN db.trimmed t ON e.id = t.id"), 281),
        (
            count("trimmed t JOIN awsdatacatalog.db.events e ON e.id = t.id"),
            281,
        ),
        // A WITH query of a table's name.
        (
            "WITH events AS (SELECT 7 AS a) SELECT a FROM events".into(),
            7,
        ),
        (
            format!(
                "WITH big AS (SELECT id FROM db.events WHERE id > 397) {}",
                count("big")
            ),
            2,
        ),
        (
            format!(
                "WITH events AS (SELECT id FROM db.events WHERE id > 397) {}",
                count("events")
            ),
            2,
        ),
        (
            format!("WITH events AS (SELECT 7 AS a) {}", count("db.events")),
            299,
        ),
        // Beside the table, which its whole name still finds.
        (greatest("db.events.id", renamed), 399),
        (greatest("e.id", apart), 399),
        (greatest("events.id", apart), 200),
    ];
    let theirs = [
        (count("other.events"), "another database"),
        (count("other.db.events"), "another database"),
        (count("x.awsdatacatalog.db.events"), "another database"),
        (
            count("events a JOIN other.events b ON a.id = b.id"),
            "another database",
        ),
        (
            count("events WHERE id IN (SELECT id FROM other.events)"),
            "another database",
        ),
        (
            "SELECT MAX(other.events.id) FROM events".into(),
            "another database",
        ),
        // The WITH query's or the table's, and a table that is not read.
        (greatest("db.events.id", alike), "ambiguous"),
        (greatest("db.events.id", "events"), r#""db"."events""#),
        // One name with a point in it, and no table here.
        (count(r#""db.events""#), "none of the tables here"),
        (count("db.nope"), "none of the tables here"),
        (
            count("events JOIN db.nope ON true"),
            "is not a table in sources",
        ),
        (
            "SELECT db.events.* FROM db.events".into(),
            "expected identifier",
        ),
        (
            "SELECT id FROM  db . /* no name */ ".into(),
            "expected identifier",
        ),
    ];
    let athena = Arc::new(fake_athena::Athena::default());
    let says = |sql: &String| {
        let rows = Says::Rows(vec![("n", "bigint")], vec![some(&["-1"])]);
        (sql.clone(), rows)
    };
    let theirs_said = theirs.iter().map(|(sql, _)| says(sql));
    athena.answers.lock().unwrap().extend(theirs_said);
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));
    for (sql, value) in ours {
        let body = by(ask(&address, &sql), "wcol", "");
        assert_eq!(body["rows"], json!([[value]]), "{sql}");
    }
    assert!(athena.started.lock().unwrap().is_empty());
    for (sql, why) in &theirs {
        assert_eq!(by(ask(&address, sql), "athena", why)["rows"], json!([[-1]]));
    }
    let sent = athena.started.lock().unwrap();
    assert!(
        sent.iter().eq(theirs.iter().map(|(sql, _)| sql)),
        "{sent:?}"
    );
}

#[test]
fn a_query_runs_once_in_athena() {
    let sql = "INSERT INTO events SELECT * FROM events";
    let athena = Arc::new(fake_athena::Athena::default());
    let says = Says::Rows(vec![("rows", "bigint")], Vec::new());
    athena.answers.lock().unwrap().insert(sql.into(), says);
    *athena.lost.lock().unwrap() = 1;
    *athena.running.lock().unwrap() = 2;
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));
    assert_eq!(ask(&address, sql).status, 200);
    *athena.busy.lock().unwrap() = 2;
    assert_eq!(ask(&address, sql).status, 200);
    assert_eq!(athena.started.lock().unwrap().len(), 2);

    *athena.busy.lock().unwrap() = 4;
    assert_eq!(ask(&address, sql).status, 503);
    assert_eq!(athena.started.lock().unwrap().len(), 2);
}

#[test]
fn athena_takes_a_crowd_and_what_takes_too_long() {
    let served = || {
        Arc::new(Served {
            latency: Duration::from_millis(400),
            ..warehouse()
        })
    };
    let ids = (100..400).filter(|id| *id != 150).sum::<i64>();
    let athena = Arc::new(fake_athena::Athena::default());
    let says = Says::Rows(vec![("_col0", "bigint")], vec![some(&[&ids.to_string()])]);
    athena.answers.lock().unwrap().insert(SUM.into(), says);
    let one = Settings {
        at_once: 1,
        wait: Duration::from_millis(30),
        ..SETTINGS
    };
    let address = start_beside(&served(), one, Some(&athena));
    let answers: Vec<Got> = thread::scope(|scope| {
        let asked: Vec<_> = (0..4).map(|_| scope.spawn(|| ask(&address, SUM))).collect();
        asked
            .into_iter()
            .map(|asked| asked.join().unwrap())
            .collect()
    });
    let wanted = json!({ "columns": ["_col0"], "rows": [[ids]] });
    assert!(answers.iter().all(|got| got.body == wanted));
    let here = answers
        .iter()
        .filter(|got| got.engine.as_deref() == Some("wcol"));
    assert_eq!(here.count(), 1);

    let mut hasty = SETTINGS;
    hasty.time = Some(Duration::from_millis(50));
    let address = start_beside(&served(), hasty, Some(&athena));
    assert_eq!(by(ask(&address, SUM), "athena", "time limit"), wanted);
}

#[test]
fn reads_athenas_pages_up_to_the_row_cap() {
    let sql = "SELECT id / 1 AS n FROM events";
    let rows = |count: usize| (0..count).map(|n| some(&[&n.to_string()])).collect();
    let athena = Arc::new(fake_athena::Athena::default());
    let answer = |count| {
        let says = Says::Rows(vec![("n", "bigint")], rows(count));
        athena.answers.lock().unwrap().insert(sql.into(), says);
    };
    let mut capped = SETTINGS;
    capped.limits.row_cap = 1500;
    let address = start_beside(&Arc::new(warehouse()), capped, Some(&athena));
    for (count, read, truncated) in [
        (999, 999, false),
        (1000, 1000, false),
        (1500, 1500, false),
        (2500, 1500, true),
    ] {
        answer(count);
        let body = ask(&address, sql).body;
        let numbers: Vec<Value> = (0..read).map(|n| json!([n])).collect();
        assert_eq!(body["rows"], json!(numbers));
        assert_eq!(body["truncated"] == true, truncated, "{count}");
    }
}

/// Athena's `operation` of the server, as its clients ask: the status and the answer.
fn call(address: &str, operation: &str, request: Value) -> (u16, Value) {
    let sent = post(&format!("{address}/"))
        .header("Content-Type", "application/x-amz-json-1.1")
        .header("X-Amz-Target", format!("AmazonAthena.{operation}"))
        .send(request.to_string());
    let got = got(sent);
    (got.status, got.body)
}

fn token(of: &str) -> String {
    format!("{of:-<32}")
}

fn request(sql: &str, token_of: &str) -> Value {
    json!({
        "QueryString": sql,
        "ClientRequestToken": token(token_of),
        "QueryExecutionContext": { "Database": "db" },
    })
}

/// The name of the query that `sql` starts, whose request has its own token.
fn begin(address: &str, sql: &str, token_of: &str) -> String {
    let (status, body) = call(address, "StartQueryExecution", request(sql, token_of));
    assert_eq!(status, 200, "{body}");
    body["QueryExecutionId"].as_str().unwrap().into()
}

fn named(id: &str) -> Value {
    json!({ "QueryExecutionId": id })
}

/// Query `id` as it is described once it has ended.
fn finished(address: &str, id: &str) -> Value {
    let started = Instant::now();
    loop {
        let (status, body) = call(address, "GetQueryExecution", named(id));
        assert_eq!(status, 200, "{body}");
        let state = &body["QueryExecution"]["Status"]["State"];
        if state != "RUNNING" && state != "QUEUED" {
            return body["QueryExecution"].clone();
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{body}");
    }
}

fn cells(answer: &Value) -> Vec<Vec<Value>> {
    let rows = answer["ResultSet"]["Rows"].as_array().unwrap();
    let cell = |cell: &Value| cell["VarCharValue"].clone();
    (rows.iter())
        .map(|row| row["Data"].as_array().unwrap().iter().map(cell).collect())
        .collect()
}

#[test]
fn answers_athenas_clients() {
    let served = Arc::new(warehouse());
    let athena = Arc::new(fake_athena::Athena::default());
    let address = start_beside(&served, SETTINGS, Some(&athena));
    let sql = "SELECT country, COUNT(*) AS n, AVG(id) AS mean FROM events
               WHERE id IN (299, 300) GROUP BY 1 ORDER BY 1";
    let id = begin(&address, sql, "a");
    let described = finished(&address, &id);
    let output = format!("s3://results/{id}.csv");
    assert_eq!(described["Status"]["State"], "SUCCEEDED", "{described}");
    assert_eq!(described["ResultConfiguration"]["OutputLocation"], output);
    assert_eq!(described["Query"], sql);

    let (status, answer) = call(&address, "GetQueryResults", named(&id));
    assert_eq!(status, 200, "{answer}");
    let columns = &answer["ResultSet"]["ResultSetMetadata"]["ColumnInfo"];
    let types = columns.as_array().unwrap().iter();
    let types: Vec<&Value> = types.map(|column| &column["Type"]).collect();
    assert_eq!(types, ["varchar", "bigint", "double"]);
    let rows = [
        [json!("country"), json!("n"), json!("mean")],
        [json!("GB"), json!("1"), json!("300.0")],
        [Value::Null, json!("1"), json!("299.0")],
    ];
    assert_eq!(cells(&answer), rows);
    let csv = "\"country\",\"n\",\"mean\"\n\"GB\",\"1\",\"300.0\"\n,\"1\",\"299.0\"\n";
    assert_eq!(served.written.lock().unwrap()[&output], csv);

    // Its client did not hear the first answer, and asks again.
    assert_eq!(begin(&address, sql, "a"), id);
    let ids = json!({ "QueryExecutionIds": [id, "nope"] });
    let (_, batch) = call(&address, "BatchGetQueryExecution", ids);
    assert_eq!(batch["QueryExecutions"][0]["QueryExecutionId"], id);
    assert_eq!(
        batch["UnprocessedQueryExecutionIds"],
        json!([named("nope")])
    );
    assert_eq!(call(&address, "StopQueryExecution", named(&id)).0, 200);
    assert_eq!(finished(&address, &id)["Status"]["State"], "SUCCEEDED");

    // None of it was Athena's, and what is not about a query is.
    assert!(athena.started.lock().unwrap().is_empty());
    let (_, listed) = call(&address, "ListDatabases", json!({}));
    assert_eq!(listed["DatabaseList"][0]["Name"], "db");
    let (status, _) = call(&address, "GetQueryExecution", named("nope"));
    assert_eq!(status, 400);
}

/// Its clients hear of a query in Athena by Athena's own name for it.
#[test]
fn athenas_clients_reach_athena_with_what_is_not_answered_here() {
    let athena = Arc::new(fake_athena::Athena::default());
    let halves = "SELECT id / 2 AS half FROM events WHERE id = 105";
    let says = || Says::Rows(vec![("half", "bigint")], vec![some(&["52"])]);
    let mut answers = athena.answers.lock().unwrap();
    answers.insert(halves.into(), says());
    answers.insert(COUNT.into(), says());
    drop(answers);
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));
    assert_eq!(begin(&address, halves, "a"), "0");
    assert_eq!(finished(&address, "0")["Status"]["State"], "SUCCEEDED");
    let (_, answer) = call(&address, "GetQueryResults", named("0"));
    assert_eq!(cells(&answer), [["half"], ["52"]]);

    // A query of ours, but for one thing each.
    for (at, (key, value)) in [
        ("ExecutionParameters", json!(["1"])),
        ("QueryExecutionContext", json!({ "Database": "other" })),
        (
            "QueryExecutionContext",
            json!({ "Database": "db", "Catalog": "theirs" }),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut request = request(COUNT, &format!("b{at}"));
        request[key] = value;
        *athena.any_database.lock().unwrap() = true;
        let (_, body) = call(&address, "StartQueryExecution", request);
        assert_eq!(body["QueryExecutionId"], (at + 1).to_string());
    }
}

/// What is said of a query and of its rows is held only while there is room for it.
#[test]
fn athenas_clients_are_told_no_more_than_there_is_room_for() {
    let mut settings = SETTINGS;
    settings.limits.answer = 14 << 20;
    let athena = Arc::new(fake_athena::Athena::default());
    let address = start_beside(&Arc::new(warehouse()), settings, Some(&athena));
    let id = begin(&address, &large(), "a");
    assert_eq!(finished(&address, &id)["Status"]["State"], "SUCCEEDED");
    let head = "/ HTTP/1.1\r\nX-Amz-Target: AmazonAthena.GetQueryResults";
    let page = named(&id).to_string();
    let slow: Vec<_> = (0..16).map(|_| unread(&address, head, &page)).collect();
    let told = slow.iter().filter(|(_, status)| status == "200").count();
    assert!((12..16).contains(&told), "{told}");
    let (status, busy) = call(&address, "GetQueryResults", named(&id));
    assert_eq!(
        (status, &busy["__type"]),
        (400, &json!("TooManyRequestsException"))
    );
    drop(slow);

    // As many as Athena takes in one request, and nothing that it would not say.
    let mut request = request(COUNT, "b");
    request["QueryExecutionContext"]["More"] = json!("x");
    let (_, body) = call(&address, "StartQueryExecution", request);
    let id = body["QueryExecutionId"].as_str().unwrap();
    let of = |count: usize| json!({ "QueryExecutionIds": vec![id; count] });
    let (status, batch) = call(&address, "BatchGetQueryExecution", of(50));
    assert_eq!(status, 200, "{batch}");
    let context = json!({ "Database": "db", "Catalog": "AwsDataCatalog" });
    let described = batch["QueryExecutions"].as_array().unwrap();
    assert_eq!(described.len(), 50);
    assert_eq!(described[0]["QueryExecutionContext"], context);
    assert_eq!(call(&address, "BatchGetQueryExecution", of(51)).0, 400);
    assert!(athena.started.lock().unwrap().is_empty());
}

/// Athena's answer would need the room that there is not, and be paid for. An answer to a client of
/// Athena's own API stays there until it is fetched.
#[test]
fn athena_is_not_paid_for_what_finds_no_room() {
    let athena = Arc::new(fake_athena::Athena::default());
    let says = Says::Rows(vec![("id", "bigint")], vec![some(&["1"])]);
    athena.answers.lock().unwrap().insert(large(), says);
    let mut settings = SETTINGS;
    settings.limits.answer = 5 << 20;
    let address = start_beside(&Arc::new(warehouse()), settings, Some(&athena));
    let slow: Vec<_> = (0..5)
        .map(|_| unread(&address, "/query HTTP/1.1", &large()))
        .collect();
    let crowded = ask(&address, &large());
    assert_eq!(crowded.status, 503);
    assert_eq!(crowded.retry_after.as_deref(), Some("1"));
    assert!(athena.started.lock().unwrap().is_empty());

    let id = begin(&address, &large(), "a");
    assert_eq!(finished(&address, &id)["Status"]["State"], "SUCCEEDED");
    assert_eq!(athena.started.lock().unwrap().len(), 1);
    drop(slow);
    let got = until(&address, &large(), |got| got.status == 200);
    assert_eq!(got.engine.as_deref(), Some("wcol"));
    assert_eq!(athena.started.lock().unwrap().len(), 1);
}

/// Nor for an answer that would be over the limit from there too. A subquery's rows are no answer:
/// what is made of them may be small.
#[test]
fn athena_is_not_paid_for_an_answer_over_the_limit() {
    let athena = Arc::new(fake_athena::Athena::default());
    let all = "SELECT id FROM events";
    let long = format!("CONCAT('{}', CAST(id AS VARCHAR))", "x".repeat(1100));
    let part = format!(
        "SELECT COUNT(*) AS n FROM events WHERE CAST(id AS VARCHAR) <> (SELECT MAX({long}) FROM events)"
    );
    let part = part.as_str();
    let mut settings = SETTINGS;
    settings.limits.answer = 1000;
    for sql in [all, part] {
        let says = Says::Rows(vec![("id", "bigint")], vec![some(&["1"])]);
        athena.answers.lock().unwrap().insert(sql.into(), says);
    }
    let address = start_beside(&Arc::new(warehouse()), settings, Some(&athena));
    let got = ask(&address, all);
    assert_eq!(got.status, 400, "{}", got.body);
    assert_eq!(
        got.body["error"],
        "the answer is over the limit of 1000 bytes"
    );
    assert!(athena.started.lock().unwrap().is_empty());
    by(ask(&address, part), "athena", "a subquery");

    let id = begin(&address, all, "a");
    assert_eq!(finished(&address, &id)["Status"]["State"], "SUCCEEDED");
    assert_eq!(*athena.started.lock().unwrap(), [part, all]);
}

/// Nothing is started for it, here or in Athena, so nothing is there to be said again.
#[test]
fn what_is_not_athenas_request_is_refused() {
    let athena = Arc::new(fake_athena::Athena::default());
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));
    let refused = |operation: &str, request: Value| {
        let (status, body) = call(&address, operation, request);
        assert_eq!(status, 400, "{operation}: {body}");
        assert_eq!(body["__type"], "InvalidRequestException");
    };
    let mut large = request(COUNT, "a");
    large["QueryExecutionContext"]["Database"] = json!(vec![0; 100_000]);
    refused("StartQueryExecution", large);
    let mut no_text = request(COUNT, "b");
    no_text["QueryString"] = json!([COUNT]);
    refused("StartQueryExecution", no_text);
    refused("GetQueryExecution", json!({ "QueryExecutionId": 1 }));
    refused(
        "BatchGetQueryExecution",
        json!({ "QueryExecutionIds": [[]] }),
    );
    assert!(athena.started.lock().unwrap().is_empty());
}

/// A client asks again by the same token, which stands for one query.
#[test]
fn athenas_clients_may_ask_again() {
    let athena = Arc::new(fake_athena::Athena::default());
    let halves = "SELECT id / 2 AS half FROM events WHERE id = 105";
    let says = Says::Rows(vec![("half", "bigint")], vec![some(&["52"])]);
    athena.answers.lock().unwrap().insert(halves.into(), says);
    let address = start_beside(&Arc::new(warehouse()), SETTINGS, Some(&athena));
    // The workgroup's settings are known from here on.
    let id = begin(&address, COUNT, "a");

    // As often as the server itself asks again.
    *athena.busy.lock().unwrap() = 4;
    let (status, busy) = call(&address, "StartQueryExecution", request(halves, "b"));
    assert_eq!(status, 400, "{busy}");
    let kind = busy["__type"].as_str().unwrap();
    assert!(kind.ends_with("TooManyRequestsException"), "{busy}");
    assert_eq!(begin(&address, halves, "b"), "0");
    *athena.busy.lock().unwrap() = 1;
    assert_eq!(begin(&address, halves, "c"), "1");

    let (status, other) = call(&address, "StartQueryExecution", request(halves, "a"));
    assert_eq!(status, 400, "{other}");
    assert!(other["Message"].as_str().unwrap().contains("do not match"));

    let mut page = named(&id);
    page["NextToken"] = json!(u64::MAX.to_string());
    let (status, page) = call(&address, "GetQueryResults", page);
    assert_eq!((status, &page["ResultSet"]["Rows"]), (200, &json!([])));
}

/// An answer that cannot be left in S3 is none: some clients read it there alone.
#[test]
fn athena_answers_where_nothing_may_be_written() {
    let served = Arc::new(Served {
        read_only: true,
        ..warehouse()
    });
    let athena = Arc::new(fake_athena::Athena::default());
    let says = Says::Rows(vec![("_col0", "bigint")], vec![some(&["299"])]);
    athena.answers.lock().unwrap().insert(COUNT.into(), says);
    let address = start_beside(&served, SETTINGS, Some(&athena));
    assert_eq!(begin(&address, COUNT, "a"), "0");

    // Where Athena keeps answers itself, nothing is written.
    let managed = json!({ "ManagedQueryResultsConfiguration": { "Enabled": true } });
    let athena = Arc::new(fake_athena::Athena::default());
    *athena.workgroup.lock().unwrap() = Some(managed);
    let address = start_beside(&served, SETTINGS, Some(&athena));
    let id = begin(&address, COUNT, "a");
    let described = finished(&address, &id);
    assert!(described["ResultConfiguration"].is_null(), "{described}");
    assert!(athena.started.lock().unwrap().is_empty());
}

/// A query whose client has gone on to ask after it by our name, when it goes to Athena or stops.
#[test]
fn a_long_query_is_stopped_or_goes_on_in_athena() {
    let served = Arc::new(warehouse());
    let athena = Arc::new(fake_athena::Athena::default());
    let says = Says::Rows(vec![("_col0", "bigint")], vec![some(&["1"])]);
    athena.answers.lock().unwrap().insert(SUM.into(), says);
    let mut settings = Settings {
        hold: Duration::from_millis(50),
        ..SETTINGS
    };
    let address = start_beside(&served, settings, Some(&athena));

    // While the store says nothing, a query ends only by what is done to it.
    let silent = served.failures.lock().unwrap();
    let stopped = begin(&address, SUM, "a");
    let (status, early) = call(&address, "GetQueryResults", named(&stopped));
    assert_eq!(status, 400, "{early}");
    assert_eq!(call(&address, "StopQueryExecution", named(&stopped)).0, 200);
    assert_eq!(finished(&address, &stopped)["Status"]["State"], "CANCELLED");
    drop(silent);

    // Another server, whose cache has nothing of the first query's.
    settings.time = Some(Duration::from_millis(200));
    let address = start_beside(&served, settings, Some(&athena));
    let silent = served.failures.lock().unwrap();
    let id = begin(&address, SUM, "b");
    assert!(id.len() == 36, "{id}");
    let described = finished(&address, &id);
    assert_eq!(described["QueryExecutionId"], id);
    assert_eq!(described["Status"]["State"], "SUCCEEDED");
    let (_, answer) = call(&address, "GetQueryResults", named(&id));
    assert_eq!(cells(&answer), [["_col0"], ["1"]]);
    assert_eq!(athena.started.lock().unwrap().len(), 1);
    drop(silent);
}

/// Of another dialect, or of a name that is another table in Athena, a query would have either's
/// answer.
#[test]
fn athena_must_read_the_queries_alike() {
    let refused = |name, dialect| {
        let athena = beside("http://127.0.0.1:1");
        let settings = Settings {
            dialect,
            ..SETTINGS
        };
        let lake = client(&Arc::new(warehouse()), TOKEN);
        let tables = Tables::Named(vec![table(name, "events")]);
        let server = Server::new(lake, Mode::Beside(Box::new(athena), tables), settings);
        server.err().expect("it is refused").to_string()
    };
    let why = refused("e", Dialect::Trino);
    assert!(why.contains("Athena would read db.e"), "{why}");
    let why = refused("events", Dialect::DuckDb);
    assert!(why.contains("Trino's SQL"), "{why}");
}

/// The `wcol-server` command, ended with the test.
struct Command(std::process::Child);

impl Drop for Command {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// `wcol-server --athena db` as a container on EKS has it, but that AWS is this process: the
/// command, and its address.
fn command(served: &Arc<Served>, athena: &Arc<fake_athena::Athena>) -> (Command, String) {
    let s3 = warehouse::serve(Arc::clone(served), "127.0.0.1:0").unwrap();
    let aws = format!("http://{}", fake_athena::serve(Arc::clone(athena)));
    let token = Path::new(env!("CARGO_TARGET_TMPDIR")).join("pod-token");
    std::fs::write(&token, fake_athena::POD_TOKEN).unwrap();
    let child = std::process::Command::new(env!("CARGO_BIN_EXE_wcol-server"))
        .args(["--listen", "127.0.0.1:0"])
        .env_clear()
        .env("WCOL_ATHENA", "db")
        .env("WCOL_MEMORY", "1000000000")
        // The flag goes before it.
        .env("WCOL_LISTEN", "nowhere")
        .env("WCOL_CACHE", "")
        .env("AWS_REGION", "eu-west-1")
        .env("AWS_ENDPOINT_URL_S3", format!("http://{s3}"))
        .env("AWS_ENDPOINT_URL_ATHENA", &aws)
        .env("AWS_ENDPOINT_URL_GLUE", &aws)
        .env("AWS_CONTAINER_CREDENTIALS_FULL_URI", format!("{aws}/keys"))
        .env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", &token)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut command = Command(child);
    let mut said = BufReader::new(command.0.stderr.take().unwrap()).lines();
    let address = (said.by_ref().map(Result::unwrap))
        .inspect(|line| println!("{line}"))
        .find_map(|line| Some(format!("http://{}", line.strip_prefix("listening on ")?)))
        .expect("it listens");
    // Whoever stops reading ends a process that writes.
    thread::spawn(move || {
        said.map(Result::unwrap)
            .for_each(|line| eprintln!("{line}"))
    });
    (command, address)
}

/// The first query of a table goes to Athena, and once Glue has said where the table is, the next
/// ones run here; one that Lake Formation governs stays Athena's.
#[test]
fn the_command_learns_athenas_tables_with_a_containers_role() {
    let served = Arc::new(warehouse());
    let location = served.tables.lock().unwrap()["db/tables/events"].clone();
    let described = |governed: bool| {
        json!({
            "IsRegisteredWithLakeFormation": governed,
            "Parameters": { "table_type": "ICEBERG", "metadata_location": location },
        })
    };
    let athena = Arc::new(fake_athena::Athena::default());
    athena.tables.lock().unwrap().extend([
        ("events".to_owned(), described(false)),
        ("salaries".to_owned(), described(true)),
        ("seen".to_owned(), json!({ "TableType": "VIRTUAL_VIEW" })),
        (
            "old".to_owned(),
            json!({ "TableType": "EXTERNAL_TABLE", "Parameters": { "EXTERNAL": "TRUE" } }),
        ),
    ]);
    let (_command, address) = command(&served, &athena);
    let healthy = |address: &str| {
        let asked = std::process::Command::new(env!("CARGO_BIN_EXE_wcol-server"))
            .arg("--health")
            .env("WCOL_LISTEN", address)
            .output();
        asked.unwrap().status.success()
    };
    assert!(healthy(address.strip_prefix("http://").unwrap()));
    assert!(!healthy("127.0.0.1:1"));
    // A query of a WITH is no table, and needs none of its name.
    let sql =
        r#"WITH big AS (SELECT id FROM "db"."Events" WHERE id > 397) SELECT COUNT(*) FROM big"#;
    let theirs = |id: &str| id.len() < 36;
    let first = begin(&address, sql, "0");
    assert!(theirs(&first), "{first}");
    // Nor do a table that Lake Formation governs, a view and one that is not Iceberg, by any name.
    let never = [
        "SELECT COUNT(*) FROM salaries",
        r#"SELECT COUNT(*) FROM "db"."seen""#,
        "SELECT COUNT(*) FROM AwsDataCatalog.DB.old",
    ];
    let stay_there = |time: &str| {
        for sql in never {
            let id = begin(&address, sql, &format!("{sql} {time}"));
            assert!(theirs(&id), "{sql}: {id}");
            assert_eq!(athena.started.lock().unwrap().last().unwrap(), sql);
        }
    };
    stay_there("first");
    let began = Instant::now();
    let ours = (1..)
        .find_map(|n: u32| {
            assert!(
                began.elapsed() < Duration::from_secs(30),
                "it was never learned"
            );
            thread::sleep(Duration::from_millis(500));
            let id = begin(&address, sql, &n.to_string());
            (!theirs(&id)).then_some(id)
        })
        .unwrap();
    let (_, answer) = call(&address, "GetQueryResults", named(&ours));
    assert_eq!(cells(&answer), [["_col0"], ["2"]]);
    let written = served.written.lock().unwrap();
    assert!(written.contains_key(&format!("s3://results/{ours}.csv")));
    stay_there("again");
    let status = got(get(&format!("{address}/status")).call()).body;
    for (table, said) in [
        ("salaries", "Lake Formation"),
        ("seen", "Iceberg"),
        ("old", "Iceberg"),
    ] {
        let why = status["tables"][table]["error"].as_str().unwrap();
        assert!(why.contains(said), "{table}: {why}");
    }
}

/// Its connections are opened once at the start, not again at the first refresh.
#[test]
fn opens_its_connections_once() {
    let served = Arc::new(warehouse());
    let address = start(&served, SETTINGS);
    served.asked.lock().unwrap().clear();
    // Many refreshes.
    thread::sleep(SETTINGS.refresh * 20);
    assert_eq!(ask(&address, COUNT).status, 200);
    let asked = served.asked.lock().unwrap().len();
    assert_eq!(asked, 0, "requests to S3 after the start");
}
