//! Queries over HTTP, from a server in this process over `warehouse`'s tables.

mod common;
mod warehouse;

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use common::athena::Says;
use common::TOKEN;
use serde_json::{json, Value};
use warehouse::{client, table, warehouse};
use wcol_plan::plan::job::Dialect;
use wcol_server::athena::{self, Athena};
use wcol_server::lake::Limits;
use wcol_server::server::{Server, Settings};

const SETTINGS: Settings = Settings {
    dialect: Dialect::DuckDb,
    at_once: 2,
    limits: Limits {
        scans: 2,
        memory: 1 << 30,
        row_cap: 0,
        ahead: 32 << 20,
        time: Some(Duration::from_secs(20)),
    },
    workers: 2,
    heavy: 1 << 30,
    wait: Duration::from_secs(20),
    refresh: Duration::from_millis(20),
    stale: Duration::from_secs(20),
};
const COUNT: &str = "SELECT COUNT(*) FROM events";
/// It reads rows, where the count is in the metadata.
const SUM: &str = "SELECT SUM(id) FROM events WHERE id <> 7";

/// The address of a server of `events` and `trimmed`.
fn start(served: &Arc<common::Lake>, settings: Settings) -> String {
    start_beside(served, settings, None)
}

/// The address of one that hands `athena`, if there is one, what it does not answer.
fn start_beside(
    served: &Arc<common::Lake>,
    settings: Settings,
    athena: Option<&Arc<common::athena::Athena>>,
) -> String {
    let dialect = match athena {
        Some(_) => Dialect::Trino,
        None => settings.dialect,
    };
    let settings = Settings {
        dialect,
        ..settings
    };
    let athena = athena.map(|athena| {
        Athena::new(athena::Config {
            endpoint: format!("http://{}", common::athena::serve(Arc::clone(athena))),
            database: "db".into(),
            workgroup: None,
        })
    });
    let tables = vec![table("events", "events"), table("trimmed", "trimmed")];
    let server = Server::new(client(served, TOKEN), tables, settings, athena).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || server.serve(listener));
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

fn got(sent: Result<ureq::Response, ureq::Error>) -> Got {
    let response = match sent {
        Ok(response) | Err(ureq::Error::Status(_, response)) => response,
        Err(why) => panic!("{why}"),
    };
    Got {
        status: response.status(),
        retry_after: response.header("retry-after").map(str::to_owned),
        timing: response.header("server-timing").map(str::to_owned),
        engine: response.header("x-wcol-engine").map(str::to_owned),
        reason: response.header("x-wcol-reason").map(str::to_owned),
        body: serde_json::from_reader(response.into_reader()).unwrap(),
    }
}

fn ask(address: &str, sql: &str) -> Got {
    got(ureq::post(&format!("{address}/query")).send_string(sql))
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
    assert_eq!(
        got(ureq::get(&format!("{address}/query")).call()).status,
        404
    );
    // And it still answers.
    assert_eq!(ask(&address, COUNT).status, 200);
    let status = got(ureq::get(&format!("{address}/status")).call()).body;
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
        Arc::new(common::Lake {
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
    hasty.limits.time = Some(Duration::from_millis(50));
    let got = ask(&start(&slow(), hasty), SUM);
    assert_eq!(got.status, 400);
    assert!(
        got.body["error"].as_str().unwrap().contains("time limit"),
        "{}",
        got.body
    );
}

/// Of heavy queries half as many run at once, so others are not turned away with them.
#[test]
fn heavy_queries_leave_turns_for_others() {
    let served = Arc::new(common::Lake {
        latency: Duration::from_millis(400),
        ..warehouse()
    });
    let settings = Settings {
        heavy: 0,
        wait: Duration::from_millis(100),
        ..SETTINGS
    };
    let address = start(&served, settings);
    thread::scope(|scope| {
        let heavy: Vec<_> = (0..4).map(|_| scope.spawn(|| ask(&address, SUM))).collect();
        thread::sleep(Duration::from_millis(50));
        // It is answered from the metadata, and scans nothing.
        assert_eq!(ask(&address, COUNT).status, 200);
        let asked = heavy.into_iter().map(|asked| asked.join().unwrap());
        let answered: Vec<_> = asked.filter(|got| got.status == 200).collect();
        assert_eq!(answered.len(), 1);
        let ids = (100..400).filter(|id| *id != 150).sum::<i64>();
        assert_eq!(answered[0].body["rows"], json!([[ids]]));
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
    let athena = Arc::new(common::athena::Athena::default());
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

    let status = got(ureq::get(&format!("{address}/status")).call()).body;
    let answered = json!({ "wcol": 1, "athena": 4, "athena_scanned": 3000 });
    assert_eq!(status["answered"], answered);
}

#[test]
fn a_query_runs_once_in_athena() {
    let sql = "INSERT INTO events SELECT * FROM events";
    let athena = Arc::new(common::athena::Athena::default());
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
        Arc::new(common::Lake {
            latency: Duration::from_millis(400),
            ..warehouse()
        })
    };
    let ids = (100..400).filter(|id| *id != 150).sum::<i64>();
    let athena = Arc::new(common::athena::Athena::default());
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
    hasty.limits.time = Some(Duration::from_millis(50));
    let address = start_beside(&served(), hasty, Some(&athena));
    assert_eq!(by(ask(&address, SUM), "athena", "time limit"), wanted);
}

#[test]
fn reads_athenas_pages_up_to_the_row_cap() {
    let sql = "SELECT id / 1 AS n FROM events";
    let rows = |count: usize| (0..count).map(|n| some(&[&n.to_string()])).collect();
    let athena = Arc::new(common::athena::Athena::default());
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

/// Of another dialect, or of a name that is another table in Athena, a query would have either's
/// answer.
#[test]
fn athena_must_read_the_queries_alike() {
    let refused = |name, dialect| {
        let athena = Athena::new(athena::Config {
            endpoint: "http://127.0.0.1:1".into(),
            database: "db".into(),
            workgroup: None,
        });
        let settings = Settings {
            dialect,
            ..SETTINGS
        };
        let lake = client(&Arc::new(warehouse()), TOKEN);
        let server = Server::new(lake, vec![table(name, "events")], settings, Some(athena));
        server.err().expect("it is refused").to_string()
    };
    let why = refused("e", Dialect::Trino);
    assert!(why.contains("Athena would read db.e"), "{why}");
    let why = refused("events", Dialect::DuckDb);
    assert!(why.contains("Trino's SQL"), "{why}");
}
