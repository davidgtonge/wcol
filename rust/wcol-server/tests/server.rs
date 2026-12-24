//! Queries over HTTP, from a server in this process over `warehouse`'s tables.

mod common;
mod warehouse;

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use common::TOKEN;
use serde_json::{json, Value};
use warehouse::{client, table, warehouse};
use wcol_server::lake::Limits;
use wcol_server::server::{Server, Settings};

const SETTINGS: Settings = Settings {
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
    let tables = vec![table("events", "events"), table("trimmed", "trimmed")];
    let server = Server::new(client(served, TOKEN), tables, settings).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || server.serve(listener));
    address
}

struct Got {
    status: u16,
    retry_after: Option<String>,
    timing: Option<String>,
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
