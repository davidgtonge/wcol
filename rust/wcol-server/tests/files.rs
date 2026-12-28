//! Queries over files on this machine: alone, with no catalog or store, and beside Iceberg tables.

#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../../wcol-remote/tests/server/mod.rs"]
mod server;
mod warehouse;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use server::Reply;
use warehouse::TOKEN;
use wcol::query;
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_data::stop::Until;
use wcol_server::engine::{Engine, Limits};
use wcol_server::tables::{Table, Version};

const LIMITS: Limits = Limits {
    workers: 2,
    memory: 1 << 30,
    row_cap: 0,
    answer: u64::MAX,
    ahead: 32 << 20,
};

/// A folder of `test`'s own, with nothing in it.
fn folder(test: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

fn files(name: &str, files: &[&Path]) -> Table {
    Table::Files(query::Table {
        name: name.into(),
        files: files.iter().map(|&file| file.into()).collect(),
        types: Vec::new(),
        uncut: false,
    })
}

fn rows(engine: &Engine, tables: &[Version], sql: &str) -> WcolResult<Value> {
    let planned = engine.plan(tables, sql.into(), LIMITS, &Until::Never)?;
    let answer = planned.run(LIMITS.workers)??;
    let answer: Value = serde_json::from_str(&answer.json).unwrap();
    Ok(answer["rows"].clone())
}

#[test]
fn files_need_no_lake_and_join_the_tables_of_one() {
    let folder = folder("joined");
    let names = folder.join("names.csv");
    std::fs::write(&names, "id,name\n100,a\n150,gone\n399,b\n").unwrap();
    let names = files("names", &[&names]);

    let alone = Engine { remote: None };
    let version = alone.locate(&names, None, &Until::Never).unwrap();
    let sql = "SELECT name FROM names WHERE id > 120 ORDER BY name";
    assert_eq!(
        rows(&alone, &[version], sql).unwrap(),
        json!([["b"], ["gone"]])
    );
    let events = warehouse::table("events", "events");
    assert_eq!(
        alone
            .locate(&events, None, &Until::Never)
            .err()
            .unwrap()
            .class(),
        ErrorClass::BadInput
    );

    let engine = warehouse::client(&Arc::new(warehouse::warehouse()), TOKEN);
    let sql = "SELECT names.name FROM events JOIN names ON events.id = names.id ORDER BY name";
    // In either order, as the planner numbers their files together.
    for tables in [[&events, &names], [&names, &events]] {
        let versions = tables.map(|table| engine.locate(table, None, &Until::Never).unwrap());
        assert_eq!(
            rows(&engine, &versions, sql).unwrap(),
            json!([["a"], ["b"]])
        );
    }
}

/// A version stays what it was when it is replaced, and is no answer once it is written over.
#[test]
fn a_file_is_read_as_the_version_that_was_opened() {
    let path = folder("versions").join("t.csv");
    let engine = Engine { remote: None };
    let table = files("t", &[&path]);
    let sum = |version: &Version| {
        rows(
            &engine,
            std::slice::from_ref(version),
            "SELECT SUM(id) FROM t",
        )
    };

    std::fs::write(&path, "id\n1\n2\n").unwrap();
    let first = engine.read(&table, None, &Until::Never).unwrap();
    let held = engine.read(&table, Some(&first), &Until::Never).unwrap();
    let is_same = |a: &Version, b: &Version| match (a, b) {
        (Version::Files(a), Version::Files(b)) => Arc::ptr_eq(a, b),
        _ => false,
    };
    assert!(is_same(&first, &held));

    let next = path.with_extension("next");
    std::fs::write(&next, "id\n10\n20\n30\n").unwrap();
    std::fs::rename(&next, &path).unwrap();
    let second = engine.read(&table, Some(&first), &Until::Never).unwrap();
    assert!(!is_same(&first, &second));
    assert_eq!(sum(&first).unwrap(), json!([[3]]));
    assert_eq!(sum(&second).unwrap(), json!([[60]]));

    std::fs::write(&path, "id\n7\n").unwrap();
    assert_eq!(sum(&second).unwrap_err().class(), ErrorClass::Retryable);
    let third = engine.read(&table, Some(&second), &Until::Never).unwrap();
    assert_eq!(sum(&third).unwrap(), json!([[7]]));
}

/// Of other rows, and as large as each other.
const FILES: [&str; 2] = ["partitioned/data-1.parquet", "partitioned/data-2.parquet"];

const MONDAY: &str = "Mon, 01 Jan 2024 00:00:00 GMT";
const TUESDAY: &str = "Tue, 02 Jan 2024 00:00:00 GMT";

struct Hosted {
    /// Its `ETag` and its `Last-Modified` time.
    stamps: [String; 2],
    bytes: Vec<u8>,
}

/// Parquet files at URLs, whose bytes and version may change.
#[derive(Default)]
struct Site {
    /// By their paths, with their queries: each file.
    files: Mutex<BTreeMap<String, Hosted>>,
    asked: AtomicUsize,
}

impl Site {
    fn put(&self, path: &str, stamps: [&str; 2], file: &str) {
        let bytes = std::fs::read(warehouse::fixtures().join(file)).unwrap();
        let stamps = stamps.map(str::to_owned);
        let file = Hosted { stamps, bytes };
        self.files.lock().unwrap().insert(path.into(), file);
    }

    fn serve(self: &Arc<Self>) -> String {
        let site = Arc::clone(self);
        let address = server::serve("127.0.0.1:0", move |request| {
            site.asked.fetch_add(1, Ordering::Relaxed);
            let files = site.files.lock().unwrap();
            let Some(Hosted { stamps, bytes }) = files.get(&request.path) else {
                return Reply::status(404);
            };
            let [etag, modified] = stamps;
            Reply::bytes(request, bytes, etag).with("last-modified", modified)
        });
        format!("http://{}", address.unwrap())
    }

    /// The requests since this was last called.
    fn asked(&self) -> usize {
        self.asked.swap(0, Ordering::Relaxed)
    }
}

/// A file at a URL is fetched once, however often it is read, until it changes there; and two whose
/// addresses differ by their query alone are two.
#[test]
fn a_file_at_a_url_is_kept_until_it_changes() {
    let site = Arc::new(Site::default());
    site.put("/t.parquet?id=1", ["\"v1\"", MONDAY], FILES[0]);
    let at = site.serve();
    let table = |id: u32| files("t", &[Path::new(&format!("{at}/t.parquet?id={id}"))]);
    let engine = warehouse::remote(None);
    let sql = "SELECT * FROM t";
    let ask = |version: &Version| rows(&engine, std::slice::from_ref(version), sql);

    let first = engine.read(&table(1), None, &Until::Never).unwrap();
    let answer = ask(&first).unwrap();
    assert!(site.asked() > 0);
    assert_eq!(ask(&first).unwrap(), answer);
    assert_eq!(site.asked(), 0, "all of it is in the cache");
    engine.read(&table(1), Some(&first), &Until::Never).unwrap();
    assert_eq!(site.asked(), 1, "whether it changed");

    site.put("/t.parquet?id=1", ["\"v2\"", MONDAY], FILES[1]);
    let second = engine.read(&table(1), Some(&first), &Until::Never).unwrap();
    let changed = ask(&second).unwrap();
    assert_ne!(changed, answer);

    site.put("/t.parquet?id=2", ["\"v2\"", MONDAY], FILES[0]);
    let other = engine.read(&table(2), None, &Until::Never).unwrap();
    assert_eq!(ask(&other).unwrap(), answer);
    assert_eq!(ask(&second).unwrap(), changed);
}

/// A file is another if either of its server's stamps is: nothing kept of the old one is used for it.
/// A query of the old one says that it changed, and not where it is.
#[test]
fn a_file_is_another_when_one_of_its_stamps_changes() {
    const WEAK: &str = "W/\"1\"";
    let read = |engine: &Engine, table: &Table, held: Option<&Version>| {
        engine.read(table, held, &Until::Never).unwrap()
    };
    let ask = |engine: &Engine, version: &Version| {
        rows(engine, std::slice::from_ref(version), "SELECT * FROM t")
    };
    for stamps in [[WEAK, TUESDAY], ["W/\"2\"", MONDAY]] {
        let site = Arc::new(Site::default());
        let at = site.serve();
        let table = files("t", &[Path::new(&format!("{at}/t.parquet"))]);
        let [engine, unread, new] = [(); 3].map(|()| warehouse::remote(None));

        site.put("/t.parquet", [WEAK, MONDAY], FILES[0]);
        let first = read(&engine, &table, None);
        let answer = ask(&engine, &first).unwrap();
        let old = read(&unread, &table, None);

        site.put("/t.parquet", stamps, FILES[1]);
        let changed = ask(&new, &read(&new, &table, None)).unwrap();
        assert_ne!(changed, answer);
        let second = read(&engine, &table, Some(&first));
        assert_eq!(ask(&engine, &second).unwrap(), changed, "{stamps:?}");

        let why = ask(&unread, &old).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Retryable);
        let why = why.to_string();
        assert!(why.contains("it changed while a query read it"), "{why}");
        assert!(!why.contains(&at) && !why.contains("t.parquet"), "{why}");
    }
}

/// What was asked for ahead of its scans is for rows that nobody wants. One worker has four scans, of
/// twenty files each, which read a few of theirs ahead themselves. The last five of each are silent,
/// and the first answers once one of those was asked for.
#[test]
fn a_query_that_has_its_rows_waits_for_no_others() {
    const SILENT: Duration = Duration::from_secs(20);
    let bytes = std::fs::read(warehouse::fixtures().join(FILES[0])).unwrap();
    let (runs, asked) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let at = {
        let (runs, asked) = (Arc::clone(&runs), Arc::clone(&asked));
        server::serve("127.0.0.1:0", move |request| {
            let file = request.path.trim_matches(|c: char| !c.is_ascii_digit());
            let place = file.parse::<u32>().unwrap() % 20;
            if runs.load(Ordering::Relaxed) && place >= 15 {
                asked.store(true, Ordering::Relaxed);
                std::thread::sleep(SILENT);
            }
            while runs.load(Ordering::Relaxed) && place == 0 && !asked.load(Ordering::Relaxed) {
                std::thread::yield_now();
            }
            Reply::bytes(request, &bytes, "\"v1\"")
        })
    };
    let at = at.unwrap();
    let urls = (0..80).map(|file| format!("http://{at}/{file}.parquet"));
    let table = Table::Files(query::Table {
        name: "t".into(),
        files: urls.map(Into::into).collect(),
        types: Vec::new(),
        uncut: false,
    });
    let engine = warehouse::remote(None);
    let version = engine.read(&table, None, &Until::Never).unwrap();
    runs.store(true, Ordering::Relaxed);
    let began = Instant::now();
    let sql = "SELECT id FROM t WHERE id % 2 < 2 LIMIT 1";
    let limits = Limits {
        workers: 1,
        ..LIMITS
    };
    let versions = [version];
    let planned = (engine.plan(&versions, sql.into(), limits, &Until::Never)).unwrap();
    planned.run(limits.workers).unwrap().unwrap();
    assert!(began.elapsed() < SILENT / 2, "{:?}", began.elapsed());
}

/// Without what reads files elsewhere, none is asked for.
#[test]
fn an_engine_of_files_here_reads_no_url() {
    let site = Arc::new(Site::default());
    let table = files("t", &[Path::new(&format!("{}/t.parquet", site.serve()))]);
    let refused = Engine { remote: None }
        .locate(&table, None, &Until::Never)
        .err()
        .unwrap();
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert_eq!(site.asked(), 0);
}

/// A server with room for few files, by the command.
#[cfg(unix)]
struct Few {
    /// What it said before it listened.
    warned: Vec<String>,
    address: String,
    /// What it says since. It ends if nobody could hear it.
    says: std::io::Lines<BufReader<std::process::ChildStderr>>,
    process: Running,
}

#[cfg(unix)]
impl Few {
    /// Of table `ids`, of file `source`, with the files that `limit` allows.
    fn start(source: &str, limit: &str) -> Self {
        let run = format!("{limit}; exec \"$@\"");
        let served = Command::new("/bin/sh")
            .args(["-c", &run, "sh", env!("CARGO_BIN_EXE_wcol-server")])
            .args(["--source", &format!("ids={source}")])
            .args(["--listen", "127.0.0.1:0"])
            .stderr(Stdio::piped())
            .spawn();
        let mut process = Running(served.unwrap());
        let mut says = BufReader::new(process.0.stderr.take().unwrap()).lines();
        let mut warned = Vec::new();
        loop {
            let line = says.next().expect("it ended").unwrap();
            match line.strip_prefix("listening on ") {
                None => warned.push(line),
                Some(address) => {
                    return Self {
                        warned,
                        address: address.into(),
                        says,
                        process,
                    }
                }
            }
        }
    }

    /// So many connections that ask nothing.
    fn hold(&self, connections: usize) -> Vec<std::net::TcpStream> {
        let open = |_| std::net::TcpStream::connect(&self.address).unwrap();
        (0..connections).map(open).collect()
    }

    /// As [`Self::hold`], of more than it has files for, once it says so.
    fn fill(&mut self) -> Vec<std::net::TcpStream> {
        let held = self.hold(60);
        let refused = self
            .says
            .by_ref()
            .map_while(Result::ok)
            .any(|line| is_refusal(&line));
        assert!(refused, "it ended");
        held
    }

    /// Have it answer `sql` with `status` and a text that has `says`, on a connection that `agent`
    /// keeps. It is asked again until it does, as it takes the server a while to see that connections
    /// were closed. So an answer before that one must leave nothing that keeps it from coming.
    fn ask(&self, agent: &ureq::Agent, sql: &str, (status, says): (u16, &str)) {
        let began = std::time::Instant::now();
        loop {
            let asked = agent.post(&format!("http://{}/query", self.address));
            let given = asked.send(sql).and_then(|answer| {
                let status = answer.status().as_u16();
                Ok((status, answer.into_body().read_to_string()?))
            });
            match given {
                Ok((given, answer)) if given == status && answer.contains(says) => return,
                given => assert!(began.elapsed().as_secs() < 20, "{given:?}"),
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

/// What it says of a connection that it could not accept.
#[cfg(unix)]
fn is_refusal(line: &str) -> bool {
    line.starts_with("accepting a connection")
}

#[cfg(unix)]
fn agent() -> ureq::Agent {
    let agent = ureq::Agent::config_builder()
        .timeout_global(Some(std::time::Duration::from_secs(20)))
        .http_status_as_error(false);
    agent.build().into()
}

/// A file of one row.
#[cfg(unix)]
fn ids(test: &str) -> String {
    let path = folder(test).join("ids.csv");
    std::fs::write(&path, "id\n7\n").unwrap();
    path.display().to_string()
}

/// Each of its connections is one.
#[cfg(unix)]
#[test]
fn the_command_makes_room_for_its_connections() {
    let served = Few::start(&ids("soft"), "ulimit -S -n 40");
    assert!(served.warned.is_empty(), "{:?}", served.warned);
    let _held = served.hold(100);
    served.ask(&agent(), "SELECT id FROM ids", (200, "[[7]]"));

    let served = Few::start(&ids("hard"), "ulimit -n 40");
    let few = "this process may open 40 files, and its connections may need 256:";
    assert!(served.warned[0].starts_with(few), "{:?}", served.warned);
}

/// A client that comes when no file is left is answered once others have gone, and the log is not
/// filled meanwhile.
#[cfg(unix)]
#[test]
fn a_client_waits_while_no_file_is_left() {
    let mut served = Few::start(&ids("no-file-left"), "ulimit -n 40");
    drop(served.fill());
    served.ask(&agent(), "SELECT id FROM ids", (200, "[[7]]"));

    drop(served.process);
    let said = served.says.map_while(Result::ok);
    let more = said.filter(|line| is_refusal(line)).count();
    assert!(more < 9, "{more} more lines");
}

/// A query with no file left for a connection of its own fails as one that may be asked again.
#[cfg(unix)]
#[test]
fn a_query_may_be_asked_again_when_no_file_is_left_for_its_reads() {
    let bytes = std::fs::read(warehouse::fixtures().join(FILES[0])).unwrap();
    let is_full = Arc::new(AtomicBool::new(false));
    let site = {
        let is_full = Arc::clone(&is_full);
        server::serve("127.0.0.1:0", move |request| {
            // A query that finds a file after all gets nothing that would be kept for the next.
            let answer = match is_full.load(Ordering::Relaxed) {
                true => Reply::status(503),
                false => Reply::bytes(request, &bytes, "\"v1\""),
            };
            // Each request needs a connection of its own. Were it not told, the server might keep one
            // that is closed, and have its file for the next.
            Reply {
                close: true,
                ..answer.with("connection", "close")
            }
        })
    };
    let source = format!("http://{}/ids.parquet", site.unwrap());
    let mut served = Few::start(&source, "ulimit -n 40");
    // This one's connection is open before the others are.
    let agent = agent();
    served.ask(&agent, "SELECT", (400, ""));

    is_full.store(true, Ordering::Relaxed);
    let held = served.fill();
    served.ask(&agent, "SELECT * FROM ids", (503, "Too many open files"));
    drop(held);
    is_full.store(false, Ordering::Relaxed);
    served.ask(&agent, "SELECT * FROM ids", (200, ""));
}

struct Running(std::process::Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The command serves files with nothing in its environment.
#[test]
fn the_command_serves_files() {
    let path = folder("command").join("days.csv");
    std::fs::write(&path, "day,code\n2013-07-14,1\n2013-07-15,2\n").unwrap();
    let source = format!("days={}", path.display());
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol-server"));
        command.env_clear().args(["--source", &source]);
        command
    };
    let sql = "SELECT code FROM days WHERE day > '2013-07-14'";
    let one = |args: &[&str]| {
        // As the image has it, whose server's settings are not for one query.
        let mut command = command();
        command.env("WCOL_LISTEN", "0.0.0.0:8080");
        let ran = command.args(args).arg(sql).output().unwrap();
        assert!(ran.status.success(), "{ran:?}");
        serde_json::from_slice::<Value>(&ran.stdout).unwrap()["rows"].take()
    };
    assert_eq!(one(&[]), json!([[2]]));
    assert_eq!(one(&["--types", "code=VARCHAR"]), json!([["2"]]));

    let served = command()
        .args(["--listen", "127.0.0.1:0"])
        .stderr(Stdio::piped())
        .spawn();
    let mut served = Running(served.unwrap());
    let mut said = BufReader::new(served.0.stderr.take().unwrap()).lines();
    let line = said.next().unwrap().unwrap();
    let address = line.strip_prefix("listening on ").unwrap();
    let asked = ureq::post(&format!("http://{address}/query")).send(sql);
    let answer: Value = serde_json::from_reader(asked.unwrap().into_body().into_reader()).unwrap();
    assert_eq!(answer["rows"], json!([[2]]));
    let status = ureq::get(&format!("http://{address}/status")).call();
    let status: Value = serde_json::from_reader(status.unwrap().into_body().into_reader()).unwrap();
    assert!(status["tables"]["days"]["age"].is_number(), "{status}");
    assert!(status["fetched"].is_null() && status["answered"].is_null());

    for wrong in [["--types", "code=TIME"], ["--listen", "127.0.0.1:0"]] {
        let refused = command().args(wrong).arg(sql).output().unwrap();
        assert!(!refused.status.success(), "{wrong:?}");
    }

    // The disk that it is on may not be mounted.
    let missing = path.with_file_name("not-there");
    let mut refused = Command::new(env!("CARGO_BIN_EXE_wcol-server"));
    let far = [
        "--source",
        "far=http://127.0.0.1:1/a.parquet",
        "--cache-dir",
    ];
    let refused = refused
        .env_clear()
        .args(far)
        .arg(&missing)
        .output()
        .unwrap();
    assert!(!refused.status.success() && !missing.exists());
    let why = String::from_utf8_lossy(&refused.stderr);
    assert!(why.contains("there is no such folder"), "{why}");

    // Whoever asks is told that it is gone, and not where it was.
    std::fs::remove_file(&path).unwrap();
    let folder = path.parent().unwrap().to_str().unwrap();
    loop {
        let status = ureq::get(&format!("http://{address}/status")).call();
        let status = status.unwrap().into_body().read_to_string().unwrap();
        assert!(!status.contains(folder), "{status}");
        if status.contains("could not be read") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}
