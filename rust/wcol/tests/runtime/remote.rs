//! Files in S3 and at URLs, read by the `wcol` command from a server in this process: the answers
//! of the same files here, for a known number of requests and bytes.

#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../../../wcol-remote/tests/server/mod.rs"]
mod server;
#[path = "../common/temp.rs"]
mod temp;

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use server::{serve, Pace, Reply, Request};
use temp::TempPath;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::remote::Stores;
use wcol::Threads;
use wcol_data::error::ErrorClass;
use wcol_data::stop::Until;

/// Made up, and in no message.
const SECRET: &str = "HUSH/secret";

fn hits() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
}

/// Serve `file` at every path, as version `etag` says of each request.
fn serve_file(file: &Path, etag: impl Fn(&Request) -> String + Send + Sync + 'static) -> String {
    let path = file.to_path_buf();
    at(serve("127.0.0.1:0", move |request| {
        part(&path, request, &etag(request))
    }))
}

fn at(server: std::io::Result<SocketAddr>) -> String {
    format!("http://{}", server.unwrap())
}

fn part(path: &Path, request: &Request, etag: &str) -> Reply {
    let mut file = File::open(path).unwrap();
    let size = file.metadata().unwrap().len();
    Reply::file(request, size, etag, |part| {
        let mut bytes = vec![0; (part.end - part.start) as usize];
        file.seek(SeekFrom::Start(part.start)).unwrap();
        file.read_exact(&mut bytes).unwrap();
        bytes
    })
}

/// What the command printed, and why it failed if it did.
struct Ran {
    ok: bool,
    out: String,
    err: String,
}

/// Run the command with `args`, its S3 at `endpoint` with made-up keys, and no other settings of
/// this machine's.
fn wcol_at(endpoint: &str, args: &[&str]) -> Ran {
    let ran = Command::new(env!("CARGO_BIN_EXE_wcol"))
        .args(args)
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_SESSION_TOKEN")
        .env("AWS_SHARED_CREDENTIALS_FILE", "no-such-file")
        .env("AWS_CONFIG_FILE", "no-such-file")
        .env("AWS_REGION", "auto")
        .env("AWS_ENDPOINT_URL_S3", endpoint)
        .env("AWS_ACCESS_KEY_ID", "HUSH-ID")
        .env("AWS_SECRET_ACCESS_KEY", SECRET)
        .output()
        .expect("the command runs");
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let (out, err) = (text(ran.stdout), text(ran.stderr));
    assert!(!err.contains("HUSH"), "{err}");
    Ran {
        ok: ran.status.success(),
        out,
        err,
    }
}

fn wcol(args: &[&str]) -> Ran {
    wcol_at("http://127.0.0.1:1", args)
}

/// The answer of `args`, and the requests and bytes it took, if any.
fn answer(ran: Ran) -> (String, Option<(u64, u64)>) {
    assert!(ran.ok, "{}", ran.err);
    let asked = ran.err.trim_end().rsplit_once(", ").and_then(|(_, asked)| {
        let (requests, bytes) = asked.strip_suffix(" bytes")?.split_once(" for ")?;
        let requests = requests.trim_end_matches('s').strip_suffix(" request")?;
        Some((requests.parse().ok()?, bytes.parse().ok()?))
    });
    (ran.out, asked)
}

/// Each query reads no more than it did, in no more requests. A change that lowers a number is
/// welcome; one that raises it makes every query over S3 dearer.
#[test]
fn a_file_elsewhere_answers_as_one_here_in_few_requests() {
    let hits = hits();
    let server = serve_file(&hits, |_| "\"1\"".into());
    let end = 64 << 10;
    for (sql, requests, bytes) in [
        // From the footer alone.
        ("SELECT COUNT(*), MAX(EventDate) FROM hits", 1, end),
        // A column of five row groups.
        ("SELECT SUM(AdvEngineID) FROM hits", 6, end + 24_888),
        // Two, of which one row group's lie side by side.
        (
            "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits \
             GROUP BY RegionID ORDER BY u DESC, RegionID LIMIT 10",
            10,
            end + 622_356,
        ),
        // The row groups whose footer says they may have such rows.
        (
            "SELECT URL, COUNT(*) AS n FROM hits WHERE CounterID = 17 AND IsRefresh = 0 \
             GROUP BY URL ORDER BY n DESC, URL LIMIT 10",
            5,
            end + 1_880_416,
        ),
    ] {
        let here = answer(wcol(&[hits.to_str().unwrap(), sql]));
        assert_eq!(here.1, None);
        for threads in ["1", "4"] {
            let threads = ["--threads", threads];
            let url = format!("{server}/x/hits.parquet?Signature=HUSH");
            let by_url = wcol(&[&[url.as_str(), sql], &threads[..]].concat());
            assert_eq!(
                answer(by_url),
                (here.0.clone(), Some((requests, bytes))),
                "{sql}"
            );
            let by_s3 = wcol_at(
                &server,
                &[&["s3://x/hits.parquet", sql], &threads[..]].concat(),
            );
            assert_eq!(
                answer(by_s3),
                (here.0.clone(), Some((requests, bytes))),
                "{sql}"
            );
        }
    }
}

/// The request that opens a small file brings all of it, so no other is made; nor does a join with
/// one ask more than the other side alone does.
#[test]
fn a_small_file_elsewhere_is_read_as_it_is_opened() {
    let tiny = hits().with_file_name("../tests/fixtures/features/tiny.parquet");
    let size = tiny.metadata().unwrap().len();
    let server = serve_file(&tiny, |_| "\"1\"".into());
    let sql = "SELECT g, COUNT(*) AS c, SUM(n) AS s, MAX(s) AS m FROM t WHERE id > 1 GROUP BY g ORDER BY g";
    let here = answer(wcol(&["--source", &format!("t={}", tiny.display()), sql]));
    let there = answer(wcol(&["--source", &format!("t={server}/t.parquet"), sql]));
    assert_eq!(there, (here.0, Some((1, size))));

    // What is kept of it is memory that the query lacks.
    let table = Table::new("t", vec![format!("{server}/t.parquet").into()]);
    let tables = Stores::default().open(vec![table], &Until::Never).unwrap();
    assert_eq!(tables.memory_beside(1 << 20), (1 << 20) - size);

    // Past so many files none is kept: each then takes requests of its own.
    let many = |files: usize| {
        let names: Vec<_> = (0..files)
            .map(|at| format!("{server}/{at}.parquet"))
            .collect();
        let source = format!("t={}", names.join(","));
        let ran = wcol(&[
            "--source",
            &source,
            "SELECT COUNT(*) AS c, SUM(id) AS s FROM t",
        ]);
        answer(ran).1.unwrap().0
    };
    assert_eq!(many(64), 64);
    assert_eq!(many(65), 130);
}

#[test]
fn several_files_and_a_join_with_one_here_read_as_files_here() {
    let hits = hits();
    let (here, server) = (
        hits.to_str().unwrap(),
        serve_file(&hits, |_| "\"1\"".into()),
    );
    // A footer longer than what is read to open the file.
    let many = TempPath::new("remote-many.parquet");
    let sql = "SELECT * FROM hits LIMIT 40000";
    let to = many.to_str().unwrap();
    let wrote = wcol(&[here, sql, "--output", to, "--target-row-group-rows", "2000"]);
    assert!(wrote.ok, "{}", wrote.err);
    let long = serve_file(&many, |_| "\"1\"".into());

    let sql = "SELECT a.RegionID, COUNT(*) AS n, MAX(b.URL) AS u FROM a JOIN b \
               ON a.WatchID = b.WatchID GROUP BY a.RegionID ORDER BY n DESC, a.RegionID LIMIT 20";
    let run = |a: String, b: String| {
        let (a, b) = (format!("a={a}"), format!("b={b}"));
        answer(wcol_at(&server, &["--source", &a, "--source", &b, sql]))
    };
    let expected = run(format!("{here},{here}"), to.into());
    assert_eq!(expected.1, None);
    let mixed = run(
        format!("{here},s3://x/hits.parquet"),
        format!("{long}/b.parquet"),
    );
    assert_eq!(mixed.0, expected.0);
    assert!(mixed.1.is_some());
    let turned = run(format!("{server}/a.parquet,{here}"), to.into());
    assert_eq!(turned.0, expected.0);
}

/// A join of files here finds the small side's keys in a graph of their own. With either file
/// elsewhere, where a graph waits for requests, it runs as one.
#[test]
fn a_join_waits_for_no_other_graph_where_a_file_is_elsewhere() {
    let tiny = hits().with_file_name("../tests/fixtures/features/tiny.parquet");
    let served = |file: &Path| PathBuf::from(serve_file(file, |_| "\"1\"".into()) + "/x.parquet");
    let graphs = |big: &Path, small: &Path| {
        let tables = [("big", big), ("small", small)];
        let tables = tables.map(|(name, file)| Table::new(name, vec![file.to_path_buf()]));
        let never = Until::from(Arc::new(AtomicBool::new(false)));
        let tables = Stores::default().open(tables.into(), &never).unwrap();
        let sql = "SELECT COUNT(*) AS n FROM big JOIN small ON RegionID = id WHERE small.n = 70";
        let query = Query::new(Arc::new(tables), sql, Limits::new(2, 1 << 30));
        let ran = query.json(0, Threads::new(2).into()).unwrap();
        assert_eq!(ran.json, r#"{"columns":["n"],"rows":[[10021]]}"#);
        ran.graphs.len()
    };
    let hits = hits();
    assert_eq!(graphs(&hits, &tiny), 2);
    assert_eq!(graphs(&hits, &served(&tiny)), 1);
    assert_eq!(graphs(&served(&hits), &tiny), 1);
}

#[test]
fn a_file_elsewhere_that_is_not_parquet_is_named() {
    let words = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let server = serve_file(&words, |_| "\"1\"".into());
    let ran = wcol(&[
        &format!("{server}/words.parquet"),
        "SELECT COUNT(*) FROM hits",
    ]);
    assert!(!ran.ok);
    assert_eq!(
        ran.err.trim_end(),
        format!("{server}/words.parquet: not a Parquet file")
    );
}

#[test]
fn a_vortex_file_elsewhere_is_refused_as_one() {
    let small = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../wcol-vortex/tests/fixtures/small.vortex");
    let server = serve_file(&small, |_| "\"1\"".into());
    let ran = wcol(&[&format!("{server}/small"), "SELECT COUNT(*) FROM hits"]);
    assert!(!ran.ok);
    assert_eq!(
        ran.err.trim_end(),
        format!("{server}/small: a Vortex file, which is not read from S3 or a URL")
    );
}

#[test]
fn a_file_that_changes_under_a_query_fails_it() {
    let asked = AtomicU32::new(0);
    let server = serve_file(&hits(), move |_| {
        match asked.fetch_add(1, Ordering::SeqCst) {
            0..3 => "\"1\"".into(),
            _ => "\"2\"".into(),
        }
    });
    let ran = wcol(&[
        &format!("{server}/hits.parquet"),
        "SELECT MAX(URL) FROM hits",
    ]);
    assert!(!ran.ok);
    assert_eq!(ran.out, "");
    assert!(
        ran.err.contains("it changed while a query read it"),
        "{}",
        ran.err
    );
    assert_eq!(ran.err.matches(&server).count(), 1, "{}", ran.err);
}

#[test]
fn a_server_that_fails_now_and_then_still_answers() {
    let hits = hits();
    let (asked, path) = (AtomicU32::new(0), hits.clone());
    let server = at(serve("127.0.0.1:0", move |request| {
        match asked.fetch_add(1, Ordering::SeqCst) % 3 {
            0 => Reply::status(503),
            1 => {
                let whole = part(&path, request, "\"1\"");
                Reply {
                    length: Some(whole.body.len() as u64),
                    body: whole.body[..whole.body.len() / 2].to_vec(),
                    close: true,
                    ..whole
                }
            }
            _ => part(&path, request, "\"1\""),
        }
    }));
    let sql = "SELECT SUM(AdvEngineID), COUNT(*) FROM hits WHERE AdvEngineID <> 0";
    let here = answer(wcol(&[hits.to_str().unwrap(), sql]));
    // One at a time, so that no request meets four failures.
    let there = format!("{server}/hits.parquet");
    let there = answer(wcol(&[&there, sql, "--threads", "0"]));
    assert_eq!(there.0, here.0);
}

/// Its rest is asked for well before the 15 s that a connection may be quiet, and the run says so.
#[test]
fn an_answer_that_stops_among_others_holds_no_query_up() {
    let hits = hits();
    let (asked, path) = (AtomicU32::new(0), hits.clone());
    let server = at(serve("127.0.0.1:0", move |request| Reply {
        pace: match asked.fetch_add(1, Ordering::SeqCst) {
            4 => Pace::Pieces(1 << 10, Duration::from_secs(60)),
            _ => Pace::AtOnce,
        },
        ..part(&path, request, "\"1\"")
    }));
    let sql = "SELECT Title, COUNT(*) AS n FROM hits GROUP BY Title ORDER BY n DESC, Title LIMIT 5";
    let here = answer(wcol(&[hits.to_str().unwrap(), sql]));
    let there = format!("{server}/hits.parquet");
    let there = wcol(&[&there, sql, "--threads", "4"]);
    let says = ", 1 of them for the rest of a slow answer";
    assert!(there.err.trim_end().ends_with(says), "{}", there.err);
    assert_eq!(answer(there).0, here.0);
}

#[test]
fn what_is_not_read_from_elsewhere_is_refused() {
    let sql = "SELECT COUNT(*) FROM hits";
    for (name, says) in [
        ("s3://lake", "does not list"),
        ("s3://lake/db/", "does not list"),
        ("s3://lake/db/*.parquet", "name each file"),
        ("https://lake.test/*.parquet", "name each file"),
        (
            "https://lake.test/a.csv?Signature=HUSH",
            "only from this machine",
        ),
        ("s3://lake/a.tsv.gz", "only from this machine"),
        (
            "https://me:HUSH@lake.test/a.parquet",
            "user name or password",
        ),
    ] {
        let ran = wcol(&[name, sql]);
        assert!(!ran.ok && ran.err.contains(says), "{name}: {}", ran.err);
    }
    let to = wcol(&[
        hits().to_str().unwrap(),
        sql,
        "--output",
        "s3://lake/a.parquet",
    ]);
    assert!(!to.ok && to.err.contains("this machine only"), "{}", to.err);
    let nameless = wcol(&["--source", "https://lake.test/a?Signature=HUSH", sql]);
    assert!(
        !nameless.ok && nameless.err.contains("NAME=FILE"),
        "{}",
        nameless.err
    );
}

fn table(file: &str) -> Table {
    Table::new("hits", vec![file.into()])
}

/// A program may be given names by those it answers, whom it does not let use its credentials or
/// reach its network.
#[test]
fn the_library_reads_only_this_machine() {
    for name in [
        "s3://lake/a.parquet",
        "HTTPS://lake.test/a.parquet?Signature=HUSH",
    ] {
        let why = Tables::open(vec![table(name)]).map(drop).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Refused);
        assert!(!why.as_str().contains("HUSH"), "{why}");
    }
}

#[test]
fn a_program_that_asks_for_s3_gets_no_url() {
    let url = table("https://lake.test/a.parquet?Signature=HUSH");
    let opened = Stores::of_s3().open(vec![url], &Until::Never);
    let why = opened.map(drop).unwrap_err();
    assert_eq!(why.class(), ErrorClass::Refused);
    assert!(why.as_str().contains("copy it"), "{why}");
    assert!(!why.as_str().contains("HUSH"), "{why}");
}

/// A server that takes a request and says nothing is waited for 15 s, and asked four times.
#[test]
fn a_query_that_is_stopped_waits_for_no_server() {
    let stop = Arc::new(AtomicBool::new(false));
    let (asked, path, stopping) = (AtomicU32::new(0), hits(), Arc::clone(&stop));
    let server = at(serve("127.0.0.1:0", move |request| {
        if asked.fetch_add(1, Ordering::SeqCst) > 0 {
            stopping.store(true, Ordering::SeqCst);
            thread::sleep(Duration::from_secs(20));
        }
        part(&path, request, "\"1\"")
    }));
    let file = table(&format!("{server}/hits.parquet"));
    let tables = Stores::default().open(vec![file], &Until::from(Arc::clone(&stop)));
    let query = Query::new(
        Arc::new(tables.unwrap()),
        "SELECT MAX(URL) FROM hits",
        Limits::new(1, 256 << 20),
    );
    let began = Instant::now();
    let ran = query.rows(Threads::new(1), &stop, |_| Ok(|_| Ok(())));
    assert_eq!(ran.unwrap_err().class(), ErrorClass::Retryable);
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
}

/// Settings that are wrong stop a query of S3, and one of a file here never sees them.
#[test]
fn a_query_of_files_here_reads_no_settings() {
    let run = |file: &str| {
        let ran = Command::new(env!("CARGO_BIN_EXE_wcol"))
            .args([file, "SELECT COUNT(*) FROM hits"])
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env("AWS_PROFILE", "nobody")
            .env("AWS_SHARED_CREDENTIALS_FILE", "no-such-file")
            .env("AWS_CONFIG_FILE", "no-such-file")
            .output();
        ran.unwrap()
    };
    assert!(run(hits().to_str().unwrap()).status.success());
    let ran = run("s3://lake/a.parquet");
    let why = String::from_utf8_lossy(&ran.stderr);
    assert!(why.contains("no profile nobody"), "{why}");
}
