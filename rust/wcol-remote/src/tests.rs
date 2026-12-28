//! Files read from servers that answer well, badly and not at all.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Barrier, LazyLock, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError};

use crate::aws::Api;
use crate::client::{Patience, Usage};
use crate::config::Config;
use crate::identity::{Identity, Role, Token};
use crate::s3::{Buckets, Object, S3};
use crate::service::Services;
use crate::sign::{authorization, body_hash, Asked, Credentials};
use crate::web::{Address, Servers, Web};
use crate::{concurrent, RemoteFile};
use wcol_data::stop::{Switch, Until};

#[path = "../tests/server/mod.rs"]
mod server;
use server::{serve, Pace, Reply, Request};

/// Made up, and in no message.
const SECRET: &str = "HUSH/secret";
const TOKEN: &str = "HUSH/token";
const ID: &str = "HUSH-ID";

const FILE: &[u8] = b"0123456789abcdefghij";

const QUICK: Patience = Patience {
    attempts: 4,
    backoff: Duration::from_millis(1),
    connect: Duration::from_secs(5),
    read: Duration::from_millis(500),
    slow: Duration::from_millis(100),
};

fn credentials() -> Credentials {
    Credentials {
        access_key_id: ID.into(),
        secret_access_key: SECRET.into(),
        session_token: Some(TOKEN.into()),
    }
}

/// S3 at a server that answers with `reply`, asked with or without credentials.
fn s3(signed: bool, reply: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> Arc<S3> {
    let config = Config {
        endpoint: format!("http://{}", serve("127.0.0.1:0", reply).unwrap()),
        service: "s3",
        region: "eu-west-1".into(),
        identity: signed.then(|| credentials().into()),
    };
    Arc::new(S3::with(Buckets(config), 4, QUICK))
}

fn web() -> Arc<Web> {
    Arc::new(Web::with(Servers, 4, QUICK))
}

fn object() -> Object {
    Object::parse("s3://lake/day=1/a b.parquet").unwrap()
}

/// The URL of a file at a server that answers with `reply`.
fn at(reply: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> Address {
    let server = serve("127.0.0.1:0", reply).unwrap();
    Address::parse(&format!("http://{server}/file?Signature=HUSH")).unwrap()
}

/// `reply` for the requests before `count` of them, by their number, and [`FILE`] after.
fn at_first(
    count: u32,
    reply: impl Fn(u32, &Request) -> Reply + Send + Sync + 'static,
) -> impl Fn(&Request) -> Reply + Send + Sync + 'static {
    let asked = AtomicU32::new(0);
    move |request| match asked.fetch_add(1, Ordering::SeqCst) {
        number if number < count => reply(number, request),
        _ => Reply::bytes(request, FILE, "\"1\""),
    }
}

/// `result`'s failure, which shows no secret.
fn failure<T>(result: Result<T, WcolError>) -> (ErrorClass, String) {
    let why = result.map(drop).unwrap_err();
    assert!(!why.as_str().contains("HUSH"), "{why}");
    (why.class(), why.as_str().to_owned())
}

#[test]
fn a_file_is_read_whole_by_its_end_and_by_ranges() {
    let s3 = s3(true, |request| Reply::bytes(request, FILE, "\"1\""));
    assert_eq!(s3.whole(&object(), 20, &Until::Never).unwrap(), FILE);
    let (class, why) = failure(s3.whole(&object(), 19, &Until::Never));
    assert_eq!(class, ErrorClass::Refused);
    assert!(why.contains("over 19 bytes"), "{why}");

    let (version, end) = s3.last(&object(), 3, &Until::Never).unwrap();
    assert_eq!((version.size, &*end), (20, &b"hij"[..]));
    assert_eq!(s3.last(&object(), 50, &Until::Never).unwrap().1, FILE);

    let mut part = [0; 4];
    s3.range(&object(), 8, &mut part, &Until::Never).unwrap();
    assert_eq!(&part, b"89ab");
    s3.range(&object(), 8, &mut [], &Until::Never).unwrap();
    let (class, _) = failure(s3.range(&object(), 18, &mut part, &Until::Never));
    assert_eq!(class, ErrorClass::BadInput);
    let usage = Usage {
        requests: 6,
        bytes: 20 + 20 + 3 + 20 + 4,
        repeats: 0,
    };
    assert_eq!(s3.usage(), usage);
}

/// The server answers none before all have asked, so they are on as many connections.
#[test]
fn connections_are_opened_at_once() {
    let all = Barrier::new(4);
    let s3 = s3(true, move |request| {
        all.wait();
        Reply::bytes(request, FILE, "\"1\"")
    });
    s3.connect(&object(), 4).unwrap();
    let once = Usage {
        requests: 4,
        bytes: 4,
        repeats: 0,
    };
    assert_eq!(s3.usage(), once);
}

/// That `request` is signed as it was sent, these headers of it among others: it is signed again.
fn check_signed(request: &Request, wanted: &[&str]) {
    assert_eq!(request.path, "/lake/day%3D1/a%20b.parquet");
    let sent = request.header("authorization").unwrap();
    let names = sent.split("SignedHeaders=").nth(1).unwrap();
    let names = names.split(',').next().unwrap().split(';');
    let headers: Vec<(&str, &str)> = names
        .map(|name| (name, request.header(name).unwrap()))
        .collect();
    for name in ["host", "x-amz-date", "x-amz-security-token"]
        .iter()
        .chain(wanted)
    {
        assert!(headers.iter().any(|(signed, _)| signed == name), "{name}");
    }
    let time = request.header("x-amz-date").unwrap();
    let asked = Asked {
        method: &request.method,
        path: &request.path,
        body: &body_hash(&request.body),
    };
    let signed = authorization(&credentials(), ("s3", "eu-west-1"), time, &asked, &headers);
    assert_eq!(sent, signed);
}

#[test]
fn a_file_is_written_whole_and_again_where_that_may_help() {
    let asked = AtomicU32::new(0);
    let store = s3(true, move |request| {
        check_signed(request, &["x-amz-acl", "x-amz-server-side-encryption"]);
        assert_eq!((&*request.method, &*request.body), ("PUT", FILE));
        Reply::status(match asked.fetch_add(1, Ordering::Relaxed) {
            0 => 503,
            _ => 200,
        })
    });
    let headers = vec![
        ("x-amz-server-side-encryption", "aws:kms".into()),
        ("x-amz-acl", "bucket-owner-full-control".into()),
    ];
    store.put(&object(), FILE, headers, &Until::Never).unwrap();

    let store = s3(true, |_| Reply::status(403));
    let (class, why) = failure(store.put(&object(), FILE, Vec::new(), &Until::Never));
    assert_eq!(class, ErrorClass::BadInput);
    assert!(why.contains("access is denied"), "{why}");
}

/// What arrives is what was signed.
#[test]
fn a_request_is_signed_as_it_is_sent() {
    let s3 = s3(true, |request| {
        check_signed(request, &["range"]);
        Reply::bytes(request, FILE, "\"1\"")
    });
    let (file, _) = RemoteFile::open(&s3, object(), 8, &Until::Never).unwrap();
    file.read_exact_at(&mut [0; 4], 0, &Until::Never).unwrap();
}

#[test]
fn what_may_pass_is_asked_again_and_no_more_than_so_often() {
    let failing =
        |statuses: [u16; 3]| at_first(3, move |number, _| Reply::status(statuses[number as usize]));
    let client = s3(true, failing([503, 500, 429]));
    assert_eq!(client.last(&object(), 2, &Until::Never).unwrap().1, b"ij");
    assert_eq!(client.usage().requests, 4);

    let slow_down = "<Error><Code>SlowDown</Code></Error>";
    let client = s3(true, move |_| Reply {
        body: slow_down.into(),
        ..Reply::status(503)
    });
    let (class, why) = failure(client.last(&object(), 2, &Until::Never));
    assert_eq!(class, ErrorClass::Retryable);
    assert!(
        why.contains("overloaded or failing (503 SlowDown)"),
        "{why}"
    );
    assert_eq!(client.usage().requests, 4);
}

#[test]
fn a_connection_that_drops_or_goes_quiet_is_asked_again() {
    let dropped = at_first(2, |number, request| {
        let whole = Reply::bytes(request, FILE, "\"1\"");
        Reply {
            length: Some(whole.body.len() as u64),
            body: whole.body[..3].to_vec(),
            // The first ends early; the second never sends the rest.
            close: number == 0,
            ..whole
        }
    });
    let (web, address) = (web(), at(dropped));
    let mut bytes = [0; 10];
    web.range(&address, 5, &mut bytes, &Until::Never).unwrap();
    assert_eq!(bytes, FILE[5..15]);
    // Each asked for the rest of what came before.
    let usage = Usage {
        requests: 3,
        bytes: 10,
        repeats: 0,
    };
    assert_eq!(web.usage(), usage);

    let slow = at(|_| {
        thread::sleep(Duration::from_secs(60));
        Reply::status(200)
    });
    let (class, why) = failure(web.last(&slow, 2, &Until::Never));
    assert_eq!(class, ErrorClass::Retryable);
    assert!(why.contains("gave nothing for"), "{why}");

    // Quiet only once it has answered, so on a connection that is used again.
    let answered = AtomicU32::new(0);
    let quiet = at(move |request| {
        if answered.fetch_add(1, Ordering::SeqCst) > 0 {
            thread::sleep(Duration::from_secs(60));
        }
        Reply::bytes(request, FILE, "\"1\"")
    });
    web.last(&quiet, 2, &Until::Never).unwrap();
    let (class, why) = failure(web.last(&quiet, 2, &Until::Never));
    assert_eq!(class, ErrorClass::Retryable);
    assert!(why.contains("gave nothing for"), "{why}");

    // Nothing listens there any more.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let gone = Address::parse(&format!("http://{}/a", listener.local_addr().unwrap())).unwrap();
    drop(listener);
    let (class, why) = failure(web.last(&gone, 2, &Until::Never));
    assert_eq!(class, ErrorClass::Retryable);
    assert!(why.contains("no connection to its server"), "{why}");
}

/// A file of which one part comes slowly, and the rest at once.
const LARGE: u64 = 512 << 10;
/// The slow part, which is asked for first.
const SLOW: u64 = 256 << 10;
/// 200 KB/s, so that all of it takes over a second.
const TRICKLE: Pace = Pace::Pieces(1 << 10, Duration::from_millis(5));

/// The large file's bytes, which take no time to make: what is to be slow is the server alone.
fn large(part: std::ops::Range<u64>) -> Vec<u8> {
    static FILE: LazyLock<Vec<u8>> =
        LazyLock::new(|| (0..LARGE).map(|at| (at % 251) as u8).collect());
    FILE[part.start as usize..part.end as usize].to_vec()
}

/// A server of the large file, at a URL, which answers the requests for bytes of its slow part, in
/// order, with `slow`, and what those asked for: their ranges, and the version they are to be of.
#[expect(
    clippy::type_complexity,
    reason = "one test helper's answer, named nowhere else"
)]
fn at_large(
    slow: impl Fn(u32, &Request) -> Reply + Send + Sync + 'static,
) -> (Address, Arc<Mutex<Vec<(String, Option<String>)>>>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&asked);
    let address = at(move |request| {
        let range = request.header("range").unwrap();
        let from = range["bytes=".len()..].split('-').next().unwrap();
        if from.parse::<u64>().unwrap() >= SLOW {
            return Reply::file(request, LARGE, "\"1\"", large);
        }
        let number = {
            let mut noted = noted.lock().unwrap();
            let etag = request.header("if-match").map(str::to_owned);
            noted.push((range.to_owned(), etag));
            noted.len() as u32 - 1
        };
        slow(number, request)
    });
    (address, asked)
}

/// The slow part of the file at `address`, read while others read the rest of it now and then.
fn among_others(web: &Web, address: &Address) -> Result<Vec<u8>, WcolError> {
    let done = AtomicU32::new(0);
    thread::scope(|scope| {
        for _ in 0..6 {
            scope.spawn(|| {
                let mut bytes = vec![0; 256 << 10];
                while done.load(Ordering::SeqCst) == 0 {
                    web.range(address, SLOW, &mut bytes, &Until::Never).unwrap();
                    thread::sleep(Duration::from_millis(10));
                }
            });
        }
        let mut bytes = vec![0; SLOW as usize];
        let got = web.range(address, 0, &mut bytes, &Until::Never);
        done.store(1, Ordering::SeqCst);
        got.map(|()| bytes)
    })
}

fn eight_at_once() -> Arc<Web> {
    Arc::new(Web::with(Servers, 8, QUICK))
}

#[test]
fn the_rest_of_an_answer_far_behind_the_others_is_asked_for_again() {
    // It trickles, or stops after its first bytes.
    for pace in [TRICKLE, Pace::Pieces(10 << 10, Duration::from_secs(60))] {
        let (address, asked) = at_large(move |number, request| Reply {
            pace: if number == 0 { pace } else { Pace::AtOnce },
            ..Reply::file(request, LARGE, "\"1\"", large)
        });
        let web = eight_at_once();
        assert_eq!(among_others(&web, &address).unwrap(), large(0..SLOW));
        assert_eq!(web.usage().repeats, 1);
        let asked = asked.lock().unwrap();
        let [(first, None), (rest, Some(etag))] = &asked[..] else {
            panic!("{asked:?}");
        };
        assert_eq!((&**first, &**etag), ("bytes=0-262143", "\"1\""));
        // Some of it had come, and was not asked for again.
        assert!(rest.ends_with("-262143") && rest != first, "{rest}");
    }
}

#[test]
fn an_answer_that_is_slow_each_time_still_comes() {
    let (address, asked) = at_large(|_, request| Reply {
        pace: TRICKLE,
        ..Reply::file(request, LARGE, "\"1\"", large)
    });
    let web = eight_at_once();
    assert_eq!(among_others(&web, &address).unwrap(), large(0..SLOW));
    assert_eq!((web.usage().repeats, asked.lock().unwrap().len()), (2, 3));
}

#[test]
fn answers_that_are_all_slow_are_left_to_come() {
    let (address, asked) = at_large(|number, request| Reply {
        // One has half as much as the others.
        pace: match number {
            0 => TRICKLE,
            _ => Pace::Pieces(2 << 10, Duration::from_millis(5)),
        },
        ..Reply::file(request, LARGE, "\"1\"", large)
    });
    let web = eight_at_once();
    let got = crate::concurrent::map(&[(); 8], 8, |()| {
        let mut bytes = vec![0; SLOW as usize];
        (web.range(&address, 0, &mut bytes, &Until::Never)).map(|()| bytes)
    });
    assert!((got.unwrap().iter()).all(|bytes| *bytes == large(0..SLOW)));
    assert_eq!((web.usage().repeats, asked.lock().unwrap().len()), (0, 8));
}

/// One that waits for a head, for more of a body or for a turn ends at once, and none is sent again.
#[test]
fn what_is_no_longer_wanted_is_waited_for_no_longer() {
    let stopped = |client: &Arc<S3>| {
        let switch = Switch::default();
        let until = switch.until();
        let began = Instant::now();
        thread::scope(|scope| {
            let asked = scope.spawn(|| {
                let one = |(): &()| client.range(&object(), 0, &mut [0; 8], &until);
                concurrent::map(&[(); 2], 2, one)
            });
            thread::sleep(Duration::from_millis(100));
            switch.set();
            let (class, why) = failure(asked.join().unwrap());
            assert_eq!(class, ErrorClass::Retryable);
            assert!(why.contains("no longer wanted"), "{why}");
        });
        assert!(began.elapsed() < Duration::from_secs(1));
    };
    let asked = Arc::new(AtomicU32::new(0));
    for silent in [true, false] {
        let asked = Arc::clone(&asked);
        let reply = move |request: &Request| {
            asked.fetch_add(1, Ordering::Relaxed);
            let long = Duration::from_secs(3);
            if silent {
                thread::sleep(long);
            }
            Reply {
                pace: Pace::Pieces(1, long),
                ..Reply::bytes(request, FILE, "\"1\"")
            }
        };
        let address = serve("127.0.0.1:0", reply).unwrap();
        let config = Config {
            endpoint: format!("http://{address}"),
            service: "s3",
            region: "eu-west-1".into(),
            identity: None,
        };
        // It would pause for longer than this test takes.
        let patience = Patience {
            backoff: Duration::from_secs(5),
            ..Patience::default()
        };
        // One at a time, so that the other waits for its turn.
        stopped(&Arc::new(S3::with(Buckets(config), 1, patience)));
    }
    assert_eq!(asked.load(Ordering::Relaxed), 2);
}

/// Whether its server compares the `ETag` that it is given or not.
#[test]
fn the_rest_of_an_answer_is_never_of_another_version() {
    for heeds in [true, false] {
        let (address, asked) = at_large(move |number, request| match number {
            0 => Reply {
                pace: TRICKLE,
                ..Reply::file(request, LARGE, "\"1\"", large)
            },
            _ if heeds => Reply::file(request, LARGE, "\"2\"", large),
            _ => {
                let mut heedless = Request {
                    path: request.path.clone(),
                    method: request.method.clone(),
                    body: Vec::new(),
                    headers: request.headers.clone(),
                };
                heedless.headers.remove("if-match");
                Reply::file(&heedless, LARGE, "\"2\"", large)
            }
        });
        let (class, why) = failure(among_others(&eight_at_once(), &address));
        assert_eq!(class, ErrorClass::Retryable);
        assert!(why.ends_with("it changed while a query read it"), "{why}");
        assert_eq!(asked.lock().unwrap().len(), 2);
    }
}

#[test]
fn what_lasts_is_asked_once_and_says_what_failed() {
    for (status, code, says) in [
        (404, "NoSuchKey", "there is no such file (404 NoSuchKey)"),
        (403, "AccessDenied", "access is denied (403 AccessDenied)"),
        (
            400,
            "Expired",
            "its server refuses the request (400 Expired)",
        ),
        // Not a word S3 has, so not shown.
        (403, "it is HUSH", "access is denied (403)"),
    ] {
        let body = format!("<Error><Code>{code}</Code><Key>HUSH</Key></Error>");
        let client = s3(true, move |_| Reply {
            body: body.clone().into(),
            ..Reply::status(status)
        });
        let (class, why) = failure(client.last(&object(), 2, &Until::Never));
        assert_eq!(class, ErrorClass::BadInput);
        assert_eq!(why, format!("s3://lake/day=1/a b.parquet: {says}"));
        assert_eq!(client.usage().requests, 1);
    }
    let unsigned = s3(false, |request| {
        assert_eq!(request.header("authorization"), None);
        Reply::status(403)
    });
    let (_, why) = failure(unsigned.last(&object(), 2, &Until::Never));
    assert!(why.contains("AWS_ACCESS_KEY_ID"), "{why}");
    assert!(why.contains("does not use SSO"), "{why}");

    let web = web();
    let plain = Address::parse(&without_tls()).unwrap();
    let service = Services::new(Duration::from_secs(30), 0);
    for refused in [
        failure(web.last(&plain, 2, &Until::Never)),
        failure(service.ask("GET", &without_tls(), &[], "", &Until::Never)),
    ] {
        assert_eq!(refused.0, ErrorClass::BadInput, "{}", refused.1);
        assert!(refused.1.contains("no secure connection"), "{}", refused.1);
    }
    assert_eq!(web.usage().requests, 1);
}

/// An `https` URL of a server that speaks no TLS, and answers once.
fn without_tls() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("https://{}/a", listener.local_addr().unwrap());
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
            .unwrap();
        // Closed with what the client sent unread, Windows would reset the connection first.
        let _ = stream.read_to_end(&mut Vec::new());
    });
    url
}

#[test]
fn a_wrong_region_says_which_is_right() {
    let by_header = s3(true, |_| {
        Reply::status(301).with("x-amz-bucket-region", "us-west-2")
    });
    let by_body = s3(true, |_| Reply {
        body: b"<Code>AuthorizationHeaderMalformed</Code><Region>us-west-2</Region>".to_vec(),
        ..Reply::status(400)
    });
    for client in [by_header, by_body] {
        let (class, why) = failure(client.last(&object(), 2, &Until::Never));
        assert_eq!(class, ErrorClass::BadInput);
        let says = "its bucket is in us-west-2, not eu-west-1: set AWS_REGION=us-west-2";
        assert!(why.ends_with(says), "{why}");
    }
}

#[test]
fn a_file_that_changes_is_never_read_as_two_versions() {
    /// The replies of one version of the file, then of another.
    fn changing(
        before: fn(&Request) -> Reply,
        after: fn(&Request) -> Reply,
    ) -> impl Fn(&Request) -> Reply {
        let asked = AtomicU32::new(0);
        move |request| match asked.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => before(request),
            _ => after(request),
        }
    }
    /// A server that compares nothing, and has `headers` for the file.
    fn heedless(request: &Request, bytes: &[u8], headers: &[(&'static str, &str)]) -> Reply {
        let mut reply = Reply::bytes(&heeding_nothing(request), bytes, "");
        reply.headers.retain(|(name, _)| *name != "etag");
        (headers.iter()).fold(reply, |reply, &(name, value)| reply.with(name, value))
    }
    fn heeding_nothing(request: &Request) -> Request {
        let mut headers = request.headers.clone();
        headers.remove("if-match");
        Request {
            path: request.path.clone(),
            method: request.method.clone(),
            body: Vec::new(),
            headers,
        }
    }
    const OTHER: &[u8] = b"ABCDEFGHIJ0123456789";
    const TIME: (&str, &str) = ("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT");
    const LATER: (&str, &str) = ("last-modified", "Mon, 01 Jan 2024 00:00:01 GMT");
    const WEAK: (&str, &str) = ("etag", "W/\"1\"");
    const OTHER_WEAK: (&str, &str) = ("etag", "W/\"2\"");
    type Version = fn(&Request) -> Reply;
    let cases: [(Version, Version); 6] = [
        // S3 compares the `ETag` it is given.
        (
            |request| Reply::bytes(request, FILE, "\"1\""),
            |request| Reply::bytes(request, OTHER, "\"2\""),
        ),
        (
            |request| heedless(request, FILE, &[("etag", "\"1\"")]),
            |request| heedless(request, OTHER, &[("etag", "\"2\"")]),
        ),
        (
            |request| heedless(request, FILE, &[TIME]),
            |request| heedless(request, OTHER, &[LATER]),
        ),
        // One of the two stays the same.
        (
            |request| heedless(request, FILE, &[WEAK, TIME]),
            |request| heedless(request, OTHER, &[OTHER_WEAK, TIME]),
        ),
        (
            |request| heedless(request, FILE, &[WEAK, TIME]),
            |request| heedless(request, OTHER, &[WEAK, LATER]),
        ),
        // Shorter than what is asked for.
        (
            |request| heedless(request, FILE, &[TIME]),
            |request| heedless(request, &OTHER[..4], &[LATER]),
        ),
    ];
    for (case, (before, after)) in cases.into_iter().enumerate() {
        let web = web();
        let (file, end) =
            RemoteFile::open(&web, at(changing(before, after)), 2, &Until::Never).unwrap();
        assert_eq!(end, b"ij");
        let mut bytes = [0; 4];
        file.read_exact_at(&mut bytes, 10, &Until::Never).unwrap();
        assert_eq!(&bytes, b"abcd");
        let (class, why) = failure(file.read_exact_at(&mut bytes, 10, &Until::Never));
        assert_eq!(class, ErrorClass::Retryable, "case {case}: {why}");
        assert!(why.ends_with("it changed while a query read it"), "{why}");
        // Asked once, as it will not change back.
        assert_eq!(web.usage().requests, 3, "case {case}");
        // A range past the end of the version that was opened is not asked for.
        assert_eq!(
            failure(file.read_exact_at(&mut bytes, 17, &Until::Never)).0,
            ErrorClass::BadInput
        );
        assert_eq!(web.usage().requests, 3);
    }
    // Those whose change could not be seen.
    let untold: [Version; 2] = [
        |request| heedless(request, FILE, &[]),
        |request| heedless(request, FILE, &[WEAK]),
    ];
    for untold in untold {
        let (class, why) = failure(RemoteFile::open(&web(), at(untold), 2, &Until::Never));
        assert_eq!(class, ErrorClass::Refused);
        assert!(why.contains("neither a strong ETag"), "{why}");
    }
}

/// A whole file in place of a part. Its body never comes: to read any of it would time out.
fn whole_file() -> Reply {
    Reply {
        length: Some(1 << 40),
        ..Reply::status(200)
    }
}

#[test]
fn a_part_is_asked_for_again_when_the_whole_file_comes() {
    let (web, address) = (web(), at(at_first(2, |_, _| whole_file())));
    assert_eq!(
        web.last(&address, 2, &Until::Never).unwrap().1,
        FILE[FILE.len() - 2..]
    );
    assert_eq!(web.usage().requests, 3);

    let (class, why) = failure(web.last(&at(|_| whole_file()), 2, &Until::Never));
    assert_eq!(class, ErrorClass::Refused);
    assert!(why.contains("sends the whole file"), "{why}");
    // Of the whole files, none was read.
    let usage = Usage {
        requests: 3 + u64::from(QUICK.attempts),
        bytes: 2,
        ..Usage::default()
    };
    assert_eq!(web.usage(), usage);
}

#[test]
fn an_answer_that_is_not_the_part_asked_for_is_refused() {
    let web = web();
    for (range, says) in [
        ("bytes 0-1/20", "other bytes than those it is asked for"),
        ("bytes 18-19/*", "without saying how large"),
        (
            "bytes 18-18446744073709551615/20",
            "without saying how large",
        ),
    ] {
        let other = at(move |_| Reply {
            body: b"ij".to_vec(),
            ..Reply::status(206).with("content-range", range)
        });
        let (class, why) = failure(web.last(&other, 2, &Until::Never));
        assert_eq!(class, ErrorClass::Refused);
        assert!(why.contains(says), "{why}");
    }
}

/// The answer of a server that has no more last bytes to give than a file has.
fn refusing_more(request: &Request, bytes: &[u8]) -> Reply {
    let last = request.header("range").unwrap().strip_prefix("bytes=-");
    match last.map(|last| last.parse::<usize>().unwrap()) {
        Some(last) if last > bytes.len() => {
            Reply::status(416).with("content-range", format!("bytes */{}", bytes.len()))
        }
        _ => Reply::bytes(request, bytes, "\"1\""),
    }
}

#[test]
fn a_file_shorter_than_the_end_asked_for_is_read_whole() {
    let web = web();
    let small = at(|request| refusing_more(request, FILE));
    let (file, end) = RemoteFile::open(&web, small, 50, &Until::Never).unwrap();
    assert_eq!((file.size(), &*end), (20, FILE));
    let mut bytes = [0; 4];
    file.read_exact_at(&mut bytes, 10, &Until::Never).unwrap();
    assert_eq!(&bytes, b"abcd");
    let usage = Usage {
        requests: 3,
        bytes: 24,
        repeats: 0,
    };
    assert_eq!(web.usage(), usage);
    // Signed, and where no redirect is followed.
    let s3 = s3(true, |request| refusing_more(request, FILE));
    assert_eq!(s3.last(&object(), 50, &Until::Never).unwrap().1, FILE);
    assert_eq!(s3.last(&object(), 20, &Until::Never).unwrap().1, FILE);
    assert_eq!(s3.usage().requests, 3);

    // It has another size by the time that it is asked for.
    for (before, now) in [(&FILE[..19], FILE), (FILE, &FILE[..19]), (FILE, b"")] {
        let asked = AtomicU32::new(0);
        let changing = at(move |request| match asked.fetch_add(1, Ordering::SeqCst) {
            0 => refusing_more(request, before),
            _ => refusing_more(request, now),
        });
        let (class, why) = failure(web.last(&changing, 50, &Until::Never));
        assert_eq!(class, ErrorClass::Retryable);
        assert!(why.ends_with("it changed while a query read it"), "{why}");
    }
}

#[test]
fn a_file_is_called_empty_only_if_its_server_says_so() {
    for (size, says) in [
        (Some("bytes */0"), "it is empty"),
        (None, "it may be empty (416)"),
        (Some("bytes */?"), "it may be empty (416)"),
    ] {
        let refusing = at(move |_| Reply {
            headers: Vec::from_iter(size.map(|size| ("content-range", size.into()))),
            ..Reply::status(416)
        });
        let web = web();
        let (class, why) = failure(web.last(&refusing, 50, &Until::Never));
        assert_eq!(class, ErrorClass::BadInput);
        assert!(why.ends_with(says), "{why}");
        assert_eq!(web.usage().requests, 1);
    }
}

#[test]
fn a_url_is_redirected_and_a_signed_request_is_not() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&asked);
    let to = serve("127.0.0.1:0", move |request| {
        noted.lock().unwrap().push(request.headers.clone());
        Reply::bytes(request, FILE, "\"1\"")
    });
    let to = format!("http://{}/there", to.unwrap());

    let moved = to.clone();
    let from = at(move |_| Reply::status(302).with("location", moved.clone()));
    let web = web();
    let (file, _) = RemoteFile::open(&web, from, 2, &Until::Never).unwrap();
    let mut bytes = [0; 4];
    file.read_exact_at(&mut bytes, 10, &Until::Never).unwrap();
    assert_eq!(&bytes, b"abcd");
    let headers = std::mem::take(&mut *asked.lock().unwrap());
    let sent = |name: &str| {
        headers
            .iter()
            .map(|sent| sent.get(name).cloned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        sent("range"),
        [Some("bytes=-2".into()), Some("bytes=10-13".into())]
    );
    assert_eq!(sent("if-match"), [None, Some("\"1\"".into())]);
    assert_eq!(web.usage().requests, 4);

    let moved = to.clone();
    let s3 = s3(true, move |_| {
        Reply::status(307).with("location", moved.clone())
    });
    let (class, _) = failure(s3.last(&object(), 2, &Until::Never));
    assert_eq!(class, ErrorClass::BadInput);
    assert_eq!(s3.usage().requests, 1);
    assert!(asked.lock().unwrap().is_empty());

    let around = at(|_| Reply::status(302).with("location", "/file?Signature=HUSH"));
    assert!(failure(web.last(&around, 2, &Until::Never))
        .1
        .contains("redirected more than 5 times"));
    for (location, says) in [
        ("http://me:HUSH@127.0.0.1/", "with a user name"),
        ("file:///HUSH", "that is not HTTPS"),
        ("http://[HUSH", "to no address"),
    ] {
        let from = at(move |_| Reply::status(302).with("location", location));
        let (class, why) = failure(web.last(&from, 2, &Until::Never));
        assert_eq!(class, ErrorClass::Refused);
        assert!(why.contains(says), "{why}");
    }
}

/// A role's keys as ECS, EKS and EC2 give them, and as STS does.
#[test]
fn a_roles_keys_come_from_where_it_is() {
    const JSON: &str = r#"{"Code": "Success", "AccessKeyId": "HUSH-ID", "SecretAccessKey": "s",
        "Token": "HUSH\/token", "Expiration": "2100-01-01T00:00:00Z"}"#;
    const XML: &str = "<R><Credentials><SessionToken>HUSH/token</SessionToken>\
        <SecretAccessKey>s</SecretAccessKey><Expiration>2100-01-01T00:00:00Z</Expiration>\
        <AccessKeyId>HUSH-ID</AccessKeyId></Credentials></R>";
    let asked = Arc::new(AtomicU32::new(0));
    let count = Arc::clone(&asked);
    let said = |text: &str| Reply {
        body: text.into(),
        ..Reply::status(200)
    };
    let server = serve("127.0.0.1:0", move |request| {
        count.fetch_add(1, Ordering::SeqCst);
        let body = String::from_utf8_lossy(&request.body);
        match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/keys") if request.header("authorization") == Some("shown") => said(JSON),
            ("PUT", "/latest/api/token") => {
                let seconds = request.header("x-aws-ec2-metadata-token-ttl-seconds");
                assert!(seconds.is_some());
                said("machine")
            }
            ("GET", path) if request.header("x-aws-ec2-metadata-token") == Some("machine") => {
                match path.strip_prefix("/latest/meta-data/iam/security-credentials/") {
                    Some("") => said("a-role\n"),
                    Some("a-role") => said(JSON),
                    _ => Reply::status(404),
                }
            }
            ("POST", "/") => {
                assert_eq!(
                    body,
                    "Action=AssumeRoleWithWebIdentity&Version=2011-06-15\
                     &RoleArn=arn%3Aaws%3Aiam%3A%3A1%3Arole/r&RoleSessionName=me\
                     &WebIdentityToken=shown"
                );
                said(XML)
            }
            _ => Reply::status(403),
        }
    })
    .unwrap();
    let at = format!("http://{server}");
    let file = std::env::temp_dir().join(format!("wcol-token-{}", std::process::id()));
    std::fs::write(&file, "shown\n").unwrap();
    let container = |token| Role::Container {
        url: format!("{at}/keys"),
        token: Some(token),
    };
    let web = Role::WebIdentity {
        sts: at.clone(),
        role: "arn:aws:iam::1:role/r".into(),
        session: "me".into(),
        token: file.clone(),
    };
    let machine = Role::Machine {
        endpoint: at.clone(),
    };
    for (role, requests) in [
        (container(Token::File(file.clone())), 1),
        (web, 1),
        (machine, 3),
    ] {
        asked.store(0, Ordering::SeqCst);
        let identity = Identity::from(role);
        // All at once, who have the one answer.
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let keys = identity.credentials().unwrap();
                    assert_eq!(keys.access_key_id, ID);
                    assert_eq!(keys.session_token.as_deref(), Some(TOKEN));
                });
            }
        });
        assert_eq!(asked.load(Ordering::SeqCst), requests);
    }
    std::fs::remove_file(&file).unwrap();

    // Refused, it is not asked again at once, and nothing that was sent is told.
    asked.store(0, Ordering::SeqCst);
    let refused = Identity::from(container(Token::Text(TOKEN.into())));
    for _ in 0..2 {
        let why = refused.credentials().err().unwrap();
        assert_eq!(why.class(), ErrorClass::Refused);
        assert!(why.as_str().contains("403"), "{why}");
        assert!(!why.as_str().contains("HUSH"), "{why}");
    }
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

/// How long `ask` takes, which is no longer wanted soon after it began.
fn left(ask: impl FnOnce(&Until) -> WcolError) -> Duration {
    let switch = Switch::default();
    let until = switch.until();
    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(100));
            switch.set();
        });
        let began = Instant::now();
        let why = ask(&until);
        assert_eq!(why.class(), ErrorClass::Retryable, "{why}");
        began.elapsed()
    })
}

/// Its store takes a little of it at a time, each soon enough.
#[test]
fn an_upload_that_is_no_longer_wanted_ends() {
    let store = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = Config {
        endpoint: format!("http://{}", store.local_addr().unwrap()),
        service: "s3",
        region: "eu-west-1".into(),
        identity: None,
    };
    thread::spawn(move || {
        let (mut stream, mut some) = (store.accept().unwrap().0, [0; 64 << 10]);
        while stream.read(&mut some).is_ok_and(|read| read > 0) {
            thread::sleep(Duration::from_millis(20));
        }
    });
    let store = S3::with(Buckets(config), 1, QUICK);
    let bytes = vec![0; 32 << 20];
    let took = left(|until| store.put(&object(), &bytes, Vec::new(), until).unwrap_err());
    assert!(took < Duration::from_secs(2), "{took:?}");
}

/// Whether its service says nothing, or that it is busy, a question that is no longer wanted ends
/// and is not sent again.
#[test]
fn a_question_that_is_no_longer_wanted_ends() {
    let asked = Arc::new(AtomicU32::new(0));
    let api = |reply: fn() -> Reply| {
        let asked = Arc::clone(&asked);
        asked.store(0, Ordering::SeqCst);
        let address = serve("127.0.0.1:0", move |_| {
            asked.fetch_add(1, Ordering::SeqCst);
            reply()
        });
        let config = Config {
            endpoint: format!("http://{}", address.unwrap()),
            service: "glue",
            region: "eu-west-1".into(),
            identity: None,
        };
        Api::new(config, "AWSGlue").unwrap()
    };
    let ask = |api: Api| {
        left(|until| {
            let answer = api.ask("GetTable", &serde_json::json!({}), until);
            answer.unwrap_err()
        })
    };
    let took = ask(api(|| {
        thread::sleep(Duration::from_secs(4));
        Reply::status(200)
    }));
    assert!(took < Duration::from_secs(2), "{took:?}");
    assert_eq!(asked.load(Ordering::SeqCst), 1);

    // It ends in the pause after the first or the second answer.
    ask(api(|| Reply::status(503)));
    assert!(asked.load(Ordering::SeqCst) <= 2);
}

/// It would be as large the next time.
#[test]
fn a_services_answer_over_the_limit_is_refused() {
    let address = server::serve("127.0.0.1:0", |_| Reply {
        body: vec![b' '; (64 << 20) + 1],
        ..Reply::status(200)
    });
    let url = format!("http://{}/", address.unwrap());
    let asked = Services::new(Duration::from_secs(30), 0).ask("GET", &url, &[], "", &Until::Never);
    let (class, why) = failure(asked);
    assert_eq!(class, ErrorClass::Refused);
    assert!(why.contains("over the limit of 64 MiB"), "{why}");
}
