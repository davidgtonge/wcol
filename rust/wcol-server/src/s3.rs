//! Objects in S3, or storage that speaks its protocol, read by range.

use std::fmt;
use std::io::{self, Read};
use std::net::ToSocketAddrs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime};

use ureq::{Agent, AgentBuilder, Response};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::addresses::Addresses;
use crate::concurrent;
use crate::sign::{amz_time, authorization, EMPTY_SHA256};

pub use crate::sign::Credentials;
use crate::turns::Turns;

/// Times a request is sent before its failure is the query's, where another may succeed.
const ATTEMPTS: u32 = 4;
/// The wait before the second attempt, which doubles before each later one.
const BACKOFF: Duration = Duration::from_millis(50);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a connection may give nothing.
const READ_TIMEOUT: Duration = Duration::from_secs(15);
/// How long the endpoint's addresses are used before they are looked up again, as a store may move.
const ADDRESSES_FRESH: Duration = Duration::from_secs(30);

/// Where S3 is, and who asks. Without credentials requests are not signed, as public buckets
/// allow.
pub struct Config {
    /// `https://s3.eu-west-1.amazonaws.com`, or another store's; a bucket is the first part of
    /// the path.
    pub endpoint: String,
    pub region: String,
    pub credentials: Option<Credentials>,
}

/// An object, as `s3://bucket/key` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bucket: String,
    pub key: String,
}

impl Object {
    pub fn parse(path: &str) -> WcolResult<Self> {
        let refused = || {
            let why = format!("an Iceberg table's file is not one S3 has: {path}");
            WcolError::new(ErrorClass::Refused, why)
        };
        let (bucket, key) = ["s3://", "s3a://", "s3n://"]
            .iter()
            .find_map(|scheme| path.strip_prefix(scheme))
            .and_then(|rest| rest.split_once('/'))
            .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
            .ok_or_else(refused)?;
        // An HTTP client resolves these, and would ask for another object.
        if path.split('/').any(|part| part == "." || part == "..") {
            return Err(refused());
        }
        Ok(Self {
            bucket: bucket.into(),
            key: key.into(),
        })
    }
}

impl fmt::Display for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s3://{}/{}", self.bucket, self.key)
    }
}

/// What was asked of S3, attempts that failed included, and what it gave.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub requests: u64,
    pub bytes: u64,
}

pub struct S3 {
    agent: Agent,
    config: Config,
    /// Of requests, held until each has given all its bytes.
    turns: Turns,
    requests: AtomicU64,
    bytes: AtomicU64,
}

/// The part of an object to read.
#[derive(Clone, Copy)]
enum Part {
    Whole,
    Range {
        offset: u64,
        length: u64,
    },
    /// Its last bytes, or all of it if it has fewer.
    Last(u64),
}

/// Why an attempt failed, and whether another may not.
struct Failed {
    transient: bool,
    why: String,
}

impl S3 {
    /// Asks for at most `at_once` things at a time, and keeps as many connections open.
    pub fn new(mut config: Config, at_once: usize) -> Self {
        config
            .endpoint
            .truncate(config.endpoint.trim_end_matches('/').len());
        let agent = AgentBuilder::new()
            .max_idle_connections(at_once)
            .max_idle_connections_per_host(at_once)
            .timeout_connect(CONNECT_TIMEOUT)
            .timeout_read(READ_TIMEOUT)
            // A redirect names another host than the one that was signed for.
            .redirects(0)
            .resolver(Addresses::new(ADDRESSES_FRESH, |host: &str| {
                Ok(host.to_socket_addrs()?.collect())
            }))
            .build();
        Self {
            agent,
            config,
            turns: Turns::new(at_once),
            requests: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    pub fn usage(&self) -> Usage {
        Usage {
            requests: self.requests.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }

    /// All of `object`, which may have at most `most` bytes.
    pub fn whole(&self, object: &Object, most: u64) -> WcolResult<Vec<u8>> {
        self.attempts(object, Part::Whole, |response| {
            let mut bytes = Vec::new();
            response
                .into_reader()
                .take(most + 1)
                .read_to_end(&mut bytes)?;
            Ok(bytes)
        })
        .and_then(|bytes| {
            if bytes.len() as u64 <= most {
                return Ok(bytes);
            }
            let why = format!("{object} is over {most} bytes");
            Err(WcolError::new(ErrorClass::Refused, why))
        })
    }

    /// Fill `buf` with `object`'s bytes from `offset`.
    pub fn range(&self, object: &Object, offset: u64, buf: &mut [u8]) -> WcolResult<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let length = buf.len() as u64;
        self.attempts(object, Part::Range { offset, length }, |response| {
            response.into_reader().read_exact(buf)
        })
    }

    /// Have `count` connections open, by as many requests at once for a byte of `object`: each
    /// takes one that is open, or opens one.
    pub fn connect(&self, object: &Object, count: usize) -> WcolResult<()> {
        concurrent::map(&vec![(); count], count, |()| {
            self.range(object, 0, &mut [0])
        })
        .map(drop)
    }

    /// `object`'s size, and its last `length` bytes, or all of them if it has fewer.
    pub fn last(&self, object: &Object, length: u64) -> WcolResult<(u64, Vec<u8>)> {
        self.attempts(object, Part::Last(length), |response| {
            let size = response
                .header("content-range")
                .and_then(|range| range.rsplit_once('/')?.1.parse().ok())
                .ok_or_else(|| io::Error::other("a range without the object's size"))?;
            let mut bytes = Vec::new();
            response
                .into_reader()
                .take(length)
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != length.min(size) {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            Ok((size, bytes))
        })
    }

    /// Ask for `part` of `object` until `read` has its body, at most [`ATTEMPTS`] times.
    fn attempts<T>(
        &self,
        object: &Object,
        part: Part,
        mut read: impl FnMut(Response) -> io::Result<T>,
    ) -> WcolResult<T> {
        let mut wait = BACKOFF;
        let mut attempt = 1;
        loop {
            let turn = self.turns.wait();
            let got = self.get(object, part).and_then(|response| {
                read(response).map_err(|err| Failed {
                    transient: true,
                    why: err.to_string(),
                })
            });
            drop(turn);
            match got {
                Ok(got) => return Ok(got),
                Err(failed) if failed.transient && attempt < ATTEMPTS => {
                    thread::sleep(wait);
                    wait *= 2;
                    attempt += 1;
                }
                Err(Failed { transient, why }) => {
                    let class = match transient {
                        true => ErrorClass::Retryable,
                        false => ErrorClass::BadInput,
                    };
                    return Err(WcolError::new(class, format!("{object}: {why}")));
                }
            }
        }
    }

    fn get(&self, object: &Object, part: Part) -> Result<Response, Failed> {
        let Config {
            endpoint,
            region,
            credentials,
        } = &self.config;
        let path = format!("/{}/{}", encoded(&object.bucket), encoded(&object.key));
        let range = match part {
            Part::Whole => None,
            Part::Range { offset, length } => {
                Some(format!("bytes={offset}-{}", offset + length - 1))
            }
            Part::Last(length) => Some(format!("bytes=-{length}")),
        };
        let mut request = self.agent.get(&format!("{endpoint}{path}"));
        if let Some(range) = &range {
            request = request.set("range", range);
        }
        if let Some(credentials) = credentials {
            let time = amz_time(SystemTime::now());
            let host = endpoint
                .split_once("://")
                .map_or(&**endpoint, |(_, host)| host);
            let mut headers = vec![("host", host)];
            headers.extend(range.as_deref().map(|range| ("range", range)));
            headers.push(("x-amz-content-sha256", EMPTY_SHA256));
            headers.push(("x-amz-date", &time));
            let token = credentials.session_token.as_deref();
            headers.extend(token.map(|token| ("x-amz-security-token", token)));
            let signed = authorization(credentials, region, &time, &path, &headers);
            // `host` is the client's to set, from the same endpoint.
            for (name, value) in headers.iter().filter(|(name, _)| name.starts_with("x-amz")) {
                request = request.set(name, value);
            }
            request = request.set("authorization", &signed);
        }
        self.requests.fetch_add(1, Ordering::Relaxed);
        let expected = if range.is_some() { 206 } else { 200 };
        match request.call() {
            Ok(response) if response.status() == expected => {
                let length = response.header("content-length");
                let length = length.and_then(|length| length.parse().ok()).unwrap_or(0);
                self.bytes.fetch_add(length, Ordering::Relaxed);
                Ok(response)
            }
            Ok(response) | Err(ureq::Error::Status(_, response)) => {
                let status = response.status();
                Err(Failed {
                    transient: status >= 500 || status == 429,
                    why: format!("storage answered {status}"),
                })
            }
            Err(ureq::Error::Transport(err)) => Err(Failed {
                transient: true,
                why: err.to_string(),
            }),
        }
    }
}

/// `text` as the path of a signed request writes it: all but unreserved characters and `/`.
pub(crate) fn encoded(text: &str) -> String {
    let mut path = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                path.push(byte.into());
            }
            _ => path.push_str(&format!("%{byte:02X}")),
        }
    }
    path
}

#[cfg(test)]
mod tests {
    use super::{encoded, Object};

    #[test]
    fn an_object_is_a_bucket_and_a_key() {
        let object = Object::parse("s3a://lake/db/day=1/a b.parquet").unwrap();
        assert_eq!(
            (&*object.bucket, &*object.key),
            ("lake", "db/day=1/a b.parquet")
        );
        assert_eq!(encoded(&object.key), "db/day%3D1/a%20b.parquet");
        for path in [
            "s3://lake/",
            "s3:///k",
            "s3://lake",
            "file:///x",
            "s3://b/a/../x",
        ] {
            assert!(Object::parse(path).is_err(), "{path}");
        }
    }
}
