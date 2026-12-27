//! A client that reads files by range, wherever its [`Store`] has them.

use std::fmt;
use std::io::{self, Read};
use std::net::ToSocketAddrs;
use std::ops::{Add, Range};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ureq::tls::{RootCerts, TlsConfig};
use ureq::unversioned::transport::{Connector, DefaultConnector};
use ureq::{Agent, Timeout};
use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::addresses::Addresses;
use crate::concurrent;
use crate::ticks::{is_tick, wanted, Ticks};
use crate::traffic::{Next, Open, Progress, Traffic};
use wcol_data::stop::Until;

/// How long the hosts' addresses are used before they are looked up again, as a store may move.
const ADDRESSES_FRESH: Duration = Duration::from_secs(30);
/// The most of a refusal's body that is read for its reason.
const REASON_BYTES: u64 = 4 << 10;
/// A connection's buffers: of what comes, a TLS record, and of what is sent, a request, whose
/// session token may have some thousands of bytes. Each has two of both with TLS, outside any
/// query's budget.
const RECEIVE_BYTES: usize = 16 << 10;
const SEND_BYTES: usize = 16 << 10;

type Response = ureq::http::Response<ureq::Body>;

/// Where files are, and how a request for one is made.
pub trait Store: Send + Sync {
    /// Names a file. As text it holds nothing secret, for a message.
    type File: fmt::Display + Send + Sync;
    /// The most redirects a request follows.
    const REDIRECTS: usize;

    fn url(&self, file: &Self::File) -> WcolResult<Url>;

    /// All the headers of a request of `url`, of which `headers` are those that say what is asked
    /// for.
    fn headers(&self, method: Method<'_>, url: &Url, headers: Headers) -> WcolResult<Headers>;

    /// What a user could do about `refusal`, if this store knows.
    fn advice(&self, refusal: &Refusal) -> Option<String>;
}

#[derive(Clone, Copy)]
pub enum Method<'a> {
    Get,
    /// These bytes.
    Put(&'a [u8]),
}

/// Lowercase names, each with its value.
pub type Headers = Vec<(&'static str, String)>;

/// Why a store gave nothing, as far as it said.
pub struct Refusal {
    pub status: u16,
    /// S3's word for it, as `NoSuchKey`.
    pub code: Option<String>,
    /// Where the bucket is, which S3 says to one who asks elsewhere.
    pub region: Option<String>,
}

/// What was asked for, attempts that failed included, and what was given.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub requests: u64,
    pub bytes: u64,
    /// Those of the requests that were for the rest of an answer that fell far behind the others.
    pub repeats: u64,
}

impl Add for Usage {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            requests: self.requests + other.requests,
            bytes: self.bytes + other.bytes,
            repeats: self.repeats + other.repeats,
        }
    }
}

/// One version of a file, by all that its store tells of it: where one of these stays the same
/// though the bytes do not, another may tell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub size: u64,
    etag: Option<String>,
    /// When it was last written to, to the second.
    modified: Option<String>,
}

pub struct Client<S> {
    store: S,
    agent: Agent,
    patience: Patience,
    traffic: Traffic,
}

/// How long a client waits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Patience {
    /// Times a request is sent before its failure is the query's, where another may succeed.
    pub attempts: u32,
    /// The wait before the second attempt, which doubles before each later one.
    pub backoff: Duration,
    pub connect: Duration,
    /// How long a connection may give nothing.
    pub read: Duration,
    /// How long a body comes before it is compared with others, and is waited for at a time.
    pub slow: Duration,
}

impl Default for Patience {
    fn default() -> Self {
        Self {
            attempts: 4,
            backoff: Duration::from_millis(50),
            connect: Duration::from_secs(5),
            read: Duration::from_secs(15),
            slow: Duration::from_secs(1),
        }
    }
}

/// The part of a file to read.
#[derive(Clone, Copy)]
enum Part {
    Whole,
    /// At least one byte, from `offset`.
    Range {
        offset: u64,
        length: u64,
    },
    /// Its last bytes, or all of it if it has fewer.
    Last(u64),
}

/// An answer that gives what was asked for.
struct Answer {
    /// Of the file, if the answer is a part of it.
    version: Option<Version>,
    body: Body,
}

/// An answer's body, yet to be read.
struct Body {
    reader: ureq::BodyReader<'static>,
    open: Open,
    patience: Patience,
    began: Instant,
    /// When it last gave something.
    heard: Instant,
}

/// Why an attempt failed.
enum Failed {
    /// Another may succeed.
    Passing(String),
    /// It gave the whole file, unread, in place of a part. A server that gives parts does this now
    /// and then, `datasets.clickhouse.com` for one. One that gives none does each time.
    WholeFile,
    /// It came far slower than others do, and another for the rest should be sooner.
    Behind,
    /// Another would fail too.
    Lasting(ErrorClass, String),
}

impl<S: Store> Client<S> {
    /// Asks each host for at most `at_once` things at a time, and keeps as many connections open.
    pub(crate) fn with(store: S, at_once: usize, patience: Patience) -> Self {
        let config = Agent::config_builder()
            .user_agent("wcol")
            .tls_config(tls())
            .proxy(None)
            .max_idle_connections(at_once)
            .max_idle_connections_per_host(at_once)
            // One is looked at before it is used again, and closed if its server closed it.
            .max_idle_age(Duration::MAX)
            .input_buffer_size(RECEIVE_BYTES)
            .output_buffer_size(SEND_BYTES)
            .timeout_connect(Some(patience.connect))
            .timeout_recv_response(Some(patience.read))
            .timeout_per_write(Some(patience.read))
            // A refusal's body says why, and `Store::REDIRECTS` are followed here, where each
            // address is looked at.
            .http_status_as_error(false)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .build();
        let addresses = Addresses::new(ADDRESSES_FRESH, |host: &str| {
            Ok(host.to_socket_addrs()?.collect())
        });
        let connector = DefaultConnector::default().chain(Ticks(patience.slow));
        let agent = Agent::with_parts(config, connector, addresses);
        Self {
            store,
            agent,
            patience,
            traffic: Traffic::new(at_once),
        }
    }

    pub fn usage(&self) -> Usage {
        self.traffic.usage()
    }

    /// All of `file`, which may have at most `most` bytes.
    pub fn whole(&self, file: &S::File, most: u64, until: &Until) -> WcolResult<Vec<u8>> {
        let bytes = self.attempts(file, until, |_| {
            let mut body = self.get(file, Part::Whole, None)?.body;
            let (mut bytes, mut piece) = (Vec::new(), [0; RECEIVE_BYTES]);
            while bytes.len() as u64 <= most {
                match body.some(&mut piece)? {
                    Some(0) => break,
                    given => bytes.extend_from_slice(&piece[..given.unwrap_or(0)]),
                }
            }
            Ok(bytes)
        });
        let bytes = bytes.map_err(|why| why.context(file))?;
        if bytes.len() as u64 > most {
            let why = format!("{file} is over {most} bytes");
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        Ok(bytes)
    }

    /// Fill `buf` with `file`'s bytes from `offset`.
    pub fn range(
        &self,
        file: &S::File,
        offset: u64,
        buf: &mut [u8],
        until: &Until,
    ) -> WcolResult<()> {
        self.range_of(file, None, offset, buf, until)
            .map_err(|why| why.context(file))
    }

    /// As [`Self::range`], of `version` if one is given. An error does not say of which file.
    pub(crate) fn range_of(
        &self,
        file: &S::File,
        version: Option<&Version>,
        offset: u64,
        buf: &mut [u8],
        until: &Until,
    ) -> WcolResult<()> {
        if buf.is_empty() {
            return Ok(());
        }
        // What has come of it, and of which version: an attempt asks for the rest of that one.
        let (mut arrived, mut seen) = (0, None);
        self.attempts(file, until, |repeats| {
            let part = Part::Range {
                offset: offset + arrived as u64,
                length: (buf.len() - arrived) as u64,
            };
            let mut answer = self.get(file, part, version.or(seen.as_ref()))?;
            let got = answer.body.fill(buf, &mut arrived, repeats);
            match answer.version.filter(Version::is_told) {
                Some(version) if arrived > 0 => seen = Some(version),
                _ => arrived = 0,
            }
            got
        })
    }

    /// Have `count` connections open, by as many requests at once for a byte of `file`: each takes
    /// one that is open, or opens one.
    pub fn connect(&self, file: &S::File, count: usize) -> WcolResult<()> {
        let one = |(): &()| self.range(file, 0, &mut [0], &Until::Never);
        concurrent::map(&vec![(); count], count, one).map(drop)
    }

    /// The whole address of `file`, which is not for a message.
    pub(crate) fn url(&self, file: &S::File) -> WcolResult<Url> {
        self.store.url(file)
    }

    /// `file`'s version, and its last `length` bytes, or all of them if it has fewer.
    pub fn last(
        &self,
        file: &S::File,
        length: u64,
        until: &Until,
    ) -> WcolResult<(Version, Vec<u8>)> {
        self.attempts(file, until, |repeats| {
            let mut answer = self.get(file, Part::Last(length), None)?;
            let version = answer.version.ok_or_else(sizeless)?;
            let mut bytes = vec![0; length.min(version.size) as usize];
            answer.body.fill(&mut bytes, &mut 0, repeats)?;
            Ok((version, bytes))
        })
        .map_err(|why| why.context(file))
    }

    /// Have `file` hold `bytes`, as `headers` say.
    pub(crate) fn write(
        &self,
        file: &S::File,
        bytes: &[u8],
        headers: Headers,
        until: &Until,
    ) -> WcolResult<()> {
        self.attempts(file, until, |_| {
            let url = self.store.url(file)?;
            let mut headers = headers.clone();
            headers.push(("host", host(&url)));
            let headers = self.store.headers(Method::Put(bytes), &url, headers)?;
            let request = (headers.iter()).fold(self.agent.put(url.as_str()), |request, header| {
                request.header(header.0, header.1.as_str())
            });
            let response = request.send(bytes);
            let response = response.map_err(|err| unanswered(err, &self.patience))?;
            if response.status().is_success() {
                return Ok(());
            }
            let refusal = Refusal::of(response);
            Err(refusal.failed(self.store.advice(&refusal)))
        })
        .map_err(|why| why.context(file))
    }

    /// `ask` for something of `file` until it has it, asking again would not help, or it is wanted no
    /// longer than `until`. It is told how often it was asked again as an answer was slow.
    fn attempts<T>(
        &self,
        file: &S::File,
        until: &Until,
        mut ask: impl FnMut(u32) -> Result<T, Failed>,
    ) -> WcolResult<T> {
        let host = self.traffic.of(host(&self.store.url(file)?));
        let mut wait = self.patience.backoff;
        let (mut attempt, mut repeats) = (1, 0);
        loop {
            let turn = match until {
                Until::Never => host.turns.wait_for(Duration::MAX),
                Until::Set(_) => host.turns.wait_unless(Duration::MAX, || until.is_over()),
            };
            // One may come as its query stops.
            let Some(turn) = turn.filter(|_| !until.is_over()) else {
                let why = "it is no longer wanted";
                return Err(WcolError::new(ErrorClass::Retryable, why));
            };
            let got = wanted(until, || ask(repeats));
            drop(turn);
            let (class, why) = match got {
                Ok(got) => return Ok(got),
                // No failure: the next may fail as often as this one could.
                Err(Failed::Behind) => {
                    repeats += 1;
                    (wait, attempt) = (self.patience.backoff, 1);
                    continue;
                }
                Err(Failed::Passing(_) | Failed::WholeFile) if attempt < self.patience.attempts => {
                    thread::sleep(wait);
                    wait *= 2;
                    attempt += 1;
                    continue;
                }
                Err(Failed::Passing(why)) => (ErrorClass::Retryable, why),
                Err(Failed::WholeFile) => {
                    let why = "its server sends the whole file when asked for a part of it, and \
                               WCOL reads files in parts";
                    (ErrorClass::Refused, why.into())
                }
                Err(Failed::Lasting(class, why)) => (class, why),
            };
            return Err(WcolError::new(class, why));
        }
    }

    /// An answer that gives `part` of `file`, of `version` if one is given.
    fn get(&self, file: &S::File, part: Part, version: Option<&Version>) -> Result<Answer, Failed> {
        let range = part.header();
        let mut url = self.store.url(file)?;
        for _ in 0..=S::REDIRECTS {
            let mut headers = vec![("host", host(&url))];
            let etag = version.and_then(Version::strong_etag);
            headers.extend(etag.map(|etag| ("if-match", etag.to_owned())));
            headers.extend(range.clone().map(|range| ("range", range)));
            let headers = self.store.headers(Method::Get, &url, headers)?;
            let open = self.traffic.of(host(&url)).open();
            let response = self.send(&url, &headers)?;
            if S::REDIRECTS > 0 && matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308)
            {
                url = moved(&url, &response)?;
                continue;
            }
            if let Some((all, version)) = part.instead(&response) {
                drop((open, response));
                return self.get(file, all, Some(&version));
            }
            let (version, response) = self.checked(response, part, version)?;
            let body = Body {
                reader: response.into_body().into_reader(),
                open,
                patience: self.patience,
                began: Instant::now(),
                heard: Instant::now(),
            };
            return Ok(Answer { version, body });
        }
        let why = format!("it was redirected more than {} times", S::REDIRECTS);
        Err(Failed::Lasting(ErrorClass::BadInput, why))
    }

    fn send(&self, url: &Url, headers: &Headers) -> Result<Response, Failed> {
        let request = self.agent.get(url.as_str());
        let request = (headers.iter()).fold(request, |request, (name, value)| {
            request.header(*name, value)
        });
        (request.call()).map_err(|err| unanswered(err, &self.patience))
    }

    /// `response`, if it gives `part` of a file and that is still of `version`, with the version
    /// that it says it is of.
    fn checked(
        &self,
        response: Response,
        part: Part,
        version: Option<&Version>,
    ) -> Result<(Option<Version>, Response), Failed> {
        match (response.status().as_u16(), part) {
            (200, Part::Whole) => Ok((None, response)),
            (206, Part::Range { .. } | Part::Last(_)) => {
                let now = Version::of(&response).ok_or_else(sizeless)?;
                if version.is_some_and(|version| !version.is_still(&now)) {
                    return Err(changed());
                }
                part.check(&response, now.size)?;
                Ok((Some(now), response))
            }
            // Dropped with its body unread, which ends the connection.
            (200, Part::Range { .. } | Part::Last(_)) => Err(Failed::WholeFile),
            // A store that compares no `ETag` may say 416, of a version that is shorter.
            (412, _) | (416, Part::Range { .. }) if version.is_some() => Err(changed()),
            // As a table's old files are, once newer ones are in their place.
            (404 | 410, _) if version.is_some() => {
                let why = "it was removed while a query read it";
                Err(Failed::Lasting(ErrorClass::Retryable, why.into()))
            }
            (416, _) if refused_size(&response) == Some(0) => {
                Err(Failed::Lasting(ErrorClass::BadInput, "it is empty".into()))
            }
            _ => {
                let refusal = Refusal::of(response);
                Err(refusal.failed(self.store.advice(&refusal)))
            }
        }
    }
}

impl Body {
    /// Fill the rest of `buf`, of which so much has `arrived`, with all that it gives. Its rest was
    /// asked for again `repeats` times before.
    fn fill(&mut self, buf: &mut [u8], arrived: &mut usize, repeats: u32) -> Result<(), Failed> {
        while *arrived < buf.len() {
            let given = self.some(&mut buf[*arrived..])?;
            if given == Some(0) {
                return Err(Failed::Passing("its server stopped answering".into()));
            }
            *arrived += given.unwrap_or(0);
            let progress = Progress {
                given: self.open.given,
                left: (buf.len() - *arrived) as u64,
                took: self.began.elapsed(),
                repeats,
            };
            if progress.next(self.open.others(), self.patience.slow) == Next::AskAgain {
                self.open.repeated();
                return Err(Failed::Behind);
            }
        }
        Ok(())
    }

    /// What comes next of it, into `buf`: no bytes at its end, and `None` if there is nothing yet.
    fn some(&mut self, buf: &mut [u8]) -> Result<Option<usize>, Failed> {
        match self.reader.read(buf).map_err(ureq::Error::from) {
            Ok(given) => {
                self.heard = Instant::now();
                self.open.give(given as u64);
                Ok(Some(given))
            }
            Err(err) if is_tick(&err) && self.heard.elapsed() < self.patience.read => Ok(None),
            Err(err) => {
                let why = match err {
                    ureq::Error::Io(err) => format!(": {err}"),
                    ureq::Error::Timeout(_) => " in the middle of it".into(),
                    _ => String::new(),
                };
                Err(Failed::Passing(format!(
                    "its server stopped answering{why}"
                )))
            }
        }
    }
}

impl Part {
    /// The `Range` header that asks for it.
    fn header(self) -> Option<String> {
        match self {
            Self::Whole => None,
            Self::Range { offset, length } => {
                Some(format!("bytes={offset}-{}", offset + length - 1))
            }
            Self::Last(length) => Some(format!("bytes=-{length}")),
        }
    }

    /// All of the file, and what is known of its version, if `response` refuses its last bytes as
    /// there are fewer than were asked for: most servers give what there is, and some do not.
    fn instead(self, response: &Response) -> Option<(Self, Version)> {
        let Self::Last(length) = self else {
            return None;
        };
        let size = refused_size(response).filter(|size| *size > 0)?;
        // No more than was asked for, whatever size a server says.
        let length = length.min(size);
        let offset = size - length;
        let version = Version {
            size,
            etag: None,
            modified: None,
        };
        Some((Self::Range { offset, length }, version))
    }

    /// Fails if `response` does not give these bytes of a file of `size` and no others.
    fn check(self, response: &Response, size: u64) -> Result<(), Failed> {
        let asked = match self {
            Self::Whole => 0..size,
            Self::Range { offset, length } => offset..offset + length,
            Self::Last(length) => size.saturating_sub(length)..size,
        };
        if asked.end > size {
            let why = format!("bytes {asked:?} are asked of a file of {size}");
            return Err(Failed::Lasting(ErrorClass::BadInput, why));
        }
        match content_range(response) {
            Some((given, _)) if given == asked => Ok(()),
            _ => {
                let why = "its server gives other bytes than those it is asked for";
                Err(Failed::Lasting(ErrorClass::Refused, why.into()))
            }
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} bytes", self.size)?;
        if let Some(etag) = &self.etag {
            write!(f, ", ETag {etag}")?;
        }
        if let Some(time) = &self.modified {
            write!(f, ", of {time}")?;
        }
        Ok(())
    }
}

impl Version {
    /// The version of the file that `response` gives a part of, if it says how large that is.
    fn of(response: &Response) -> Option<Self> {
        let (_, size) = content_range(response)?;
        let given = |name| header(response, name).map(str::to_owned);
        Some(Self {
            size,
            etag: given("etag"),
            modified: given("last-modified"),
        })
    }

    /// Whether `now` is this version, by all that is known of this one.
    fn is_still(&self, now: &Self) -> bool {
        let is_unstamped = self.etag.is_none() && self.modified.is_none();
        self == now || (is_unstamped && self.size == now.size)
    }

    /// Whether another version of the file would be seen to be one. A weak `ETag` alone tells of
    /// none: its server may keep it as the bytes change.
    pub(crate) fn is_told(&self) -> bool {
        self.modified.is_some() || self.strong_etag().is_some()
    }

    /// Its `ETag`, if a server compares it: never one that is weak.
    fn strong_etag(&self) -> Option<&str> {
        (self.etag.as_deref()).filter(|etag| !etag.starts_with("W/"))
    }
}

impl Refusal {
    fn of(response: Response) -> Self {
        let status = response.status().as_u16();
        let region = header(&response, "x-amz-bucket-region").and_then(word);
        let mut body = Vec::new();
        // What of it does not come, or not in time, is a reason not known.
        let _ = (response.into_body().into_reader().take(REASON_BYTES)).read_to_end(&mut body);
        let body = String::from_utf8_lossy(&body);
        Self {
            status,
            code: element(&body, "Code"),
            region: region.or_else(|| element(&body, "Region")),
        }
    }

    fn failed(&self, advice: Option<String>) -> Failed {
        let what = match self.status {
            401 | 403 => "access is denied",
            404 | 410 => "there is no such file",
            // S3 says so of an empty file, and does not say its size.
            416 => "its server gives none of the bytes asked for: it may be empty",
            status if is_passing(status) => "its server is overloaded or failing",
            _ => "its server refuses the request",
        };
        let code = self.code.as_ref().map(|code| format!(" {code}"));
        let advice = advice.map(|advice| format!(": {advice}"));
        let (code, advice) = (code.unwrap_or_default(), advice.unwrap_or_default());
        let why = format!("{what} ({}{code}){advice}", self.status);
        match is_passing(self.status) {
            true => Failed::Passing(why),
            false => Failed::Lasting(ErrorClass::BadInput, why),
        }
    }
}

impl From<WcolError> for Failed {
    fn from(err: WcolError) -> Self {
        Self::Lasting(err.class(), err.as_str().to_owned())
    }
}

fn sizeless() -> Failed {
    let why = "its server gives a part of it without saying how large it is";
    Failed::Lasting(ErrorClass::Refused, why.into())
}

fn changed() -> Failed {
    let why = "it changed while a query read it";
    Failed::Lasting(ErrorClass::Retryable, why.into())
}

/// Why no answer came. What ureq says of itself may name the URL, whose query may be a signature.
fn unanswered(err: ureq::Error, patience: &Patience) -> Failed {
    use io::ErrorKind::{ConnectionRefused, HostUnreachable, InvalidData, NetworkUnreachable};
    let unreachable = |why: String| Failed::Passing(format!("no connection to its server{why}"));
    // What rustls refuses: a certificate, or an answer that is not TLS.
    let insecure = |why: &dyn fmt::Display| {
        let why = format!("no secure connection to its server: {why}");
        Failed::Lasting(ErrorClass::BadInput, why)
    };
    match err {
        ureq::Error::Rustls(err) => insecure(&err),
        ureq::Error::Io(err) => match err.kind() {
            InvalidData => insecure(&err),
            ConnectionRefused | HostUnreachable | NetworkUnreachable => {
                unreachable(format!(": {err}"))
            }
            _ => Failed::Passing(format!("no answer from its server: {err}")),
        },
        ureq::Error::Timeout(Timeout::Connect) => {
            unreachable(format!(" in {:?}", patience.connect))
        }
        ureq::Error::Timeout(_) => {
            Failed::Passing(format!("its server gave nothing for {:?}", patience.read))
        }
        ureq::Error::ConnectionFailed => unreachable(String::new()),
        ureq::Error::HostNotFound => Failed::Passing("its host is not found".into()),
        _ => Failed::Passing("no answer from its server that is HTTP".into()),
    }
}

/// Where `response`, to a request of `from`, says to ask instead.
fn moved(from: &Url, response: &Response) -> Result<Url, Failed> {
    let refused = |why: &str| Failed::Lasting(ErrorClass::Refused, why.into());
    let to = header(response, "location");
    let to = to.and_then(|to| from.join(to).ok());
    let to = to.ok_or_else(|| refused("it was redirected to no address"))?;
    match (from.scheme(), to.scheme()) {
        ("http", "http") | (_, "https") => {}
        _ => return Err(refused("it was redirected to an address that is not HTTPS")),
    }
    if has_user(&to) {
        return Err(refused("it was redirected to an address with a user name"));
    }
    Ok(to)
}

/// Whether `url` has a user name or password, which ureq would send.
pub(crate) fn has_user(url: &Url) -> bool {
    !url.username().is_empty() || url.password().is_some()
}

/// How any server is known to be itself.
pub(crate) fn tls() -> TlsConfig {
    #[expect(
        deprecated,
        reason = "it lacks post-quantum key exchange, and what has it is a second, larger library"
    )]
    let ring = rustls::crypto::ring::default_provider();
    TlsConfig::builder()
        .unversioned_rustls_crypto_provider(Arc::new(ring))
        .root_certs(RootCerts::WebPki)
        .build()
}

/// Whether the same request may succeed later, where its answer had this status.
pub fn is_passing(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
}

/// The `host` header of a request of `url`.
pub fn host(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
    response.headers().get(name)?.to_str().ok()
}

/// The bytes that `response` gives of a file, and the file's size.
fn content_range(response: &Response) -> Option<(Range<u64>, u64)> {
    let range = header(response, "content-range")?.strip_prefix("bytes ")?;
    let (range, size) = range.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let end = last.parse::<u64>().ok()?.checked_add(1)?;
    Some((first.parse().ok()?..end, size.parse().ok()?))
}

/// The file's size, if `response` says it to refuse a range as not in the file.
fn refused_size(response: &Response) -> Option<u64> {
    let size = header(response, "content-range")?.strip_prefix("bytes */")?;
    size.parse().ok().filter(|_| response.status() == 416)
}

/// What the first `name` element of the XML `body` holds, if that is a [`word`].
fn element(body: &str, name: &str) -> Option<String> {
    let (_, rest) = body.split_once(&format!("<{name}>"))?;
    word(rest.split_once('<')?.0)
}

/// `text`, if a message may hold it: S3's words for errors and regions are letters, digits and
/// dashes, and a server could send anything.
fn word(text: &str) -> Option<String> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-';
    let fits = (1..=64).contains(&text.len()) && text.bytes().all(plain);
    fits.then(|| text.to_owned())
}
