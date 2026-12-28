//! What the answer to a request for a file says: which part it gives, of which version, or why it
//! gives none.

use std::fmt;
use std::io::{self, Read};
use std::ops::Range;

use ureq::Timeout;
use url::Url;
use wcol_data::error::{ErrorClass, WcolError};

use crate::client::{has_user, Patience};

/// The most of a refusal's body that is read for its reason.
const REASON_BYTES: u64 = 4 << 10;

pub(crate) type Response = ureq::http::Response<ureq::Body>;

/// Why a store gave nothing, as far as it said.
pub struct Refusal {
    pub status: u16,
    /// S3's word for it, as `NoSuchKey`.
    pub code: Option<String>,
    /// Where the bucket is, which S3 says to one who asks elsewhere.
    pub region: Option<String>,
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

/// The part of a file to read.
#[derive(Clone, Copy)]
pub(crate) enum Part {
    Whole,
    /// At least one byte, from `offset`.
    Range {
        offset: u64,
        length: u64,
    },
    /// Its last bytes, or all of it if it has fewer.
    Last(u64),
}

/// Why an attempt failed.
pub(crate) enum Failed {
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

impl Part {
    /// The `Range` header that asks for it.
    pub(crate) fn header(self) -> Option<String> {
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
    pub(crate) fn instead(self, response: &Response) -> Option<(Self, Version)> {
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
    pub(crate) fn check(self, response: &Response, size: u64) -> Result<(), Failed> {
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
    pub(crate) fn of(response: &Response) -> Option<Self> {
        let (_, size) = content_range(response)?;
        let given = |name| header(response, name).map(str::to_owned);
        Some(Self {
            size,
            etag: given("etag"),
            modified: given("last-modified"),
        })
    }

    /// Whether `now` is this version, by all that is known of this one.
    pub(crate) fn is_still(&self, now: &Self) -> bool {
        let is_unstamped = self.etag.is_none() && self.modified.is_none();
        self == now || (is_unstamped && self.size == now.size)
    }

    /// Whether another version of the file would be seen to be one. A weak `ETag` alone tells of
    /// none: its server may keep it as the bytes change.
    pub(crate) fn is_told(&self) -> bool {
        self.modified.is_some() || self.strong_etag().is_some()
    }

    /// Its `ETag`, if a server compares it: never one that is weak.
    pub(crate) fn strong_etag(&self) -> Option<&str> {
        (self.etag.as_deref()).filter(|etag| !etag.starts_with("W/"))
    }
}

impl Refusal {
    pub(crate) fn of(response: Response) -> Self {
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

    pub(crate) fn failed(&self, advice: Option<String>) -> Failed {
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

pub(crate) fn sizeless() -> Failed {
    let why = "its server gives a part of it without saying how large it is";
    Failed::Lasting(ErrorClass::Refused, why.into())
}

pub(crate) fn changed() -> Failed {
    let why = "it changed while a query read it";
    Failed::Lasting(ErrorClass::Retryable, why.into())
}

/// Why no answer's head came, if rustls refused the server: its certificate, or as it speaks no TLS.
/// It would be refused again.
pub(crate) fn insecure(err: &ureq::Error) -> Option<WcolError> {
    let why: &dyn fmt::Display = match err {
        ureq::Error::Rustls(err) => err,
        ureq::Error::Io(err) if err.kind() == io::ErrorKind::InvalidData => err,
        _ => return None,
    };
    let why = format!("no secure connection to its server: {why}");
    Some(WcolError::new(ErrorClass::BadInput, why))
}

/// Why no answer came. What ureq says of itself may name the URL, whose query may be a signature.
pub(crate) fn unanswered(err: ureq::Error, patience: &Patience) -> Failed {
    use io::ErrorKind::{ConnectionRefused, HostUnreachable, NetworkUnreachable};
    let unreachable = |why: String| Failed::Passing(format!("no connection to its server{why}"));
    if let Some(why) = insecure(&err) {
        return why.into();
    }
    match err {
        ureq::Error::Io(err) => match err.kind() {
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
pub(crate) fn moved(from: &Url, response: &Response) -> Result<Url, Failed> {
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

/// Whether the same request may succeed later, where its answer had this status.
pub fn is_passing(status: u16) -> bool {
    matches!(status, 408 | 429 | 500..=599)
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
pub(crate) fn refused_size(response: &Response) -> Option<u64> {
    let size = header(response, "content-range")?.strip_prefix("bytes */")?;
    size.parse().ok().filter(|_| response.status() == 416)
}

/// What the first `name` element of the XML `body` holds, if that is a [`word`].
pub(crate) fn element(body: &str, name: &str) -> Option<String> {
    word(between(body, name)?)
}

/// The text of the first element `name` of `xml`, as it is written there.
pub(crate) fn between<'t>(xml: &'t str, name: &str) -> Option<&'t str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    Some(rest.split_once(&format!("</{name}>"))?.0)
}

/// `text`, if a message may hold it: S3's words for errors and regions are letters, digits and
/// dashes, and a server could send anything.
fn word(text: &str) -> Option<String> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-';
    let fits = (1..=64).contains(&text.len()) && text.bytes().all(plain);
    fits.then(|| text.to_owned())
}
