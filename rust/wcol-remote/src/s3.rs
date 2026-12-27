//! Objects in S3, or storage that speaks its protocol.

use std::fmt;
use std::time::SystemTime;

use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::{Client, Method, Patience, Refusal, Store};
use crate::identity::Identity;
use crate::sign::{amz_time, authorization, body_hash, Asked};
use wcol_data::stop::Until;

pub use crate::client::{Headers, Usage};
pub use crate::sign::Credentials;

/// Where a service of AWS is, S3 or another, and who asks. Without an identity requests are not
/// signed, as public buckets allow. [`Config::of_process`] finds what the AWS tools would.
pub struct Config {
    /// `https://s3.eu-west-1.amazonaws.com`, or another store's; a bucket is the first part of
    /// the path.
    pub endpoint: String,
    /// As a signature names it: `s3`.
    pub service: &'static str,
    pub region: String,
    pub identity: Option<Identity>,
}

impl Config {
    /// `headers` and those that sign a request of them, a `method` of `path` with `body`: lowercase
    /// names, the host's among them.
    pub fn signed(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        mut headers: Headers,
    ) -> WcolResult<Headers> {
        let Some(identity) = &self.identity else {
            return Ok(headers);
        };
        let credentials = identity.credentials()?;
        let time = amz_time(SystemTime::now());
        let body = body_hash(body);
        let token = credentials.session_token.clone();
        headers.push(("x-amz-content-sha256", body.clone()));
        headers.push(("x-amz-date", time.clone()));
        headers.extend(token.map(|token| ("x-amz-security-token", token)));
        headers.sort_by_key(|(name, _)| *name);
        let signed: Vec<(&str, &str)> = (headers.iter())
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let asked = Asked {
            method,
            path,
            body: &body,
        };
        let scope = (self.service, self.region.as_str());
        let signed = authorization(&credentials, scope, &time, &asked, &signed);
        headers.push(("authorization", signed));
        Ok(headers)
    }
}

/// An object, as `s3://bucket/key` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub bucket: String,
    pub key: String,
}

pub type S3 = Client<Config>;

impl S3 {
    /// Asks each host for at most `at_once` things at a time, and keeps as many connections open.
    pub fn new(config: Config, at_once: usize) -> Self {
        Self::with(config, at_once, Patience::default())
    }

    /// Have `object` hold `bytes`, as `headers` say, such as how it is encrypted: lowercase names.
    pub fn put(
        &self,
        object: &Object,
        bytes: &[u8],
        headers: Headers,
        until: &Until,
    ) -> WcolResult<()> {
        self.write(object, bytes, headers, until)
    }
}

impl Object {
    pub fn parse(path: &str) -> WcolResult<Self> {
        let not_one = |class: ErrorClass, why: &str| {
            let why = format!("{path} {why}, as s3://bucket/key does");
            Err(WcolError::new(class, why))
        };
        // The text is wrong, where a prefix is right and only not read.
        let no_object = || not_one(ErrorClass::BadInput, "does not name an object of S3");
        // Whatever its case, as a URL's is.
        let of_s3 = |scheme: &str| {
            ["s3", "s3a", "s3n"]
                .iter()
                .any(|known| scheme.eq_ignore_ascii_case(known))
        };
        let Some((_, rest)) = path.split_once("://").filter(|(scheme, _)| of_s3(scheme)) else {
            return no_object();
        };
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        if key.is_empty() || key.ends_with('/') {
            return not_one(
                ErrorClass::Refused,
                "names a bucket or a prefix, which WCOL does not list, and not one file",
            );
        }
        // An HTTP client resolves the last two, and would ask for another object.
        if bucket.is_empty() || rest.split('/').any(|part| part == "." || part == "..") {
            return no_object();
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

impl Store for Config {
    type File = Object;
    /// A redirect names another host than the one that was signed for.
    const REDIRECTS: usize = 0;

    fn url(&self, object: &Object) -> WcolResult<Url> {
        let endpoint = self.endpoint.trim_end_matches('/');
        let (bucket, key) = (encoded(&object.bucket), encoded(&object.key));
        Url::parse(&format!("{endpoint}/{bucket}/{key}")).map_err(|err| {
            let why = format!("the S3 endpoint {endpoint} is not a URL: {err}");
            WcolError::new(ErrorClass::BadInput, why)
        })
    }

    fn headers(&self, method: Method<'_>, url: &Url, headers: Headers) -> WcolResult<Headers> {
        let (method, body) = match method {
            Method::Get => ("GET", &[][..]),
            Method::Put(bytes) => ("PUT", bytes),
        };
        self.signed(method, url.path(), body, headers)
    }

    fn advice(&self, refusal: &Refusal) -> Option<String> {
        let asked = &self.region;
        match (&refusal.region, refusal.status, &self.identity) {
            (Some(region), ..) if region != asked => Some(format!(
                "its bucket is in {region}, not {asked}: set AWS_REGION={region}"
            )),
            (_, 401 | 403, None) => Some(
                "the request was not signed, as there are no credentials in AWS_ACCESS_KEY_ID and \
                 AWS_SECRET_ACCESS_KEY, nor in the profile of the shared credentials file, nor of a \
                 container's role (WCOL does not use SSO or other sources)"
                    .into(),
            ),
            _ => None,
        }
    }
}

/// `text` as the path of a signed request writes it: all but unreserved characters and `/`.
pub fn encoded(text: &str) -> String {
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
    use wcol_data::error::ErrorClass;

    use super::{encoded, Config, Object, Store};

    #[test]
    fn an_object_is_a_bucket_and_a_key() {
        let object = Object::parse("s3a://lake/db/day=1/a b.parquet").unwrap();
        assert_eq!(
            (&*object.bucket, &*object.key),
            ("lake", "db/day=1/a b.parquet")
        );
        assert_eq!(encoded(&object.key), "db/day%3D1/a%20b.parquet");
        // A scheme is read whatever its case, as what sends a path here reads it.
        let shouted = Object::parse("S3A://Lake/Db/a.parquet").unwrap();
        assert_eq!(shouted.to_string(), "s3://Lake/Db/a.parquet");
        for path in ["s3:///k", "file:///x", "s3://b/a/../x", "s3://./x"] {
            let why = Object::parse(path).unwrap_err();
            let says = format!("{path} does not name an object of S3, as s3://bucket/key does");
            assert_eq!((why.class(), why.as_str()), (ErrorClass::BadInput, &*says));
        }
        for path in ["s3://lake/", "s3://lake", "s3://lake/db/"] {
            let why = Object::parse(path).unwrap_err();
            let says = format!(
                "{path} names a bucket or a prefix, which WCOL does not list, and not one file, \
                 as s3://bucket/key does"
            );
            assert_eq!((why.class(), why.as_str()), (ErrorClass::Refused, &*says));
        }
    }

    /// The path that is signed is the one that is asked for.
    #[test]
    fn a_key_is_asked_for_as_it_is_signed() {
        let config = Config {
            endpoint: "http://127.0.0.1:9000/store/".into(),
            service: "s3",
            region: "auto".into(),
            identity: None,
        };
        let path = |key: &str| {
            let object = Object::parse(&format!("s3://lake/{key}")).unwrap();
            config.url(&object).unwrap().path().to_owned()
        };
        for key in ["a//b", "50%/x?y#z", "é/~a'(1)*\\.parquet"] {
            assert_eq!(path(key), format!("/store/lake/{}", encoded(key)), "{key}");
        }
    }
}
