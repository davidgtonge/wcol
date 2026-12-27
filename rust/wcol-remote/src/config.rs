//! Where a service of AWS is, who asks it, and how their requests are signed.

use std::time::SystemTime;

use wcol_data::error::WcolResult;

use crate::client::Headers;
use crate::identity::Identity;
use crate::sign::{amz_time, authorization, body_hash, Asked};

pub use crate::sign::Credentials;

/// Where a service of AWS is, S3 or another, and who asks. Without an identity requests are not
/// signed, as public buckets allow. [`Config::of_process`] finds what the AWS tools would.
pub struct Config {
    /// `https://s3.eu-west-1.amazonaws.com`, or another's that speaks the same protocol.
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
