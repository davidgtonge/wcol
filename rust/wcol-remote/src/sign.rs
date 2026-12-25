//! AWS Signature Version 4 of a request to S3, without I/O.

use std::fmt::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ring::{digest, hmac};

/// The hash of an empty body, which every `GET` has.
#[cfg(test)]
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Clone)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

/// What is asked for: a `method` of `path`, percent-encoded and without a query, with a body of
/// this hash ([`body_hash`]).
pub struct Asked<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub body: &'a str,
}

/// The hash of `body` that a request is signed with.
pub fn body_hash(body: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, body).as_ref())
}

/// The `authorization` header of what is `asked` at `time` ([`amz_time`]). `headers` are all that
/// are signed: lowercase names, in order.
pub fn authorization(
    credentials: &Credentials,
    region: &str,
    time: &str,
    Asked { method, path, body }: &Asked,
    headers: &[(&str, &str)],
) -> String {
    debug_assert!(headers.is_sorted_by_key(|(name, _)| name));
    let mut request = format!("{method}\n{path}\n\n");
    for (name, value) in headers {
        writeln!(request, "{name}:{value}").expect("a String takes all text");
    }
    let names: Vec<&str> = headers.iter().map(|(name, _)| *name).collect();
    let names = names.join(";");
    write!(request, "\n{names}\n{body}").expect("a String takes all text");

    let day = &time[..8];
    let scope = format!("{day}/{region}/s3/aws4_request");
    let hashed = body_hash(request.as_bytes());
    let to_sign = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{hashed}");

    let secret = format!("AWS4{}", credentials.secret_access_key);
    let key = [day, region, "s3", "aws4_request"]
        .iter()
        .fold(secret.into_bytes(), |key, part| hmac_sha256(&key, part));
    let signature = hex(&hmac_sha256(&key, &to_sign));
    let id = &credentials.access_key_id;
    format!("AWS4-HMAC-SHA256 Credential={id}/{scope},SignedHeaders={names},Signature={signature}")
}

/// `time` as AWS writes it: `20130524T000000Z`.
pub fn amz_time(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs();
    let (year, month, day) = civil(seconds / 86_400);
    let (hour, minute, second) = (seconds / 3600 % 24, seconds / 60 % 60, seconds % 60);
    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

/// The date `days` after 1 January 1970, by years that start in March, so that a leap day is
/// the last of its year.
fn civil(days: u64) -> (u64, u64, u64) {
    let days = days + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let date = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (era * 400 + year + u64::from(month <= 2), month, date)
}

fn hmac_sha256(key: &[u8], text: &str) -> Vec<u8> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&key, text.as_bytes()).as_ref().to_vec()
}

/// `bytes` in lowercase hexadecimal.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::{amz_time, authorization, body_hash, Asked, Credentials, EMPTY_SHA256};

    /// AWS's own example, "GET Object" of "Signature Calculations for the Authorization Header".
    #[test]
    fn signs_as_aws_does() {
        let credentials = Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        };
        let time = amz_time(UNIX_EPOCH + Duration::from_secs(1_369_353_600));
        assert_eq!(time, "20130524T000000Z");
        let headers = [
            ("host", "examplebucket.s3.amazonaws.com"),
            ("range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", time.as_str()),
        ];
        let asked = Asked {
            method: "GET",
            path: "/test.txt",
            body: &body_hash(b""),
        };
        let signed = authorization(&credentials, "us-east-1", &time, &asked, &headers);
        assert_eq!(
            signed,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    /// AWS's own example, "PUT Object" of the same.
    #[test]
    fn signs_a_body_as_aws_does() {
        let credentials = Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        };
        let body = body_hash(b"Welcome to Amazon S3.");
        let headers = [
            ("date", "Fri, 24 May 2013 00:00:00 GMT"),
            ("host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-content-sha256", body.as_str()),
            ("x-amz-date", "20130524T000000Z"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
        ];
        let asked = Asked {
            method: "PUT",
            path: "/test%24file.text",
            body: &body,
        };
        let time = "20130524T000000Z";
        let signed = authorization(&credentials, "us-east-1", time, &asked, &headers);
        let signature = "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd";
        assert!(signed.ends_with(signature), "{signed}");
    }

    #[test]
    fn writes_leap_days() {
        let at = |seconds| amz_time(UNIX_EPOCH + Duration::from_secs(seconds));
        assert_eq!(at(0), "19700101T000000Z");
        assert_eq!(at(951_825_599), "20000229T115959Z");
        assert_eq!(at(1_709_251_199), "20240229T235959Z");
        assert_eq!(at(1_709_251_200), "20240301T000000Z");
    }
}
