//! Files at URLs, which any server may have that answers a range of one.

use std::fmt;

use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::{has_user, Client, Headers, Method, Patience, Refusal, Store};

/// Servers of the web, none of which is told who asks.
pub struct Servers;

/// A file's URL. As text it is without its query, which may be a signature.
#[derive(Clone, PartialEq, Eq)]
pub struct Address(Url);

pub type Web = Client<Servers>;

impl Web {
    /// Asks each host for at most `at_once` things at a time, and keeps as many connections open.
    pub fn new(at_once: usize) -> Self {
        Self::with(Servers, at_once, Patience::default())
    }
}

impl Address {
    /// `text`, an `https://` or `http://` URL without a user name or password: those would show
    /// in the list of processes, and a message.
    pub fn parse(text: &str) -> WcolResult<Self> {
        let bad = |why: String| Err(WcolError::new(ErrorClass::BadInput, why));
        match Url::parse(text) {
            Ok(url) if has_user(&url) => {
                bad("a URL with a user name or password is not read".into())
            }
            Ok(url) if matches!(url.scheme(), "http" | "https") => Ok(Self(url)),
            Ok(url) => bad(format!("a {} URL is not read", url.scheme())),
            Err(err) => bad(format!("a file's URL is not one: {err}")),
        }
    }

    /// The path in it, percent-encoded.
    pub fn path(&self) -> &str {
        self.0.path()
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = self.0.clone();
        shown.set_query(None);
        shown.set_fragment(None);
        shown.fmt(f)
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Address({self})")
    }
}

impl Store for Servers {
    type File = Address;
    const REDIRECTS: usize = 5;

    fn url(&self, address: &Address) -> WcolResult<Url> {
        Ok(address.0.clone())
    }

    fn headers(&self, _: Method<'_>, _: &Url, headers: Headers) -> WcolResult<Headers> {
        Ok(headers)
    }

    fn advice(&self, _: &Refusal) -> Option<String> {
        None
    }
}

#[cfg(test)]
mod tests {
    use wcol_data::error::ErrorClass;

    use super::Address;

    #[test]
    fn an_address_shows_neither_a_password_nor_a_signature() {
        let signed = Address::parse("https://a.test:8443/b%20c.parquet?Signature=hush#x").unwrap();
        assert_eq!(signed.to_string(), "https://a.test:8443/b%20c.parquet");
        assert_eq!(
            format!("{signed:?}"),
            "Address(https://a.test:8443/b%20c.parquet)"
        );
        for wrong in [
            "https://me:hush@a.test/b",
            "https://hush@a.test/b",
            "ftp://a.test/hush",
        ] {
            let why = Address::parse(wrong).unwrap_err();
            assert!(!why.as_str().contains("hush"), "{why}");
            assert_eq!(why.class(), ErrorClass::BadInput);
        }
        let why = Address::parse("https://").unwrap_err();
        let says = "a file's URL is not one: empty host";
        assert_eq!((why.class(), why.as_str()), (ErrorClass::BadInput, says));
        // A host that is not ASCII is given as DNS has it.
        assert!(Address::parse("https://b\u{fc}cher.test/a").is_err());
        assert!(Address::parse("https://xn--bcher-kva.test/a").is_ok());
    }
}
