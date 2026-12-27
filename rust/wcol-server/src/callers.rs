//! Whose requests are heard. A web page may send some to a server on its reader's own machine, or in
//! its reader's network: as from its own address, or by a name of its own that it has turned into the
//! server's address, and then reads the answers too.
//!
//! So a request must be to an address, to `localhost` or to a name that the server was told it has;
//! and if it is a page's, which the browser says, the page must be of such a name or of this machine.

use std::net::IpAddr;

pub struct Callers {
    /// The names that the server has.
    hosts: Vec<String>,
}

impl Callers {
    /// Those that ask by one of the names `hosts` too; an error if one is no host's name.
    pub fn of(hosts: Vec<String>) -> Result<Self, String> {
        let is_name = |host: &&String| {
            let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-._".contains(&byte);
            !host.is_empty() && host.bytes().all(plain)
        };
        match hosts.iter().find(|host| !is_name(host)) {
            None => Ok(Self { hosts }),
            Some(host) => Err(format!(
                "{host:?} is no host's name: give --host names without ports, with commas and no \
                 spaces between them"
            )),
        }
    }

    /// Whether a request with these headers is heard; else why not.
    pub fn check(&self, host: Option<&str>, origin: Option<&str>) -> Result<(), String> {
        let host = host.unwrap_or_default();
        let name = without_port(host);
        // No page has turned an address into another.
        if address(name).is_none() && !self.is_named(name) {
            return Err(format!(
                "this server is not known as {name:?}: start it with --host if it is to be"
            ));
        }
        let Some(origin) = origin else {
            return Ok(());
        };
        let page = origin.split_once("://").map(|(_, host)| without_port(host));
        let is_ours = |page| {
            self.is_named(page) || address(page).is_some_and(|address| address.is_loopback())
        };
        match page.is_some_and(is_ours) {
            true => Ok(()),
            false => Err(format!("a web page of {origin} may not ask this server")),
        }
    }

    fn is_named(&self, name: &str) -> bool {
        let known = |known: &str| known.eq_ignore_ascii_case(name);
        known("localhost") || self.hosts.iter().any(|host| known(host))
    }
}

fn address(name: &str) -> Option<IpAddr> {
    name.trim_start_matches('[')
        .trim_end_matches(']')
        .parse()
        .ok()
}

/// `host` without the port after it: `[::1]` of `[::1]:8080`.
fn without_port(host: &str) -> &str {
    match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host,
    }
}

#[cfg(test)]
mod tests {
    use super::Callers;

    #[test]
    fn a_name_that_none_could_ask_by_is_refused() {
        for host in ["", " b", "name:8080", "http://name"] {
            assert!(
                Callers::of(vec!["a".into(), host.into()]).is_err(),
                "{host:?}"
            );
        }
    }

    #[test]
    fn a_page_from_elsewhere_is_not_heard() {
        let callers = Callers::of(vec!["wcol.internal".into()]).unwrap();
        let heard = |host, origin| callers.check(host, origin).is_ok();
        for host in [
            "127.0.0.1:8080",
            "localhost:8080",
            "LOCALHOST",
            "[::1]:8080",
            "[::1]",
            "10.0.0.7",
            "Wcol.Internal:8080",
        ] {
            assert!(heard(Some(host), None), "{host}");
        }
        for host in [
            None,
            Some(""),
            Some("evil.example:8080"),
            Some("wcol.internal.evil"),
        ] {
            assert!(!heard(host, None), "{host:?}");
        }
        let local = Some("127.0.0.1:8080");
        for origin in [
            "http://localhost:3000",
            "http://127.0.0.1",
            "https://wcol.internal",
        ] {
            assert!(heard(local, Some(origin)), "{origin}");
        }
        // A page may well be of an address, which is then another's.
        for origin in [
            "https://evil.example",
            "http://6.6.6.6",
            "null",
            "",
            "http://",
        ] {
            assert!(!heard(local, Some(origin)), "{origin}");
        }
        let why = callers.check(Some("other"), None).unwrap_err();
        assert!(why.contains("--host"), "{why}");
    }
}
