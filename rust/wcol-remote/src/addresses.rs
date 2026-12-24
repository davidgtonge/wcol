//! Where hosts are, each looked up once for all the connections to it.
//!
//! A query on new data opens dozens of connections at once. With a lookup each, a name server left
//! some unanswered, and a system asks again only after 5 s, for which the query then waited.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::NextTimeout;
use ureq::Error;

/// The addresses of hosts, by `look_up`, which are looked up again when `fresh` has passed.
pub struct Addresses<F> {
    look_up: F,
    fresh: Duration,
    found: Mutex<BTreeMap<String, Found>>,
}

struct Found {
    at: Instant,
    addresses: Vec<SocketAddr>,
}

impl<F> Addresses<F> {
    pub fn new(fresh: Duration, look_up: F) -> Self {
        Self {
            look_up,
            fresh,
            found: Mutex::new(BTreeMap::new()),
        }
    }
}

impl Found {
    fn now(addresses: &[SocketAddr]) -> Self {
        Self {
            at: Instant::now(),
            addresses: addresses.to_vec(),
        }
    }
}

impl<F> fmt::Debug for Addresses<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Addresses(fresh for {:?})", self.fresh)
    }
}

impl<F> Resolver for Addresses<F>
where
    F: Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync + 'static,
{
    fn resolve(&self, uri: &Uri, _: &Config, _: NextTimeout) -> Result<ResolvedSocketAddrs, Error> {
        let host = (uri.scheme().zip(uri.authority()))
            .and_then(|(scheme, authority)| DefaultResolver::host_and_port(scheme, authority));
        let mut found = self.empty();
        let host = host.ok_or(Error::HostNotFound)?;
        for address in self.of(&host).map_err(|_| Error::HostNotFound)? {
            // It holds so many, and the first that answers is used.
            if found.try_push(address).is_err() {
                break;
            }
        }
        match found.is_empty() {
            true => Err(Error::HostNotFound),
            false => Ok(found),
        }
    }
}

impl<F: Fn(&str) -> io::Result<Vec<SocketAddr>>> Addresses<F> {
    /// The addresses of `host`, which is with its port.
    fn of(&self, host: &str) -> io::Result<Vec<SocketAddr>> {
        let mut found = self.found.lock().unwrap();
        let Some(old) = found.get_mut(host) else {
            // The others wait for this one's.
            let addresses = (self.look_up)(host)?;
            found.insert(host.into(), Found::now(&addresses));
            return Ok(addresses);
        };
        let known = old.addresses.clone();
        if old.at.elapsed() < self.fresh {
            return Ok(known);
        }
        // The others go on with those known while this one asks.
        old.at = Instant::now();
        drop(found);
        // Where they cannot be looked up they may still answer, and connecting tells if not.
        let addresses = (self.look_up)(host).unwrap_or(known);
        let mut found = self.found.lock().unwrap();
        found.insert(host.into(), Found::now(&addresses));
        Ok(addresses)
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::thread;
    use std::time::Duration;

    use super::Addresses;

    #[test]
    fn connections_at_once_share_a_lookup() {
        let lookups = AtomicU16::new(0);
        let addresses = Addresses::new(Duration::MAX, |_: &str| {
            let port = lookups.fetch_add(1, Ordering::Relaxed);
            thread::sleep(Duration::from_millis(20));
            Ok(vec![([127, 0, 0, 1], port).into()])
        });
        let port = |host| addresses.of(host).unwrap()[0].port();
        thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| assert_eq!(port("lake:443"), 0));
            }
        });
        assert_eq!((port("sea:443"), port("lake:443")), (1, 0));
        assert_eq!(lookups.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn old_addresses_are_looked_up_again_and_kept_if_that_fails() {
        let lookups = AtomicU16::new(0);
        let addresses = Addresses::new(Duration::ZERO, |_: &str| {
            match lookups.fetch_add(1, Ordering::Relaxed) {
                2 => Err(io::Error::other("no name server")),
                port => Ok(vec![([127, 0, 0, 1], port).into()]),
            }
        });
        let ports = [(); 4].map(|()| addresses.of("lake:443").unwrap()[0].port());
        assert_eq!(ports, [0, 1, 1, 3]);
    }
}
