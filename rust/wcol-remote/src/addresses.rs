//! Where hosts are, each looked up once for all the connections to it.
//!
//! A query on new data opens dozens of connections at once. With a lookup each, a name server left
//! some unanswered, and a system asks again only after 5 s, for which the query then waited.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::NextTimeout;
use ureq::Error;
use wcol_data::stop::{Until, LOOK};

use crate::ticks::{until, unwanted};

/// For how many times as long as they are fresh addresses are used while they are looked up again.
/// Later their host may have left them to another, which would not be asked again.
const USED: u32 = 10;

/// The addresses of hosts, by `look_up`, which are looked up again when `fresh` has passed.
///
/// The system's lookup takes as long as it likes, so each is on a thread of its own, and whoever
/// needs it waits no longer than its request is wanted. A host has one lookup at a time, whoever
/// asks, so there are no more of these threads than hosts.
pub struct Addresses<F> {
    look_up: Arc<F>,
    fresh: Duration,
    hosts: Mutex<BTreeMap<String, Arc<Host>>>,
}

#[derive(Default)]
struct Host {
    state: Mutex<State>,
    /// When a lookup of it ends.
    looked_up: Condvar,
}

#[derive(Default)]
struct State {
    /// What the last lookup that succeeded found.
    found: Option<Found>,
    is_looked_up: bool,
}

struct Found {
    /// When it was last looked up, with success or not.
    at: Instant,
    addresses: Vec<SocketAddr>,
}

impl<F> Addresses<F> {
    pub fn new(fresh: Duration, look_up: F) -> Self {
        Self {
            look_up: Arc::new(look_up),
            fresh,
            hosts: Mutex::default(),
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
        for address in self.of(&host, &until())? {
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

impl<F> Addresses<F>
where
    F: Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync + 'static,
{
    /// The addresses of `host`, which is with its port, waited for `until` then.
    fn of(&self, host: &str, until: &Until) -> Result<Vec<SocketAddr>, Error> {
        let of_host = Arc::clone(unpoisoned(&self.hosts).entry(host.into()).or_default());
        let mut state = unpoisoned(&of_host.state);
        let is_old = |found: &Found| found.at.elapsed() >= self.fresh;
        if !state.is_looked_up && state.found.as_ref().is_none_or(is_old) {
            let begun = self.look_up(host, &of_host);
            state.is_looked_up = begun.is_ok();
            if state.found.is_none() {
                begun?;
            }
        }
        let used = self.fresh.saturating_mul(USED);
        let is_usable = |found: &Found| found.at.elapsed() < used;
        while state.is_looked_up && !state.found.as_ref().is_some_and(is_usable) {
            if until.is_over() {
                return Err(unwanted());
            }
            let waited = of_host.looked_up.wait_timeout(state, LOOK);
            (state, _) = waited.unwrap_or_else(PoisonError::into_inner);
        }
        let found = state.found.as_ref().ok_or(Error::HostNotFound)?;
        Ok(found.addresses.clone())
    }

    /// Have `host` looked up for all who wait for `of_host`.
    fn look_up(&self, host: &str, of_host: &Arc<Host>) -> io::Result<()> {
        let (look_up, host, of_host) = (
            Arc::clone(&self.look_up),
            host.to_owned(),
            Arc::clone(of_host),
        );
        let work = move || {
            let addresses = catch_unwind(AssertUnwindSafe(|| look_up(&host)));
            let mut state = unpoisoned(&of_host.state);
            state.is_looked_up = false;
            match (addresses, &mut state.found) {
                (Ok(Ok(addresses)), found) => {
                    let at = Instant::now();
                    *found = Some(Found { at, addresses });
                }
                // The known ones may still answer, and connecting tells if not.
                (_, Some(found)) => found.at = Instant::now(),
                (_, None) => {}
            }
            of_host.looked_up.notify_all();
        };
        thread::Builder::new().spawn(work).map(drop)
    }
}

/// A thread that panicked holding these left them whole: none does more than assign to them.
fn unpoisoned<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use wcol_data::stop::{Switch, Until};

    use super::Addresses;

    #[test]
    fn connections_at_once_share_a_lookup() {
        static LOOKUPS: AtomicU16 = AtomicU16::new(0);
        let addresses = Addresses::new(Duration::MAX, |_: &str| {
            let port = LOOKUPS.fetch_add(1, Ordering::Relaxed);
            thread::sleep(Duration::from_millis(20));
            Ok(vec![([127, 0, 0, 1], port).into()])
        });
        let port = |host| addresses.of(host, &Until::Never).unwrap()[0].port();
        thread::scope(|scope| {
            for _ in 0..16 {
                scope.spawn(|| assert_eq!(port("lake:443"), 0));
            }
        });
        assert_eq!((port("sea:443"), port("lake:443")), (1, 0));
        assert_eq!(LOOKUPS.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_lookup_holds_up_no_other_host_s() {
        let (looked_up, other) = mpsc::channel();
        let other = std::sync::Mutex::new(other);
        let addresses = Addresses::new(Duration::MAX, move |host: &str| {
            if host == "slow:443" {
                let waited = other.lock().unwrap().recv_timeout(Duration::from_secs(10));
                waited.map_err(|_| io::Error::other("the other host's lookup waited for this"))?;
            }
            Ok(vec![([127, 0, 0, 1], 443).into()])
        });
        thread::scope(|scope| {
            let slow = scope.spawn(|| addresses.of("slow:443", &Until::Never));
            // Long enough that the slow lookup has begun, were the two to share a lock.
            thread::sleep(Duration::from_millis(50));
            addresses.of("fast:443", &Until::Never).unwrap();
            looked_up.send(()).unwrap();
            slow.join().unwrap().unwrap();
        });
    }

    #[test]
    fn a_panic_in_a_lookup_leaves_the_addresses_usable() {
        static LOOKUPS: AtomicU16 = AtomicU16::new(0);
        let addresses = Addresses::new(Duration::MAX, |_: &str| {
            match LOOKUPS.fetch_add(1, Ordering::Relaxed) {
                0 => panic!("a resolver that panics"),
                port => Ok(vec![([127, 0, 0, 1], port).into()]),
            }
        });
        assert!(addresses.of("lake:443", &Until::Never).is_err());
        assert_eq!(
            addresses.of("lake:443", &Until::Never).unwrap()[0].port(),
            1
        );
    }

    #[test]
    fn old_addresses_are_looked_up_again_and_kept_if_that_fails() {
        static LOOKUPS: AtomicU16 = AtomicU16::new(0);
        let addresses = Addresses::new(Duration::ZERO, |_: &str| {
            match LOOKUPS.fetch_add(1, Ordering::Relaxed) {
                2 => Err(io::Error::other("no name server")),
                port => Ok(vec![([127, 0, 0, 1], port).into()]),
            }
        });
        let ports = [(); 4].map(|()| addresses.of("lake:443", &Until::Never).unwrap()[0].port());
        assert_eq!(ports, [0, 1, 1, 3]);
    }

    /// Not if they are so old that another may have them by now.
    #[test]
    fn known_addresses_are_used_while_they_are_looked_up_again() {
        static LOOKUPS: AtomicU16 = AtomicU16::new(0);
        let fresh = Duration::from_millis(100);
        let (silent, end) = mpsc::channel::<()>();
        let end = std::sync::Mutex::new(end);
        let addresses = Addresses::new(fresh, move |_: &str| {
            let port = LOOKUPS.fetch_add(1, Ordering::Relaxed);
            if port > 0 {
                let _ = end.lock().unwrap().recv();
            }
            Ok(vec![([127, 0, 0, 1], port).into()])
        });
        let ended = Switch::default();
        ended.set();
        let port = || Some(addresses.of("lake:443", &ended.until()).ok()?[0].port());
        addresses.of("lake:443", &Until::Never).unwrap();
        thread::sleep(fresh);
        assert_eq!(port(), Some(0));
        thread::sleep(fresh * super::USED);
        assert_eq!(port(), None);
        drop(silent);
        assert_eq!(
            addresses.of("lake:443", &Until::Never).unwrap()[0].port(),
            1
        );
        assert_eq!(LOOKUPS.load(Ordering::Relaxed), 2);
    }

    /// Each leaves by its own limit. The lookup goes on for whoever still waits, and for the next.
    #[test]
    fn a_lookup_is_waited_for_no_longer_than_it_is_wanted() {
        static LOOKUPS: AtomicU16 = AtomicU16::new(0);
        let (silent, end) = mpsc::channel::<()>();
        let end = std::sync::Mutex::new(end);
        let addresses = Addresses::new(Duration::MAX, move |_: &str| {
            LOOKUPS.fetch_add(1, Ordering::Relaxed);
            let _ = end.lock().unwrap().recv();
            Ok(vec![([127, 0, 0, 1], 443).into()])
        });
        let ended = Switch::default();
        ended.set();
        let wanted = || addresses.of("lake:443", &Until::Never).unwrap();
        thread::scope(|scope| {
            scope.spawn(wanted);
            for _ in 0..3 {
                let why = addresses.of("lake:443", &ended.until()).unwrap_err();
                assert!(why.to_string().contains("no longer wanted"), "{why}");
            }
            drop(silent);
        });
        wanted();
        assert_eq!(LOOKUPS.load(Ordering::Relaxed), 1);
    }
}
