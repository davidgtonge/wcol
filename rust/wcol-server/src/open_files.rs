//! How many files the server may have open at once. Each connection is one, to a client or to where
//! files are, and a process often starts with a limit of 1,024.

use wcol_tables::remote::{PREFETCHES, REQUESTS, STORE_REQUESTS};

use crate::server::CONNECTIONS;
use crate::versions;

/// The clients of a [`Remote`](wcol_tables::remote::Remote) that keep connections open: the lake's,
/// S3's and the web's.
const STORES: usize = 3;
/// What the system takes for a limit: macOS none over it, though it may name none.
#[cfg(unix)]
const MOST: libc::rlim_t = 10_240;

/// The most connections that a server has open which runs `at_once` queries, and reads files
/// elsewhere if `is_remote`.
fn connections(at_once: usize, is_remote: bool) -> usize {
    let queries = at_once * (REQUESTS + PREFETCHES);
    let tables = versions::AT_ONCE * REQUESTS;
    CONNECTIONS.most
        + match is_remote {
            true => queries + tables + STORES * STORE_REQUESTS,
            false => 0,
        }
}

/// Have the process open as many files as the system lets it, and say so if a server of `at_once`
/// queries may need more.
pub fn make_room(at_once: usize, is_remote: bool) -> Option<String> {
    let (limit, needed) = (raised()?, connections(at_once, is_remote));
    (limit < needed as u64).then(|| {
        format!(
            "this process may open {limit} files, and its connections may need {needed}: raise its \
             hard limit (`ulimit -H -n`). Without, it may refuse or fail queries when it is busy; a \
             lower --at-once needs fewer"
        )
    })
}

/// The process's limit, raised as far as it may be, if it has one that is known.
#[cfg(unix)]
fn raised() -> Option<u64> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is one, for it to write.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return None;
    }
    let old = limit.rlim_cur;
    limit.rlim_cur = old.max(MOST.min(limit.rlim_max));
    // SAFETY: `limit` is one, which it reads.
    let is_set = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } == 0;
    Some(if is_set { limit.rlim_cur } else { old })
}

#[cfg(not(unix))]
fn raised() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::connections;

    #[test]
    fn queries_need_connections_where_files_are_elsewhere() {
        assert_eq!(connections(4, false), connections(1, false));
        assert_eq!(connections(4, true), 1920);
        assert_eq!(connections(5, true) - connections(4, true), 96);
    }
}
