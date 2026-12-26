//! The memory that queries have freed.

use std::process;
use std::sync::{Mutex, PoisonError};
use std::thread::{sleep, Builder};
use std::time::{Duration, Instant};

use wcol_host::alloc_track;

/// How long after the last query its memory goes back.
const REST: Duration = Duration::from_secs(1);

/// When the last query ended, while a thread of the process named waits to give its memory back.
/// A forked process has a copy of this and not the thread, so it needs one of its own.
static ENDED: Mutex<Option<(u32, Instant)>> = Mutex::new(None);

/// Held while memory goes back. mimalloc lets one thread at a time do that, and marks that one
/// does: a process forked meanwhile would keep the mark without the thread, and never give back any.
static GIVING: Mutex<()> = Mutex::new(());

/// A query has ended: give the system back what queries have freed, once none has ended for
/// [`REST`]. The allocator keeps it until then, hundreds of MiB of it: without it a short query
/// takes twice as long.
pub fn rest() {
    #[cfg(unix)]
    fork::wait_for_rest();
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    let here = process::id();
    let waited = ended.replace((here, Instant::now()));
    if waits(waited, here) {
        return;
    }
    let waiting = Builder::new().name("wcol rest".into()).spawn(|| {
        alloc_track::init_thread();
        while let Some(left) = left() {
            sleep(left);
        }
        let _giving = GIVING.lock().unwrap_or_else(PoisonError::into_inner);
        alloc_track::give_back_freed();
    });
    // With no thread to be had it stays until a later query ends.
    if waiting.is_err() {
        *ended = None;
    }
}

/// Whether a thread of the process `here` waits already, `waited` being what the last query to
/// end left. What a fork copied from its parent names the parent, whose thread it has not.
fn waits(waited: Option<(u32, Instant)>, here: u32) -> bool {
    waited.is_some_and(|(process, _)| process == here)
}

/// How long there is still to wait: `None` once that is over.
fn left() -> Option<Duration> {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    let left = ended.and_then(|(_, at)| left_at(at.elapsed()));
    if left.is_none() {
        *ended = None;
    }
    left
}

/// What is left of [`REST`] once `since` has passed since the last query ended: `None` if more
/// than all of it has.
fn left_at(since: Duration) -> Option<Duration> {
    REST.checked_sub(since)
}

/// A fork waits for the locks above, so that no other thread holds one as the process is copied.
#[cfg(unix)]
mod fork {
    use std::cell::RefCell;
    use std::sync::{MutexGuard, Once, PoisonError};
    use std::time::Instant;

    use super::{ENDED, GIVING};

    type Held = (
        MutexGuard<'static, ()>,
        MutexGuard<'static, Option<(u32, Instant)>>,
    );

    thread_local! {
        /// What the thread that forks holds, which is the one thread that its child has too.
        static HELD: RefCell<Option<Held>> = const { RefCell::new(None) };
    }

    extern "C" fn hold() {
        let giving = GIVING.lock().unwrap_or_else(PoisonError::into_inner);
        let ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
        HELD.set(Some((giving, ended)));
    }

    extern "C" fn let_go() {
        HELD.set(None);
    }

    /// From now on, every fork of this process waits.
    #[expect(unsafe_code, reason = "an OS call")]
    pub fn wait_for_rest() {
        static ASKED: Once = Once::new();
        // SAFETY: both are functions of this module, which Python never unloads. If there is no
        // memory for them, forks do not wait.
        ASKED.call_once(|| unsafe {
            libc::pthread_atfork(Some(hold), Some(let_go), Some(let_go));
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_thread_of_a_process_waits_and_a_fork_starts_its_own() {
        let now = Instant::now();
        assert!(!waits(None, 7));
        assert!(waits(Some((7, now)), 7));
        // The parent's thread is not in its fork.
        assert!(!waits(Some((7, now)), 8));
    }

    #[test]
    fn memory_goes_back_once_no_query_has_ended_for_the_rest() {
        assert_eq!(left_at(Duration::ZERO), Some(REST));
        let since = Duration::from_millis(400);
        assert_eq!(left_at(since), Some(Duration::from_millis(600)));
        assert_eq!(left_at(REST), Some(Duration::ZERO));
        assert_eq!(left_at(REST + Duration::from_nanos(1)), None);
    }
}
