//! The memory that queries have freed.

use std::process;
use std::sync::{Mutex, PoisonError};
use std::thread::{sleep, Builder};
use std::time::{Duration, Instant};

use wcol::alloc_track;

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
    if waited.is_some_and(|(process, _)| process == here) {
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

/// How long there is still to wait: `None` once that is over.
fn left() -> Option<Duration> {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    let left = ended.and_then(|(_, at)| REST.checked_sub(at.elapsed()));
    if left.is_none() {
        *ended = None;
    }
    left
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
    #[allow(unsafe_code, reason = "an OS call")]
    pub fn wait_for_rest() {
        static ASKED: Once = Once::new();
        // SAFETY: both are functions of this module, which Python never unloads. If there is no
        // memory for them, forks do not wait.
        ASKED.call_once(|| unsafe {
            libc::pthread_atfork(Some(hold), Some(let_go), Some(let_go));
        });
    }
}
