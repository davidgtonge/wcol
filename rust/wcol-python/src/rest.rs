//! The memory that queries have freed.

use std::sync::{Mutex, PoisonError};
use std::thread::{sleep, Builder};
use std::time::{Duration, Instant};

use wcol::alloc_track;

/// How long after the last query its memory goes back.
const REST: Duration = Duration::from_secs(1);

/// When the last query ended, while a thread waits to give its memory back.
static ENDED: Mutex<Option<Instant>> = Mutex::new(None);

/// A query has ended: give the system back what queries have freed, once none has ended for
/// [`REST`]. The allocator keeps it until then, hundreds of MiB of it: without it a short query
/// takes twice as long.
pub fn rest() {
    let mut ended = ENDED.lock().unwrap_or_else(PoisonError::into_inner);
    if ended.replace(Instant::now()).is_some() {
        return;
    }
    let waiting = Builder::new().name("wcol rest".into()).spawn(|| {
        alloc_track::init_thread();
        while let Some(left) = left() {
            sleep(left);
        }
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
    let left = ended.and_then(|at| REST.checked_sub(at.elapsed()));
    if left.is_none() {
        *ended = None;
    }
    left
}
