//! Requests that end once whoever wanted them no longer does.
//!
//! The flag that says so is the thread's, set for as long as it does one piece of work: ureq tells a
//! connection nothing of the request that it waits for, and all of one request is one thread's.
//! [`concurrent`](crate::concurrent) hands its threads the caller's.

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How often a wait looks whether it is still wanted.
pub const LOOK: Duration = Duration::from_millis(50);

pub type Flag = Arc<AtomicBool>;

thread_local! {
    static FLAG: RefCell<Option<Flag>> = const { RefCell::new(None) };
}

/// `work`, whose requests fail soon after `flag` is set, and are not sent again.
pub fn until<T>(flag: &Flag, work: impl FnOnce() -> T) -> T {
    under(Some(Arc::clone(flag)), work)
}

/// Whether the work of this thread is to stop.
pub fn is_set() -> bool {
    FLAG.with_borrow(|flag| {
        flag.as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
    })
}

/// This thread's flag, if its work has one.
pub(crate) fn flag() -> Option<Flag> {
    FLAG.with_borrow(Clone::clone)
}

/// `work` with `flag` as the thread's, and the one before it after that.
pub(crate) fn under<T>(flag: Option<Flag>, work: impl FnOnce() -> T) -> T {
    struct Before(Option<Flag>);
    impl Drop for Before {
        fn drop(&mut self) {
            FLAG.set(self.0.take());
        }
    }
    let _before = Before(FLAG.replace(flag));
    work()
}
