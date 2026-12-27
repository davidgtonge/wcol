//! The memory of answers, from when each is made until it is sent, which is outside any query's
//! budget. It is taken before a query ends its turn, so that however slowly clients read, no more
//! answers are held than there is room for. Nobody waits for room who has a turn, as others could run
//! in it.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wcol_data::error::{ErrorClass, TooLarge, WcolError};
use wcol_http::Body;

/// The answers of the largest size that there is room for.
pub const LARGEST: u64 = 4;
/// An answer of up to so many bytes takes no room, so that slow readers of large ones keep nobody from
/// a small one: there are no more of those than connections.
const SMALL: u64 = 64 << 10;

pub struct Room {
    free: Mutex<u64>,
    freed: Condvar,
    /// The most bytes of one answer.
    most: u64,
}

/// What one answer has of the room, until it is dropped.
pub struct Share {
    room: Arc<Room>,
    /// The answer's bytes.
    bytes: u64,
}

/// What is said of [`NoRoom::Now`].
const NO_ROOM: &str = "no room for the answer: others are still being sent";

/// Why an answer is not held.
#[derive(Debug, PartialEq, Eq)]
pub enum NoRoom {
    /// It is larger than this many bytes, the most of any.
    Ever(u64),
    /// Others are held.
    Now,
}

impl From<NoRoom> for WcolError {
    fn from(why: NoRoom) -> Self {
        match why {
            NoRoom::Ever(most) => TooLarge(most).into(),
            NoRoom::Now => Self::new(ErrorClass::Retryable, NO_ROOM),
        }
    }
}

/// What an answer of `bytes` takes.
fn taken(bytes: u64) -> u64 {
    match bytes > SMALL {
        true => bytes,
        false => 0,
    }
}

impl Room {
    pub fn new(most: u64) -> Self {
        Self {
            free: Mutex::new(most.saturating_mul(LARGEST)),
            freed: Condvar::new(),
            most,
        }
    }

    /// The bytes that there are in all.
    pub fn size(&self) -> u64 {
        self.most.saturating_mul(LARGEST)
    }

    /// An answer's share, of nothing yet.
    pub fn share(self: &Arc<Self>) -> Share {
        Share {
            room: Arc::clone(self),
            bytes: 0,
        }
    }

    fn lock(&self) -> MutexGuard<'_, u64> {
        self.free.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Share {
    /// Have room for `bytes` more, which is waited for at most `wait`.
    pub fn grow(&mut self, bytes: u64, wait: Duration) -> Result<(), NoRoom> {
        let room = &self.room;
        let grown = self.bytes.saturating_add(bytes);
        if grown > room.most {
            return Err(NoRoom::Ever(room.most));
        }
        let more = taken(grown) - taken(self.bytes);
        let full = |free: &mut u64| *free < more;
        let waited = (room.freed).wait_timeout_while(room.lock(), wait, full);
        let (mut free, _) = waited.unwrap_or_else(PoisonError::into_inner);
        if *free < more {
            return Err(NoRoom::Now);
        }
        *free -= more;
        self.bytes = grown;
        Ok(())
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        *self.room.lock() += taken(self.bytes);
        self.room.freed.notify_all();
    }
}

/// `body`, whose room is `share`'s until it is sent.
pub fn held(body: Body, share: Share) -> Body {
    struct Held {
        body: Body,
        _share: Share,
    }
    impl AsRef<str> for Held {
        fn as_ref(&self) -> &str {
            (*self.body).as_ref()
        }
    }
    Box::new(Held {
        body,
        _share: share,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use super::{NoRoom, Room, LARGEST, SMALL};

    const MOST: u64 = 10 * SMALL;

    #[test]
    fn an_answer_takes_room_until_it_is_sent() {
        let room = Arc::new(Room::new(MOST));
        let mut held: Vec<_> = (0..LARGEST).map(|_| room.share()).collect();
        for share in &mut held {
            share.grow(SMALL, Duration::ZERO).unwrap();
            share.grow(MOST - SMALL, Duration::ZERO).unwrap();
            assert_eq!(share.grow(1, Duration::ZERO), Err(NoRoom::Ever(MOST)));
        }
        let mut next = room.share();
        // A small one needs none.
        next.grow(SMALL, Duration::ZERO).unwrap();
        let little = Duration::from_millis(20);
        assert_eq!(next.grow(1, little), Err(NoRoom::Now));
        thread::scope(|scope| {
            let waits = scope.spawn(|| next.grow(MOST - SMALL, Duration::from_secs(20)));
            thread::sleep(little);
            held.pop();
            waits.join().unwrap().unwrap();
        });
        drop((held, next));
        assert_eq!(*room.lock(), MOST * LARGEST);
    }
}
