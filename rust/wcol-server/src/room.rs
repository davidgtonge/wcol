//! The memory of answers, from when each is made until it is sent, which is outside any query's
//! budget. It is taken before a query ends its turn, so that however slowly clients read, no more
//! answers are held than there is room for. Nobody waits for room who has a turn, as others could run
//! in it.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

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
    pub fn grow(&mut self, bytes: u64, wait: Duration) -> WcolResult<()> {
        let room = &self.room;
        let grown = self.bytes.saturating_add(bytes);
        if grown > room.most {
            let why = format!("the answer takes more than {} bytes", room.most);
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let more = taken(grown) - taken(self.bytes);
        let full = |free: &mut u64| *free < more;
        let waited = (room.freed).wait_timeout_while(room.lock(), wait, full);
        let (mut free, _) = waited.unwrap_or_else(PoisonError::into_inner);
        if *free < more {
            let why = "no room for the answer: others are still being sent";
            return Err(WcolError::new(ErrorClass::Retryable, why));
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use wcol_data::error::{ErrorClass, WcolResult};

    use super::{Room, LARGEST, SMALL};

    const MOST: u64 = 10 * SMALL;

    #[test]
    fn an_answer_takes_room_until_it_is_sent() {
        let class = |got: WcolResult<()>| got.unwrap_err().class();
        let room = Arc::new(Room::new(MOST));
        let mut held: Vec<_> = (0..LARGEST).map(|_| room.share()).collect();
        for share in &mut held {
            share.grow(SMALL, Duration::ZERO).unwrap();
            share.grow(MOST - SMALL, Duration::ZERO).unwrap();
            assert_eq!(class(share.grow(1, Duration::ZERO)), ErrorClass::Refused);
        }
        let mut next = room.share();
        // A small one needs none.
        next.grow(SMALL, Duration::ZERO).unwrap();
        let little = Duration::from_millis(20);
        assert_eq!(class(next.grow(1, little)), ErrorClass::Retryable);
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
