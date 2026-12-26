//! The memory of answers, from when each is made until it is sent, which is outside any query's
//! budget. It is taken before a query ends its turn, so that however slowly clients read, no more
//! answers are held than there is room for.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// The answers of the largest size that there is room for.
pub const LARGEST: u64 = 4;

pub struct Room {
    free: Mutex<u64>,
    freed: Condvar,
    /// The most bytes of one answer.
    most: u64,
    /// How long one waits for room.
    wait: Duration,
}

/// What one answer has of the room, until it is dropped.
pub struct Share {
    room: Arc<Room>,
    bytes: u64,
}

impl Room {
    pub fn new(most: u64, wait: Duration) -> Self {
        Self {
            free: Mutex::new(most.saturating_mul(LARGEST)),
            freed: Condvar::new(),
            most,
            wait,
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
    /// Have room for `bytes` more, once there is.
    pub fn grow(&mut self, bytes: u64) -> WcolResult<()> {
        let room = &self.room;
        if self.bytes + bytes > room.most {
            let why = format!("the answer takes more than {} bytes", room.most);
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let full = |free: &mut u64| *free < bytes;
        let waited = (room.freed).wait_timeout_while(room.lock(), room.wait, full);
        let (mut free, _) = waited.unwrap_or_else(PoisonError::into_inner);
        if *free < bytes {
            let why = "no room for the answer: others are still being sent";
            return Err(WcolError::new(ErrorClass::Retryable, why));
        }
        *free -= bytes;
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        *self.room.lock() += self.bytes;
        self.room.freed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use wcol_data::error::ErrorClass;

    use super::{Room, LARGEST};

    #[test]
    fn an_answer_waits_for_room() {
        let class = |got: Result<(), wcol_data::error::WcolError>| got.unwrap_err().class();
        let room = Arc::new(Room::new(10, Duration::from_millis(20)));
        let mut held: Vec<_> = (0..LARGEST).map(|_| room.share()).collect();
        for share in &mut held {
            share.grow(4).unwrap();
            share.grow(6).unwrap();
            assert_eq!(class(share.grow(1)), ErrorClass::Refused);
        }
        assert_eq!(class(room.share().grow(1)), ErrorClass::Retryable);

        let room = Arc::new(Room::new(10, Duration::from_secs(20)));
        let mut held: Vec<_> = (0..LARGEST).map(|_| room.share()).collect();
        held.iter_mut().for_each(|share| share.grow(10).unwrap());
        thread::scope(|scope| {
            let next = scope.spawn(|| room.share().grow(10));
            thread::sleep(Duration::from_millis(20));
            held.pop();
            next.join().unwrap().unwrap();
        });
        drop(held);
        assert_eq!(*room.lock(), 10 * LARGEST);
    }
}
