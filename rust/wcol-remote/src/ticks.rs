//! Connections that give up a wait for more of a body now and then, so that whoever reads it can
//! think again: what has come is kept, and the read may go on.
//!
//! ureq itself has one time for every read of a request, which the wait for the answer's head
//! needs to be long.
//!
//! Every wait of theirs for an answer also ends soon after its request is no longer wanted, and
//! nothing more of a request is sent then. A write that has begun ends in its own time, as nobody can
//! tell how much of it went if it is given up. ureq tells a connection nothing of the request that it
//! waits for, and all of one request is one thread's: so for as long as [`wanted`] does its work, the
//! thread says until when.

use std::cell::RefCell;
use std::io;
use std::time::{Duration, Instant};

use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Error, Timeout};

use wcol_data::stop::{Until, LOOK};

thread_local! {
    static UNTIL: RefCell<Until> = const { RefCell::new(Until::Never) };
}

/// `work`, whose waits on connections end soon after `until`.
pub fn wanted<T>(until: &Until, work: impl FnOnce() -> T) -> T {
    struct Before(Until);
    impl Drop for Before {
        fn drop(&mut self) {
            UNTIL.set(std::mem::replace(&mut self.0, Until::Never));
        }
    }
    let _before = Before(UNTIL.replace(until.clone()));
    work()
}

/// How long the work that this thread does is wanted.
pub fn until() -> Until {
    UNTIL.with_borrow(Until::clone)
}

/// Why a wait ended that was no longer wanted.
pub fn unwanted() -> Error {
    Error::Io(io::Error::other("it is no longer wanted"))
}

/// Ends a wait for more of a body after so long. All other waits need a time of their own.
#[derive(Debug)]
pub struct Ticks(pub Duration);

#[derive(Debug)]
pub struct Ticking<T> {
    transport: T,
    tick: Duration,
}

/// Whether a read of a body failed as it gave nothing for a tick, and may go on.
pub fn is_tick(err: &ureq::Error) -> bool {
    matches!(err, Error::Timeout(Timeout::PerRead))
}

impl<T: Transport> Connector<T> for Ticks {
    type Out = Ticking<T>;

    fn connect(
        &self,
        _: &ConnectionDetails,
        chained: Option<T>,
    ) -> Result<Option<Self::Out>, Error> {
        let tick = self.0;
        Ok(chained.map(|transport| Ticking { transport, tick }))
    }
}

impl<T: Transport> Transport for Ticking<T> {
    fn buffers(&mut self) -> &mut dyn Buffers {
        self.transport.buffers()
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        if until().is_over() {
            return Err(unwanted());
        }
        self.transport.transmit_output(amount, timeout)
    }

    fn await_input(&mut self, mut timeout: NextTimeout) -> Result<bool, Error> {
        // The body's has none, as a slow line may take long over it.
        if timeout.after.is_not_happening() {
            timeout.per_read = Some(self.tick.into());
        }
        let until = until();
        if matches!(until, Until::Never) {
            return self.transport.await_input(timeout);
        }
        // In short waits, whose own end is none of the whole one's.
        let whole = timeout.for_read();
        let (began, most) = (Instant::now(), *whole.after);
        loop {
            if until.is_over() {
                return Err(unwanted());
            }
            let left = most.saturating_sub(began.elapsed());
            let short = NextTimeout {
                after: left.min(LOOK).into(),
                reason: whole.reason,
                per_read: None,
                ..timeout
            };
            match self.transport.await_input(short) {
                Err(Error::Timeout(_)) if left > LOOK => {}
                ended => return ended,
            }
        }
    }

    fn is_open(&mut self) -> bool {
        self.transport.is_open()
    }

    fn is_tls(&self) -> bool {
        self.transport.is_tls()
    }
}
