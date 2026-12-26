//! Connections that give up a wait for more of a body now and then, so that whoever reads it can
//! think again: what has come is kept, and the read may go on.
//!
//! ureq itself has one time for every read of a request, which the wait for the answer's head
//! needs to be long.
//!
//! Every wait of theirs, for an answer's head too, also ends soon after its thread's work is to
//! [`stop`](crate::stop).

use std::io;
use std::time::{Duration, Instant};

use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Error, Timeout};

use crate::stop;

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
        self.transport.transmit_output(amount, timeout)
    }

    fn await_input(&mut self, mut timeout: NextTimeout) -> Result<bool, Error> {
        // The body's has none, as a slow line may take long over it.
        if timeout.after.is_not_happening() {
            timeout.per_read = Some(self.tick.into());
        }
        if stop::flag().is_none() {
            return self.transport.await_input(timeout);
        }
        // In short waits, whose own end is none of the whole one's.
        let whole = timeout.for_read();
        let (began, most) = (Instant::now(), *whole.after);
        loop {
            if stop::is_set() {
                return Err(Error::Io(io::Error::other("it is no longer wanted")));
            }
            let left = most.saturating_sub(began.elapsed());
            let short = NextTimeout {
                after: left.min(stop::LOOK).into(),
                reason: whole.reason,
                per_read: None,
                ..timeout
            };
            match self.transport.await_input(short) {
                Err(Error::Timeout(_)) if left > stop::LOOK => {}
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
