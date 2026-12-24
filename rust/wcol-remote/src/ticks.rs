//! Connections that give up a wait for more of a body now and then, so that whoever reads it can
//! think again: what has come is kept, and the read may go on.
//!
//! ureq itself has one time for every read of a request, which the wait for the answer's head
//! needs to be long.

use std::time::Duration;

use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, NextTimeout, Transport};
use ureq::{Error, Timeout};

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
        self.transport.await_input(timeout)
    }

    fn is_open(&mut self) -> bool {
        self.transport.is_open()
    }

    fn is_tls(&self) -> bool {
        self.transport.is_tls()
    }
}
