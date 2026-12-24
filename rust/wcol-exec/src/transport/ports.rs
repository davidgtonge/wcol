//! The stream pool's input slots and output ports: the buffer each holds, and who has it.

use wcol_aggregate::frame::Origin;

/// Streams one pool task may take in or send out: the most scans one reducer reads, and the
/// most reducers one scan feeds. Fixed buffer totals are split across the ports
/// ([`port_budget`](super::port_budget)), so widening a job does not grow a task's memory.
pub const MAX_STREAM_INPUT_PORTS: usize = 128;
pub const MAX_STREAM_OUTPUT_PORTS: usize = 128;

/// A set of output ports, a bit a port.
pub(crate) type Ports = u128;
const _: () = assert!(MAX_STREAM_OUTPUT_PORTS <= Ports::BITS as usize);

/// The first `n` ports.
pub(crate) fn first_ports(n: usize) -> Ports {
    match n {
        0 => 0,
        n => Ports::MAX >> (Ports::BITS as usize - n),
    }
}

/// What an input port holds. On Workers a port keeps the buffer it opened with, which the host
/// writes and commits; a native host moves edge buffers in and out of it instead
/// (`docs/native-host.md` §4).
pub(crate) enum Slot {
    /// No buffer: a native host took the last one, and gives the next it publishes.
    Empty,
    /// A buffer holding nothing for the task: the host writes it, or takes it.
    Free(Box<[u8]>),
    /// A buffer holding `len` bytes for the task, from `Origin`: [`Origin::Outside`] when the
    /// host wrote them, as Workers' transport and the FFI do; a native host says where the
    /// buffer it moves came from.
    Full(Box<[u8]>, usize, Origin),
    /// The buffer is lent to the task's stream, which reads its frames in place and gives it
    /// back, `Free`, once it has read every whole frame in it.
    Lent,
}

pub(crate) struct InPort {
    pub(crate) slot: Slot,
    pub(crate) ended: bool,
    pub(crate) absent: bool,
    pub(crate) end_notified: bool,
}

impl InPort {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            slot: Slot::Free(vec![0; cap].into_boxed_slice()),
            ended: false,
            absent: false,
            end_notified: false,
        }
    }

    pub(crate) fn full(&self) -> bool {
        matches!(self.slot, Slot::Full(..))
    }

    /// A full slot's buffer, length and origin, to lend to the task's stream: the slot is
    /// `Lent` until the stream gives the buffer back.
    pub(crate) fn lend(&mut self) -> Option<(Box<[u8]>, usize, Origin)> {
        match std::mem::replace(&mut self.slot, Slot::Lent) {
            Slot::Full(buf, len, origin) => Some((buf, len, origin)),
            other => {
                self.slot = other;
                None
            }
        }
    }

    /// The task has consumed the slot's bytes: the host may write or take it again.
    pub(crate) fn release(&mut self) {
        if let Slot::Full(buf, ..) = std::mem::replace(&mut self.slot, Slot::Empty) {
            self.slot = Slot::Free(buf);
        }
    }
}

/// An output port: a buffer the task writes, then publishes for the host to read or take.
pub(crate) struct OutPort {
    /// `None` while a native host holds the port's buffer.
    pub(crate) buf: Option<Box<[u8]>>,
    /// Bytes the task has written into `buf`.
    pub(crate) len: usize,
    /// Published: the host reads or takes `buf[..len]`, and the task writes no more until the
    /// host releases it or gives the port another buffer.
    pub(crate) full: bool,
}

impl OutPort {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            buf: Some(vec![0; cap].into_boxed_slice()),
            len: 0,
            full: false,
        }
    }

    /// Where the task writes next; `None` while the port is published or holds no buffer.
    pub(crate) fn room(&mut self) -> Option<&mut [u8]> {
        match &mut self.buf {
            Some(buf) if !self.full => Some(&mut buf[self.len..]),
            _ => None,
        }
    }

    /// Bytes the port's buffer holds in all.
    pub(crate) fn cap(&self) -> usize {
        self.buf.as_ref().map_or(0, |buf| buf.len())
    }

    /// Publish what the task has written, if anything.
    pub(crate) fn publish(&mut self) {
        self.full |= self.len > 0;
    }
}
