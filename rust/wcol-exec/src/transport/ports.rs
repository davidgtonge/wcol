//! The stream pool's input slots and output ports: the buffer each holds, and who has it.

use wcol_aggregate::frame::Origin;
use wcol_data::error::{WcolError, WcolResult};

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
enum Slot {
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

/// How an input port's stream ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// Its producer sent its last bytes.
    Sent,
    /// Its producer never opened it.
    Absent,
}

/// Where an input port's stream is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Life {
    Open,
    /// Ended, and its task is yet to be told.
    Ending(End),
    /// Ended, and its task has been told.
    Ended(End),
}

pub(crate) struct InPort {
    slot: Slot,
    life: Life,
}

impl InPort {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            slot: Slot::Free(vec![0; cap].into_boxed_slice()),
            life: Life::Open,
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

    /// The free slot's bytes, for a test to write as a host does.
    #[cfg(all(test, feature = "native"))]
    pub(crate) fn free_mut(&mut self) -> Option<&mut [u8]> {
        match &mut self.slot {
            Slot::Free(buf) => Some(buf),
            _ => None,
        }
    }

    /// Where the host writes the free slot: null while it is not free.
    pub(crate) fn free_ptr(&mut self) -> *mut u8 {
        match &mut self.slot {
            Slot::Free(buf) => buf.as_mut_ptr(),
            _ => std::ptr::null_mut(),
        }
    }

    /// The bytes the host may write there: the slot, or 0 while it is not free or has ended.
    pub(crate) fn free_len(&self) -> u32 {
        match self {
            InPort {
                slot: Slot::Free(buf),
                life: Life::Open,
            } => buf.len() as u32,
            _ => 0,
        }
    }

    /// The host wrote `length` bytes into the free slot.
    pub(crate) fn commit(&mut self, length: u32) -> WcolResult<()> {
        if self.life != Life::Open {
            return Err(WcolError::from("input slot busy or closed"));
        }
        // A refusal leaves the slot as it was: a full or lent buffer is not the host's to lose.
        let Slot::Free(buf) = &self.slot else {
            return Err(WcolError::from("input slot busy or closed"));
        };
        if length == 0 || length as usize > buf.len() {
            return Err(WcolError::from("invalid input commit length"));
        }
        if let Slot::Free(buf) = std::mem::replace(&mut self.slot, Slot::Empty) {
            self.slot = Slot::Full(buf, length as usize, Origin::Outside);
        }
        Ok(())
    }

    /// The port's producer has sent its last bytes.
    pub(crate) fn end(&mut self) -> WcolResult<()> {
        if self.full() || self.life != Life::Open {
            return Err(WcolError::from("input slot busy or closed"));
        }
        self.life = Life::Ending(End::Sent);
        Ok(())
    }

    /// The port's producer never opened its stream, so it has ended too. Said twice is said once.
    pub(crate) fn end_absent(&mut self) -> WcolResult<()> {
        if matches!(
            self.life,
            Life::Ending(End::Absent) | Life::Ended(End::Absent)
        ) {
            return Ok(());
        }
        if self.full() || self.life != Life::Open {
            return Err(WcolError::from("input slot busy"));
        }
        self.life = Life::Ending(End::Absent);
        Ok(())
    }

    /// How the port ended, if it has and its task is yet to be told: it is told now.
    pub(crate) fn take_end(&mut self) -> Option<End> {
        let Life::Ending(end) = self.life else {
            return None;
        };
        self.life = Life::Ended(end);
        Some(end)
    }

    /// A full slot's bytes, for a task that reads them where they lie and then [`Self::release`]s.
    pub(crate) fn bytes(&self) -> Option<&[u8]> {
        match &self.slot {
            Slot::Full(buf, len, _) => Some(&buf[..*len]),
            _ => None,
        }
    }

    /// Take back the buffer lent to the task's stream, once `reclaim` gives it: whether it did.
    pub(crate) fn reclaim(&mut self, reclaim: impl FnOnce() -> Option<Box<[u8]>>) -> bool {
        if !matches!(self.slot, Slot::Lent) {
            return false;
        }
        match reclaim() {
            Some(buf) => {
                self.slot = Slot::Free(buf);
                true
            }
            None => false,
        }
    }

    /// Give the port, which holds no buffer and has not ended, a buffer of `size` bytes holding
    /// `len` for the task, from `origin`.
    #[cfg(feature = "native")]
    pub(crate) fn give(
        &mut self,
        buf: Box<[u8]>,
        len: usize,
        origin: Origin,
        size: usize,
    ) -> WcolResult<()> {
        if !matches!(self.slot, Slot::Empty) || self.life != Life::Open {
            return Err(WcolError::from("input port holds a buffer or has ended"));
        }
        if buf.len() != size || len == 0 || len > size {
            return Err(WcolError::from(format!(
                "{len} bytes in a {}-byte buffer for a {size}-byte input port",
                buf.len()
            )));
        }
        self.slot = Slot::Full(buf, len, origin);
        Ok(())
    }

    /// Take the port's buffer once its task has consumed it: `None` while the task still reads
    /// it, or the port holds none.
    #[cfg(feature = "native")]
    pub(crate) fn take(&mut self) -> Option<Box<[u8]>> {
        match std::mem::replace(&mut self.slot, Slot::Empty) {
            Slot::Free(buf) => Some(buf),
            slot => {
                self.slot = slot;
                None
            }
        }
    }

    /// The task has consumed the slot's bytes: the host may write or take it again.
    pub(crate) fn release(&mut self) {
        self.slot = match std::mem::replace(&mut self.slot, Slot::Empty) {
            Slot::Full(buf, ..) => Slot::Free(buf),
            // Not the task's to release: it stays as it was.
            slot => slot,
        };
    }
}

/// What became of a task's write into an output port's slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wrote {
    /// The task's bytes are in the slot, or it had none for it.
    Moved,
    /// No room yet: the port is published or holds no buffer, or the task's next frame did not
    /// fit what the slot had left, so the slot is published and the frame goes in the next.
    Blocked,
    /// The task's next frame does not fit an empty slot, so it fits none.
    TooLarge,
}

/// What an output port holds.
enum Out {
    /// No buffer: a native host took the last one, and gives the port another.
    Taken,
    /// A buffer the task writes.
    Open(Box<[u8]>),
    /// A buffer the host reads or takes: the task writes no more until the host releases it
    /// or gives the port another.
    Published(Box<[u8]>),
}

/// An output port: a buffer the task writes, then publishes for the host to read or take.
pub(crate) struct OutPort {
    slot: Out,
    /// Bytes the task has written into the buffer.
    len: usize,
}

impl OutPort {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            slot: Out::Open(vec![0; cap].into_boxed_slice()),
            len: 0,
        }
    }

    /// Give `write` what the slot has left: it says how many bytes of whole frames it put
    /// there, or `None` when its next frame does not fit them. Every task's bytes reach a
    /// port through here, so every slot holds whole frames.
    pub(crate) fn write<E>(
        &mut self,
        write: impl FnOnce(&mut [u8]) -> Result<Option<usize>, E>,
    ) -> Result<Wrote, E> {
        let room = match &mut self.slot {
            Out::Open(buf) if self.len < buf.len() => &mut buf[self.len..],
            _ => {
                self.publish();
                return Ok(Wrote::Blocked);
            }
        };
        Ok(match write(room)? {
            Some(n) => {
                self.len += n;
                Wrote::Moved
            }
            None if self.len > 0 => {
                self.publish();
                Wrote::Blocked
            }
            None => Wrote::TooLarge,
        })
    }

    /// What the task has written, published or not.
    #[cfg(test)]
    pub(crate) fn written(&self) -> &[u8] {
        match &self.slot {
            Out::Open(buf) | Out::Published(buf) => &buf[..self.len],
            Out::Taken => &[],
        }
    }

    /// Bytes the port's buffer holds in all.
    #[cfg(test)]
    pub(crate) fn cap(&self) -> usize {
        match &self.slot {
            Out::Open(buf) | Out::Published(buf) => buf.len(),
            Out::Taken => 0,
        }
    }

    /// Publish what the task has written, if anything: whether the port has news for its host,
    /// bytes to read or take, or, natively, no buffer to write into.
    pub(crate) fn publish(&mut self) -> bool {
        self.slot = match std::mem::replace(&mut self.slot, Out::Taken) {
            Out::Open(buf) if self.len > 0 => Out::Published(buf),
            slot => slot,
        };
        !matches!(self.slot, Out::Open(_))
    }

    /// Whether the host has published bytes still to read or take.
    pub(crate) fn is_published(&self) -> bool {
        matches!(self.slot, Out::Published(_))
    }

    /// What the published slot holds for the host: nothing while it is not published.
    pub(crate) fn published(&self) -> &[u8] {
        match &self.slot {
            Out::Published(buf) => &buf[..self.len],
            Out::Open(_) | Out::Taken => &[],
        }
    }

    /// The host has read the published slot: the task writes it from its start again.
    pub(crate) fn release(&mut self) -> WcolResult<()> {
        match std::mem::replace(&mut self.slot, Out::Taken) {
            Out::Published(buf) => {
                self.slot = Out::Open(buf);
                self.len = 0;
                Ok(())
            }
            slot => {
                self.slot = slot;
                Err(WcolError::from("output slot empty"))
            }
        }
    }

    /// Take the published buffer and the bytes it holds: `None` while nothing is published.
    #[cfg(feature = "native")]
    pub(crate) fn take(&mut self) -> Option<(Box<[u8]>, usize)> {
        match std::mem::replace(&mut self.slot, Out::Taken) {
            Out::Published(buf) => Some((buf, std::mem::take(&mut self.len))),
            slot => {
                self.slot = slot;
                None
            }
        }
    }

    /// Give the port, which holds no buffer, a free one of `size` bytes.
    #[cfg(feature = "native")]
    pub(crate) fn give(&mut self, buf: Box<[u8]>, size: usize) -> WcolResult<()> {
        if !matches!(self.slot, Out::Taken) {
            return Err(WcolError::from("output port already holds a buffer"));
        }
        if buf.len() != size {
            return Err(WcolError::from(format!(
                "a {}-byte buffer for a {size}-byte output port",
                buf.len()
            )));
        }
        self.slot = Out::Open(buf);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_commit_leaves_the_slot_as_it_was() {
        let mut port = InPort::new(8);
        port.commit(4).unwrap();
        // Full: the task has not read it yet.
        assert_eq!(
            port.commit(4).unwrap_err().to_string(),
            "input slot busy or closed"
        );
        assert_eq!(port.bytes().map(<[u8]>::len), Some(4));
        // Lent: the task's stream holds the buffer, and gives it back.
        let (buf, ..) = port.lend().unwrap();
        assert!(port.commit(4).is_err());
        assert!(port.reclaim(|| Some(buf)));
        assert_eq!(port.free_len(), 8);
    }

    #[test]
    fn releasing_a_slot_that_is_not_full_leaves_it_as_it_was() {
        let mut port = InPort::new(8);
        port.release();
        assert_eq!(port.free_len(), 8);
        port.commit(4).unwrap();
        let (buf, ..) = port.lend().unwrap();
        port.release();
        assert!(port.reclaim(|| Some(buf)));
        assert_eq!(port.free_len(), 8);
    }
}
