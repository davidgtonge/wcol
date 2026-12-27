//! The scan's read buffers: what each holds, as [`crate::schedule`] decides, and its bytes, which
//! the host fills.

use crate::alloc::{filled, read_buffers};
use crate::schedule::{self, Buffer, Chunk, Limits, Next, Op, Read};
use crate::{Config, Error};

pub(crate) struct Window {
    limits: Limits,
    buffers: Vec<Buffer>,
    /// Each buffer's `read_bytes`, apart from its state so that a host can own one while it reads
    /// on another thread ([`Window::lend`]). A lent buffer's place is empty until it comes back.
    data: Vec<Box<[u8]>>,
    next_op: u64,
    /// Buffers dropped because the queue's head would otherwise have waited forever.
    pub drops: u64,
}

impl Window {
    pub fn new(config: &Config) -> Result<Self, Error> {
        Ok(Self {
            limits: Limits {
                read_bytes: config.read_bytes,
                gap_bytes: config.gap_bytes,
                ahead: config.ahead,
            },
            buffers: filled(config.window, Buffer::Free)?,
            data: read_buffers(config.window, config.read_bytes)?,
            next_op: 0,
            drops: 0,
        })
    }

    /// Free what buffers it can, and issue the next read, dropping buffers as the schedule says;
    /// `chunks`, `queue` and `taken` are as [`schedule::next`] takes them.
    pub fn read(
        &mut self,
        chunks: &mut [Chunk],
        queue: &[usize],
        taken: impl Fn(usize) -> u64,
    ) -> Option<Read> {
        loop {
            schedule::release(&mut self.buffers, chunks, &taken);
            match schedule::next(&self.buffers, chunks, queue, &taken, self.limits)? {
                Next::Read { buffer, at, len } => {
                    let op = Op(self.next_op);
                    let read = Read { op, at, len };
                    self.next_op += 1;
                    schedule::issue(&mut self.buffers, chunks, buffer, read);
                    return Some(read);
                }
                Next::Drop { buffer } => {
                    schedule::drop_read(&mut self.buffers, chunks, buffer, &taken);
                    self.drops += 1;
                }
            }
        }
    }

    /// The host has filled read `op`'s buffer.
    pub fn complete(&mut self, op: Op) {
        schedule::complete(&mut self.buffers, op);
    }

    /// Bytes read or being read into buffers not yet free.
    pub fn held(&self) -> u64 {
        let held = self.buffers.iter().map(|b| match b {
            Buffer::Free => 0,
            Buffer::Reading(read) | Buffer::Filled(read) => read.len as u64,
        });
        held.sum()
    }

    /// Whether any read is in flight.
    pub fn reading(&self) -> bool {
        self.buffers.iter().any(|b| matches!(b, Buffer::Reading(_)))
    }

    /// The filled read that holds byte `at` of the file: its bytes, and where they start.
    pub fn filled(&self, at: u64) -> Option<(&[u8], u64)> {
        let mut buffers = self.buffers.iter().zip(&self.data);
        buffers.find_map(|(buffer, data)| match buffer {
            Buffer::Filled(read) if read.holds(at) => Some((&data[..read.len], read.at)),
            _ => None,
        })
    }

    /// See [`crate::Scanner::read_buffer`].
    pub fn buffer(&mut self, op: Op) -> Option<&mut [u8]> {
        let (data, len) = self.filling(op)?;
        data.get_mut(..len)
    }

    /// See [`crate::Scanner::lend`].
    pub fn lend(&mut self, op: Op) -> Option<Box<[u8]>> {
        let (data, _) = self.filling(op)?;
        Some(std::mem::take(data)).filter(|data| !data.is_empty())
    }

    /// See [`crate::Scanner::give_back`].
    pub fn give_back(&mut self, op: Op, lent: Box<[u8]>) -> Result<(), Box<[u8]>> {
        let whole = lent.len() == self.limits.read_bytes;
        match self.filling(op) {
            Some((data, _)) if data.is_empty() && whole => {
                *data = lent;
                Ok(())
            }
            _ => Err(lent),
        }
    }

    /// The buffer read `op` fills, and the read's length.
    fn filling(&mut self, op: Op) -> Option<(&mut Box<[u8]>, usize)> {
        let mut buffers = self.buffers.iter().zip(&mut self.data);
        buffers.find_map(|(buffer, data)| match buffer {
            Buffer::Reading(read) if read.op == op => Some((data, read.len)),
            _ => None,
        })
    }
}
