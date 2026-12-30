//! The scan's read buffers: what each holds, as [`crate::schedule`] decides, and its bytes, which
//! the host fills.

use crate::alloc::{filled, room, zeroed};
use crate::schedule::{self, Buffer, Chunk, Limits, Next, Op, Read};
use crate::{Config, Error};

/// Where a buffer's `read_bytes` are.
pub(crate) enum Data {
    Here(Box<[u8]>),
    /// Its host's, which reads into them on another thread ([`Window::lend`]). Only a buffer being
    /// read is lent, and its read is not done until they are back.
    Lent,
}

pub(crate) struct Window {
    limits: Limits,
    buffers: Vec<Buffer>,
    /// Each buffer's bytes.
    data: Vec<Data>,
    next_op: u64,
    /// Buffers dropped because the queue's head would otherwise have waited forever.
    pub drops: u64,
}

impl Window {
    pub fn new(config: &Config) -> Result<Self, Error> {
        let mut data = room(config.window)?;
        for _ in 0..config.window {
            data.push(Data::Here(zeroed(config.read_bytes)?.into_boxed_slice()));
        }
        Ok(Self {
            limits: Limits {
                read_bytes: config.read_bytes,
                gap_bytes: config.gap_bytes,
                ahead: config.ahead,
            },
            buffers: filled(config.window, Buffer::Free)?,
            data,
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

    /// The host has filled read `op`'s buffer. Said of one it has yet to give back, it changes
    /// nothing.
    pub fn complete(&mut self, op: Op) {
        if self.buffer(op).is_some() {
            schedule::complete(&mut self.buffers, op);
        }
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
        buffers.find_map(|(buffer, data)| match (buffer, data) {
            (Buffer::Filled(read), Data::Here(data)) if read.holds(at) => {
                Some((&data[..read.len], read.at))
            }
            _ => None,
        })
    }

    /// See [`crate::Scanner::read_buffer`].
    pub fn buffer(&mut self, op: Op) -> Option<&mut [u8]> {
        match self.filling(op)? {
            (Data::Here(data), len) => Some(&mut data[..len]),
            (Data::Lent, _) => None,
        }
    }

    /// See [`crate::Scanner::lend`].
    pub fn lend(&mut self, op: Op) -> Option<Box<[u8]>> {
        let (data, _) = self.filling(op)?;
        match std::mem::replace(data, Data::Lent) {
            Data::Here(data) => Some(data),
            Data::Lent => None,
        }
    }

    /// See [`crate::Scanner::give_back`].
    pub fn give_back(&mut self, op: Op, lent: Box<[u8]>) -> Result<(), Box<[u8]>> {
        let whole = lent.len() == self.limits.read_bytes;
        match self.filling(op) {
            Some((data @ Data::Lent, _)) if whole => {
                *data = Data::Here(lent);
                Ok(())
            }
            _ => Err(lent),
        }
    }

    /// The buffer read `op` fills, and the read's length.
    fn filling(&mut self, op: Op) -> Option<(&mut Data, usize)> {
        let mut buffers = self.buffers.iter().zip(&mut self.data);
        buffers.find_map(|(buffer, data)| match buffer {
            Buffer::Reading(read) if read.op == op => Some((data, read.len)),
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A window of one buffer of 4 bytes, and the read of a chunk of 3 into it.
    fn one_read() -> (Window, Op) {
        let config = Config {
            columns: Vec::new(),
            batch_rows: 1,
            page_bytes: 0,
            dictionary_bytes: 0,
            string_bytes: 0,
            window: 1,
            ahead: 0,
            read_bytes: 4,
            gap_bytes: 0,
            header_bytes: 1,
            queued_row_groups: 1,
        };
        let mut window = Window::new(&config).unwrap();
        let mut chunks = [Chunk::new(10, 13)];
        let read = window.read(&mut chunks, &[0], |_| 10).unwrap();
        assert_eq!((read.at, read.len), (10, 3));
        (window, read.op)
    }

    #[test]
    fn a_lent_buffer_is_its_hosts_until_it_is_back() {
        let (mut window, op) = one_read();
        let mut lent = window.lend(op).unwrap();
        assert!(window.lend(op).is_none() && window.buffer(op).is_none());
        // Its read is not done before then, whatever the host says.
        window.complete(op);
        assert!(window.reading() && window.filled(10).is_none());
        let small = vec![0; 3].into_boxed_slice();
        assert_eq!(window.give_back(op, small.clone()), Err(small));
        lent[..3].copy_from_slice(b"abc");
        assert_eq!(window.give_back(op, lent), Ok(()));
        window.complete(op);
        assert_eq!(window.filled(11), Some((&b"abc"[..], 10)));
        // Done, it lends nothing and takes nothing back.
        assert!(window.lend(op).is_none());
        assert!(window.give_back(op, vec![0; 4].into()).is_err());
    }

    #[test]
    fn a_buffer_not_lent_takes_none_back() {
        let (mut window, op) = one_read();
        assert!(window.give_back(op, vec![0; 4].into()).is_err());
        assert_eq!(window.buffer(op).map(|buffer| buffer.len()), Some(3));
    }
}
