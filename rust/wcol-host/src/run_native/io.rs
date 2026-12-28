//! A run's I/O (`docs/native-host.md`, section 5): where a source's bytes come from
//! ([`Source`]), the reads and spill ops a task submits with its own buffer lent ([`Io`]), and
//! what comes back to the task ([`Completion`]). [`run_io`] is the I/O itself, on whichever
//! thread an executor runs it.

use std::fs::File;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_exec::transport::spill::{Grant, RunBlock};

use super::spill::SpillIo;
use crate::file_at::{read_exact_at, storage_failed};

/// Bytes that any thread reads by ranges, such as a file elsewhere than on this machine. An I/O
/// thread waits in the call.
pub trait RangeRead: Send + Sync + std::fmt::Debug {
    /// Fill `buf` with the bytes from `offset`. A range past their end is
    /// [`ErrorClass::BadInput`]: the input's footer names bytes it does not have.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()>;
}

fn out_of_range(len: usize, offset: u64) -> WcolError {
    let message = format!("read at {offset}+{len} is out of range");
    WcolError::new(ErrorClass::BadInput, message)
}

impl RangeRead for File {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let len = buf.len();
        read_exact_at(self, buf, offset).map_err(|err| match err.kind() {
            ErrorKind::UnexpectedEof => out_of_range(len, offset),
            _ => storage_failed(format_args!("read at {offset}+{len}"), err),
        })
    }
}

#[cfg(feature = "test-support")]
impl RangeRead for &[u8] {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let bytes = usize::try_from(offset)
            .ok()
            .and_then(|start| self.get(start..start.checked_add(buf.len())?))
            .ok_or_else(|| out_of_range(buf.len(), offset))?;
        buf.copy_from_slice(bytes);
        Ok(())
    }
}

/// What a scan reads. A read is a byte range, read into the scan's own buffer, so no source is
/// ever held whole.
#[derive(Clone, Copy, Debug)]
pub enum Source<'a> {
    /// A file, read in place by any thread ([`file_at`](crate::file_at)).
    File(&'a File),
    /// A file its host reads from elsewhere, as from S3.
    Remote(&'a dyn RangeRead),
    /// Bytes already in memory: a test fake for fixtures. Production callers read files.
    #[cfg(feature = "test-support")]
    Memory(&'a [u8]),
    /// A table in memory, whose scans read its columns where they lie.
    Held(&'a Arc<dyn HeldTable>),
}

impl Source<'_> {
    /// Its bytes: `None` of a table in memory, which has none to read.
    pub(super) fn bytes(&self) -> Option<&dyn RangeRead> {
        match self {
            Self::File(file) => Some(*file),
            Self::Remote(file) => Some(*file),
            #[cfg(feature = "test-support")]
            Self::Memory(bytes) => Some(bytes),
            Self::Held(_) => None,
        }
    }
}

/// I/O a task submitted to the I/O pool, with the task's own buffer it reads into or writes
/// from, lent until it completes.
pub(super) enum Io {
    Read(Read),
    /// A spill put or read, and when it was submitted.
    Spill {
        io: SpillIo,
        submitted: Instant,
    },
}

/// A read a task submitted, by source and byte range, and the task's own buffer it lands in.
pub(super) struct Read {
    pub(super) ticket: u32,
    pub(super) source: usize,
    pub(super) offset: u64,
    pub(super) len: usize,
    pub(super) into: Box<[u8]>,
}

#[cfg_attr(test, derive(Clone))]
pub(super) enum Completion {
    /// A read's buffer, given back with its first `len` bytes read.
    Read {
        ticket: u32,
        buf: Box<[u8]>,
        len: usize,
    },
    /// The task's put, read or commit is done, `waited` after it was submitted, and the block a put
    /// or read is of is given back.
    Spilled {
        block: Option<RunBlock>,
        waited: Duration,
    },
    /// The pool's answer to the task's growth.
    Grown(Grant),
    /// The I/O operation failed, or the pool did, a bug, on the task's growth.
    Failed(WcolError),
}

impl Completion {
    /// The pool's answer to a task's growth, `None` while it waits. A failure lands as an I/O
    /// operation's does.
    pub(super) fn to_growth(answer: WcolResult<Option<Grant>>) -> Option<Self> {
        match answer {
            Ok(grant) => grant.map(Self::Grown),
            Err(error) => Some(Self::Failed(error)),
        }
    }
}

/// Run `io`, reading `sources`: the I/O itself, on whichever thread runs it.
pub(super) fn run_io(sources: &[Source], io: Io) -> Completion {
    match io {
        Io::Read(job) => read(sources, job),
        Io::Spill { io, submitted } => match io.run() {
            Ok(block) => Completion::Spilled {
                block: Some(block),
                waited: submitted.elapsed(),
            },
            Err(why) => Completion::Failed(why),
        },
    }
}

/// Do `read` from `sources`.
fn read(sources: &[Source], read: Read) -> Completion {
    let Read {
        ticket,
        source,
        offset,
        len,
        into,
    } = read;
    let Some(from) = sources.get(source).and_then(Source::bytes) else {
        let why = format!("read of source {source}, of which the run has no bytes");
        return Completion::Failed(why.into());
    };
    let mut buf = into;
    let read = match buf.get_mut(..len) {
        Some(room) => from.read_exact_at(room, offset),
        None => Err(format!("a {len}-byte read into a {}-byte buffer", buf.len()).into()),
    };
    match read {
        Ok(()) => Completion::Read { ticket, buf, len },
        Err(why) => Completion::Failed(why.of_source(source as u16)),
    }
}
