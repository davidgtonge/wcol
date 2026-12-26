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

use super::spill::SpillIo;
use crate::file_at::{read_exact_at, storage_failed};

/// A file elsewhere than on this machine, which any thread reads by ranges. An I/O thread waits in
/// the call.
pub trait RangeRead: Send + Sync + std::fmt::Debug {
    /// Fill `buf` with the file's bytes from `offset`; a range past its end is
    /// [`ErrorClass::BadInput`].
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()>;
}

/// Where a source's reads come from. Each read is a byte range, read into the scan's own
/// buffer, so no source is ever held whole.
#[derive(Clone, Copy, Debug)]
pub enum Source<'a> {
    /// A file, read in place by any thread ([`file_at`](crate::file_at)).
    File(&'a File),
    /// A file its host reads from elsewhere, as from S3.
    Remote(&'a dyn RangeRead),
    /// Bytes already in memory: a test fake for fixtures. Production callers read files.
    #[cfg(feature = "test-support")]
    Memory(&'a [u8]),
    /// A table in memory, whose scans read its columns where they lie: nothing reads its bytes.
    Held(&'a Arc<dyn HeldTable>),
}

impl Source<'_> {
    /// Fill `buf` with the source's bytes from `offset`. A read past its end is the input's
    /// fault: its footer names bytes it does not have.
    pub(super) fn read_exact_at(self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let len = buf.len();
        let out_of_range = || {
            let message = format!("read at {offset}+{len} is out of range");
            WcolError::new(ErrorClass::BadInput, message)
        };
        match self {
            Source::File(file) => read_exact_at(file, buf, offset).map_err(|err| {
                if err.kind() == ErrorKind::UnexpectedEof {
                    out_of_range()
                } else {
                    storage_failed(format_args!("read at {offset}+{len}"), err)
                }
            }),
            Source::Remote(file) => file.read_exact_at(buf, offset),
            Source::Held(_) => Err("a read of a table in memory".into()),
            #[cfg(feature = "test-support")]
            Source::Memory(bytes) => {
                let bytes = usize::try_from(offset)
                    .ok()
                    .and_then(|start| bytes.get(start..start.checked_add(len)?))
                    .ok_or_else(out_of_range)?;
                buf.copy_from_slice(bytes);
                Ok(())
            }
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

pub(super) enum Completion {
    /// A read's buffer, given back with its first `len` bytes read.
    Read {
        ticket: u32,
        buf: Box<[u8]>,
        len: usize,
    },
    /// The task's spill op is served, `waited` after it was submitted, or its growth granted
    /// (`ok`) or refused.
    Spill { ok: bool, waited: Duration },
    /// The I/O operation failed.
    Failed(WcolError),
}

impl Completion {
    /// A spill op that took no I/O is done, or a growth is answered (`ok`): nothing waited.
    pub(super) fn answered(ok: bool) -> Self {
        Self::Spill {
            ok,
            waited: Duration::ZERO,
        }
    }
}

/// Run `io`, reading `sources`: the I/O itself, on whichever thread runs it.
pub(super) fn run_io(sources: &[Source], io: Io) -> Completion {
    match io {
        Io::Read(job) => read(sources, job),
        Io::Spill { io, submitted } => match io.run() {
            Ok(()) => Completion::Spill {
                ok: true,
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
    let Some(&from) = sources.get(source) else {
        return Completion::Failed(format!("read of source {source}, which the run lacks").into());
    };
    let mut buf = into;
    let read = match buf.get_mut(..len) {
        Some(room) => from.read_exact_at(room, offset),
        None => Err(format!("a {len}-byte read into a {}-byte buffer", buf.len()).into()),
    };
    match read {
        Ok(()) => Completion::Read { ticket, buf, len },
        Err(why) => Completion::Failed(why.context(format_args!("source {source}"))),
    }
}
