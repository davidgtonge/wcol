//! Stepping a task that reads from its host and writes its output ports, the scan or the page
//! copy, and the session's calls that offer the host its reads and take their bytes.

use wcol_data::error::{WcolError, WcolResult};

use super::driver::Driver;
use super::write::{write_port, Wrote};
use super::StreamPoolSession;
use crate::program::types::CLAIM_TICKETS;
use crate::tasks::page_copy::PageCopy;
use crate::tasks::scan::task::{Action as TaskAction, ScanTask, Written};
use crate::transport::ports::{OutPort, Ports};

/// A task that reads from the host and writes to its output ports, stepped by
/// [`step_ports`]: the scan task, or the page copy.
pub(super) trait HostReader {
    fn step(&mut self) -> WcolResult<TaskAction>;
    /// Bytes for `port`, as many as `out` holds; none when what waits might not fit.
    fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written>;
    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()>;
}

impl HostReader for ScanTask {
    fn step(&mut self) -> WcolResult<TaskAction> {
        Ok(ScanTask::step(self)?)
    }

    fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written> {
        Ok(ScanTask::write(self, port, out)?)
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        Ok(ScanTask::answer_claim(self, ticket, &bytes)?)
    }
}

impl HostReader for PageCopy {
    fn step(&mut self) -> WcolResult<TaskAction> {
        Ok(PageCopy::step(self))
    }

    fn write(&mut self, _port: u32, out: &mut [u8]) -> WcolResult<Written> {
        Ok(Written::Bytes(PageCopy::write(self, out)))
    }

    fn complete_read(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        Ok(PageCopy::complete_read(self, ticket, bytes)?)
    }
}

pub(super) struct Reading<T> {
    pub(super) task: T,
    pub(super) finished: bool,
    /// The read the task offers, until the host takes it.
    pub(super) read_at: Option<ReadAt>,
}

/// A read a task asks its host for: `len` bytes at `offset` of its source `source`, answered
/// by `ticket`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadAt {
    pub ticket: u32,
    pub source: u16,
    pub offset: u64,
    pub len: u32,
}

impl<T> Reading<T> {
    pub(super) fn new(task: T) -> Box<Self> {
        Box::new(Self {
            task,
            finished: false,
            read_at: None,
        })
    }
}

/// Step the scan task until it waits on the host: for a read it offers, one in flight, or
/// room in a port's slot. Its frames are packed into each port's slot while they fit, and
/// the ports it wrote are published when the step ends ([`Self::publish`]).
pub(super) fn step_ports<T: HostReader>(
    outputs: &mut [OutPort],
    error: &mut Option<WcolError>,
    reading: &mut Reading<T>,
    max_work: u32,
    touched: &mut Ports,
) -> u32 {
    let mut work = 0;
    // An offered read stays offered until the host takes it (`take_read_at`).
    while work < max_work && !reading.finished && reading.read_at.is_none() {
        let action = match reading.task.step() {
            Ok(action) => action,
            Err(err) => {
                *error = Some(err);
                break;
            }
        };
        match action {
            TaskAction::Read {
                ticket,
                source,
                offset,
                length,
            } => {
                reading.read_at = Some(ReadAt {
                    ticket,
                    source,
                    offset,
                    len: length,
                });
                work += 1;
            }
            TaskAction::Write { port } => {
                let task = &mut reading.task;
                match write_port(outputs, touched, port, |out| task.write(port, out)) {
                    Ok(Wrote::Moved) => work += 1,
                    Ok(Wrote::Blocked) => break,
                    Err(err) => {
                        *error = Some(err);
                        break;
                    }
                }
            }
            TaskAction::Progress => work += 1,
            // A growth is the step's spill op (`step`).
            TaskAction::Wait | TaskAction::Grow => break,
            TaskAction::Finished => reading.finished = true,
        }
    }
    work
}

impl StreamPoolSession {
    /// The read the task offers, if any, until the host takes it ([`Self::take_read_at`]).
    pub fn read_at(&self) -> Option<ReadAt> {
        match &self.driver {
            Driver::Scan(scan) => scan.read_at,
            Driver::PageCopy(copy) => copy.read_at,
            Driver::Reduce(_) | Driver::Finalise(_) | Driver::Join(_) => None,
        }
    }

    /// Give read `ticket` the host's own buffer: a claim's answer, or a page copy's read, which
    /// keeps it. A scan's read lands in the scan's own buffer instead ([`Self::read_room`]).
    pub fn complete_read_at(&mut self, ticket: u32, bytes: Vec<u8>) -> WcolResult<()> {
        // Completion is by ticket and leaves the exposed slot alone: it may already
        // hold a newer request, which the host claims with `take_read_at`.
        let reading: &mut dyn HostReader = match &mut self.driver {
            Driver::Scan(scan) if CLAIM_TICKETS.contains(&ticket) => &mut scan.task,
            Driver::Scan(_) => {
                return Err(WcolError::from(
                    "a scan's read lands in its own buffer: read_room or read_lend",
                ))
            }
            Driver::PageCopy(copy) => &mut copy.task,
            _ => return Err(WcolError::from("read_at on a session that reads nothing")),
        };
        reading
            .complete_read(ticket, bytes)
            .inspect_err(|err| self.error = Some(err.clone()))
    }

    /// Where the host writes read `ticket`'s `len` bytes on the session's own thread: the
    /// scan's own read buffer, so nothing is copied after the host's write (copy 1). The host
    /// says it wrote them with [`Self::read_landed`]; the room stays the read's until then.
    /// `None` for a claim or a page copy, which take the host's buffer with
    /// [`Self::complete_read_at`].
    pub fn read_room(&mut self, ticket: u32, len: usize) -> WcolResult<Option<&mut [u8]>> {
        let scan = match &mut self.driver {
            Driver::Scan(scan) if !CLAIM_TICKETS.contains(&ticket) => scan,
            Driver::Scan(_) | Driver::PageCopy(_) => return Ok(None),
            _ => return Err(WcolError::from("read_at on a session that reads nothing")),
        };
        let room = scan.task.read_room(ticket)?;
        room.get_mut(..len)
            .map(Some)
            .ok_or_else(|| WcolError::from("a read longer than the room its buffer has left"))
    }

    /// The host wrote `len` of read `ticket`'s bytes at the start of [`Self::read_room`],
    /// copying them from a buffer of its own (counted in `read_copy_bytes`).
    pub fn read_landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        let Driver::Scan(scan) = &mut self.driver else {
            return Err(WcolError::from(
                "a read landed in a session that is not a scan",
            ));
        };
        self.read_copy_bytes += len as u64;
        scan.task.read_landed(ticket, len).map_err(|err| {
            let err = WcolError::from(err);
            self.error = Some(err.clone());
            err
        })
    }

    /// Lend read `ticket`'s buffer, the scan's own: a native host reads the whole read into its
    /// start, on any thread, and gives it back with [`Self::read_give_back`], so nothing is
    /// copied after the read (copy 1). The session can step while the buffer is out, as edge
    /// buffers move (`docs/native-host.md` §5). `None` for a claim, or a page copy, which keeps
    /// the buffer the host reads into: the host gives either with [`Self::complete_read_at`].
    #[cfg(feature = "native")]
    pub fn read_lend(&mut self, ticket: u32) -> WcolResult<Option<Box<[u8]>>> {
        match &mut self.driver {
            Driver::Scan(scan) if !CLAIM_TICKETS.contains(&ticket) => scan
                .task
                .lend_read(ticket)
                .map(Some)
                .map_err(WcolError::from),
            Driver::Scan(_) | Driver::PageCopy(_) => Ok(None),
            _ => Err(WcolError::from("read_at on a session that reads nothing")),
        }
    }

    /// The host read `len` of read `ticket`'s bytes into the start of `buf`, which
    /// [`Self::read_lend`] lent.
    #[cfg(feature = "native")]
    pub fn read_give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        let Driver::Scan(scan) = &mut self.driver else {
            return Err(WcolError::from(
                "a read buffer back to a session that is not a scan",
            ));
        };
        scan.task.give_back_read(ticket, buf, len).map_err(|err| {
            let err = WcolError::from(err);
            self.error = Some(err.clone());
            err
        })
    }

    /// The host has taken the exposed ReadAt; clear the slot so stepping can expose the
    /// next one while earlier reads are still in flight (bounded by the plan's fetch depth).
    pub fn take_read_at(&mut self) {
        match &mut self.driver {
            Driver::Scan(scan) => scan.read_at = None,
            Driver::PageCopy(copy) => copy.read_at = None,
            Driver::Reduce(_) | Driver::Finalise(_) | Driver::Join(_) => {}
        }
    }
}
