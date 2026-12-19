//! What crosses between a run's processes. On a connection between two processes: a header,
//! and after a data header, its frame's bytes. On a process's control connection, each a
//! length and its bytes: its job, then probes, each of no bytes, which it answers with how it
//! stands, and at the end its report.

use std::ffi::OsStr;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::time::Duration;

use wcol_exec::program::codec::{push_u32, push_u64};
use wcol_exec::program::stream_program::PlanCursor;

use super::{ProcessRun, Traffic};
use crate::run_native::{Memory, NativeError};

/// A header's bytes: its kind, its edge's index among the graph's edges, and a frame's length.
pub(super) const HEADER: usize = 9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Header {
    /// A frame of `len` bytes for `edge`'s consumer follows.
    Data { edge: u32, len: u32 },
    /// `edge`'s stream ends after the frames sent before it.
    End { edge: u32 },
    /// `edge`'s stream ends having carried no frame.
    Absent { edge: u32 },
    /// `edge`'s consumer gave its buffer back: its producer may send one more frame.
    Credit { edge: u32 },
    /// The sender's run is over, and nothing more follows.
    Bye,
}

const DATA: u8 = 0;
const END: u8 = 1;
const ABSENT: u8 = 2;
const CREDIT: u8 = 3;
const BYE: u8 = 4;

impl Header {
    pub fn encode(self) -> [u8; HEADER] {
        let (kind, edge, len) = match self {
            Header::Data { edge, len } => (DATA, edge, len),
            Header::End { edge } => (END, edge, 0),
            Header::Absent { edge } => (ABSENT, edge, 0),
            Header::Credit { edge } => (CREDIT, edge, 0),
            Header::Bye => (BYE, 0, 0),
        };
        let mut out = [0; HEADER];
        out[0] = kind;
        out[1..5].copy_from_slice(&edge.to_le_bytes());
        out[5..].copy_from_slice(&len.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8; HEADER]) -> Result<Self, String> {
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
        let (edge, len) = (word(1), word(5));
        let header = match bytes[0] {
            DATA if len > 0 => return Ok(Header::Data { edge, len }),
            END => Header::End { edge },
            ABSENT => Header::Absent { edge },
            CREDIT => Header::Credit { edge },
            BYE if edge == 0 => Header::Bye,
            _ => return Err(format!("a bad header {bytes:?}")),
        };
        if len != 0 {
            return Err(format!("a bad header {bytes:?}"));
        }
        Ok(header)
    }
}

/// What the coordinator gives one process to run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Job {
    /// This process, among the run's.
    pub here: u32,
    pub threads: u32,
    /// This process's share of the budget.
    pub budget: u64,
    /// Each task's process, in plan order.
    pub place: Vec<u32>,
    /// Each source's file, by source index.
    pub sources: Vec<PathBuf>,
    /// The graph, as `encode_execution_plan_wire` writes it.
    pub plan: Vec<u8>,
}

/// Each sink's task id and bytes, in plan order.
pub(super) type Sinks = Vec<(u32, Vec<u8>)>;

/// What one process tells the coordinator once its part of the run is over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Report {
    /// Its tasks finished: its sinks' bytes, and what it measured.
    Done {
        sinks: Sinks,
        measured: Box<ProcessRun>,
    },
    /// Its run failed, and where it failed.
    Failed { error: String, cause: Cause },
}

/// Where a process's run failed, as it saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cause {
    /// Here: a task, the plan or the host.
    Here = 0,
    /// On a connection to another process: the other broke its protocol, or an edge it carries
    /// failed ([`NativeError::Peer`]).
    Link = 1,
    /// A connection to another process closed or its socket failed: that process ended
    /// ([`NativeError::Closed`]).
    Closed = 2,
}

impl Cause {
    fn of(error: &NativeError) -> Self {
        match error {
            NativeError::Peer { .. } => Cause::Link,
            NativeError::Closed { .. } => Cause::Closed,
            NativeError::Graph(_)
            | NativeError::Host(_)
            | NativeError::Open { .. }
            | NativeError::Task { .. }
            | NativeError::Stalled { .. }
            | NativeError::Scheduler(_)
            | NativeError::OverBudget { .. }
            | NativeError::OverHeld { .. } => Cause::Here,
        }
    }
}

impl Report {
    /// A failed run's report, with where `error` arose.
    pub fn failed(error: &NativeError) -> Self {
        Report::Failed {
            error: error.to_string(),
            cause: Cause::of(error),
        }
    }
}

/// How a process stands, as it answers a probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Standing {
    /// Something here runs, or can run.
    Busy,
    /// Nothing here moves until a message comes: whether a task still waits for one, and the
    /// messages its connections have sent and taken in.
    Quiet {
        waiting: bool,
        sent: u64,
        received: u64,
    },
}

/// What a process tells the coordinator: how it stands, at each probe, then its report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Told {
    Standing(Standing),
    Report(Report),
}

const DONE: u8 = 0;
const FAILED: u8 = 1;
const BUSY: u8 = 2;
const QUIET: u8 = 3;

impl Job {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32 + self.plan.len());
        push_u32(&mut out, self.here);
        push_u32(&mut out, self.threads);
        push_u64(&mut out, self.budget);
        push_u32(&mut out, self.place.len() as u32);
        for process in &self.place {
            push_u32(&mut out, *process);
        }
        push_u32(&mut out, self.sources.len() as u32);
        for source in &self.sources {
            put_bytes(&mut out, source.as_os_str().as_bytes());
        }
        put_bytes(&mut out, &self.plan);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut cur = PlanCursor::new(bytes);
        let job = (|| {
            Ok::<_, wcol_data::error::WcolError>(Job {
                here: cur.u32()?,
                threads: cur.u32()?,
                budget: cur.u64()?,
                place: cur.list(|cur| cur.u32())?,
                sources: cur.list(|cur| Ok(PathBuf::from(OsStr::from_bytes(take_bytes(cur)?))))?,
                plan: take_bytes(&mut cur)?.to_vec(),
            })
        })()
        .map_err(|err| format!("a bad job: {err}"))?;
        finished(&cur, "job")?;
        Ok(job)
    }
}

impl Report {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Report::Done { sinks, measured } => {
                out.push(DONE);
                push_u32(&mut out, sinks.len() as u32);
                for (task, bytes) in sinks {
                    push_u32(&mut out, *task);
                    put_bytes(&mut out, bytes);
                }
                encode_measured(&mut out, measured);
            }
            Report::Failed { error, cause } => {
                out.push(FAILED);
                out.push(*cause as u8);
                put_bytes(&mut out, error.as_bytes());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut cur = PlanCursor::new(bytes);
        let report = (|| {
            Ok::<_, wcol_data::error::WcolError>(match cur.u8()? {
                DONE => Report::Done {
                    sinks: cur.list(|cur| Ok((cur.u32()?, take_bytes(cur)?.to_vec())))?,
                    measured: Box::new(decode_measured(&mut cur)?),
                },
                FAILED => {
                    let cause = match cur.u8()? {
                        0 => Cause::Here,
                        1 => Cause::Link,
                        2 => Cause::Closed,
                        cause => return Err(format!("failure cause {cause}").into()),
                    };
                    let error = String::from_utf8_lossy(take_bytes(&mut cur)?).into_owned();
                    Report::Failed { error, cause }
                }
                kind => return Err(format!("report kind {kind}").into()),
            })
        })()
        .map_err(|err| format!("a bad report: {err}"))?;
        finished(&cur, "report")?;
        Ok(report)
    }
}

impl Told {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Told::Report(report) => report.encode(),
            Told::Standing(Standing::Busy) => vec![BUSY],
            Told::Standing(Standing::Quiet {
                waiting,
                sent,
                received,
            }) => {
                let mut out = vec![QUIET, u8::from(*waiting)];
                push_u64(&mut out, *sent);
                push_u64(&mut out, *received);
                out
            }
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if !matches!(bytes.first(), Some(&BUSY | &QUIET)) {
            return Report::decode(bytes).map(Told::Report);
        }
        let mut cur = PlanCursor::new(bytes);
        let standing = (|| {
            Ok::<_, wcol_data::error::WcolError>(match cur.u8()? {
                BUSY => Standing::Busy,
                _ => Standing::Quiet {
                    waiting: match cur.u8()? {
                        0 => false,
                        1 => true,
                        other => return Err(format!("waiting {other}").into()),
                    },
                    sent: cur.u64()?,
                    received: cur.u64()?,
                },
            })
        })()
        .map_err(|err| format!("a bad answer: {err}"))?;
        finished(&cur, "answer")?;
        Ok(Told::Standing(standing))
    }
}

fn encode_measured(out: &mut Vec<u8>, run: &ProcessRun) {
    let Memory {
        budget,
        floors,
        host,
        grants,
        refusals,
        granted_bytes,
        peak,
    } = run.memory;
    let traffic = &run.traffic;
    for value in [
        budget,
        floors,
        host,
        grants,
        refusals,
        granted_bytes,
        peak,
        run.resident_peak,
        traffic.frames_sent,
        traffic.bytes_sent,
        traffic.credits_sent,
        traffic.frames_received,
        traffic.bytes_received,
        traffic.writes,
        traffic.reads,
        traffic.rings,
        traffic.sleeps,
        traffic.events,
    ] {
        push_u64(out, value);
    }
    for time in [
        run.run_time,
        run.cpu_time,
        traffic.write_time,
        traffic.read_time,
    ] {
        push_u64(out, time.as_nanos() as u64);
    }
}

fn decode_measured(cur: &mut PlanCursor<'_>) -> wcol_data::error::WcolResult<ProcessRun> {
    let memory = Memory {
        budget: cur.u64()?,
        floors: cur.u64()?,
        host: cur.u64()?,
        grants: cur.u64()?,
        refusals: cur.u64()?,
        granted_bytes: cur.u64()?,
        peak: cur.u64()?,
    };
    let resident_peak = cur.u64()?;
    let mut traffic = Traffic {
        frames_sent: cur.u64()?,
        bytes_sent: cur.u64()?,
        credits_sent: cur.u64()?,
        frames_received: cur.u64()?,
        bytes_received: cur.u64()?,
        writes: cur.u64()?,
        reads: cur.u64()?,
        rings: cur.u64()?,
        sleeps: cur.u64()?,
        events: cur.u64()?,
        ..Traffic::default()
    };
    let mut time = || cur.u64().map(Duration::from_nanos);
    let (run_time, cpu_time) = (time()?, time()?);
    (traffic.write_time, traffic.read_time) = (time()?, time()?);
    Ok(ProcessRun {
        memory,
        resident_peak,
        run_time,
        cpu_time,
        traffic,
    })
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    push_u64(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn take_bytes<'a>(cur: &mut PlanCursor<'a>) -> wcol_data::error::WcolResult<&'a [u8]> {
    let len = usize::try_from(cur.u64()?).map_err(|_| "a length past memory")?;
    cur.bytes(len)
}

fn finished(cur: &PlanCursor<'_>, what: &str) -> Result<(), String> {
    match cur.exhausted() {
        true => Ok(()),
        false => Err(format!("a bad {what}: trailing bytes")),
    }
}

/// Write `body` as one control message: its length, then its bytes.
pub(super) fn write_message(stream: &mut impl Write, body: &[u8]) -> io::Result<()> {
    stream.write_all(&(body.len() as u64).to_le_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

/// Read one control message: `None` if the stream closed before it began.
pub(super) fn read_message(stream: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut len = [0u8; 8];
    match stream.read_exact(&mut len) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let len = usize::try_from(u64::from_le_bytes(len))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "a length past memory"))?;
    let mut body = Vec::new();
    stream.take(len as u64).read_to_end(&mut body)?;
    if body.len() != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(Some(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_header_decodes_to_itself() {
        for header in [
            Header::Data {
                edge: 639,
                len: 65_536,
            },
            Header::End { edge: 3 },
            Header::Absent { edge: 0 },
            Header::Credit { edge: u32::MAX - 1 },
            Header::Bye,
        ] {
            assert_eq!(Header::decode(&header.encode()), Ok(header));
        }
    }

    #[test]
    fn a_bad_header_is_refused() {
        let empty_data = Header::Data { edge: 1, len: 0 }.encode();
        let mut end_with_bytes = Header::End { edge: 1 }.encode();
        end_with_bytes[5] = 1;
        let mut unknown = Header::Bye.encode();
        unknown[0] = 9;
        for bad in [empty_data, end_with_bytes, unknown] {
            assert!(Header::decode(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_job_and_what_a_process_tells_decode_to_themselves() {
        let job = Job {
            here: 1,
            threads: 2,
            budget: u64::MAX,
            place: vec![0, 1, 1, 0],
            sources: vec![PathBuf::from("/data/hits.parquet")],
            plan: vec![4, 0, 0, 0, 0],
        };
        assert_eq!(Job::decode(&job.encode()), Ok(job.clone()));
        let measured = ProcessRun {
            memory: Memory {
                budget: 9,
                floors: 8,
                host: 10,
                grants: 7,
                refusals: 6,
                granted_bytes: 5,
                peak: 4,
            },
            resident_peak: 3,
            run_time: Duration::from_millis(12),
            cpu_time: Duration::from_millis(20),
            traffic: Traffic {
                frames_sent: 1,
                bytes_sent: 2,
                credits_sent: 3,
                frames_received: 4,
                bytes_received: 5,
                write_time: Duration::from_nanos(6),
                read_time: Duration::from_nanos(7),
                writes: 8,
                reads: 9,
                rings: 10,
                sleeps: 11,
                events: 12,
            },
        };
        let done = Report::Done {
            sinks: vec![(132, b"[1,2]".to_vec())],
            measured: Box::new(measured),
        };
        let closed = Report::failed(&NativeError::Closed {
            process: 1,
            error: "closed before its end".into(),
        });
        let link = Report::failed(&NativeError::Peer {
            process: 2,
            error: "said bye before edge 3's end".into(),
        });
        let own = Report::failed(&NativeError::Graph("task 3: boom".into()));
        let causes = [&closed, &link, &own].map(|report| match report {
            Report::Failed { cause, .. } => *cause,
            Report::Done { .. } => unreachable!(),
        });
        assert_eq!(causes, [Cause::Closed, Cause::Link, Cause::Here]);
        for report in [done, closed, link, own] {
            let told = Told::Report(report.clone());
            assert_eq!(Report::decode(&report.encode()), Ok(report));
            assert_eq!(Told::decode(&told.encode()), Ok(told));
        }
        let quiet = Standing::Quiet {
            waiting: true,
            sent: 7,
            received: 1 << 40,
        };
        for standing in [Standing::Busy, quiet] {
            let told = Told::Standing(standing);
            assert_eq!(Told::decode(&told.encode()), Ok(told));
        }
        assert!(Told::decode(&[QUIET, 2]).is_err());
        assert!(Told::decode(&[BUSY, 0]).is_err());
        let mut trailing = job.encode();
        trailing.push(0);
        assert!(Job::decode(&trailing).is_err());
    }

    #[test]
    fn a_control_message_is_its_length_and_bytes() {
        let mut wire = Vec::new();
        write_message(&mut wire, b"job").unwrap();
        let mut read = wire.as_slice();
        assert_eq!(read_message(&mut read).unwrap(), Some(b"job".to_vec()));
        assert_eq!(read_message(&mut read).unwrap(), None);
        let mut cut = &wire[..wire.len() - 1];
        assert!(read_message(&mut cut).is_err());
    }
}
