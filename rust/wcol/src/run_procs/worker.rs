//! One process of a run: it runs the tasks its job places on it on `run_native`'s threaded
//! executor, with a link to every other process for the edges that cross to it, and reports.

use std::fs::File;
use std::os::fd::{FromRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol_plan::plan::execution_graph::decode_execution_plan_wire;
use wcol_plan::plan::ExecutionPlan;

use super::link::{Bell, Link, GAVE_BACK, PUBLISHED};
use super::message::{read_message, write_message, Job, Report, Sinks};
use super::{ProcessRun, Traffic};
use crate::run_native::{
    outside, prepare, run_threads, Here, NativeError, Part, Ring, Source, Threads,
};

/// Serve as one process of a run, given the descriptors it inherited: `args` is the control
/// connection's, then the connection to each process of the run, comma-separated, `-` for
/// itself. Run the job the coordinator sends, and report.
pub fn serve(args: &[String]) -> Result<(), String> {
    let [control, peers] = args else {
        return Err("usage: --worker <control fd> <peer fds, - for this process>".into());
    };
    let fd = |text: &str| {
        text.parse::<RawFd>()
            .ok()
            .filter(|fd| *fd > 2)
            .ok_or(format!("not an inherited descriptor: {text}"))
    };
    let control = fd(control)?;
    let peers = peers
        .split(',')
        .map(|peer| (peer != "-").then(|| fd(peer)).transpose())
        .collect::<Result<Vec<Option<RawFd>>, String>>()?;
    // SAFETY: the coordinator opened each descriptor for this process alone, and it is owned
    // once, here.
    let mut control = unsafe { UnixStream::from_raw_fd(control) };
    let peers = peers
        .into_iter()
        .map(|peer| peer.map(|fd| unsafe { UnixStream::from_raw_fd(fd) }))
        .collect();
    let job = read_message(&mut control)
        .map_err(|err| format!("reading the job: {err}"))?
        .ok_or("the coordinator closed before sending a job")?;
    let report = match Job::decode(&job).map_err(NativeError::Graph) {
        Ok(job) => match run_part(&job, peers) {
            Ok((sinks, measured)) => Report::Done { sinks, measured },
            Err(error) => failed(error),
        },
        Err(error) => failed(error),
    };
    write_message(&mut control, &report.encode()).map_err(|err| format!("reporting: {err}"))
}

fn failed(error: NativeError) -> Report {
    let peer = match &error {
        NativeError::Peer { process, .. } => Some(*process),
        _ => None,
    };
    Report::Failed {
        error: error.to_string(),
        peer,
    }
}

/// Run `job`'s part of its graph, its crossing edges on `peers`, each process's connection by
/// its index: each sink's task id and bytes, and what this process measured. A failure returns
/// at once; the links' threads end with the process.
fn run_part(job: &Job, peers: Vec<Option<UnixStream>>) -> Result<(Sinks, ProcessRun), NativeError> {
    let started = Instant::now();
    let exec = decode_execution_plan_wire(&job.plan).map_err(NativeError::Graph)?;
    let ExecutionPlan::Graph { edges, .. } = &exec else {
        return Err(NativeError::Graph("a metadata answer runs no task".into()));
    };
    if peers.get(job.here as usize).is_none_or(Option::is_some) {
        return Err(NativeError::Graph(format!(
            "process {} of {} has a connection to itself, or none",
            job.here,
            peers.len()
        )));
    }
    let files = job
        .sources
        .iter()
        .map(|path| File::open(path).map_err(|err| format!("{}: {err}", path.display())))
        .collect::<Result<Vec<File>, String>>()
        .map_err(NativeError::Graph)?;
    let sources: Vec<Source> = files.iter().map(Source::File).collect();
    let bells: Vec<Arc<Bell>> = peers
        .iter()
        .map(|_| Arc::new(Bell::new(edges.len())))
        .collect();
    let mut ring = |edge: usize, process: u32, here: Here| -> Ring {
        let bell = Arc::clone(&bells[process as usize]);
        let mark = match here {
            Here::Producer => PUBLISHED,
            Here::Consumer => GAVE_BACK,
        };
        Box::new(move || bell.ring(edge as u32, mark))
    };
    let part = Part::Placed {
        place: &job.place,
        here: job.here,
        ring: &mut ring,
    };
    let (prepared, crossings) = prepare(&exec, job.budget, part, |_| Vec::new())?;
    // Each crossing end wakes its task, and is released once, a frame or an end at a time.
    let (events, outside) = outside(crossings.len(), 2 * crossings.len());
    let mut links: Vec<Option<Link>> = peers
        .into_iter()
        .zip(&bells)
        .enumerate()
        .map(|(process, (stream, bell))| {
            let bell = Arc::clone(bell);
            stream.map(|stream| Link::new(process as u32, stream, bell, events.clone()))
        })
        .collect();
    drop(events);
    for crossing in crossings {
        let process = crossing.process;
        links
            .get_mut(process as usize)
            .and_then(Option::as_mut)
            .ok_or_else(|| NativeError::Graph(format!("an edge to process {process}, unlinked")))?
            .carry(crossing);
    }
    let running = links
        .into_iter()
        .flatten()
        .map(Link::start)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| NativeError::Graph(format!("starting a link: {err}")))?;
    let threads = Threads::new(job.threads as usize);
    let run = run_threads(prepared, &sources, threads, Some(outside))?;
    for bell in &bells {
        bell.over();
    }
    let mut traffic = Traffic::default();
    for thread in running
        .into_iter()
        .flat_map(|(writing, reading)| [writing, reading])
    {
        let link = thread
            .join()
            .map_err(|_| NativeError::Graph("a link's thread panicked".into()))?;
        traffic.absorb(link?);
    }
    let (cpu_time, resident_peak) = usage();
    let sinks = run
        .sinks
        .into_iter()
        .map(|sink| (sink.task, sink.out))
        .collect();
    let measured = ProcessRun {
        memory: run.memory,
        resident_peak,
        run_time: started.elapsed(),
        cpu_time,
        traffic,
    };
    Ok((sinks, measured))
}

/// This process's CPU time, user and system, and its resident peak so far, in bytes.
pub fn usage() -> (Duration, u64) {
    // SAFETY: `getrusage` only writes the struct it is given, and zeroes are a valid `rusage`.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec.max(0) as u64) + Duration::from_micros(t.tv_usec.max(0) as u64)
    };
    // macOS counts the peak in bytes, Linux in KiB.
    let unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    let resident = (usage.ru_maxrss.max(0) as u64).saturating_mul(unit);
    (time(usage.ru_utime) + time(usage.ru_stime), resident)
}
