//! The coordinator of a run across processes: it places the graph, starts one process for
//! each part with its connections, tells each its job, probes them for a stall, and turns
//! their reports into the run's result, or its failure's cause.

use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use wcol_plan::plan::execution_graph::encode_execution_plan_wire;
use wcol_plan::plan::ExecutionPlan;

use super::message::{read_message, write_message, Cause, Job, Report, Standing, Told};
use super::{placement, Placement, ProcessRun, ProcsError, ProcsRun};
use crate::run_native::SinkOutput;

/// How long the other processes have to end once one has failed, before they are killed.
const GRACE: Duration = Duration::from_secs(10);

/// How long after a round of probes the next begins, while no process has reported.
const PROBE: Duration = Duration::from_millis(100);

/// Each end of a link's send buffer: the most the kernel holds of what one process has written
/// and the other has not read. The system's default for a Unix socket (8 KiB on macOS) is
/// smaller than one frame, so each frame crossed in many writes, each waiting on the reader. A
/// Unix stream's receive buffer bounds nothing: on macOS, 1 MiB waits on a socket that has
/// 1 MiB to send and 8 KiB to receive, and 8 KiB on one with 8 KiB to send and 1 MiB to
/// receive.
const LINK_BUFFER: libc::c_int = 1 << 20;

/// Give `stream` [`LINK_BUFFER`] bytes of send buffer, and return what the kernel holds for
/// it: Linux doubles what is set, for its own bookkeeping.
fn send_buffer(stream: &UnixStream) -> io::Result<u64> {
    let size = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `stream` owns a valid socket for the call, and the value is a c_int of the size
    // passed.
    let set = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&LINK_BUFFER as *const libc::c_int).cast(),
            size,
        )
    };
    let (mut held, mut len): (libc::c_int, libc::socklen_t) = (0, size);
    // SAFETY: the kernel writes at most `len` bytes into `held`, a c_int of that size.
    let got = set == 0
        && unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&mut held as *mut libc::c_int).cast(),
                &mut len,
            )
        } == 0;
    if !got {
        return Err(io::Error::last_os_error());
    }
    u64::try_from(held).map_err(|_| io::Error::other(format!("a send buffer of {held} bytes")))
}

/// Each process's ends of its links, `ends[a][b]` being process a's end of its link to process
/// b, and the most the kernel holds of what one end sends.
type Links = (Vec<Vec<Option<UnixStream>>>, u64);

/// A link between each pair of `count` processes.
fn links(count: usize) -> io::Result<Links> {
    let mut ends: Vec<Vec<Option<UnixStream>>> = (0..count)
        .map(|_| (0..count).map(|_| None).collect())
        .collect();
    let mut held = 0;
    for (a, b) in (0..count).flat_map(|a| (a + 1..count).map(move |b| (a, b))) {
        let (to_b, to_a) = UnixStream::pair()?;
        held = held.max(send_buffer(&to_b)?).max(send_buffer(&to_a)?);
        (ends[a][b], ends[b][a]) = (Some(to_b), Some(to_a));
    }
    Ok((ends, held))
}

/// A run's processes: the program each runs as (`native_procs`, with `--worker`), how many,
/// and each one's workers.
#[derive(Clone, Copy, Debug)]
pub struct Procs<'a> {
    pub worker: &'a Path,
    pub processes: u32,
    pub threads: u32,
}

/// A run whose processes have started and have their jobs.
pub struct Running {
    children: Vec<Child>,
    controls: Vec<UnixStream>,
    /// Each task's id, in plan order.
    ids: Vec<u32>,
    placement: Placement,
}

/// Run `exec` over the files `sources` on `procs`, within `budget`.
pub fn run_procs(
    exec: &ExecutionPlan,
    sources: &[PathBuf],
    procs: &Procs<'_>,
    budget: u64,
) -> Result<ProcsRun, ProcsError> {
    start(exec, sources, procs, budget)?.wait()
}

/// Link `procs`' processes and place `exec` on them, refused before any process starts if
/// their floors and links exceed `budget`, then start the processes, each with a connection to
/// the coordinator and its links to the others, and send each its job.
pub fn start(
    exec: &ExecutionPlan,
    sources: &[PathBuf],
    procs: &Procs<'_>,
    budget: u64,
) -> Result<Running, ProcsError> {
    let count = procs.processes as usize;
    let start_error = |err: io::Error| ProcsError::Start(err.to_string());
    let (ends, link) = links(count).map_err(start_error)?;
    let placement = placement(exec, procs.processes, budget, link)?;
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        unreachable!("placement refuses a footer answer");
    };
    let (controls, theirs): (Vec<UnixStream>, Vec<UnixStream>) = (0..count)
        .map(|_| UnixStream::pair())
        .collect::<io::Result<Vec<_>>>()
        .map_err(start_error)?
        .into_iter()
        .unzip();
    let mut running = Running {
        children: Vec::with_capacity(count),
        controls,
        ids: tasks.iter().map(|task| task.id).collect(),
        placement,
    };
    for (control, peers) in theirs.iter().zip(&ends) {
        let child = spawn(procs.worker, control, peers).map_err(start_error)?;
        running.children.push(child);
    }
    // Each process holds its own ends now. The coordinator's copies would keep a dead
    // process's connections open, and its peers waiting.
    drop((theirs, ends));
    let plan = encode_execution_plan_wire(exec);
    for (here, control) in running.controls.iter_mut().enumerate() {
        let job = Job {
            here: here as u32,
            threads: procs.threads,
            budget: running.placement.budgets[here],
            place: running.placement.process.clone(),
            sources: sources.to_vec(),
            plan: plan.clone(),
        };
        // A process that died before reading its job hung up: `wait` reports its death.
        let _ = write_message(control, &job.encode());
    }
    Ok(running)
}

/// Start `worker` as one process of a run, keeping its connections: to the coordinator, and
/// to each other process (none to itself).
fn spawn(worker: &Path, control: &UnixStream, peers: &[Option<UnixStream>]) -> io::Result<Child> {
    let peers: Vec<Option<RawFd>> = peers
        .iter()
        .map(|peer| peer.as_ref().map(AsRawFd::as_raw_fd))
        .collect();
    let keep: Vec<RawFd> = std::iter::once(control.as_raw_fd())
        .chain(peers.iter().flatten().copied())
        .collect();
    let listed: Vec<String> = peers
        .iter()
        .map(|peer| peer.map_or("-".into(), |fd| fd.to_string()))
        .collect();
    let mut command = Command::new(worker);
    command
        .arg("--worker")
        .arg(control.as_raw_fd().to_string())
        .arg(listed.join(","))
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    // SAFETY: the closure runs in the child between fork and exec. It allocates nothing and
    // calls only `fcntl`, which is async-signal-safe.
    unsafe {
        command.pre_exec(move || keep.iter().try_for_each(|&fd| inherit(fd)));
    }
    command.spawn()
}

/// Let the program the child execs keep `fd`: clear its close-on-exec flag, in the child only.
fn inherit(fd: RawFd) -> io::Result<()> {
    // SAFETY: `fcntl` reads and sets the flags of a descriptor the child holds.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// A process's last word on its control connection.
#[derive(Debug)]
enum Heard {
    Report(Report),
    /// The connection closed with no report: the process ended without one.
    Hangup,
    /// The connection broke, or the report was not one.
    Broken(String),
}

/// What a control connection whose read failed with `err` says. A reset is how Linux ends
/// the connection of a process that died with words to it unread, so it is a hangup, and the
/// process's exit status tells its cause; any other error is a fault of the connection.
fn lost(err: io::Error) -> Heard {
    match err.kind() {
        io::ErrorKind::ConnectionReset => Heard::Hangup,
        _ => Heard::Broken(err.to_string()),
    }
}

/// What a process's control connection carried: an answer to a probe, or its last word.
enum Said {
    Standing(Standing),
    Last(Heard),
}

/// The rounds of probes: this round's answers so far, and the last whole round's.
struct Rounds {
    answers: Vec<Option<Standing>>,
    last: Option<Vec<Standing>>,
}

/// Where a round stands once a process has answered.
#[derive(Debug, PartialEq, Eq)]
enum Round {
    /// A process has yet to answer.
    Open,
    /// Every process answered, and they are not stalled.
    Over,
    /// Every process answered, and they are stalled: those whose tasks wait.
    Stalled(Vec<u32>),
}

impl Rounds {
    fn new(processes: usize) -> Self {
        Self {
            answers: vec![None; processes],
            last: None,
        }
    }

    fn answer(&mut self, process: usize, standing: Standing) -> Round {
        self.answers[process] = Some(standing);
        let Some(now) = self.answers.iter().copied().collect::<Option<Vec<_>>>() else {
            return Round::Open;
        };
        self.answers.fill(None);
        let found = self.last.as_deref().and_then(|last| stalled(last, &now));
        self.last = Some(now);
        found.map_or(Round::Over, Round::Stalled)
    }
}

/// The processes whose tasks wait, if two rounds of answers show the run stalled: every
/// process quiet in both, with the same counts, every message sent taken in, and a task still
/// waiting. A quiet process moves again only once a message comes, and the counts show none
/// in flight, nor any sent or taken in between the rounds, which a single round could miss: a
/// process may answer, take in a message, and send one that another counts before answering
/// (Mattern's four counters).
fn stalled(last: &[Standing], now: &[Standing]) -> Option<Vec<u32>> {
    if last != now {
        return None;
    }
    let (mut sent, mut received, mut waiting) = (0u64, 0u64, Vec::new());
    for (process, standing) in now.iter().enumerate() {
        let Standing::Quiet {
            waiting: waits,
            sent: s,
            received: r,
        } = *standing
        else {
            return None;
        };
        (sent, received) = (sent + s, received + r);
        if waits {
            waiting.push(process as u32);
        }
    }
    (sent == received && !waiting.is_empty()).then_some(waiting)
}

impl Running {
    /// Each process's id, in process order.
    pub fn pids(&self) -> Vec<u32> {
        self.children.iter().map(Child::id).collect()
    }

    /// Wait for every process's report, or its end. Until one reports, probe them all, a
    /// round at a time: once two rounds show them stalled, kill them all. Once one has failed
    /// or ended without a report, the others have [`GRACE`] to end, as their connections to it
    /// fail, and are then killed. Every process is reaped.
    pub fn wait(mut self) -> Result<ProcsRun, ProcsError> {
        let mut probes = self
            .controls
            .iter()
            .map(UnixStream::try_clone)
            .collect::<io::Result<Vec<_>>>()
            .map_err(|err| ProcsError::Start(format!("probing: {err}")))?;
        let (tx, rx) = mpsc::channel();
        for (process, mut control) in std::mem::take(&mut self.controls).into_iter().enumerate() {
            let tx = tx.clone();
            std::thread::spawn(move || loop {
                let last = match read_message(&mut control) {
                    Ok(None) => Heard::Hangup,
                    Ok(Some(bytes)) => match Told::decode(&bytes) {
                        Ok(Told::Standing(standing)) => {
                            if tx.send((process, Said::Standing(standing))).is_err() {
                                return;
                            }
                            continue;
                        }
                        Ok(Told::Report(report)) => Heard::Report(report),
                        Err(error) => Heard::Broken(error),
                    },
                    Err(err) => lost(err),
                };
                let _ = tx.send((process, Said::Last(last)));
                return;
            });
        }
        drop(tx);
        let count = self.children.len();
        let mut heard: Vec<Option<Heard>> = (0..count).map(|_| None).collect();
        let mut killed = vec![false; count];
        let mut deadline: Option<Instant> = None;
        // Probing ends at the first last word: a process reports its tasks done only once
        // every other has said its run is over, and any other ends the run.
        let mut rounds = Some(Rounds::new(count));
        let mut next_probe = Some(Instant::now() + PROBE);
        let mut stalled = None;
        while heard.iter().any(Option::is_none) {
            let next = match deadline.into_iter().chain(next_probe).min() {
                None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                Some(at) => rx.recv_timeout(at.saturating_duration_since(Instant::now())),
            };
            match next {
                Ok((process, Said::Standing(standing))) => {
                    let Some(round) = rounds.as_mut().map(|r| r.answer(process, standing)) else {
                        continue;
                    };
                    match round {
                        Round::Open => {}
                        Round::Over => next_probe = Some(Instant::now() + PROBE),
                        Round::Stalled(waiting) => {
                            self.kill(&heard, &mut killed);
                            stalled = Some(waiting);
                            break;
                        }
                    }
                }
                Ok((process, Said::Last(what))) => {
                    (rounds, next_probe) = (None, None);
                    if !matches!(what, Heard::Report(Report::Done { .. })) {
                        deadline.get_or_insert_with(|| Instant::now() + GRACE);
                    }
                    heard[process] = Some(what);
                }
                Err(RecvTimeoutError::Timeout) => {
                    let now = Instant::now();
                    if deadline.is_some_and(|at| at <= now) {
                        self.kill(&heard, &mut killed);
                        // Their connections close as they end.
                        deadline = None;
                    }
                    if next_probe.is_some_and(|at| at <= now) {
                        // A process that has ended is heard from as it hangs up.
                        for probe in &mut probes {
                            let _ = write_message(probe, &[]);
                        }
                        next_probe = None;
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        let statuses = self
            .children
            .iter_mut()
            .map(Child::wait)
            .collect::<io::Result<Vec<ExitStatus>>>()
            .map_err(|err| ProcsError::Start(format!("reaping: {err}")))?;
        if let Some(waiting) = stalled {
            return Err(ProcsError::Stalled { waiting });
        }
        let heard = heard
            .into_iter()
            .map(|heard| heard.unwrap_or(Heard::Hangup))
            .collect();
        outcome(heard, &killed, &statuses, &self.ids, &self.placement)
    }

    /// Kill each process not yet heard from.
    fn kill(&mut self, heard: &[Option<Heard>], killed: &mut [bool]) {
        for (process, child) in self.children.iter_mut().enumerate() {
            if heard[process].is_none() {
                let _ = child.kill();
                killed[process] = true;
            }
        }
    }
}

impl Drop for Running {
    /// A run dropped unwaited for leaves no process behind.
    fn drop(&mut self) {
        for child in &mut self.children {
            if let Ok(None) = child.try_wait() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

/// How near the root of a failed run what a process said puts it, nearest first.
///
/// A process that died is never another's doing: a closed socket gives an error, not a
/// signal, and the coordinator's own kills rank last. A process's own failure comes next,
/// before a fault it saw on a connection, which its peer's failure can cause: a task finds an
/// edge's other end gone once a link has failed. Last of the failures is a connection that
/// only closed, which is what the other process's end, whatever ended it, looks like.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Blame {
    Died,
    Own,
    Link,
    Closed,
    Killed,
}

impl From<Cause> for Blame {
    fn from(cause: Cause) -> Self {
        match cause {
            Cause::Here => Blame::Own,
            Cause::Link => Blame::Link,
            Cause::Closed => Blame::Closed,
        }
    }
}

/// The run's result from what each process said, or the cause of its failure: the nearest to
/// its root ([`Blame`]), the lowest process of those alike.
fn outcome(
    heard: Vec<Heard>,
    killed: &[bool],
    statuses: &[ExitStatus],
    ids: &[u32],
    placement: &Placement,
) -> Result<ProcsRun, ProcsError> {
    let died = |process: usize| ProcsError::Died {
        process: process as u32,
        status: statuses[process],
    };
    let mut causes: Vec<(Blame, ProcsError)> = Vec::new();
    let mut done = Vec::with_capacity(heard.len());
    for (process, heard) in heard.into_iter().enumerate() {
        let failed = |error: String| ProcsError::Failed {
            process: process as u32,
            error,
        };
        match heard {
            Heard::Report(Report::Done { sinks, measured }) => done.push((sinks, *measured)),
            Heard::Hangup if killed[process] => causes.push((Blame::Killed, died(process))),
            Heard::Hangup => causes.push((Blame::Died, died(process))),
            Heard::Broken(error) => causes.push((Blame::Own, failed(error))),
            Heard::Report(Report::Failed { error, cause }) => {
                causes.push((cause.into(), failed(error)))
            }
        }
    }
    // `min_by_key` keeps the first of equal blame: the lowest process.
    if let Some((_, cause)) = causes.into_iter().min_by_key(|(blame, _)| *blame) {
        return Err(cause);
    }
    let mut sinks: Vec<SinkOutput<Vec<u8>>> = Vec::new();
    let mut processes: Vec<ProcessRun> = Vec::with_capacity(done.len());
    for (outputs, measured) in done {
        sinks.extend(
            outputs
                .into_iter()
                .map(|(task, out)| SinkOutput { task, out }),
        );
        processes.push(measured);
    }
    // In plan order, as `run_native` gives them.
    let order = |task: u32| ids.iter().position(|id| *id == task);
    sinks.sort_by_key(|sink| order(sink.task));
    Ok(ProcsRun {
        sinks,
        placement: placement.clone(),
        processes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_native::NativeError;

    fn quiet(waiting: bool, sent: u64, received: u64) -> Standing {
        Standing::Quiet {
            waiting,
            sent,
            received,
        }
    }

    #[test]
    fn two_rounds_alike_all_quiet_with_nothing_in_flight_are_a_stall() {
        let round = [quiet(false, 3, 2), quiet(true, 2, 3)];
        assert_eq!(stalled(&round, &round), Some(vec![1]));
        let both = [quiet(true, 3, 2), quiet(true, 2, 3)];
        assert_eq!(stalled(&both, &both), Some(vec![0, 1]));
    }

    #[test]
    fn a_busy_process_a_message_in_flight_or_one_moved_between_rounds_is_no_stall() {
        let round = [quiet(false, 3, 2), quiet(true, 2, 3)];
        let busy = [Standing::Busy, quiet(true, 2, 3)];
        assert_eq!(stalled(&busy, &busy), None);
        // Process 0 has sent a message process 1 has yet to take in.
        let flying = [quiet(false, 4, 2), quiet(true, 2, 3)];
        assert_eq!(stalled(&flying, &flying), None);
        // Balanced in each round, but process 1 took one in and sent one in between.
        let moved = [quiet(false, 3, 2), quiet(true, 3, 4)];
        assert_eq!(stalled(&round, &moved), None);
        // Every task is done: the reports are on their way.
        let done = [quiet(false, 3, 2), quiet(false, 2, 3)];
        assert_eq!(stalled(&done, &done), None);
    }

    #[test]
    fn a_round_ends_once_every_process_answers_and_a_stall_takes_two() {
        let mut rounds = Rounds::new(2);
        assert_eq!(rounds.answer(1, quiet(true, 1, 1)), Round::Open);
        assert_eq!(rounds.answer(0, quiet(false, 1, 1)), Round::Over);
        assert_eq!(rounds.answer(0, Standing::Busy), Round::Open);
        assert_eq!(rounds.answer(1, quiet(true, 1, 1)), Round::Over);
        assert_eq!(rounds.answer(0, quiet(false, 1, 1)), Round::Open);
        assert_eq!(rounds.answer(1, quiet(true, 1, 1)), Round::Over);
        assert_eq!(rounds.answer(1, quiet(true, 1, 1)), Round::Open);
        assert_eq!(
            rounds.answer(0, quiet(false, 1, 1)),
            Round::Stalled(vec![1])
        );
    }

    /// Processes that answer each probe quiet, with every message taken in, while process 1's
    /// tasks wait, are killed, and the run fails as stalled rather than waiting on them.
    #[test]
    fn processes_stalled_across_their_links_fail_the_run_rather_than_hang() {
        let (controls, theirs): (Vec<UnixStream>, Vec<UnixStream>) =
            (0..2).map(|_| UnixStream::pair().unwrap()).unzip();
        for (process, mut control) in theirs.into_iter().enumerate() {
            let answer = Told::Standing(quiet(process == 1, 1, 1)).encode();
            std::thread::spawn(move || {
                while let Ok(Some(_)) = read_message(&mut control) {
                    if write_message(&mut control, &answer).is_err() {
                        return;
                    }
                }
            });
        }
        // Stand-ins for the processes, which only the coordinator ends.
        let children = (0..2)
            .map(|_| Command::new("sleep").arg("60").spawn().unwrap())
            .collect();
        let running = Running {
            children,
            controls,
            ids: Vec::new(),
            placement: Placement {
                process: Vec::new(),
                budgets: Vec::new(),
                transport: Vec::new(),
            },
        };
        let started = Instant::now();
        assert_eq!(
            running.wait().err(),
            Some(ProcsError::Stalled { waiting: vec![1] })
        );
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    /// What process `process` says when it ends as `blame`, its error naming it, and whether
    /// the coordinator killed it.
    fn ended(blame: Blame, process: usize) -> (Heard, bool) {
        let failed = |cause| {
            let error = format!("{blame:?} at {process}");
            Heard::Report(Report::Failed { error, cause })
        };
        match blame {
            Blame::Died => (Heard::Hangup, false),
            Blame::Own => (failed(Cause::Here), false),
            Blame::Link => (failed(Cause::Link), false),
            Blame::Closed => (failed(Cause::Closed), false),
            Blame::Killed => (Heard::Hangup, true),
        }
    }

    /// The failure a run whose processes said `heard` reports.
    fn blamed(heard: Vec<(Heard, bool)>) -> ProcsError {
        use std::os::unix::process::ExitStatusExt;
        let (heard, killed): (Vec<Heard>, Vec<bool>) = heard.into_iter().unzip();
        let statuses = vec![ExitStatus::from_raw(libc::SIGKILL); heard.len()];
        let placement = Placement {
            process: vec![],
            budgets: vec![],
            transport: vec![],
        };
        match outcome(heard, &killed, &statuses, &[], &placement) {
            Err(error) => error,
            Ok(_) => panic!("a run with a failure succeeded"),
        }
    }

    fn process_of(error: &ProcsError) -> u32 {
        match error {
            ProcsError::Failed { process, .. } | ProcsError::Died { process, .. } => *process,
            other => panic!("not one process's failure: {other}"),
        }
    }

    #[test]
    fn a_failure_is_blamed_on_the_process_nearest_its_root_whichever_its_number() {
        let order = [
            Blame::Died,
            Blame::Own,
            Blame::Link,
            Blame::Closed,
            Blame::Killed,
        ];
        for (at, &near) in order.iter().enumerate() {
            for &far in &order[at + 1..] {
                for near_at in [0, 1] {
                    let blame = |process| if process == near_at { near } else { far };
                    let heard = (0..2)
                        .map(|process| ended(blame(process), process))
                        .collect();
                    let error = blamed(heard);
                    assert_eq!(process_of(&error), near_at as u32, "{near:?} over {far:?}");
                }
            }
        }
        // Of two alike, the lower process.
        let heard = (0..2).map(|process| ended(Blame::Link, process)).collect();
        assert_eq!(process_of(&blamed(heard)), 0);
    }

    #[test]
    fn a_reset_control_connection_is_its_process_dying_not_its_failure() {
        // Process 1 was killed with a probe unread: Linux resets its connection rather than
        // closing it, and process 0 then finds its link to 1 gone.
        let reset = lost(io::Error::from(io::ErrorKind::ConnectionReset));
        let heard = vec![ended(Blame::Link, 0), (reset, false)];
        match blamed(heard) {
            ProcsError::Died { process, .. } => assert_eq!(process, 1),
            other => panic!("expected process 1's death, got {other}"),
        }
        let broken = lost(io::Error::from(io::ErrorKind::BrokenPipe));
        assert!(matches!(broken, Heard::Broken(_)));
    }

    #[test]
    fn a_connection_that_only_closed_is_not_blamed_over_the_fault_that_closed_it() {
        // Process 0 finished and said bye while its edge from process 1 had not ended. Process
        // 1 failed at that and ended, so process 0 found its connection closed before 1's bye.
        let said = |error: NativeError| (Heard::Report(Report::failed(&error)), false);
        let heard = vec![
            said(NativeError::Closed {
                process: 1,
                error: "closed before its end".into(),
            }),
            said(NativeError::Peer {
                process: 0,
                error: "said bye before edge 3's end".into(),
            }),
        ];
        match blamed(heard) {
            ProcsError::Failed { process, error } => assert_eq!(
                (process, error.as_str()),
                (1, "process 0: said bye before edge 3's end")
            ),
            other => panic!("expected process 1's failure, got {other}"),
        }
    }
}
