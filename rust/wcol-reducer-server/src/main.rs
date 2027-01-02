//! A hash reducer served over HTTP: one reducer per process (one per container). The reducer
//! runs as the native host runs any task, on its threaded executor, alone
//! ([`wcol_host::run_native::alone`]): its scans and its finaliser run elsewhere, so each of its
//! edges crosses to another process, and this server is their transport.
//!
//! - `POST /start?inputs=N`: body is the reducer program; opens the reducer.
//! - `PUT /input/{i}`: a scan edge's stream, read straight into the buffers port `i` gives
//!   back, each published once full; its end ends the port, and a read error fails the reducer,
//!   answered once the status says so.
//! - `POST /absent/{i}`: scan `i` finished without opening this partition.
//! - Each port takes one `PUT /input/{i}` or one `POST /absent/{i}`; a second gets 409.
//! - `GET /output`: the reducer's output stream, written from the buffers it publishes; ends
//!   once the reducer's status is final, also when the reducer failed: only the status says so.
//! - `GET /status`: `running` (with each open port), `ok ...` or `error CLASS: ...`, `CLASS` the
//!   failure's [`ErrorClass::code`](wcol_data::error::ErrorClass::code); the host checks it once
//!   output ends. A `POST /start` that fails answers the same.
//! - `GET /progress`: the reducer's passes so far that made progress, moving data or serving
//!   spill ([`Events::passes`]); the host beats for the reducer while it rises.
//! - `POST /stop`: exit now; the container stops with the process.
//! - `POST /restart`: run this program again in place of this process, for the container's next
//!   reducer. Never answered: the process that took the request is gone, and the new one's
//!   `/status` is `idle`.
//! - `GET /health`: liveness.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod protocol;

use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use protocol::{
    failure_code, route, status_line, take_port, PortState, Refused, Report, Route, StartError,
    Status, MAX_PROGRAM_BYTES,
};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_host::run_native::{
    alone, outside, run_threads, Crossing, Event, Events, Here, Item, NativeError, NativeRun,
    Receiving, Ring, Sending, Threads,
};
use wcol_http::{Connections, Reply, Request};

#[global_allocator]
static ALLOCATOR: dlmalloc::GlobalDlmalloc = dlmalloc::GlobalDlmalloc;

/// One worker runs the reducer and one I/O thread its spill ops: a container has a fraction of
/// a core, and a reducer has one spill op out at a time.
const THREADS: Threads = {
    let mut threads = Threads::new(1);
    threads.io = 1;
    threads.io_places = 1;
    threads
};

/// One for each input port a reducer may have and one for its output, and as many again for the
/// host's `/status` and `/progress` polls and for an edge sent again while its first connection
/// is still closing. An edge may give nothing for as long as its scan takes.
const CONNECTIONS: Connections = Connections {
    most: 2 * (MAX_STREAM_INPUT_PORTS + 1),
    idle: None,
    request: None,
    reply: None,
    left: u64::MAX,
};

/// Less than the object waits for a replaced process (`RESTART_TIMEOUT_MS` in `kept-container.ts`).
const BIND_WAIT: Duration = Duration::from_secs(1);

/// The reducer's task, alone in the process: the index the executor knows it by.
const TASK: usize = 0;

/// The transport's half of one of the reducer's edges, the doorbell the reducer's end rings,
/// and where to tell the executor what moved.
struct Far<H> {
    half: H,
    bell: Receiver<()>,
    events: Events,
}

impl<H> Far<H> {
    fn new(half: H, bell: Receiver<()>, events: &Events) -> Self {
        Self {
            half,
            bell,
            events: events.clone(),
        }
    }
}

#[derive(Default)]
struct Job {
    /// Each input port's half until a request claims it: the claim owns it.
    inputs: Vec<Option<Far<Receiving>>>,
    output: Option<Far<Sending>>,
    ports: Arc<Vec<PortStat>>,
    /// The run's events, for `/progress`.
    events: Option<Events>,
}

/// What one input port has received, for `/status` while the reducer runs.
#[derive(Default)]
struct PortStat {
    bytes: AtomicU64,
    /// A [`PortState`], stored as its code so HTTP threads can update it lock-free.
    state: AtomicU8,
}

impl PortStat {
    fn set(&self, state: PortState) {
        self.state.store(state.code(), Ordering::Relaxed);
    }

    fn get(&self) -> PortState {
        PortState::of(self.state.load(Ordering::Relaxed))
    }

    /// The port's state and the bytes it has received, as `/status` reads them.
    fn read(&self) -> (PortState, u64) {
        (self.get(), self.bytes.load(Ordering::Relaxed))
    }
}

struct State {
    job: Mutex<Job>,
    status: Mutex<Status>,
    /// Notified once the status is final.
    settled: Condvar,
}

impl State {
    fn new() -> Self {
        Self {
            job: Mutex::new(Job::default()),
            status: Mutex::new(Status::Idle),
            settled: Condvar::new(),
        }
    }

    fn status(&self) -> MutexGuard<'_, Status> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn job(&self) -> MutexGuard<'_, Job> {
        self.job.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn settle(&self, status: Status) {
        *self.status() = status;
        self.settled.notify_all();
    }

    /// Wait until the status is final.
    fn settled(&self) {
        let status = self.status();
        let _final = self
            .settled
            .wait_while(status, |status| {
                matches!(status, Status::Idle | Status::Running)
            })
            .unwrap_or_else(PoisonError::into_inner);
    }
}

fn main() {
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let state = Arc::new(State::new());
    let listener = bind(&format!("0.0.0.0:{port}")).expect("bind reducer port");
    wcol_http::serve(&listener, CONNECTIONS, move |request| {
        handle(&state, request)
    });
}

/// Listen on `address`, which the process this one replaced (`restart`) may hold a moment longer.
fn bind(address: &str) -> io::Result<TcpListener> {
    let deadline = Instant::now() + BIND_WAIT;
    loop {
        match TcpListener::bind(address) {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(1));
            }
            bound => return bound,
        }
    }
}

fn handle(state: &Arc<State>, request: Request<'_>) -> Reply {
    route(request.method, &request.target)
        .and_then(|route| answer(state, route, request.body))
        .unwrap_or_else(|refused| text(refused.code(), &refused.to_string()))
}

fn answer(state: &Arc<State>, route: Route, body: &mut dyn Read) -> Result<Reply, Refused> {
    Ok(match route {
        Route::Health => text(200, "ok"),
        Route::Status => text(200, &status_text(state)),
        Route::Progress => {
            let passes = state.job().events.as_ref().map_or(0, Events::passes);
            text(200, &passes.to_string())
        }
        Route::Stop => std::process::exit(0),
        Route::Restart => text(500, &format!("not restarted: {}", restart())),
        Route::Start { inputs } => start(state, inputs, body)?,
        Route::Output => output(state)?,
        Route::Input(port) => claim(state, port)?.input(state, body),
        Route::Absent(port) => claim(state, port)?.absent(),
    })
}

/// Run this program again in place of this process, whatever its reducer is doing: its memory,
/// threads, connections and spill (files with no names) go, and the process id, which the
/// container ends with, stays. Returns only why it could not.
fn restart() -> io::Error {
    match std::env::current_exe() {
        Ok(program) => Command::new(program).exec(),
        Err(error) => error,
    }
}

fn start(state: &Arc<State>, inputs: u32, body: &mut dyn Read) -> Result<Reply, Refused> {
    // Claim the process before reading the program: a second `/start` must not replace
    // the job (and its edges) of a reducer that is already running.
    {
        let mut status = state.status();
        if !matches!(*status, Status::Idle) {
            return Err(Refused::AlreadyStarted);
        }
        *status = Status::Running;
    }
    Ok(match open_job(state, inputs, body) {
        Ok(()) => text(200, "started"),
        Err(error) => {
            let code = error.code();
            state.settle(Status::Failed(error.into()));
            text(code, &status_text(state))
        }
    })
}

/// Prepare the reducer alone, with `inputs` input ports and one output, and run it on its own
/// thread. The budget is unbounded: the planner sized the reducer's table for the container,
/// and every growth is granted.
fn open_job(state: &Arc<State>, inputs: u32, body: &mut dyn Read) -> Result<(), StartError> {
    let mut program = Vec::new();
    let mut within = body.take(MAX_PROGRAM_BYTES + 1);
    within.read_to_end(&mut program).map_err(StartError::Body)?;
    if program.len() as u64 > MAX_PROGRAM_BYTES {
        return Err(StartError::TooLong);
    }
    // One doorbell for each input port, by port, then the output's.
    let (rings, mut bells): (Vec<_>, Vec<_>) = (0..=inputs).map(|_| sync_channel(1)).unzip();
    let ring = |here: Here, port: u32| -> Ring {
        let at = match here {
            Here::Consumer => port,
            Here::Producer => inputs,
        };
        let bell = rings[at as usize].clone();
        Box::new(move || {
            // A full bell has rung already.
            let _ = bell.try_send(());
        })
    };
    let crossing = Crossing { inputs, outputs: 1 };
    let reducer =
        alone(&program, crossing, u64::MAX, THREADS, ring).map_err(StartError::Program)?;
    drop(rings);
    // Each crossing end may wake the reducer until it is released: its end sent or taken.
    let ends = inputs as usize + 1;
    let (events, outside) = outside(ends, 2 * ends);
    let output_bell = bells.pop();
    let output = reducer.outputs.into_iter().zip(output_bell).next();
    *state.job() = Job {
        inputs: reducer
            .inputs
            .into_iter()
            .zip(bells)
            .map(|(half, bell)| Some(Far::new(half, bell, &events)))
            .collect(),
        output: output.map(|(half, bell)| Far::new(half, bell, &events)),
        ports: Arc::new((0..inputs).map(|_| PortStat::default()).collect()),
        events: Some(events),
    };
    let prepared = reducer.prepared;
    let state = Arc::clone(state);
    thread::Builder::new()
        .name("reducer".into())
        .spawn(move || {
            let ran = run_threads(prepared, &[], Some(outside));
            state.settle(match ran {
                Ok(run) => Status::Done(report(&run)),
                Err(e) => Status::Failed(e.into()),
            });
        })
        .map_err(StartError::Thread)?;
    Ok(())
}

/// What the run and the process used, for `/status`.
fn report(run: &NativeRun<io::Sink>) -> Report {
    let usage = wcol_host::usage::usage();
    let run_time: Duration = run.tasks.iter().map(|task| task.run_time).sum();
    Report {
        spilled_bytes: run.spilled_bytes,
        input_bytes: run.tasks.iter().map(|task| task.input_bytes).sum(),
        input_copied: run.pipeline.input_copy_bytes,
        run_ms: run_time.as_millis(),
        cpu_ms: usage.cpu.as_millis(),
        peak_rss_kib: usage.resident_peak / 1024,
    }
}

/// An input port a request has claimed: its half of the edge, and its stat.
struct Claimed {
    port: usize,
    edge: Far<Receiving>,
    ports: Arc<Vec<PortStat>>,
}

/// Claim input port `port` for one request: its edge's stream or its absence. A port is
/// claimed once; a second request for it, a retried edge included, gets 409 rather than
/// being appended to the first or dropped after it.
fn claim(state: &State, port: usize) -> Result<Claimed, Refused> {
    let mut job = state.job();
    let edge = take_port(&mut job.inputs, port)?;
    Ok(Claimed {
        port,
        edge,
        ports: Arc::clone(&job.ports),
    })
}

/// Why a request stopped short of its edge's end.
enum Broken {
    /// Its connection failed, which fails the reducer: a scan's stream ends unended, or the
    /// output's reader is gone.
    Client(io::Error),
    /// The reducer stopped, or refused what the edge sent.
    Reducer(WcolError),
}

impl Claimed {
    fn stat(&self) -> &PortStat {
        &self.ports[self.port]
    }

    /// Stream the edge into the port. A read error fails the reducer: its edge ended unended.
    /// The port's half goes only once the reducer has failed with that cause: let go first,
    /// the reducer could find its other end gone and fail with that before the event arrived.
    fn input(self, state: &State, body: &mut dyn Read) -> Reply {
        self.stat().set(PortState::Opened);
        match self.receive(body) {
            Ok(()) => text(200, "ok"),
            Err(Broken::Client(e)) => {
                let error = format!("scan edge {} closed before it ended: {e}", self.port);
                self.edge
                    .events
                    .send(Event::Fail(NativeError::Closed(error.clone())));
                state.settled();
                text(400, &error)
            }
            Err(Broken::Reducer(e)) => failed(&e),
        }
    }

    /// Read the body into each buffer the port gives back until the buffer is full or the
    /// body ends, and publish it; then publish the end.
    fn receive(&self, body: &mut dyn Read) -> Result<(), Broken> {
        loop {
            let mut buf = self.free().map_err(Broken::Reducer)?;
            self.stat().set(PortState::Receiving);
            let len = fill(body, &mut buf).map_err(Broken::Client)?;
            let ended = len < buf.len();
            if len > 0 {
                self.stat().bytes.fetch_add(len as u64, Ordering::Relaxed);
                self.publish(Item::Published(buf, len))
                    .map_err(Broken::Reducer)?;
            }
            if ended {
                return self.end(Item::End).map_err(Broken::Reducer);
            }
        }
    }

    fn absent(self) -> Reply {
        sent(self.end(Item::Absent))
    }

    /// The buffer the port gave back, once it has.
    fn free(&self) -> WcolResult<Box<[u8]>> {
        loop {
            if let Some(buf) = self.edge.half.free()? {
                return Ok(buf);
            }
            self.stat().set(PortState::Blocked);
            self.edge.bell.recv().map_err(|_| stopped())?;
        }
    }

    fn publish(&self, item: Item) -> WcolResult<()> {
        self.edge.half.publish(item)?;
        self.edge.events.send(Event::Wake(TASK));
        Ok(())
    }

    /// Publish the edge's end: the port can wake the reducer no more.
    fn end(&self, end: Item) -> WcolResult<()> {
        let state = match end {
            Item::Absent => PortState::Absent,
            _ => PortState::Ended,
        };
        self.publish(end)?;
        self.edge.events.send(Event::Release);
        self.stat().set(state);
        Ok(())
    }
}

/// Read `body` into `buf` until it is full or the body ends: the bytes read.
fn fill(body: &mut dyn Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut len = 0;
    while len < buf.len() {
        match body.read(&mut buf[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(len)
}

fn output(state: &Arc<State>) -> Result<Reply, Refused> {
    let edge = state.job().output.take().ok_or(Refused::NoOutput)?;
    let state = Arc::clone(state);
    Ok(Reply::Stream(Box::new(move |out: &mut dyn Write| {
        let sent = send(&edge, out);
        if let Err(Broken::Client(e)) = &sent {
            let why = format!("the output's reader closed before it ended: {e}");
            edge.events.send(Event::Fail(NativeError::Host(why)));
        }
        // The host reads the status once the output ends: it must be final by then.
        state.settled();
        match sent {
            Err(Broken::Client(e)) => Err(e),
            // A reducer that failed ends its output too: the status says why, a cut one nothing.
            Ok(()) | Err(Broken::Reducer(_)) => Ok(()),
        }
    })))
}

/// Write each buffer the reducer publishes as it comes, and give it back, until its end.
fn send(edge: &Far<Sending>, out: &mut dyn Write) -> Result<(), Broken> {
    loop {
        match edge.half.next().map_err(Broken::Reducer)? {
            Some(Item::Published(buf, len)) => {
                out.write_all(&buf[..len]).map_err(Broken::Client)?;
                edge.half.give_back(buf).map_err(Broken::Reducer)?;
                edge.events.send(Event::Wake(TASK));
            }
            Some(Item::End | Item::Absent) => {
                edge.events.send(Event::Release);
                return Ok(());
            }
            None => (edge.bell.recv()).map_err(|_| Broken::Reducer(stopped()))?,
        }
    }
}

/// The reducer's thread is gone with its doorbells: its status says why, and the job may be
/// run again past it.
fn stopped() -> WcolError {
    WcolError::new(ErrorClass::Retryable, "the reducer stopped")
}

fn sent(result: WcolResult<()>) -> Reply {
    result.map_or_else(|e| failed(&e), |()| text(200, "ok"))
}

/// The answer to a request that the reducer's side of its edge cut short.
fn failed(error: &WcolError) -> Reply {
    text(failure_code(error.class()), &error.to_string())
}

fn status_text(state: &State) -> String {
    let status = state.status().clone();
    // Only a running reducer's status reads its ports.
    let ports: Vec<_> = match status {
        Status::Running => state.job().ports.iter().map(PortStat::read).collect(),
        Status::Idle | Status::Done(_) | Status::Failed(_) => Vec::new(),
    };
    status_line(&status, &ports)
}

fn text(code: u16, body: &str) -> Reply {
    Reply::Text(code, body.to_string())
}

#[cfg(test)]
mod tests;
