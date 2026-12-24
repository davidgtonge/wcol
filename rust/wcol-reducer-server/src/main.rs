//! A hash reducer served over HTTP: one reducer per process (one per container). The reducer
//! runs as the native host runs any task, on its threaded executor, alone
//! ([`wcol::run_native::alone`]): its scans and its finaliser run elsewhere, so each of its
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
//! - `GET /health`: liveness.

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::mpsc::{sync_channel, Receiver};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;

use wcol::run_native::{
    alone, outside, run_threads, Event, Events, Here, Item, NativeError, NativeRun, Receiving,
    Ring, Sending, Threads,
};
use wcol_data::error::WcolError;
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_http::{Connections, Method, Reply, Request};

#[global_allocator]
static ALLOCATOR: dlmalloc::GlobalDlmalloc = dlmalloc::GlobalDlmalloc;

/// One worker runs the reducer and one I/O thread its spill ops: a container has a fraction of
/// a core, and a reducer has one spill op out at a time.
const THREADS: Threads = Threads {
    workers: 1,
    io: 1,
    io_places: 1,
    io_jitter: None,
};

/// Its one client opens one for each edge and a few more, and an edge may give nothing for as long
/// as its scan takes.
const CONNECTIONS: Connections = Connections {
    most: usize::MAX,
    idle: None,
};

/// The reducer's task, alone in the process: the index the executor knows it by.
const TASK: usize = 0;

#[derive(Clone, Debug)]
enum Status {
    Idle,
    Running,
    Done(String),
    Failed(WcolError),
}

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
    /// A [`PortState`], stored as its discriminant so HTTP threads can update it lock-free.
    state: AtomicU8,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
enum PortState {
    Waiting = 0,
    /// The edge's request has arrived; no bytes yet.
    Opened = 1,
    Receiving = 2,
    /// The port's buffer is published: the reducer has not read it yet.
    Blocked = 3,
    Ended = 4,
    Absent = 5,
}

impl PortStat {
    fn set(&self, state: PortState) {
        self.state.store(state as u8, Ordering::Relaxed);
    }

    fn get(&self) -> PortState {
        match self.state.load(Ordering::Relaxed) {
            0 => PortState::Waiting,
            1 => PortState::Opened,
            2 => PortState::Receiving,
            3 => PortState::Blocked,
            4 => PortState::Ended,
            _ => PortState::Absent,
        }
    }
}

impl PortState {
    /// The `/status` name of a port still open, or `None` once it has finished.
    fn open_name(self) -> Option<&'static str> {
        match self {
            Self::Waiting => Some("waiting"),
            Self::Opened => Some("opened"),
            Self::Receiving => Some("receiving"),
            Self::Blocked => Some("blocked"),
            Self::Ended | Self::Absent => None,
        }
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
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).expect("bind reducer port");
    wcol_http::serve(&listener, CONNECTIONS, move |request| {
        handle(&state, request)
    });
}

fn handle(state: &Arc<State>, request: Request<'_>) -> Reply {
    let url = request.target;
    let path = url.split('?').next().unwrap_or("");
    match (request.method, path) {
        (Method::Get, "/health") => text(200, "ok"),
        (Method::Get, "/status") => text(200, &status_text(state)),
        (Method::Get, "/progress") => {
            let passes = state.job().events.as_ref().map_or(0, Events::passes);
            text(200, &passes.to_string())
        }
        (Method::Post, "/stop") => std::process::exit(0),
        (Method::Post, "/start") => start(state, &url, request.body),
        (Method::Get, "/output") => output(state),
        (Method::Put, route) if route.starts_with("/input/") => claim(state, port_of(route))
            .map_or_else(|refused| refused, |port| port.input(state, request.body)),
        (Method::Post, route) if route.starts_with("/absent/") => {
            claim(state, port_of(route)).map_or_else(|refused| refused, |port| port.absent())
        }
        _ => text(404, "not found"),
    }
}

fn start(state: &Arc<State>, url: &str, body: &mut dyn Read) -> Reply {
    let Some(inputs) = url
        .split_once("inputs=")
        .and_then(|(_, rest)| rest.split('&').next())
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|&n| n as usize <= MAX_STREAM_INPUT_PORTS)
    else {
        return text(
            400,
            &format!("start needs ?inputs=N with N <= {MAX_STREAM_INPUT_PORTS}"),
        );
    };
    // Claim the process before reading the program: a second `/start` must not replace
    // the job (and its edges) of a reducer that is already running.
    {
        let mut status = state.status();
        if !matches!(*status, Status::Idle) {
            return text(409, "reducer already started");
        }
        *status = Status::Running;
    }
    match open_job(state, inputs, body) {
        Ok(()) => text(200, "started"),
        Err((code, error)) => {
            state.settle(Status::Failed(error));
            text(code, &status_text(state))
        }
    }
}

/// Prepare the reducer alone, with `inputs` input ports and one output, and run it on its own
/// thread. The budget is unbounded: the planner sized the reducer's table for the container,
/// and every growth is granted.
fn open_job(state: &Arc<State>, inputs: u32, body: &mut dyn Read) -> Result<(), (u16, WcolError)> {
    let host = |code: u16, why: String| (code, NativeError::Host(why).into());
    let mut program = Vec::new();
    body.read_to_end(&mut program)
        .map_err(|e| host(400, format!("program body: {e}")))?;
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
    let reducer =
        alone(&program, inputs, 1, u64::MAX, THREADS.into(), ring).map_err(|e| (400, e.into()))?;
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
            let ran = run_threads(prepared, &[], THREADS, Some(outside));
            state.settle(match ran {
                Ok(run) => Status::Done(report(&run)),
                Err(e) => Status::Failed(e.into()),
            });
        })
        .map_err(|e| host(500, format!("starting the reducer: {e}")))?;
    Ok(())
}

/// What `/status` says of a run that succeeded.
fn report(run: &NativeRun<io::Sink>) -> String {
    let usage = wcol::usage::usage();
    format!(
        "spilledBytes={} inputBytes={} inputCopied={} stepMs={} cpuMs={} peakRssKiB={}",
        run.spilled_bytes,
        run.task_input_bytes.iter().sum::<u64>(),
        run.pipeline.input_copy_bytes,
        run.step_time
            .iter()
            .sum::<std::time::Duration>()
            .as_millis(),
        usage.cpu.as_millis(),
        usage.resident_peak / 1024,
    )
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
fn claim(state: &State, port: Option<usize>) -> Result<Claimed, Reply> {
    let port = port.ok_or_else(|| text(400, "bad input port"))?;
    let mut job = state.job();
    let edge = job
        .inputs
        .get_mut(port)
        .ok_or_else(|| text(400, &format!("no input port {port}")))?
        .take()
        .ok_or_else(|| text(409, &format!("input port {port} was already claimed")))?;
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
    Reducer(String),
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
            Err(Broken::Reducer(e)) => text(409, &e),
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
    fn free(&self) -> Result<Box<[u8]>, String> {
        loop {
            if let Some(buf) = self.edge.half.free()? {
                return Ok(buf);
            }
            self.stat().set(PortState::Blocked);
            self.edge.bell.recv().map_err(|_| stopped())?;
        }
    }

    fn publish(&self, item: Item) -> Result<(), String> {
        self.edge.half.publish(item)?;
        self.edge.events.send(Event::Wake(TASK));
        Ok(())
    }

    /// Publish the edge's end: the port can wake the reducer no more.
    fn end(&self, end: Item) -> Result<(), String> {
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

fn output(state: &Arc<State>) -> Reply {
    let Some(edge) = state.job().output.take() else {
        return text(409, "no reducer output to read");
    };
    let state = Arc::clone(state);
    Reply::Stream(Box::new(move |out: &mut dyn Write| {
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
    }))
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

fn stopped() -> String {
    "the reducer stopped".into()
}

fn sent(result: Result<(), String>) -> Reply {
    result.map_or_else(|e| text(409, &e), |()| text(200, "ok"))
}

fn port_of(route: &str) -> Option<usize> {
    route.rsplit('/').next().and_then(|n| n.parse().ok())
}

fn status_text(state: &State) -> String {
    let status = state.status().clone();
    match status {
        Status::Idle => "idle".into(),
        Status::Running => {
            let ports = Arc::clone(&state.job().ports);
            // Only the ports still open: `i:state:bytes`.
            ports
                .iter()
                .enumerate()
                .fold("running".into(), |mut out, (i, port)| {
                    if let Some(open) = port.get().open_name() {
                        let _ = write!(out, " {i}:{open}:{}", port.bytes.load(Ordering::Relaxed));
                    }
                    out
                })
        }
        Status::Done(report) => format!("ok {report}"),
        Status::Failed(error) => format!("error {}: {error}", error.class().code()),
    }
}

fn text(code: u16, body: &str) -> Reply {
    Reply::Text(code, body.to_string())
}

#[cfg(test)]
mod tests;
