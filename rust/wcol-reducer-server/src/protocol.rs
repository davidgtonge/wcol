//! What the server decides, with no I/O: which route a request names, why one is refused and
//! with what code, and what `/status` says. `main.rs` reads, asks here, and writes.

use std::fmt::{self, Write as _};
use std::io;

use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_host::run_native::NativeError;

use wcol_http::Method;

/// What a request asks for, its arguments parsed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Route {
    Health,
    Status,
    Progress,
    Stop,
    /// Run the program again in place of this process.
    Restart,
    /// Open the reducer with this many input ports.
    Start {
        inputs: u32,
    },
    Output,
    /// A scan edge's stream for this port.
    Input(usize),
    /// This port's scan finished without opening the partition.
    Absent(usize),
}

/// Why a request gets a short answer and nothing happens: each is a status code and its text.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Refused {
    NotFound,
    /// `/start` without a count of inputs the ports can carry.
    BadStart,
    /// An `/input/` or `/absent/` whose port is no number.
    BadPort,
    /// The reducer has no such port, or has not started.
    NoPort(usize),
    PortClaimed(usize),
    AlreadyStarted,
    /// No reducer has started, or its output is being read already.
    NoOutput,
}

impl Refused {
    pub fn code(self) -> u16 {
        match self {
            Self::NotFound => 404,
            Self::BadStart | Self::BadPort | Self::NoPort(_) => 400,
            Self::PortClaimed(_) | Self::AlreadyStarted | Self::NoOutput => 409,
        }
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("not found"),
            Self::BadStart => write!(
                f,
                "start needs ?inputs=N with N <= {MAX_STREAM_INPUT_PORTS}"
            ),
            Self::BadPort => f.write_str("bad input port"),
            Self::NoPort(port) => write!(f, "no input port {port}"),
            Self::PortClaimed(port) => write!(f, "input port {port} was already claimed"),
            Self::AlreadyStarted => f.write_str("reducer already started"),
            Self::NoOutput => f.write_str("no reducer output to read"),
        }
    }
}

/// The route `method target` names; `target` is the path and query as sent.
pub fn route(method: Method, target: &str) -> Result<Route, Refused> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match (method, path) {
        (Method::Get, "/health") => Ok(Route::Health),
        (Method::Get, "/status") => Ok(Route::Status),
        (Method::Get, "/progress") => Ok(Route::Progress),
        (Method::Post, "/stop") => Ok(Route::Stop),
        (Method::Post, "/restart") => Ok(Route::Restart),
        (Method::Post, "/start") => start_inputs(query)
            .map(|inputs| Route::Start { inputs })
            .ok_or(Refused::BadStart),
        (Method::Get, "/output") => Ok(Route::Output),
        (Method::Put, path) if path.starts_with("/input/") => {
            port_of(path).map(Route::Input).ok_or(Refused::BadPort)
        }
        (Method::Post, path) if path.starts_with("/absent/") => {
            port_of(path).map(Route::Absent).ok_or(Refused::BadPort)
        }
        _ => Err(Refused::NotFound),
    }
}

/// `N` of a `/start` query's first parameter named `inputs`, if it is a count of ports a task
/// can have. A parameter whose name or value only contains `inputs=` is not that one.
fn start_inputs(query: &str) -> Option<u32> {
    query
        .split('&')
        .find_map(|parameter| parameter.strip_prefix("inputs="))
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|&n| n as usize <= MAX_STREAM_INPUT_PORTS)
}

fn port_of(path: &str) -> Option<usize> {
    path.rsplit('/').next().and_then(|n| n.parse().ok())
}

/// The status code of a request the reducer's side failed, an edge it cut short or a program
/// it did not start, by what the failure means for the job: the sender's bytes were wrong (400),
/// the reducer does not take them (422), it stopped or its end is gone (503), or the host broke
/// a rule of its own (500).
pub fn failure_code(class: ErrorClass) -> u16 {
    match class {
        ErrorClass::BadInput => 400,
        ErrorClass::Refused => 422,
        ErrorClass::Retryable => 503,
        ErrorClass::Bug => 500,
    }
}

/// Take port `port` out of `ports`, each there until a request claims it: a port is claimed
/// once.
pub fn take_port<T>(ports: &mut [Option<T>], port: usize) -> Result<T, Refused> {
    ports
        .get_mut(port)
        .ok_or(Refused::NoPort(port))?
        .take()
        .ok_or(Refused::PortClaimed(port))
}

/// The most bytes of a reducer's program: `/start` holds its body whole. A program is its
/// query's columns and aggregates, a few kilobytes; this is far past any, and far short of what
/// a container has.
pub const MAX_PROGRAM_BYTES: u64 = 16 << 20;

/// Why `/start` claimed the process and then opened no reducer.
#[derive(Debug)]
pub enum StartError {
    /// The program's body did not arrive whole.
    Body(io::Error),
    /// The program is longer than [`MAX_PROGRAM_BYTES`].
    TooLong,
    /// The program is not one the reducer can run.
    Program(NativeError),
    /// The reducer's thread did not start.
    Thread(io::Error),
}

impl StartError {
    /// A body that did not arrive is the request's fault, 400, or 413 for its length; a thread
    /// that did not start the host's, 500; a program's failure is whatever its class says, as an
    /// edge's is ([`failure_code`]).
    pub fn code(&self) -> u16 {
        match self {
            Self::Body(_) => 400,
            Self::TooLong => 413,
            Self::Program(error) => failure_code(error.class()),
            Self::Thread(_) => 500,
        }
    }
}

impl From<StartError> for WcolError {
    fn from(error: StartError) -> Self {
        match error {
            StartError::Body(e) => NativeError::Host(format!("program body: {e}")).into(),
            StartError::TooLong => {
                let why = format!("the reducer's program is longer than {MAX_PROGRAM_BYTES} bytes");
                WcolError::new(ErrorClass::Refused, why)
            }
            StartError::Program(e) => e.into(),
            StartError::Thread(e) => NativeError::Host(format!("starting the reducer: {e}")).into(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Status {
    Idle,
    Running,
    Done(Report),
    Failed(WcolError),
}

/// What `/status` says of a run that succeeded.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Report {
    pub spilled_bytes: u64,
    pub input_bytes: u64,
    pub input_copied: u64,
    /// In the reducer's passes, its steps and its edges' buffer moves.
    pub run_ms: u128,
    pub cpu_ms: u128,
    pub peak_rss_kib: u64,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "spilledBytes={} inputBytes={} inputCopied={} runMs={} cpuMs={} peakRssKiB={}",
            self.spilled_bytes,
            self.input_bytes,
            self.input_copied,
            self.run_ms,
            self.cpu_ms,
            self.peak_rss_kib,
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum PortState {
    Waiting = 0,
    /// The edge's request has arrived; no bytes yet.
    Opened = 1,
    Receiving = 2,
    /// The port's buffer is published: the reducer has not read it yet.
    Blocked = 3,
    Ended = 4,
    Absent = 5,
}

impl PortState {
    /// What an atomic holds of it: [`PortState::of`] reads it back.
    pub fn code(self) -> u8 {
        self as u8
    }

    /// The state `code` is of. Any other number is one no state wrote, which is a bug, not a
    /// state.
    pub fn of(code: u8) -> Self {
        match code {
            0 => Self::Waiting,
            1 => Self::Opened,
            2 => Self::Receiving,
            3 => Self::Blocked,
            4 => Self::Ended,
            5 => Self::Absent,
            _ => unreachable!("{code} is no port state"),
        }
    }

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

/// What `/status` answers: `ports` is each input port's state and the bytes it has received,
/// by port, which only a running reducer's status reads.
pub fn status_line(status: &Status, ports: &[(PortState, u64)]) -> String {
    match status {
        Status::Idle => "idle".into(),
        // Only the ports still open: `i:state:bytes`.
        Status::Running => {
            ports
                .iter()
                .enumerate()
                .fold("running".into(), |mut out, (i, (state, bytes))| {
                    if let Some(open) = state.open_name() {
                        let _ = write!(out, " {i}:{open}:{bytes}");
                    }
                    out
                })
        }
        Status::Done(report) => format!("ok {report}"),
        Status::Failed(error) => format!("error {}: {error}", error.class().code()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::error::ErrorClass;

    #[test]
    fn each_route_is_named_by_its_method_and_path() {
        assert_eq!(route(Method::Get, "/health"), Ok(Route::Health));
        assert_eq!(route(Method::Get, "/status"), Ok(Route::Status));
        assert_eq!(route(Method::Get, "/progress?since=3"), Ok(Route::Progress));
        assert_eq!(route(Method::Post, "/stop"), Ok(Route::Stop));
        assert_eq!(route(Method::Post, "/restart"), Ok(Route::Restart));
        assert_eq!(route(Method::Get, "/output"), Ok(Route::Output));
        assert_eq!(route(Method::Put, "/input/7"), Ok(Route::Input(7)));
        assert_eq!(route(Method::Post, "/absent/0"), Ok(Route::Absent(0)));
        assert_eq!(
            route(Method::Post, "/start?inputs=33"),
            Ok(Route::Start { inputs: 33 })
        );
    }

    #[test]
    fn a_route_asked_with_another_method_is_not_found() {
        for (method, target) in [
            (Method::Post, "/health"),
            (Method::Get, "/stop"),
            (Method::Get, "/start?inputs=1"),
            (Method::Post, "/input/0"),
            (Method::Put, "/absent/0"),
            (Method::Other, "/output"),
            (Method::Get, "/"),
        ] {
            assert_eq!(route(method, target), Err(Refused::NotFound), "{target}");
        }
    }

    #[test]
    fn a_start_needs_a_count_of_inputs_the_ports_can_carry() {
        let start = |target: &str| route(Method::Post, target);
        assert_eq!(start("/start?inputs=0"), Ok(Route::Start { inputs: 0 }));
        assert_eq!(
            start("/start?attempt=2&inputs=4&x=1"),
            Ok(Route::Start { inputs: 4 })
        );
        let most = format!("/start?inputs={MAX_STREAM_INPUT_PORTS}");
        assert!(start(&most).is_ok());
        let too_many = format!("/start?inputs={}", MAX_STREAM_INPUT_PORTS + 1);
        for target in ["/start", "/start?inputs=", "/start?inputs=two", &too_many] {
            assert_eq!(start(target), Err(Refused::BadStart), "{target}");
        }
    }

    #[test]
    fn only_a_parameter_named_inputs_is_the_count() {
        let start = |target: &str| route(Method::Post, target);
        for target in [
            "/start?xinputs=3",
            "/start?x=inputs=3",
            "/start?attempt=2&my_inputs=3",
            "/start?inputs",
            "/start?Inputs=3",
        ] {
            assert_eq!(start(target), Err(Refused::BadStart), "{target}");
        }
        // The one named so is read, whatever another's value says.
        assert_eq!(
            start("/start?x=inputs=9&inputs=3"),
            Ok(Route::Start { inputs: 3 })
        );
        assert_eq!(
            route(Method::Post, "/start/inputs=3"),
            Err(Refused::NotFound)
        );
    }

    #[test]
    fn each_port_state_is_read_back_from_its_code() {
        let states = [
            PortState::Waiting,
            PortState::Opened,
            PortState::Receiving,
            PortState::Blocked,
            PortState::Ended,
            PortState::Absent,
        ];
        for (code, state) in states.into_iter().enumerate() {
            assert_eq!(state.code(), code as u8);
            assert_eq!(PortState::of(state.code()), state);
        }
    }

    #[test]
    #[should_panic(expected = "6 is no port state")]
    fn a_code_no_state_wrote_is_a_bug() {
        PortState::of(6);
    }

    #[test]
    fn a_port_that_is_no_number_is_a_bad_port() {
        assert_eq!(route(Method::Put, "/input/"), Err(Refused::BadPort));
        assert_eq!(route(Method::Put, "/input/-1"), Err(Refused::BadPort));
        assert_eq!(route(Method::Post, "/absent/x"), Err(Refused::BadPort));
    }

    #[test]
    fn a_port_is_taken_once() {
        let mut ports = [Some('a'), Some('b')];
        assert_eq!(take_port(&mut ports, 1), Ok('b'));
        assert_eq!(take_port(&mut ports, 1), Err(Refused::PortClaimed(1)));
        assert_eq!(take_port(&mut ports, 2), Err(Refused::NoPort(2)));
        assert_eq!(ports, [Some('a'), None]);
    }

    #[test]
    fn each_refusal_has_its_code_and_text() {
        let said = |refused: Refused| (refused.code(), refused.to_string());
        assert_eq!(said(Refused::NotFound), (404, "not found".into()));
        assert_eq!(
            said(Refused::BadStart),
            (
                400,
                format!("start needs ?inputs=N with N <= {MAX_STREAM_INPUT_PORTS}")
            )
        );
        assert_eq!(said(Refused::BadPort), (400, "bad input port".into()));
        assert_eq!(said(Refused::NoPort(3)), (400, "no input port 3".into()));
        assert_eq!(
            said(Refused::PortClaimed(3)),
            (409, "input port 3 was already claimed".into())
        );
        assert_eq!(
            said(Refused::AlreadyStarted),
            (409, "reducer already started".into())
        );
        assert_eq!(
            said(Refused::NoOutput),
            (409, "no reducer output to read".into())
        );
    }

    #[test]
    fn a_start_that_fails_keeps_its_cause_and_whose_fault_it_was() {
        let reset = || io::Error::from(io::ErrorKind::ConnectionReset);
        let body = StartError::Body(reset());
        assert_eq!(body.code(), 400);
        let error = WcolError::from(body);
        assert_eq!(
            error.to_string(),
            WcolError::from(NativeError::Host(format!("program body: {}", reset()))).to_string()
        );

        let program = StartError::Program(NativeError::Graph("no program".into()));
        assert_eq!(program.code(), 500);
        let error = WcolError::from(program);
        assert_eq!(error.class(), ErrorClass::Bug);
        assert_eq!(error.to_string(), "graph: no program");
        // A program's failure is answered by its class, whichever part of starting met it.
        let of_class = |class| NativeError::Open {
            task: 0,
            error: WcolError::new(class, "why"),
        };
        let over = NativeError::OverBudget {
            floors: 2,
            budget: 1,
        };
        let programs = [
            (of_class(ErrorClass::BadInput), ErrorClass::BadInput, 400),
            (over, ErrorClass::Refused, 422),
            (
                NativeError::Host("no disk".into()),
                ErrorClass::Retryable,
                503,
            ),
            (of_class(ErrorClass::Bug), ErrorClass::Bug, 500),
        ];
        for (program, class, code) in programs {
            let text = program.to_string();
            let program = StartError::Program(program);
            assert_eq!(program.code(), code, "{text}");
            let error = WcolError::from(program);
            assert_eq!((error.class(), error.to_string()), (class, text));
        }

        assert_eq!(StartError::TooLong.code(), 413);
        let error = WcolError::from(StartError::TooLong);
        assert_eq!(error.class(), ErrorClass::Refused);
        assert_eq!(
            error.to_string(),
            "the reducer's program is longer than 16777216 bytes"
        );

        let thread = StartError::Thread(reset());
        assert_eq!(thread.code(), 500);
        let error = WcolError::from(thread).to_string();
        assert!(error.contains("starting the reducer: "), "{error}");
    }

    #[test]
    fn status_names_only_the_ports_still_open() {
        let ports = [
            (PortState::Waiting, 0),
            (PortState::Ended, 900),
            (PortState::Receiving, 4096),
            (PortState::Absent, 0),
            (PortState::Blocked, 65536),
            (PortState::Opened, 0),
        ];
        assert_eq!(
            status_line(&Status::Running, &ports),
            "running 0:waiting:0 2:receiving:4096 4:blocked:65536 5:opened:0"
        );
        assert_eq!(status_line(&Status::Running, &[]), "running");
        assert_eq!(status_line(&Status::Idle, &ports), "idle");
    }

    #[test]
    fn a_final_status_is_ok_with_its_report_or_error_with_its_class() {
        let report = Report {
            spilled_bytes: 1,
            input_bytes: 2,
            input_copied: 3,
            run_ms: 4,
            cpu_ms: 5,
            peak_rss_kib: 6,
        };
        assert_eq!(
            status_line(&Status::Done(report), &[]),
            "ok spilledBytes=1 inputBytes=2 inputCopied=3 runMs=4 cpuMs=5 peakRssKiB=6"
        );
        let failed = Status::Failed(NativeError::Closed("scan edge 0 closed".into()).into());
        assert_eq!(
            status_line(&failed, &[]),
            format!(
                "error {}: {}",
                ErrorClass::Retryable.code(),
                NativeError::Closed("scan edge 0 closed".into())
            )
        );
    }
}
