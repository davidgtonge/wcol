use super::*;
use wcol_aggregate::{canonical_key_hash, frame, pack, schema, table};
use wcol_data::catalog::{CatalogColumn, PhysicalType};
use wcol_data::error::ErrorClass;
use wcol_data::wcs::{encode_frame, FRAME_END};
use wcol_exec::program::types::AggExpr;
use wcol_exec::tasks::reduce::encode_program;
use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use wcol_exec::transport::port_budget::Slots;
use wcol_http::Method;

/// The INT32 column the reducer groups by.
fn region() -> CatalogColumn {
    CatalogColumn {
        name: "RegionID".into(),
        physical: PhysicalType::Int32,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

/// A reducer of COUNT(*) by [`region`], reading `inputs` scans.
fn program(inputs: u32) -> Vec<u8> {
    encode_program(&HashReducerProgram {
        producer_count: inputs,
        catalog: vec![region()],
        group_by: vec![0],
        aggregates: vec![AggExpr::CountStar],
        skip: 0,
        fetch: None,
        cut: wcol_aggregate::Cut::None,
        ties: Vec::new(),
        having: None,
        spill: (SpillTarget::Bytes(64 << 20), 0),
        emit_aggregates: None,
    })
}

/// A scan edge that carried no groups: its end frame alone.
fn ended() -> Vec<u8> {
    let mut wire = vec![0; 64];
    let len = encode_frame(FRAME_END, 0, &[], &mut wire).unwrap();
    wire.truncate(len);
    wire
}

/// A scan edge that carried `groups` groups of one row each, and its end.
fn scanned(groups: i64) -> Vec<u8> {
    const FRAME_GROUPS: usize = 1_000;
    let schema =
        wcol_exec::tasks::reduce::schema(&[0], &[AggExpr::CountStar], &[region()]).unwrap();
    let packing = schema.packing();
    let mut key = vec![0; schema.max_key_bytes()];
    let mut out = vec![0; wcol_aggregate::stream::MAX_FRAME];
    let mut wire = Vec::new();
    for regions in (0..groups).collect::<Vec<_>>().chunks(FRAME_GROUPS) {
        let (mut key_offsets, mut keys, mut hashes) = (vec![0], Vec::new(), Vec::new());
        for &region in regions {
            let len = schema::put_key(&schema, &[schema::Part::Int(region)], &mut key).unwrap();
            let at = keys.len();
            keys.resize(at + packing.stored_len(&pack::CANONICAL, &key[..len]), 0);
            packing.store(&pack::CANONICAL, &key[..len], &mut keys[at..]);
            key_offsets.push(keys.len() as u32);
            hashes.push(canonical_key_hash(&schema, &key[..len]));
        }
        let batch = table::Batch {
            key_offsets: &key_offsets,
            keys: &keys,
            hashes: &hashes,
            rows: &[1; FRAME_GROUPS][..regions.len()],
            sketches: &[],
        };
        let len = frame::encode(&mut out, &schema, frame::Label::NONE, 0, batch);
        wire.extend_from_slice(&out[..len]);
    }
    wire.extend(ended());
    wire
}

/// `method target` with `body`, answered.
fn call(state: &Arc<State>, method: Method, target: &str, body: &mut dyn Read) -> Reply {
    let target = target.to_string();
    handle(
        state,
        Request {
            method,
            target,
            headers: Vec::new(),
            body,
            is_gone: &|| false,
        },
    )
}

fn code(reply: Reply) -> u16 {
    match reply {
        Reply::Text(code, _) | Reply::Json(code, ..) => code,
        Reply::Stream(_) => 200,
    }
}

/// A reducer started with `inputs` ports.
fn started(inputs: u32) -> Arc<State> {
    let state = Arc::new(State::new());
    let target = format!("/start?inputs={inputs}");
    let reply = call(&state, Method::Post, &target, &mut &program(inputs)[..]);
    assert_eq!(code(reply), 200);
    state
}

fn put(state: &Arc<State>, port: usize, body: &mut dyn Read) -> u16 {
    code(call(state, Method::Put, &format!("/input/{port}"), body))
}

fn absent(state: &Arc<State>, port: usize) -> u16 {
    let target = format!("/absent/{port}");
    code(call(state, Method::Post, &target, &mut io::empty()))
}

/// The reducer's output, read to its end.
fn read_output(state: &Arc<State>) -> io::Result<Vec<u8>> {
    let Reply::Stream(send) = call(state, Method::Get, "/output", &mut io::empty()) else {
        panic!("no output stream");
    };
    let mut out = Vec::new();
    send(&mut out).map(|()| out)
}

fn progress(state: &Arc<State>) -> u64 {
    match call(state, Method::Get, "/progress", &mut io::empty()) {
        Reply::Text(200, passes) => passes.parse().unwrap(),
        _ => panic!("/progress did not answer 200"),
    }
}

#[test]
fn progress_rises_as_the_reducer_works() {
    assert_eq!(progress(&Arc::new(State::new())), 0);
    let state = started(1);
    assert_eq!(put(&state, 0, &mut &ended()[..]), 200);
    read_output(&state).unwrap();
    assert!(progress(&state) > 0);
}

#[test]
fn each_port_takes_one_edge_or_absence() {
    let state = started(2);
    assert_eq!(put(&state, 0, &mut &ended()[..]), 200);
    assert_eq!(put(&state, 0, &mut &b"again"[..]), 409);
    assert_eq!(absent(&state, 0), 409);
    assert_eq!(absent(&state, 1), 200);
    assert_eq!(put(&state, 1, &mut &b"late"[..]), 409);
    assert_eq!(put(&state, 2, &mut &b"none"[..]), 400);
    read_output(&state).unwrap();
    // The output ends only once the status is final.
    let status = status_text(&state);
    assert!(status.starts_with("ok "), "{status}");
}

/// An edge's stream that breaks after its bytes.
struct Broken(Option<&'static [u8]>);

impl Read for Broken {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let Some(bytes) = self.0.take() else {
            return Err(io::ErrorKind::ConnectionReset.into());
        };
        buf[..bytes.len()].copy_from_slice(bytes);
        Ok(bytes.len())
    }
}

#[test]
fn a_broken_edge_fails_the_reducer() {
    let state = started(1);
    assert_eq!(put(&state, 0, &mut Broken(Some(b"half"))), 400);
    // The edge's request answers once the reducer has failed with its cause: had it let the
    // edge's end go first, the reducer could fail on that loss instead.
    let status = status_text(&state);
    let retryable = format!("error {}: ", ErrorClass::Retryable.code());
    assert!(
        status.starts_with(&retryable) && status.contains("scan edge 0 closed before it ended"),
        "{status}"
    );
    // The output ends as any does: a cut one would send the host away before it asks why.
    read_output(&state).unwrap();
}

/// An edge that comes once the reducer has stopped is told so as a failure of the service, not
/// as a conflict of the sender's making: the reducer's status says why it stopped.
#[test]
fn an_edge_to_a_reducer_that_stopped_is_answered_by_its_failures_class() {
    let state = started(2);
    assert_eq!(put(&state, 0, &mut Broken(None)), 400);
    let target = "/absent/1";
    let Reply::Text(code, why) = call(&state, Method::Post, target, &mut io::empty()) else {
        panic!("a stream");
    };
    assert_eq!((code, why.as_str()), (503, "an edge's other end is gone"));
    let codes = [
        (ErrorClass::BadInput, 400),
        (ErrorClass::Refused, 422),
        (ErrorClass::Retryable, 503),
        (ErrorClass::Bug, 500),
    ];
    for (class, code) in codes {
        assert_eq!(failure_code(class), code);
    }
    assert_eq!(stopped().class(), ErrorClass::Retryable);
    assert_eq!(stopped().to_string(), "the reducer stopped");
}

#[test]
fn a_program_the_reducer_cannot_run_is_answered_with_its_class() {
    let state = Arc::new(State::new());
    let reply = call(
        &state,
        Method::Post,
        "/start?inputs=1",
        &mut &b"nonsense"[..],
    );
    // A program that does not decode is a fault of whoever made it, not of its bytes' sender.
    let Reply::Text(500, why) = reply else {
        panic!("a program that does not decode was started");
    };
    assert!(
        why.starts_with(&format!("error {}: ", ErrorClass::Bug.code())),
        "{why}"
    );
    assert_eq!(why, status_text(&state));
}

/// An output reader whose connection is gone.
struct Gone;

impl Write for Gone {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The reducer has more output than its edge's two buffers hold, so it is still waiting for
/// the reader when the reader leaves. With less it may have finished by then, which is no failure.
#[test]
fn an_output_reader_that_leaves_fails_the_reducer() {
    let edge = scanned(20_000);
    let reduced = || {
        let state = started(1);
        assert_eq!(put(&state, 0, &mut &edge[..]), 200);
        state
    };
    let output = read_output(&reduced()).unwrap();
    assert!(output.len() > 2 * Slots::for_ports(1, 1).output);
    let state = reduced();
    let Reply::Stream(send) = call(&state, Method::Get, "/output", &mut io::empty()) else {
        panic!("no output stream");
    };
    assert!(send(&mut Gone).is_err());
    let status = status_text(&state);
    assert!(status.contains("the output's reader closed"), "{status}");
}

#[test]
fn a_second_start_is_refused() {
    let state = started(1);
    let reply = call(
        &state,
        Method::Post,
        "/start?inputs=1",
        &mut &program(1)[..],
    );
    assert_eq!(code(reply), 409);
    assert_eq!(absent(&state, 0), 200);
    read_output(&state).unwrap();
    let too_many = format!("/start?inputs={}", MAX_STREAM_INPUT_PORTS + 1);
    let reply = call(
        &Arc::new(State::new()),
        Method::Post,
        &too_many,
        &mut io::empty(),
    );
    assert_eq!(code(reply), 400);
}

#[test]
fn a_program_past_its_length_is_refused_before_it_is_held() {
    let state = Arc::new(State::new());
    let mut endless = io::repeat(0);
    let reply = call(&state, Method::Post, "/start?inputs=1", &mut endless);
    let refused = format!(
        "error {}: the reducer's program is longer than 16777216 bytes",
        ErrorClass::Refused.code()
    );
    assert_eq!(said(reply), (413, refused));
}

/// What a short answer says: its code and its text.
fn said(reply: Reply) -> (u16, String) {
    match reply {
        Reply::Text(code, text) => (code, text),
        Reply::Json(..) | Reply::Stream(_) => panic!("not a short answer"),
    }
}

/// The host may tell these apart by their codes: they stay as they are.
#[test]
fn a_port_asked_before_any_start_is_no_port() {
    let state = Arc::new(State::new());
    let put = call(&state, Method::Put, "/input/3", &mut &b"early"[..]);
    assert_eq!(said(put), (400, "no input port 3".into()));
    let absent = call(&state, Method::Post, "/absent/3", &mut io::empty());
    assert_eq!(said(absent), (400, "no input port 3".into()));
    assert_eq!(status_text(&state), "idle");
}

#[test]
fn the_output_is_read_once_and_only_of_a_reducer_that_started() {
    let none = || (409, "no reducer output to read".to_string());
    let output = |state: &Arc<State>| call(state, Method::Get, "/output", &mut io::empty());
    assert_eq!(said(output(&Arc::new(State::new()))), none());

    let state = started(1);
    assert_eq!(absent(&state, 0), 200);
    let Reply::Stream(first) = output(&state) else {
        panic!("no output stream");
    };
    assert_eq!(said(output(&state)), none());
    first(&mut Vec::new()).unwrap();
    assert_eq!(said(output(&state)), none());
}

#[test]
fn port_states_round_trip_through_the_atomic() {
    let stat = PortStat::default();
    assert_eq!(stat.get(), PortState::Waiting);
    for state in [
        PortState::Opened,
        PortState::Receiving,
        PortState::Blocked,
        PortState::Ended,
        PortState::Absent,
    ] {
        stat.set(state);
        assert_eq!(stat.get(), state);
    }
}

#[test]
fn a_port_the_replaced_process_still_holds_is_waited_for() {
    let held = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let address = held.local_addr().expect("its address").to_string();
    let before = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        drop(held);
    });
    bind(&address).expect("the port, once it is let go");
    before.join().expect("the holder ends");
}
