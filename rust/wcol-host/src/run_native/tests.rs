use std::sync::mpsc::{sync_channel, Receiver, SyncSender};

use wcol_data::{OwnedColumn, OwnedWcolBatch, RowBatchWcsEgress, RowBatchWcsIngress, WcolColumn};
use wcol_exec::program::types::{Rank, Window, WindowFunction};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, TailProgram};
use wcol_exec::tasks::finalise::{
    encode_finalise_program, FinaliseInput, FinaliseProgram, RowsInput,
};

use std::fs::File;
use std::time::Duration;

use wcol_data::catalog;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::stream_pool::{PoolPorts, StreamPoolSession};
use wcol_exec::tasks::reduce::encode_program;
use wcol_exec::tasks::reduce::program::SpillTarget;
use wcol_exec::tasks::scan;
use wcol_exec::tasks::scan::program::scanner::ScannerSettings;
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::RunParts;
use wcol_plan::plan::execution_graph::TaskProgram;

use super::edge::Sent;
use super::measure::Measured;
use super::memory::tests::{budget, reducer};
use super::memory::Floor;
use super::task::Task;
use super::wiring::Sizes;
use super::*;

/// Every slot in these tests, an edge's two buffers among them: a row frame of one value and
/// its stream's end fit, two row frames do not.
pub(super) const SLOT: u32 = 128;

/// A session of a small real program, a row finaliser with no steps: the row frames that
/// arrive on its input port leave on output port 0, then the stream's end.
pub(super) fn passing_rows(output_ports: u32) -> StreamPoolSession {
    rows_session(Vec::new(), output_ports, SLOT as usize)
}

/// A row finaliser of `steps`.
fn rows_program(steps: Vec<CoordinatorStep>) -> Vec<u8> {
    encode_finalise_program(&FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Rows(RowsInput::PLAIN),
        tail: TailProgram::rows(steps),
    })
}

/// A session of a row finaliser of `steps`, its slots of `slot` bytes.
fn rows_session(steps: Vec<CoordinatorStep>, output_ports: u32, slot: usize) -> StreamPoolSession {
    StreamPoolSession::open_graph(
        &rows_program(steps),
        PoolPorts {
            inputs: 1,
            outputs: output_ports,
            slots: Slots {
                input: slot,
                output: slot,
            },
        },
        1,
        RunParts::Any,
    )
    .unwrap()
}

/// A stream of rows, one value each: a frame for each of `values`, its last with the stream's
/// end after it.
pub(super) fn row_stream(values: std::ops::Range<i64>) -> Vec<Vec<u8>> {
    let last = values.end - 1;
    let mut egress = RowBatchWcsEgress::with_frame_bytes(SLOT as usize);
    values
        .map(|value| {
            let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![value], vec![1])])
                .unwrap();
            egress.push_batch(batch).unwrap();
            if value == last {
                egress.push_end().unwrap();
            }
            egress.drain_to_vec().unwrap()
        })
        .collect()
}

/// Write `bytes` into a session's free input slot and commit them.
pub(super) fn feed(session: &mut StreamPoolSession, bytes: &[u8]) {
    assert!(bytes.len() <= session.input_free(0) as usize);
    // SAFETY: a free input slot has `input_free` writable bytes until `input_commit`.
    unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), session.input_ptr(0), bytes.len()) };
    session.input_commit(0, bytes.len() as u32).unwrap();
}

/// Feed a session the last of its stream and end its input: it has read the bytes, and writes
/// them with its own stream's end, in one slot, when it next steps.
pub(super) fn feed_last(session: &mut StreamPoolSession, bytes: &[u8]) {
    feed(session, bytes);
    // An input slot takes its end only once its bytes are read.
    session.step(1);
    session.input_end(0).unwrap();
}

/// The ports of a task of tier 0 with `inputs` inputs and one output, a `sink`'s or an edge's,
/// each of one [`SLOT`].
fn small(inputs: u32, sink: bool) -> TaskPorts {
    TaskPorts {
        sizes: Sizes::new(PoolPorts {
            inputs,
            outputs: 1,
            slots: Slots {
                input: SLOT as usize,
                output: SLOT as usize,
            },
        }),
        sink,
        tier: 0,
    }
}

/// A task that passes its rows on, a `sink` to its writer.
pub(super) fn passing(id: u32, sink: bool) -> Task<Vec<u8>> {
    Task {
        id,
        session: passing_rows(1),
        ports: small(1, sink),
        outs: Outs::default(),
        ins: Vec::new(),
        spill: Spill::default(),
        sink: sink.then(Vec::new),
        measured: Measured::default(),
    }
}

/// A reducer, which no producer sends anything.
pub(super) fn waiting_for_input() -> Task<Vec<u8>> {
    let program = encode_program(&reducer(2, SpillTarget::Bytes(1 << 16)));
    let ports = PoolPorts {
        inputs: 2,
        outputs: 1,
        slots: Slots {
            input: 64 << 10,
            output: 64 << 10,
        },
    };
    let session = StreamPoolSession::open_graph(&program, ports, 1 << 20, RunParts::Any).unwrap();
    Task {
        session,
        ..passing(0, true)
    }
}

/// A passing task whose own input, fed by no edge, held `bytes`, a whole stream, and has
/// ended: it writes them.
fn fed(id: u32, bytes: &[u8]) -> Task<Vec<u8>> {
    let mut task = passing(id, false);
    feed_last(&mut task.session, bytes);
    task
}

/// A stream of one row, whole.
pub(super) fn one_row() -> Vec<u8> {
    row_stream(7..8).concat()
}

/// Task 0 feeding task 1 on one edge, both open already.
fn chain(mut producer: Task<Vec<u8>>, mut consumer: Task<Vec<u8>>) -> Vec<Slot<Vec<u8>>> {
    let (out, into) = edge::edge(0, 0, 1, 0);
    producer.outs = Outs::new(vec![out]);
    consumer.ins.push(into);
    vec![parked(producer), parked(consumer)]
}

/// An open task in its slot, as an executor starts with it: queued.
pub(super) fn parked<W>(task: Task<W>) -> Slot<W> {
    Slot::Parked { task, queued: true }
}

/// An executor running a graph of tasks with no sources and no claims.
type Executes = fn(Vec<Slot<Vec<u8>>>) -> Result<(), NativeError>;

/// Both executors.
fn executors() -> [(&'static str, Executes); 2] {
    [
        ("one thread", |tasks| {
            let going = AtomicBool::new(false);
            single::run(prepared(tasks, Order::Tiers), &[], &going).map(drop)
        }),
        ("threads", |tasks| {
            let going = AtomicBool::new(false);
            threads::run(prepared(tasks, Threads::new(3)), &[], None, &going).map(drop)
        }),
    ]
}

/// `tasks` with no claims, whose growths are all granted, to run on `executor`.
fn prepared<W, E>(tasks: Vec<Slot<W>>, executor: E) -> Prepared<W, E> {
    Prepared {
        waits: None,
        claims: Claims::new(&[]),
        pool: unbounded(tasks.len()),
        tasks,
        executor,
    }
}

/// A pool for `tasks` tasks that grants every growth.
pub(super) fn unbounded(tasks: usize) -> Pool {
    Pool::new(budget(u64::MAX), vec![Floor::default(); tasks]).unwrap()
}

/// A graph that cannot finish fails with what each task waits on, rather than hanging, on
/// either executor.
#[test]
fn a_stalled_graph_fails_with_each_tasks_wait() {
    for (name, run) in executors() {
        // The producer's own input is fed by no edge, so it never ends.
        let tasks = chain(passing(1, false), passing(2, true));
        assert_eq!(
            run(tasks),
            Err(NativeError::Stalled {
                waiting: vec![(1, Wait::Nothing), (2, Wait::Input)]
            }),
            "{name}"
        );

        // The consumer's output goes nowhere: it fills it, and waits.
        let tasks = chain(fed(1, &one_row()), passing(2, false));
        assert_eq!(
            run(tasks),
            Err(NativeError::Stalled {
                waiting: vec![(2, Wait::Output)]
            }),
            "{name}"
        );
    }
}

/// A task waits on an output whose buffers are with its consumer, but not once it has sent the end.
#[test]
fn a_task_waits_on_no_output_that_has_ended() {
    let (mut going, mut done) = (passing(1, false), fed(2, &one_row()));
    feed(&mut going.session, &row_stream(0..2)[0]);
    let mut consumers = Vec::new();
    for (task, sent, wait) in [
        (&mut going, Sent::All, Wait::Output),
        (&mut done, Sent::Ended, Wait::Nothing),
    ] {
        let (mut out, into) = edge::edge(0, 0, 1, 0);
        task.session.step(100);
        out.moves(&mut task.session).unwrap();
        assert_eq!(out.sent, sent);
        task.outs = Outs::new(vec![out]);
        assert_eq!(task.wait(), wait, "{sent:?}");
        consumers.push(into);
    }
}

/// A task whose session has finished while its stream's end is unsent, or its spill op is out, fails
/// the run by name: its end would leave its consumer waiting, or free what the op uses.
#[test]
fn a_task_that_finishes_before_it_is_done_fails_the_run() {
    let mut unsent = fed(1, &one_row());
    // An edge of a port the session does not have, so it never says the port is done.
    let (out, _into) = edge::edge(0, 1, 1, 0);
    unsent.outs = Outs::new(vec![out]);
    let mut spills = passing(1, true);
    feed_last(&mut spills.session, &one_row());
    spills.spill.op = spill::SpillOp::Out;
    for (task, why) in [
        (unsent, "finished with output left to send"),
        (spills, "finished with a spill op out"),
    ] {
        let going = AtomicBool::new(false);
        let ran = single::run(prepared(vec![parked(task)], Order::Tiers), &[], &going);
        let error = WcolError::new(ErrorClass::Bug, why);
        assert_eq!(ran.err(), Some(NativeError::Task { task: 1, error }));
    }
}

/// Every integer in a stream of rows, in order of size: spilled rows come back in another order.
fn integers(stream: &[u8]) -> Vec<i64> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(stream).unwrap();
    ingress.finish_feed().unwrap();
    let mut integers = Vec::new();
    for batch in ingress.take_batches() {
        for column in batch.view_with(&mut Vec::new()).columns {
            let WcolColumn::I64 { values, .. } = column else {
                panic!("a column of integers");
            };
            integers.extend(values.iter());
        }
    }
    integers.sort_unstable();
    integers
}

/// A task that holds 4000 rows, each its own value, until its input has ended, as it has, and
/// then takes `step` over them. It has a floor for their slot alone, so it asks for room.
pub(super) fn holding(id: u32, step: CoordinatorStep) -> Task<Vec<u8>> {
    const WIDE: usize = 64 << 10;
    let column = OwnedColumn::i64(0, (0..4000).collect(), vec![1; 4000]);
    let mut egress = RowBatchWcsEgress::with_frame_bytes(WIDE);
    let batch = OwnedWcolBatch::of_columns(vec![column]).unwrap();
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    let mut task = passing(id, true);
    task.session = rows_session(vec![step], 1, WIDE);
    feed_last(&mut task.session, &egress.drain_to_vec().unwrap());
    task
}

/// A window that numbers the rows of each value: refused room, its task spills them.
pub(super) fn numbering() -> CoordinatorStep {
    CoordinatorStep::Window(vec![Window {
        column: 1,
        function: WindowFunction::Rank {
            rank: Rank::RowNumber,
            at_most: None,
        },
        partition: vec![0],
        order: Vec::new(),
    }])
}

/// A window's task refused room for its rows spills them, reads them back and answers as it does
/// with room for all: on one thread, where each op lands as it is submitted, and on several,
/// where the task goes on while one is out.
#[test]
fn a_task_refused_room_spills_and_answers_alike() {
    let numbered = || vec![parked(holding(1, numbering()))];
    let pool = |room| Pool::new(budget(room), vec![Floor::default()]).unwrap();
    let going = AtomicBool::new(false);
    let on_one = |room| {
        let mut run = prepared(numbered(), Order::Tiers);
        run.pool = pool(room);
        single::run(run, &[], &going).unwrap().0
    };
    let on_two = |room| {
        let mut run = prepared(numbered(), Threads::new(2));
        run.pool = pool(room);
        threads::run(run, &[], None, &going).unwrap().0
    };
    for [held, spilled] in [[on_one(u64::MAX), on_one(0)], [on_two(u64::MAX), on_two(0)]] {
        assert!(held[0].spilled_bytes == 0 && spilled[0].spilled_bytes > 0);
        let [held, spilled] = [&held[0], &spilled[0]].map(|end| end.sink.as_deref().unwrap());
        assert_eq!(integers(held).len(), 2 * 4000, "each row and its number");
        assert!(integers(held) == integers(spilled));
    }
}

/// A task that finishes in the round that sends its last buffer and its stream's end wakes its
/// consumer, which had run first, found nothing and parked.
#[test]
fn a_task_that_finishes_wakes_its_consumer() {
    for (name, run) in executors() {
        let mut producer = fed(1, &one_row());
        producer.ports.tier = 1;
        assert_eq!(run(chain(producer, passing(2, true))), Ok(()), "{name}");
    }
}

/// Task 0, whose program does not decode, feeding task 1 on one edge.
pub(super) fn unopenable() -> Vec<Slot<Vec<u8>>> {
    let (out, into) = edge::edge(0, 0, 1, 0);
    let mut consumer = passing(1, true);
    consumer.ins.push(into);
    let producer = Unopened {
        id: 0,
        program: Program::Encoded(Vec::new()),
        ports: small(0, false),
        outs: Outs::new(vec![out]),
        ins: Vec::new(),
        spill: Spill::default(),
        sink: None,
        table: None,
        told: None,
    };
    let unopened = Slot::Unopened {
        task: producer,
        queued: true,
    };
    vec![unopened, parked(consumer)]
}

/// Task `at` of a graph, not open yet, that writes one row to `sink`: its input's edge holds the
/// row already, from a producer that has ended.
pub(super) fn unopened<W>(id: u32, at: usize, sink: W) -> Slot<W> {
    let (mut out, into) = edge::edge(at, 0, at, 0);
    let mut producer = fed(0, &one_row()).session;
    producer.step(100);
    out.moves(&mut producer).unwrap();
    assert_eq!(out.sent, Sent::Ended);
    let task = Unopened {
        id,
        program: Program::Encoded(rows_program(Vec::new())),
        ports: small(1, true),
        outs: Outs::default(),
        ins: vec![into],
        spill: Spill::default(),
        sink: Some(sink),
        table: None,
        told: None,
    };
    Slot::Unopened { task, queued: true }
}

/// A sink that scans one chunk of source 0, not open yet.
pub(super) fn scanning(id: u32) -> Slot<Vec<u8>> {
    let task = Unopened {
        id,
        program: Program::of(&scan_of_a_chunk(4)),
        ports: TaskPorts::new(0, 0, 0),
        outs: Outs::default(),
        ins: Vec::new(),
        spill: Spill::default(),
        sink: Some(Vec::new()),
        table: None,
        told: None,
    };
    Slot::Unopened { task, queued: true }
}

/// A scan of one integer column's one chunk, at `offset` of its file.
pub(super) fn scan_of_a_chunk(offset: u64) -> TaskProgram {
    let id = catalog::CatalogColumn {
        name: "id".into(),
        physical: catalog::PhysicalType::Int64,
        type_length: 0,
        logical: catalog::Logical::None,
        max_def: 0,
        max_rep: 0,
        null_free: false,
    };
    let chunk = scan::program::ingest::IngestGroupChunk {
        offset,
        codec: 1,
        length: 100,
        uncompressed: std::num::NonZeroU64::new(100),
        encodings: Some(1),
        ..scan::program::ingest::IngestGroupChunk::absent(0)
    };
    let group = scan::program::ingest::IngestGroup {
        source: 0,
        row_group: 0,
        rows: 10,
        chunks: vec![chunk],
        deleted: Default::default(),
        constants: Default::default(),
    };
    TaskProgram::Scan(scan::program::ScanProgram {
        batch_rows: 512,
        catalog: vec![id],
        source: scan::program::ScanSource {
            input: scan::program::ScanInput::Parquet(scan::program::RowGroups {
                groups: vec![group],
                scan: ScannerSettings {
                    page_bytes: 1 << 10,
                    dictionary_bytes: 1 << 10,
                    string_bytes: 1 << 10,
                    window: 1,
                    reads: 1,
                    read_bytes: 1 << 10,
                    gap_bytes: 0,
                },
            }),
            claim_units: Vec::new(),
        },
        computed: Vec::new(),
        filter: Vec::new(),
        output: scan::program::ScanOutput::Rows(scan::program::Rows {
            columns: vec![0],
            keep: scan::program::Keep::All,
            send: scan::program::RowSend::Coordinator,
        }),
    })
}

/// A task that opens in room that others freed has the allocator give the OS back what it keeps
/// of that, and one whose room was always its own does not.
#[cfg(feature = "native")]
#[test]
fn a_task_that_opens_in_freed_room_gives_back_what_was_freed() {
    use libmimalloc_sys::mi_register_deferred_free;
    use std::cell::Cell;
    use std::ffi::{c_ulonglong, c_void};
    thread_local! {
        /// How often mimalloc was made to give back all it can, on this thread.
        static FORCED: Cell<u32> = const { Cell::new(0) };
    }
    unsafe extern "C" fn collects(force: bool, _: c_ulonglong, _: *mut c_void) {
        FORCED.set(FORCED.get() + u32::from(force));
    }
    // SAFETY: any thread may call both, and `collects`, which uses nothing but its own count. It is
    // called only on a thread that has a heap, which one that has allocated nothing has not.
    unsafe {
        libmimalloc_sys::mi_thread_init();
        mi_register_deferred_free(Some(collects), std::ptr::null_mut());
    };
    let Some(Slot::Unopened { mut task, .. }) = unopenable().into_iter().next() else {
        panic!("the producer is not open yet");
    };
    for (room, forced) in [(memory::Room::Reserved, 0), (memory::Room::Freed, 1)] {
        assert!(task.session(room).is_err());
        assert_eq!(FORCED.get(), forced, "{room:?}");
    }
}

/// A task that fails to open stays in its slot with its edge ends until the run has failed,
/// so the run fails with its open, never with its consumer finding the end gone first.
#[test]
fn a_task_that_fails_to_open_fails_the_run_with_its_open_not_its_neighbours() {
    let Some(Slot::Unopened {
        task: mut producer, ..
    }) = unopenable().into_iter().next()
    else {
        panic!("the producer is not open yet");
    };
    // Its open fails and takes nothing of it: an executor puts it back.
    let open = producer.session(memory::Room::Reserved).map(drop);
    assert!(matches!(open, Err(NativeError::Open { task: 0, .. })));
    for (name, run) in executors() {
        // The consumer races the failed open on threads: run it often.
        for _ in 0..50 {
            match run(unopenable()) {
                Err(NativeError::Open { task: 0, .. }) => {}
                other => panic!("{name}: {other:?}"),
            }
        }
    }
}

/// A stall names the tasks that are parked, or wait their turn to open, in plan order, each with
/// what it waits on: one still queued to open, running or ended waits on nothing.
#[test]
fn a_stall_names_the_tasks_that_wait_and_no_other() {
    let mut slots = unopenable();
    assert_eq!(task::waiting(&slots), [(1, Wait::Input)]);
    slots[0].turned_away().unwrap();
    assert_eq!(task::waiting(&slots), [(0, Wait::Room), (1, Wait::Input)]);
    let mut slots = chain(passing(1, false), passing(2, true));
    assert_eq!(
        task::waiting(&slots),
        [(1, Wait::Nothing), (2, Wait::Input)]
    );
    slots[0] = Slot::Running { woken: false };
    assert_eq!(task::waiting(&slots), [(2, Wait::Input)]);
    assert_eq!(task::waiting::<Vec<u8>>(&[]), []);
}

/// A read that lands for a task that has finished waits for nothing: the table gives it back to
/// drop, with those that landed since the task's last pass, and keeps none. Until its pass
/// finishes it, a completion waits for the task.
#[test]
fn a_completion_for_a_finished_task_comes_back_to_drop() {
    let read = |ticket| io::Completion::Read {
        ticket,
        buf: vec![0u8; 8].into_boxed_slice(),
        len: 8,
    };
    let mut table = task::Table::new(
        vec![parked(passing(1, true))],
        None,
        Claims::new(&[]),
        unbounded(1),
    );
    let Ok(Some(table::Started {
        at: 0,
        task: run::Taken::Open(task),
        ..
    })) = table.start(table::ReadyPlace(0))
    else {
        panic!("the one ready task, which is open, starts");
    };
    let is_late = |landed| matches!(landed, Ok(table::Landed::Late(_)));
    assert!(!is_late(table.landed(0, read(1))));
    assert_eq!(table.completions(0).len(), 1);
    assert!(!is_late(table.landed(0, read(2))));
    let Ok((run::Passed::End(task), late)) = table.passed(0, task, run::Ran::Finished) else {
        panic!("a finished task is its worker's to end");
    };
    assert_eq!(late.len(), 1);
    assert!(is_late(table.landed(0, read(3))), "kept while it ends");
    let (freed, end) = task.end().unwrap();
    assert!(table.ended(0, freed, end).is_ok());
    assert!(is_late(table.landed(0, read(4))), "kept once ended");
    assert!(table.completions(0).is_empty());
    table.wake(0);
    assert_eq!((table.unfinished(), table.ready()), (0, &[][..]));
}

/// A file and the same bytes in memory read alike, into a buffer of the read's length, and a
/// read past the end fails as out of range from either: the input is at fault. A file the
/// system cannot read fails as one another attempt may finish.
#[test]
fn a_file_reads_as_its_bytes_in_memory() {
    let bytes: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
    let path = std::env::temp_dir().join(format!("wcol-source-{}.bin", std::process::id()));
    std::fs::write(&path, &bytes).unwrap();
    let file = File::open(&path).unwrap();
    let unreadable = File::options().write(true).open(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    for source in [Source::File(&file), Source::Memory(&bytes)] {
        let mut buf = [0u8; 300];
        let read = source.bytes().unwrap();
        read.read_exact_at(&mut buf, 9_000).unwrap();
        assert_eq!(buf, bytes[9_000..9_300], "{source:?}");
        let past = read.read_exact_at(&mut buf, 9_800).unwrap_err();
        assert!(past.as_str().contains("out of range"), "{source:?}: {past}");
        assert_eq!(past.class(), ErrorClass::BadInput);
    }
    let failed = unreadable.read_exact_at(&mut [0], 0).unwrap_err();
    assert_eq!(failed.class(), ErrorClass::Retryable, "{failed}");
}

/// Task 0 feeding task 1 on an edge that crosses to "another process": each end rings `bell`,
/// and the transport's halves come back for a relay to move.
fn crossing(
    mut producer: Task<Vec<u8>>,
    mut consumer: Task<Vec<u8>>,
    bell: &SyncSender<()>,
) -> (Vec<Slot<Vec<u8>>>, Sending, Receiving) {
    let ring = |bell: SyncSender<()>| -> Ring {
        // A full bell has a ring the relay has not taken yet, which is enough.
        Box::new(move || {
            let _ = bell.try_send(());
        })
    };
    let (out, sending) = edge::sending(0, ring(bell.clone()));
    let (receiving, into) = edge::receiving(0, ring(bell.clone()));
    producer.outs = Outs::new(vec![out]);
    consumer.ins.push(into);
    let tasks = vec![parked(producer), parked(consumer)];
    (tasks, sending, receiving)
}

/// A transport between two processes, in one: move what the producer publishes into the
/// buffers the consumer gives back, waking each, until the stream's end has crossed. Copies,
/// as bytes crossing processes are copied.
fn relay(bell: Receiver<()>, sending: Sending, receiving: Receiving, events: Events) {
    let (mut item, mut free) = (None, None);
    while bell.recv().is_ok() {
        loop {
            item = item.or_else(|| sending.next().unwrap());
            free = free.or_else(|| receiving.free().unwrap());
            match (item.take(), free.take()) {
                (Some(Item::Published(buf, len)), Some(mut into)) => {
                    into[..len].copy_from_slice(&buf[..len]);
                    sending.give_back(buf).unwrap();
                    receiving.publish(Item::Published(into, len)).unwrap();
                    events.send(Event::Wake(0));
                    events.send(Event::Wake(1));
                }
                (Some(end @ (Item::End | Item::Absent)), _) => {
                    receiving.publish(end).unwrap();
                    events.send(Event::Wake(1));
                    events.send(Event::Release);
                    events.send(Event::Release);
                    return;
                }
                (waiting, room) => {
                    (item, free) = (waiting, room);
                    break;
                }
            }
        }
    }
}

/// An edge between two processes carries its stream through a transport outside the executor,
/// which wakes the tasks as it moves their buffers, and the run waits for it, held, rather than
/// stalling.
#[test]
fn a_crossing_edge_carries_its_stream_through_a_transport_outside_the_executor() {
    let bytes = one_row();
    let (bell_tx, bell_rx) = sync_channel(1);
    let (tasks, sending, receiving) = crossing(fed(1, &bytes), passing(2, true), &bell_tx);
    drop(bell_tx);
    let (events, outside) = outside(2, 8);
    let ended = std::thread::scope(|scope| {
        scope.spawn(move || relay(bell_rx, sending, receiving, events));
        let going = AtomicBool::new(false);
        threads::run(prepared(tasks, Threads::new(2)), &[], Some(outside), &going)
    })
    .unwrap();
    let ended: Vec<_> = ended.0.into_iter().map(|end| (end.id, end.sink)).collect();
    assert_eq!(ended, [(1, None), (2, Some(bytes))]);
}

/// While a crossing end is held, a run whose tasks all wait is not stalled: the transport may
/// still wake one. Once each is released it is, with what each task waits on; and a transport
/// that fails fails the run.
#[test]
fn a_run_stalls_only_once_its_crossing_ends_are_released() {
    for fail in [false, true] {
        let (bell, _rings) = sync_channel(1);
        // The transport's halves stay, moving nothing, until the run is over.
        let (tasks, _sending, _receiving) = crossing(fed(1, &one_row()), passing(2, true), &bell);
        let (events, outside) = outside(2, 8);
        let ran = std::thread::scope(|scope| {
            scope.spawn(move || {
                // Hold both ends a while, as a transport would, moving nothing.
                std::thread::sleep(Duration::from_millis(20));
                if fail {
                    events.send(Event::Fail(NativeError::Closed("closed".into())));
                } else {
                    events.send(Event::Release);
                    events.send(Event::Release);
                }
            });
            let going = AtomicBool::new(false);
            threads::run(prepared(tasks, Threads::new(2)), &[], Some(outside), &going)
        });
        let expected = if fail {
            NativeError::Closed("closed".into())
        } else {
            // The producer has sent its stream's end, so it finished.
            NativeError::Stalled {
                waiting: vec![(2, Wait::Input)],
            }
        };
        assert_eq!(ran.err(), Some(expected), "fail: {fail}");
    }
}
