use super::driver::Driver;
use super::reading::{self, HostReader, Reading};
use super::*;
use crate::tasks::finalise::{FinaliseInput, FinaliseProgram, FinaliseTask};
use crate::tasks::output::Written;
use crate::tasks::scan::task::Action as TaskAction;
use crate::transport::ports::{OutPort, Wrote};

/// Every slot in these tests: a row frame of one value fits, two do not.
const SLOT: u32 = 128;

fn ports(inputs: u32, outputs: u32) -> PoolPorts {
    let slots = Slots {
        input: SLOT as usize,
        output: SLOT as usize,
    };
    PoolPorts {
        inputs,
        outputs,
        slots,
    }
}

/// A session of a small real program, a row finaliser with no steps: the row frames that
/// arrive on its input ports leave on output port 0, then the stream's end.
fn passing_rows(input_ports: u32, output_ports: u32) -> WcolResult<StreamPoolSession> {
    let program = FinaliseProgram {
        producer_count: input_ports,
        input: FinaliseInput::Rows,
        catalog: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        computed: Vec::new(),
        steps: Vec::new(),
    };
    let task = FinaliseTask::open(&program, input_ports, 1, SLOT as usize, RunParts::Any)?;
    let driver = Driver::Finalise(Box::new(task));
    StreamPoolSession::open(ports(input_ports, output_ports), driver)
}

/// A JSON tail whose cap falls on a batch's last row learns it has truncated only from the
/// next batch's first row, which prints nothing: a write left with only that batch sends
/// no bytes, and is no frame too large for its slot.
#[cfg(feature = "coordinator")]
#[test]
fn a_tail_left_with_rows_past_its_cap_writes_nothing_and_goes_on() {
    use super::finalise::write_tail;
    use crate::tasks::row_sink::RowSink;
    let batch = |keys: Vec<i64>| {
        let mut batch = wcol_data::OwnedWcolBatch::empty();
        batch.push_i64_column(0, keys.clone(), vec![1; keys.len()]);
        batch.set_row_count(keys.len()).unwrap();
        batch
    };
    let column = crate::program::result_columns::ResultColumn {
        name: "k".into(),
        column: 0,
        print: crate::program::result_columns::Print::Plain,
    };
    let mut sink = RowSink::json(vec![column], 2);
    sink.push(batch(vec![1, 2])).unwrap();
    let mut out = OutPort::new(1024);
    while sink.pending_port().is_some() {
        let wrote = write_tail(&mut out, &mut sink);
        assert!(matches!(wrote, Ok(true)));
    }
    let rows = std::str::from_utf8(out.written()).unwrap();
    assert!(rows.ends_with("[2]"), "{rows}");
    sink.push(batch(vec![3])).unwrap();
    let mut out = OutPort::new(1024);
    assert!(matches!(write_tail(&mut out, &mut sink), Ok(true)));
    assert_eq!((out.written().len(), sink.pending_port()), (0, None));
    sink.end().unwrap();
    assert!(matches!(write_tail(&mut out, &mut sink), Ok(true)));
    let close = std::str::from_utf8(out.written()).unwrap();
    assert!(close.ends_with(",\"truncated\":true}"), "{close}");
}

/// A task that makes `writes` to port 0, then waits.
struct Writes(Vec<Written>);

impl HostReader for Writes {
    fn step(&mut self) -> WcolResult<TaskAction> {
        Ok(match self.0.is_empty() {
            true => TaskAction::Wait,
            false => TaskAction::Write { port: 0 },
        })
    }

    fn write(&mut self, _port: u32, _out: &mut [u8]) -> WcolResult<Written> {
        Ok(self.0.remove(0))
    }

    fn complete_read(&mut self, _ticket: u32, _bytes: Vec<u8>) -> WcolResult<()> {
        Err(String::from("no reads").into())
    }
}

/// A slot whose last write held rows in a frame left open in it goes nowhere, even with a
/// frame before it, until the open frame closes.
#[test]
fn a_slot_holding_an_open_frame_is_not_published() {
    let mut outputs = [OutPort::new(64)];
    let (mut error, mut touched) = (None, 0);
    let mut reading = Reading::new(Writes(vec![Written::Bytes(10), Written::Held]));
    let work = reading::step_ports(&mut outputs, &mut error, &mut reading, 100, &mut touched);
    assert_eq!(
        (work, touched, outputs[0].written().len()),
        (2, 0, 10),
        "held"
    );
    reading.task.0.push(Written::Bytes(20));
    reading::step_ports(&mut outputs, &mut error, &mut reading, 100, &mut touched);
    assert_eq!(
        (touched, outputs[0].written().len()),
        (1, 30),
        "closed, so published"
    );
    assert!(error.is_none());
}

#[test]
fn output_slot_pool_matches_logical_ports() {
    let one = passing_rows(1, 1).unwrap();
    assert_eq!(one.outputs.len(), 1);
    assert_eq!(one.outputs[0].cap(), SLOT as usize);
    let many = passing_rows(1, 128).unwrap();
    assert_eq!(many.outputs.len(), 128);
    assert!(many.outputs.iter().all(|port| port.cap() == SLOT as usize));
    assert!(passing_rows(1, 129).is_err());
    assert!(passing_rows(1, 0).unwrap().outputs.is_empty());
}

/// An output slot of no bytes would park its task for ever, so the pool does not open.
#[test]
fn a_pool_whose_output_slots_hold_no_bytes_does_not_open() {
    let no_bytes = PoolPorts {
        slots: Slots {
            input: SLOT as usize,
            output: 0,
        },
        ..ports(1, 1)
    };
    let error = no_bytes.validate().unwrap_err();
    assert_eq!(error.class(), wcol_data::error::ErrorClass::Bug);
    assert_eq!(error.to_string(), "stream pool output slots hold no bytes");
    // With no output ports there is no slot to size.
    let no_outputs = PoolPorts {
        outputs: 0,
        ..no_bytes
    };
    assert!(no_outputs.validate().is_ok());
}

fn changed(s: &mut StreamPoolSession) -> Vec<u32> {
    std::iter::from_fn(|| s.changed_output()).collect()
}

/// A host moves only the ports with news: each port once it is published, and every port
/// once the task has finished, for its end.
#[test]
fn a_host_is_told_only_the_ports_with_news() {
    let mut s = passing_rows(1, 4).unwrap();
    s.step(10);
    assert_eq!(changed(&mut s), [], "nothing written");
    // As a scan's step leaves its ports: two it would write, and bytes in one.
    let wrote = s.outputs[2].write(|_| Ok::<_, WcolError>(Some(1)));
    assert_eq!(wrote.unwrap(), Wrote::Moved);
    s.publish(0b0110);
    assert_eq!(changed(&mut s), [2]);
    assert_eq!(changed(&mut s), [], "told once");
    s.output_release(2).unwrap();
    s.input_end(0).unwrap();
    assert_ne!(s.step(10) & STEP_FINISHED, 0);
    assert_eq!(changed(&mut s), [0, 1, 2, 3], "every port's end");
    assert_eq!(s.output_done(0), 0, "its stream's last frame is unread");
    s.output_release(0).unwrap();
    assert!((0..4).all(|port| s.output_done(port) == 1));
    assert_eq!(changed(&mut s), [], "each end told once");
}

/// The calls a native host moves an edge's buffers with.
#[cfg(feature = "native")]
mod moved_buffers {
    use super::*;
    use crate::tasks::page_copy::program::{CopiedChunk, CopiedRowGroup, PageCopyProgram};
    use crate::tasks::page_copy::PageCopy;
    use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress};

    /// The first `N` frames of a stream of rows, one value each: `0`, `1` and on.
    fn row_frames<const N: usize>() -> [Vec<u8>; N] {
        let mut egress = RowBatchWcsEgress::with_frame_bytes(SLOT as usize);
        std::array::from_fn(|value| {
            let mut batch = OwnedWcolBatch::empty();
            batch.push_i64_column(0, vec![value as i64], vec![1]);
            batch.set_row_count(1).unwrap();
            egress.push_batch(batch).unwrap();
            egress.drain_to_vec().unwrap()
        })
    }

    /// Write `bytes` into `port`'s free slot and commit them, as the Workers host does.
    fn commit(s: &mut StreamPoolSession, port: u32, bytes: &[u8]) {
        let Some(buf) = s.inputs[port as usize].free_mut() else {
            panic!("input port {port} is not free");
        };
        buf[..bytes.len()].copy_from_slice(bytes);
        s.input_commit(port, bytes.len() as u32).unwrap();
    }

    /// A native host gives a port a buffer only once its task would write there. The task
    /// is a page copy: it writes the file's magic, then waits for the read it asks for.
    #[test]
    fn a_port_without_a_buffer_has_news_once_its_task_would_write_there() {
        let page = [7; 60];
        let copy = PageCopy::open(&PageCopyProgram {
            inputs: 1,
            columns: vec![crate::testutil::catalog().swap_remove(0)],
            codec: wcol_parquet::codec::Codec::Uncompressed,
            row_groups: vec![CopiedRowGroup {
                input: 0,
                rows: 4,
                chunks: vec![CopiedChunk {
                    start: 4,
                    dictionary: 0,
                    compressed: page.len() as u64,
                    uncompressed: page.len() as u64,
                }],
            }],
        });
        let driver = Driver::PageCopy(Reading::new(copy.unwrap()));
        let mut s = StreamPoolSession::open(ports(0, 1), driver).unwrap();
        s.step(10);
        assert_eq!(changed(&mut s), [0]);
        let (buf, _) = s.output_take(0).unwrap();
        let ticket = s.read_at().unwrap().ticket;
        s.take_read_at();
        s.step(10);
        assert_eq!(changed(&mut s), [], "nothing to write");
        s.complete_read_at(ticket, page.to_vec()).unwrap();
        s.step(10);
        assert_eq!(changed(&mut s), [0], "its task waits for a buffer");
        s.output_give(0, buf).unwrap();
        s.step(1);
        assert_eq!(changed(&mut s), [0]);
        assert_eq!(s.output(0), page);
    }

    /// An edge's two buffers go round Free → Writing → Published → Reading → Free between
    /// two sessions through the four native calls, and are never in two places.
    #[test]
    fn edge_buffers_move_between_sessions_without_a_copy() {
        let mut producer = passing_rows(1, 1).unwrap();
        let mut consumer = passing_rows(1, 1).unwrap();
        // The consumer's own slot starts on the edge's free queue.
        let mut free = vec![consumer.input_take(0).unwrap()];
        assert!(
            consumer.input_take(0).is_none(),
            "the port holds no buffer now"
        );
        for pair in row_frames::<8>().chunks(2) {
            commit(&mut producer, 0, &pair[0]);
            producer.step(10);
            let (buf, len) = producer.output_take(0).unwrap();
            let at = buf.as_ptr();
            assert!(producer.output_take(0).is_none(), "taken once");
            // Nothing is written while the port holds no buffer: the task reads the next
            // frame, then waits.
            commit(&mut producer, 0, &pair[1]);
            producer.step(10);
            assert_eq!(producer.step(10) & STEP_PROGRESS, 0);
            producer.output_give(0, free.pop().unwrap()).unwrap();
            assert_ne!(producer.step(10) & STEP_PROGRESS, 0);
            assert_eq!(producer.output(0), pair[1]);
            producer.output_release(0).unwrap();

            let sent = buf[..len].to_vec();
            assert_eq!(sent, pair[0]);
            consumer.input_give(0, buf, len, Origin::Process).unwrap();
            assert!(consumer.input_take(0).is_none(), "unread");
            consumer.step(10);
            assert_ne!(consumer.output_len(0), 0);
            consumer.output_release(0).unwrap();
            let back = consumer.input_take(0).unwrap();
            assert_eq!(back.as_ptr(), at, "the same buffer, moved");
            free.push(back);
        }
    }

    #[test]
    fn the_native_calls_refuse_a_buffer_out_of_place() {
        let mut s = passing_rows(1, 1).unwrap();
        let slot = SLOT as usize;
        let buf = |n: usize| vec![0; n].into_boxed_slice();
        assert!(
            s.output_give(0, buf(slot)).is_err(),
            "the port holds its own"
        );
        assert!(
            s.input_give(0, buf(slot), 1, Origin::Process).is_err(),
            "the port holds its own"
        );
        let mut own = s.input_take(0).unwrap();
        assert!(
            s.input_give(0, buf(slot / 2), 1, Origin::Process).is_err(),
            "another size"
        );
        assert!(
            s.input_give(0, buf(slot), 0, Origin::Process).is_err(),
            "nothing published"
        );
        assert!(
            s.input_give(0, buf(slot), slot + 1, Origin::Process)
                .is_err(),
            "more than it holds"
        );
        let [frame] = row_frames();
        own[..frame.len()].copy_from_slice(&frame);
        s.input_give(0, own, frame.len(), Origin::Process).unwrap();
        assert!(s.input_end(0).is_err(), "End waits behind the data");
        s.step(10);
        let (out, _) = s.output_take(0).unwrap();
        assert!(s.output_give(0, buf(slot * 2)).is_err(), "another size");
        s.output_give(0, out).unwrap();
        assert!(s.input_take(0).is_some());
        s.input_end(0).unwrap();
    }
}
