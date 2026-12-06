use super::*;

const KIB: u32 = 1024;

fn echo(id: u32, input_bytes: u32, output_bytes: u32) -> Task {
    Task {
        id,
        session: StreamPoolSession::open_echo(1, 1, input_bytes, output_bytes).unwrap(),
        ports: TaskPorts {
            inputs: 1,
            outputs: 1,
            sink: false,
            tier: 0,
        },
        input_bytes: input_bytes as usize,
        run: Run::Running,
        completions: VecDeque::new(),
        spilling: false,
        output: Vec::new(),
    }
}

/// Take what a task's output slot holds.
fn drain(task: &mut Task) -> Option<Vec<u8>> {
    let len = task.session.output_len(0) as usize;
    (len > 0).then(|| {
        // SAFETY: a full output slot holds `len` readable bytes until `output_release`.
        let bytes = unsafe { std::slice::from_raw_parts(task.session.output_ptr(0), len) }.to_vec();
        task.session.output_release(0).unwrap();
        bytes
    })
}

/// An output slot larger than the consumer's input slot crosses in pieces, in order, and the
/// stream ends only after its last byte.
#[test]
fn an_edge_carries_a_slot_larger_than_its_consumers_in_pieces() {
    let stream: Vec<u8> = (0..100_000u32).map(|i| (i * 31 % 251) as u8).collect();
    let mut producer = echo(1, 128 * KIB, 128 * KIB);
    let mut consumer = echo(2, 64 * KIB, 128 * KIB);
    // SAFETY: a free input slot has `128 KiB` writable bytes until `input_commit`.
    unsafe {
        std::ptr::copy_nonoverlapping(stream.as_ptr(), producer.session.input_ptr(0), stream.len())
    };
    producer
        .session
        .input_commit(0, stream.len() as u32)
        .unwrap();
    producer.session.step(STEP_WORK);
    assert_eq!(producer.session.output_len(0) as usize, stream.len());

    let wire = Wire {
        from: 0,
        output: 0,
        to: 1,
        input: 0,
    };
    let mut state = EdgeState::default();
    let (mut pieces, mut producer_ended) = (Vec::new(), false);
    for _ in 0..16 {
        move_edge(wire, &mut state, &mut producer, &mut consumer).unwrap();
        consumer.session.step(STEP_WORK);
        pieces.extend(drain(&mut consumer));
        if !producer_ended && producer.session.input_free(0) == 1 {
            producer.session.input_end(0).unwrap();
            producer_ended = true;
        }
        producer.session.step(STEP_WORK);
        if state.closed {
            break;
        }
    }
    assert!(state.closed && state.sent);
    let sizes: Vec<usize> = pieces.iter().map(Vec::len).collect();
    assert_eq!(sizes, [64 * 1024, 100_000 - 64 * 1024]);
    assert_eq!(pieces.concat(), stream);
    assert_ne!(consumer.session.step(STEP_WORK) & STEP_FINISHED, 0);
}

/// An edge whose producer ends without sending a byte ends its consumer's port absent.
#[test]
fn an_edge_that_carried_nothing_ends_absent() {
    let mut producer = echo(1, 64 * KIB, 64 * KIB);
    let mut consumer = echo(2, 64 * KIB, 64 * KIB);
    producer.session.input_end(0).unwrap();
    producer.session.step(STEP_WORK);
    let wire = Wire {
        from: 0,
        output: 0,
        to: 1,
        input: 0,
    };
    let mut state = EdgeState::default();
    assert!(move_edge(wire, &mut state, &mut producer, &mut consumer).unwrap());
    assert!(state.closed && !state.sent);
    // Marking it absent again is a no-op only on an absent port: an ended one refuses it.
    assert!(consumer.session.input_absent(0).is_ok());
}
