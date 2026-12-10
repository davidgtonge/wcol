use super::*;

/// Every slot in these tests: an edge's two buffers are this size.
const SLOT: u32 = 64;

fn echo(id: u32, sink: bool) -> Task {
    let session = StreamPoolSession::open_echo(1, 1, SLOT, SLOT).unwrap();
    let ports = TaskPorts {
        inputs: 1,
        outputs: 1,
        sink,
        tier: 0,
    };
    Task::new(id, session, ports, 0)
}

const WIRE: Wire = Wire {
    from: 0,
    output: 0,
    to: 1,
    input: 0,
};

/// A producer and a consumer on one edge, the consumer's slot on the edge's free queue.
fn pair() -> (Task, Task, Edge) {
    let (producer, mut consumer) = (echo(1, false), echo(2, false));
    let free = consumer.session.input_take(0).unwrap();
    (producer, consumer, Edge::new(free))
}

/// Write `bytes` into a task's free input slot and commit them.
fn feed(task: &mut Task, bytes: &[u8]) {
    // SAFETY: a free input slot has `SLOT` writable bytes until `input_commit`.
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), task.session.input_ptr(0), bytes.len())
    };
    task.session.input_commit(0, bytes.len() as u32).unwrap();
}

/// What a task's output slot holds, taken.
fn drain(task: &mut Task) -> Option<Vec<u8>> {
    let bytes = task.session.output(0).to_vec();
    (!bytes.is_empty()).then(|| {
        task.session.output_release(0).unwrap();
        bytes
    })
}

/// Both of the edge's buffers are somewhere, and only one place: a port or a queue.
fn assert_two_buffers(edge: &Edge) {
    let published = edge
        .full
        .iter()
        .filter(|item| matches!(item, Item::Published(..)))
        .count();
    let in_ports = usize::from(!edge.producer_empty) + usize::from(!edge.consumer_empty);
    assert_eq!(
        edge.free.len() + published + in_ports,
        2,
        "buffers lost or doubled"
    );
}

/// A stream longer than both buffers goes round the cycle in order, the same two buffers
/// carrying it, and its end reaches the consumer only after its last byte.
#[test]
fn an_edge_carries_a_stream_round_its_two_buffers() {
    let stream: Vec<u8> = (0..1_000u32).map(|i| (i * 31 % 251) as u8).collect();
    let (mut producer, mut consumer, mut edge) = pair();
    let mut seen = std::collections::HashSet::new();
    let (mut fed, mut got) = (0, Vec::new());
    for _ in 0..200 {
        if producer.session.input_free(0) == 1 {
            match stream.len() - fed {
                0 => producer.session.input_end(0).map_or((), drop),
                left => {
                    let n = left.min(SLOT as usize - 7);
                    feed(&mut producer, &stream[fed..fed + n]);
                    fed += n;
                }
            }
        }
        producer.session.step(STEP_WORK);
        move_edge(WIRE, &mut edge, &mut producer, &mut consumer).unwrap();
        assert_two_buffers(&edge);
        consumer.session.step(STEP_WORK);
        got.extend(drain(&mut consumer).unwrap_or_default());
        move_edge(WIRE, &mut edge, &mut producer, &mut consumer).unwrap();
        assert_two_buffers(&edge);
        for buf in &edge.free {
            seen.insert(buf.as_ptr());
        }
        if edge.closed {
            break;
        }
    }
    assert!(edge.closed && edge.sent);
    assert_eq!(got, stream);
    assert_eq!(seen.len(), 2, "the same two buffers, round and round");
    assert_ne!(consumer.session.step(STEP_WORK) & STEP_FINISHED, 0);
}

/// A finished producer's end waits behind the buffer it last published, while the consumer
/// still reads the one before.
#[test]
fn the_end_never_passes_a_published_buffer() {
    let (mut producer, mut consumer, mut edge) = pair();
    for (round, byte) in [1u8, 2].into_iter().enumerate() {
        feed(&mut producer, &[byte; 10]);
        producer.session.step(STEP_WORK);
        let moved = move_edge(WIRE, &mut edge, &mut producer, &mut consumer).unwrap();
        // The first buffer reaches the idle consumer; the second waits on the full queue.
        assert_eq!(moved.carried, round == 0);
    }
    producer.session.input_end(0).unwrap();
    assert_ne!(producer.session.step(STEP_WORK) & STEP_FINISHED, 0);
    move_edge(WIRE, &mut edge, &mut producer, &mut consumer).unwrap();
    assert!(matches!(
        edge.full.as_slices().0,
        [Item::Published(_, 10), Item::End]
    ));
    assert_two_buffers(&edge);
    let mut got = Vec::new();
    while !edge.closed {
        assert_eq!(consumer.session.input_end(0).is_err(), !edge.consumer_empty);
        consumer.session.step(STEP_WORK);
        got.extend(drain(&mut consumer).unwrap_or_default());
        move_edge(WIRE, &mut edge, &mut producer, &mut consumer).unwrap();
        assert_two_buffers(&edge);
    }
    assert_eq!(got, [[1u8; 10], [2; 10]].concat());
}

/// An edge whose producer ends without sending a byte ends its consumer's port absent.
#[test]
fn an_edge_that_carried_nothing_ends_absent() {
    let (mut producer, mut consumer, mut edge) = pair();
    producer.session.input_end(0).unwrap();
    producer.session.step(STEP_WORK);
    assert!(
        move_edge(WIRE, &mut edge, &mut producer, &mut consumer)
            .unwrap()
            .any
    );
    assert!(edge.closed && !edge.sent);
    // Marking it absent again is a no-op only on an absent port: an ended one refuses it.
    assert!(consumer.session.input_absent(0).is_ok());
}

/// A graph that cannot finish fails with what each task waits on, rather than hanging.
#[test]
fn a_stalled_graph_fails_with_each_tasks_wait() {
    // The producer's own input is fed by no edge, so it never ends.
    let tasks = vec![echo(1, false), echo(2, true)];
    let mut run = Executor::new(tasks, vec![WIRE], &[], Claims::new(&[]), Order::Tiers).unwrap();
    assert_eq!(
        run.run(),
        Err(NativeError::Stalled {
            waiting: vec![(1, Wait::Nothing), (2, Wait::Input)]
        })
    );

    // The consumer's output goes nowhere: it fills it, and waits.
    let mut producer = echo(1, false);
    feed(&mut producer, &[7; 10]);
    // An input slot takes its end only once its bytes are read.
    producer.session.step(STEP_WORK);
    producer.session.input_end(0).unwrap();
    let tasks = vec![producer, echo(2, false)];
    let mut run = Executor::new(tasks, vec![WIRE], &[], Claims::new(&[]), Order::Tiers).unwrap();
    assert_eq!(
        run.run(),
        Err(NativeError::Stalled {
            waiting: vec![(2, Wait::Output)]
        })
    );
}
