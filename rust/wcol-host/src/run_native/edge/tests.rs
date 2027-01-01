use super::*;
use crate::run_native::tests::{feed, feed_last, passing_rows, row_stream, SLOT};
use wcol_exec::stream_pool::{STEP_FINISHED, STEP_PROGRESS};

/// A producer and a consumer on one edge, after the consumer's first pass has given its slot
/// to the edge's free queue.
fn pair() -> (StreamPoolSession, StreamPoolSession, Out, In) {
    let (producer, mut consumer) = (passing_rows(1), passing_rows(1));
    let (out, mut into) = edge(0, 0, 1, 0);
    let moved = into.moves(&mut consumer).unwrap();
    assert!(moved.any && !moved.wake, "the producer waits for no buffer");
    (producer, consumer, out, into)
}

/// What a session's output slot holds, taken.
fn drain(session: &mut StreamPoolSession) -> Vec<u8> {
    let bytes = session.output(0).to_vec();
    if !bytes.is_empty() {
        session.output_release(0).unwrap();
    }
    bytes
}

/// What an edge's queues hold, read by draining each and sending its items back in order:
/// each full item's kind and length (0 for the end), and each free buffer's address.
fn census(out: &Out, into: &In) -> (Vec<Option<usize>>, Vec<*const u8>) {
    let full: Vec<Item> = std::iter::from_fn(|| into.full.try_recv().ok()).collect();
    let free: Vec<Box<[u8]>> = std::iter::from_fn(|| out.free.try_recv().ok()).collect();
    let kinds = full
        .iter()
        .map(|item| match item {
            Item::Published(_, len) => Some(*len),
            Item::End | Item::Absent => None,
        })
        .collect();
    let at = free.iter().map(|buf| buf.as_ptr()).collect();
    full.into_iter()
        .for_each(|item| out.full.try_send(item).unwrap());
    free.into_iter()
        .for_each(|buf| into.free.try_send(buf).unwrap());
    (kinds, at)
}

/// Both of the edge's buffers are somewhere, and in only one place: a port or a queue.
fn assert_two_buffers(out: &Out, into: &In) -> Vec<*const u8> {
    let (full, free) = census(out, into);
    let published = full.iter().filter(|item| item.is_some()).count();
    let in_ports = usize::from(matches!(out.sent, Sent::Nothing | Sent::Some))
        + usize::from(into.state == Port::Holds);
    assert_eq!(
        free.len() + published + in_ports,
        2,
        "buffers lost or doubled"
    );
    free
}

/// A stream longer than both buffers goes round the cycle in order, the same two buffers
/// carrying it, and its end reaches the consumer only after its last byte. Each end moves only
/// its own side, as the worker that owns its task does.
#[test]
fn an_edge_carries_a_stream_round_its_two_buffers() {
    let stream = row_stream(0..40).concat();
    let (mut producer, mut consumer, mut out, mut into) = pair();
    let mut seen = std::collections::HashSet::new();
    let (mut fed, mut got) = (0, Vec::new());
    for _ in 0..200 {
        if producer.input_free(0) > 0 {
            match stream.len() - fed {
                0 => producer.input_end(0).map_or((), drop),
                left => {
                    // Not whole frames: the producer reads its own input as any host cuts it.
                    let n = left.min(SLOT as usize - 7);
                    feed(&mut producer, &stream[fed..fed + n]);
                    fed += n;
                }
            }
        }
        producer.step(100);
        out.moves(&mut producer).unwrap();
        seen.extend(assert_two_buffers(&out, &into));
        into.moves(&mut consumer).unwrap();
        consumer.step(100);
        got.extend(drain(&mut consumer));
        into.moves(&mut consumer).unwrap();
        seen.extend(assert_two_buffers(&out, &into));
        if into.state == Port::Closed {
            break;
        }
    }
    assert_eq!((into.state, out.sent), (Port::Closed, Sent::Ended));
    assert_eq!(seen.len(), 2, "the same two buffers, round and round");
    // The consumer sends its own stream's end once its input has ended.
    assert_ne!(consumer.step(100) & STEP_FINISHED, 0);
    got.extend(drain(&mut consumer));
    assert_eq!(got, stream);
}

/// A finished producer's end waits behind the buffer it last published, while the consumer
/// still reads the one before.
#[test]
fn the_end_never_passes_a_published_buffer() {
    let (mut producer, mut consumer, mut out, mut into) = pair();
    let frames = row_stream(1..3);
    feed(&mut producer, &frames[0]);
    assert_ne!(producer.step(100) & STEP_PROGRESS, 0);
    let moved = out.moves(&mut producer).unwrap();
    assert!(moved.wake, "a published buffer wakes the consumer");
    // The first buffer reaches the idle consumer; the second waits on the full queue.
    assert!(into.moves(&mut consumer).unwrap().carried > 0);
    feed_last(&mut producer, &frames[1]);
    assert_ne!(producer.step(100) & STEP_FINISHED, 0);
    out.moves(&mut producer).unwrap();
    assert_eq!(into.moves(&mut consumer).unwrap().carried, 0);
    assert_eq!(census(&out, &into).0, [Some(frames[1].len()), None]);
    assert_two_buffers(&out, &into);
    let mut got = Vec::new();
    while into.state != Port::Closed {
        assert_eq!(consumer.input_end(0).is_err(), into.state == Port::Holds);
        consumer.step(100);
        got.extend(drain(&mut consumer));
        into.moves(&mut consumer).unwrap();
        assert_two_buffers(&out, &into);
    }
    consumer.step(100);
    got.extend(drain(&mut consumer));
    assert_eq!(got, frames.concat());
}

/// An edge whose producer ends without sending a byte ends its consumer's port absent. It is
/// the producer's second, which its program never writes, as a scan writes no port of a range
/// no row reaches.
#[test]
fn an_edge_that_carried_nothing_ends_absent() {
    let (mut producer, mut consumer) = (passing_rows(2), passing_rows(1));
    let (mut out, mut into) = edge(0, 1, 1, 0);
    into.moves(&mut consumer).unwrap();
    producer.input_end(0).unwrap();
    producer.step(100);
    assert!(out.moves(&mut producer).unwrap().any);
    assert!(into.moves(&mut consumer).unwrap().any);
    assert_eq!((into.state, out.sent), (Port::Closed, Sent::Ended));
    // Marking it absent again is a no-op only on an absent port: an ended one refuses it.
    assert!(consumer.input_absent(0).is_ok());
}

/// A producer that ends with a buffer in its port, which it never wrote, ends its stream absent if it
/// had sent nothing, and with its end if it had: the consumer is not to take it for one that carried
/// nothing.
#[test]
fn a_stream_ends_absent_only_if_nothing_was_sent() {
    for (sent, absent) in [(Sent::Nothing, true), (Sent::Some, false)] {
        let mut producer = passing_rows(2);
        let (mut out, into) = edge(0, 1, 1, 0);
        out.sent = sent;
        producer.input_end(0).unwrap();
        producer.step(100);
        out.moves(&mut producer).unwrap();
        match into.full.try_recv() {
            Ok(Item::Absent) => assert!(absent, "{sent:?}"),
            Ok(Item::End) => assert!(!absent, "{sent:?}"),
            Ok(Item::Published(..)) | Err(_) => panic!("{sent:?}: no end was sent"),
        }
    }
}

/// A consumer that gives back the buffer it read wakes the producer only once the producer
/// waits for one: its task would write to its port, which has none. Until then the buffer
/// waits on the free queue, and a producer woken for it would only step again for nothing.
#[test]
fn a_buffer_given_back_wakes_the_producer_only_once_it_waits_for_one() {
    let (mut producer, mut consumer, mut out, mut into) = pair();
    // The last frame, which the stream's end follows, is not sent.
    let frames = row_stream(0..5);
    for frame in &frames[..2] {
        feed(&mut producer, frame);
        producer.step(100);
        out.moves(&mut producer).unwrap();
    }
    assert!(out.sent == Sent::All, "both buffers are published");
    into.moves(&mut consumer).unwrap();
    consumer.step(100);
    drain(&mut consumer);
    let moved = into.moves(&mut consumer).unwrap();
    assert!(
        moved.carried > 0 && !moved.wake,
        "the producer waits for nothing"
    );
    feed(&mut producer, &frames[2]);
    producer.step(100);
    assert!(
        out.moves(&mut producer).unwrap().any,
        "taken once it would write"
    );
    producer.step(100);
    out.moves(&mut producer).unwrap();
    feed(&mut producer, &frames[3]);
    producer.step(100);
    out.moves(&mut producer).unwrap();
    assert!(
        out.sent == Sent::All,
        "both buffers are published again, and the producer waits"
    );
    consumer.step(100);
    drain(&mut consumer);
    assert!(into.moves(&mut consumer).unwrap().wake);
    assert!(out.moves(&mut producer).unwrap().any);
    assert!(out.sent != Sent::All);
    producer.step(100);
    out.moves(&mut producer).unwrap();
    let mut got = Vec::new();
    for _ in 0..4 {
        into.moves(&mut consumer).unwrap();
        consumer.step(100);
        got.extend(drain(&mut consumer));
    }
    assert_eq!(got, frames[2..4].concat());
}

/// A producer that ends with its last buffer still with the consumer: the consumer reads it,
/// then the end, and the buffer it gives back is freed rather than failing the edge.
#[test]
fn a_buffer_given_back_to_an_ended_producer_is_freed() {
    let (mut producer, mut consumer, mut out, mut into) = pair();
    let last = row_stream(0..1).concat();
    feed_last(&mut producer, &last);
    assert_ne!(producer.step(100) & STEP_FINISHED, 0);
    assert!(out.moves(&mut producer).unwrap().wake);
    assert_eq!(out.sent, Sent::Ended);
    drop((producer, out));
    let mut got = Vec::new();
    while into.state != Port::Closed {
        into.moves(&mut consumer).unwrap();
        consumer.step(100);
        got.extend(drain(&mut consumer));
    }
    assert!(into.moves(&mut consumer).is_ok());
    consumer.step(100);
    got.extend(drain(&mut consumer));
    assert_eq!(got, last);
}

/// A consumer that opens after its producer has published, as a task first run by a busy
/// worker may: its own slot waits in its port until its first pass gives it to the edge,
/// which wakes the producer, and the published buffer goes to its port.
#[test]
fn a_consumer_opened_late_gives_its_slot_to_the_edge_on_its_first_pass() {
    let (mut producer, mut consumer) = (passing_rows(1), passing_rows(1));
    let (mut out, mut into) = edge(0, 0, 1, 0);
    assert_two_buffers(&out, &into);
    let frames = row_stream(0..2);
    feed(&mut producer, &frames[0]);
    producer.step(100);
    assert!(out.moves(&mut producer).unwrap().wake);
    assert!(
        out.sent == Sent::All,
        "no free buffer before the consumer's first pass"
    );
    assert_two_buffers(&out, &into);
    let moved = into.moves(&mut consumer).unwrap();
    assert!(
        moved.carried > 0 && !moved.wake,
        "the producer waits for no buffer"
    );
    assert!(out.moves(&mut producer).unwrap().any);
    assert!(out.sent != Sent::All && into.state == Port::Holds);
    assert_two_buffers(&out, &into);
    consumer.step(100);
    assert_eq!(drain(&mut consumer), frames[0]);
}

/// An edge within this process carries frames a task here wrote, whose keys its consumer does
/// not read; one from another process, whatever carried it, is read whole.
#[test]
fn an_edges_frames_are_from_this_process_only_when_its_producer_is() {
    let (_, within) = edge(0, 0, 1, 0);
    assert_eq!(within.from.origin(), Origin::Process);
    let (_, across) = receiving(0, Box::new(|| {}));
    assert_eq!(across.from.origin(), Origin::Outside);
}

fn said(error: WcolError) -> (ErrorClass, String) {
    (error.class(), error.to_string())
}

/// A task keeps its ends until the stream's end has crossed, so an end gone sooner between two
/// tasks is a bug of the host's. Across processes it is what a peer that died looks like, or a task
/// that stopped.
#[test]
fn an_end_gone_is_a_bug_between_tasks_and_retryable_across_processes() {
    let gone = |class| (class, "an edge's other end is gone".to_string());
    let (out, mut into) = edge(0, 0, 1, 0);
    drop(out);
    let moved = into.moves(&mut passing_rows(1)).err().unwrap();
    assert_eq!(said(moved), gone(ErrorClass::Bug));

    assert_eq!(Peer::Task(0).gone(), ErrorClass::Bug);
    assert_eq!(Peer::Remote(Box::new(|| {})).gone(), ErrorClass::Retryable);
    let (far, into) = receiving(0, Box::new(|| {}));
    drop(into);
    let published = far.publish(Item::End).err().unwrap();
    assert_eq!(said(published), gone(ErrorClass::Retryable));
    assert_eq!(said(far.free().err().unwrap()), gone(ErrorClass::Retryable));
    let (out, far) = sending(0, Box::new(|| {}));
    drop(out);
    let next = far.next().err().unwrap();
    assert_eq!(said(next), gone(ErrorClass::Retryable));
}

/// A queue has a place for all its edge holds at once.
#[test]
fn a_full_queue_is_a_bug() {
    let (far, _into) = receiving(0, Box::new(|| {}));
    let published: Vec<_> = (0..4).map(|_| far.publish(Item::End)).collect();
    let [.., third, fourth] = &published[..] else {
        unreachable!()
    };
    assert_eq!(*third, Ok(()));
    let why = "an edge queue is full, which its places rule out".to_string();
    assert_eq!(said(fourth.clone().err().unwrap()), (ErrorClass::Bug, why));
}

/// A task's ends are found by their ports whatever order they were made in, and a port with no
/// edge, a sink's, finds none.
#[test]
fn an_end_is_found_by_its_port_whatever_order_the_ends_came_in() {
    let mut outs = Outs::new([5, 0, 3].map(|port| edge(0, port, 1, 0).0).into());
    let found = [0, 1, 3, 5].map(|port| outs.of_port(port).map(|out| out.port));
    assert_eq!(found, [Some(0), None, Some(3), Some(5)]);
}
