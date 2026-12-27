//! An edge's two buffers (`docs/native-host.md` §4), with each end owned by its task, so the
//! worker that runs a task moves only that task's ends, and no lock guards either.
//!
//! - **Both buffers go round Free → Writing → Published → Reading → Free** through the pool's
//!   four native calls. One starts in the producer's output port, the other, the consumer's own
//!   input slot, in the consumer's input port: the consumer's first pass gives it back, as it
//!   gives back each buffer it has read. So an edge is made before either task opens, and a
//!   producer may run before its consumer opens. The host never copies their bytes.
//! - **The full queue** carries published buffers, then the stream's end, first in, first out,
//!   so the end never passes a buffer: an edge that carried none ends `Absent`, as an unopened
//!   stream does on Workers.
//! - **Neither queue can fill.** The full queue's three places hold both buffers and the end,
//!   the free queue's two both buffers. So both are `sync_channel`s used only through
//!   `try_send` and `try_recv`, and a worker never blocks on an edge.
//! - **Each end runs A's `move_edge` steps that are its own,** in order: the producer publishes,
//!   sends the end once done, and takes a free buffer; the consumer gives back what it has read,
//!   and takes the next item.
//! - **A buffer given back wakes its producer only if the producer waits for it:** its task
//!   would write to its port, and found the free queue empty. A producer takes a free buffer as
//!   it publishes, or once it would write; woken for every buffer back, a scan of 128 ports
//!   would step again 128 times a flush, for nothing. The producer says it waits, then looks
//!   again; the consumer gives back, then sees whether it waits: a fence between each pair, so
//!   one of them sees the other, and no wakeup is lost. A transport producer is always told:
//!   each buffer back is a credit it sends on.
//! - **An end goes with its task.** A producer ends once its stream's end is sent, with its
//!   last buffers still published or being read: what the consumer gives back then is freed,
//!   and what the free queue held went with the producer's end.
//! - **An edge to another process** (the reducer server's) keeps the task's end here, and the
//!   transport holds the far half of its queues ([`Sending`], [`Receiving`]), so each process
//!   keeps its own buffer: the producer's output slot, or the consumer's input slot. The task's
//!   end rings the transport ([`Peer::Remote`]) where it would wake a task, and the transport
//!   wakes the task from outside the executor.

use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TryRecvError, TrySendError};
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::stream_pool::{Origin, StreamPoolSession};

/// What an edge's full queue carries, in order: each published buffer with the bytes it holds,
/// then the stream's end, `Absent` when it carried none.
pub enum Item {
    Published(Box<[u8]>, usize),
    End,
    Absent,
}

/// A transport's doorbell for one end of an edge that crosses to another process.
pub type Ring = Box<dyn FnMut() + Send>;

/// Who an end tells when the other end has something new.
pub(crate) enum Peer {
    /// A task of this process, by index: woken.
    Task(usize),
    /// The transport carrying the edge to another process: rung.
    Remote(Ring),
}

impl Peer {
    /// Where the frames a producer that is this peer publishes come from: a task of this
    /// process wrote them with WCOL's own writers, in this address space, so the consumer checks
    /// their structure but reads no key ([`Origin::Process`]); a transport received them from
    /// another process, as the reducer server's edges do, so every key is read
    /// ([`Origin::Outside`]).
    pub fn origin(&self) -> Origin {
        match self {
            Peer::Task(_) => Origin::Process,
            Peer::Remote(_) => Origin::Outside,
        }
    }

    /// What it means that this peer's end of the edge is gone before the stream's end has crossed
    /// it. A task of this process ends only after that, and one that fails keeps its ends until
    /// the run is over, so one gone is a bug of the host's. A transport lets its half
    /// go when the other process's connection ends, which the job may be run again past.
    fn gone(&self) -> ErrorClass {
        match self {
            Peer::Task(_) => ErrorClass::Bug,
            Peer::Remote(_) => ErrorClass::Retryable,
        }
    }

    /// Tell the other end: note a task to wake in `wakes`, or ring the transport.
    pub fn tell(&mut self, wakes: &mut Vec<usize>) {
        match self {
            Peer::Task(at) => wakes.push(*at),
            Peer::Remote(ring) => ring(),
        }
    }
}

/// The producer's end of an edge.
pub(super) struct Out {
    pub port: u32,
    /// The consumer.
    pub to: Peer,
    full: SyncSender<Item>,
    free: Receiver<Box<[u8]>>,
    waiting: Waiting,
    /// The port holds no buffer: its buffers are published, or on their way back.
    pub empty: bool,
    pub stream: Stream,
}

/// How far a producer's stream is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stream {
    /// Nothing was published: it would end `Absent`.
    Unsent,
    /// A buffer was published: it ends with `End`.
    Sent,
    /// Its end is sent.
    Ended,
}

/// The consumer's end of an edge.
pub(super) struct In {
    pub port: u32,
    /// The producer.
    pub from: Peer,
    full: Receiver<Item>,
    free: SyncSender<Box<[u8]>>,
    waiting: Waiting,
    pub state: Port,
}

/// What a consumer's port holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Port {
    /// A buffer: the next one published, or the port's own, which starts in it.
    Holds,
    /// No buffer, and the stream goes on.
    Empty,
    /// The stream's end, every buffer before it read.
    Closed,
}

/// What one pass over an end did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Moved {
    /// A buffer or the stream's end changed hands.
    pub any: bool,
    /// The other end has something it did not: a published buffer or the end for the consumer,
    /// a free buffer for the producer.
    pub wake: bool,
    /// Bytes of the buffer the producer published, or the consumer's port took: 0 for none.
    pub carried: usize,
}

/// The transport's half of an edge whose producer is here and consumer in another process: it
/// takes what the producer publishes, and gives back each buffer once its bytes are sent.
pub struct Sending {
    full: Receiver<Item>,
    free: SyncSender<Box<[u8]>>,
    waiting: Waiting,
}

/// The transport's half of an edge whose consumer is here and producer in another process: it
/// takes each buffer the consumer gives back, and publishes it again once it holds the next
/// bytes.
pub struct Receiving {
    full: SyncSender<Item>,
    free: Receiver<Box<[u8]>>,
}

/// Whether an edge's producer waits for a buffer back, shared by the edge's ends.
type Waiting = Arc<AtomicBool>;

/// The two queues of an edge, full and free, and whether its producer waits for a buffer.
type Queues = (
    (SyncSender<Item>, Receiver<Item>),
    (SyncSender<Box<[u8]>>, Receiver<Box<[u8]>>),
    Waiting,
);

fn queues() -> Queues {
    (sync_channel(3), sync_channel(2), Waiting::default())
}

/// An edge from `output` of task `from` to `input` of task `to`: each port holds one of its
/// buffers, and both queues are empty.
pub(super) fn edge(from: usize, output: u32, to: usize, input: u32) -> (Out, In) {
    let ((full_tx, full_rx), (free_tx, free_rx), waiting) = queues();
    (
        Out::new(output, Peer::Task(to), full_tx, free_rx, waiting.clone()),
        In::new(input, Peer::Task(from), full_rx, free_tx, waiting),
    )
}

/// An edge from `output` of a task here to a consumer in another process, whose transport
/// `ring` tells: the producer's end, and the transport's half.
pub(super) fn sending(output: u32, ring: Ring) -> (Out, Sending) {
    let ((full_tx, full_rx), (free_tx, free_rx), waiting) = queues();
    let far = Sending {
        full: full_rx,
        free: free_tx,
        waiting: waiting.clone(),
    };
    let out = Out::new(output, Peer::Remote(ring), full_tx, free_rx, waiting);
    (out, far)
}

/// An edge from a producer in another process, whose transport `ring` tells, to `input` of a
/// task here: the transport's half, and the consumer's end.
pub(super) fn receiving(input: u32, ring: Ring) -> (Receiving, In) {
    let ((full_tx, full_rx), (free_tx, free_rx), waiting) = queues();
    let far = Receiving {
        full: full_tx,
        free: free_rx,
    };
    (
        far,
        In::new(input, Peer::Remote(ring), full_rx, free_tx, waiting),
    )
}

impl Out {
    fn new(
        port: u32,
        to: Peer,
        full: SyncSender<Item>,
        free: Receiver<Box<[u8]>>,
        waiting: Waiting,
    ) -> Self {
        Self {
            port,
            to,
            full,
            free,
            waiting,
            empty: false,
            stream: Stream::Unsent,
        }
    }

    /// Publish what the port holds, send the stream's end once the producer is done, and give
    /// the port a free buffer if it has none: at once if one is back, else, when the task would
    /// write here, once its consumer gives one back and wakes it. The host calls it for a port
    /// with news ([`StreamPoolSession::changed_output`]).
    pub fn moves(&mut self, session: &mut StreamPoolSession) -> WcolResult<Moved> {
        let mut moved = Moved::default();
        let published = session.output_take(self.port);
        let took = published.is_some();
        if let Some((buf, len)) = published {
            send(&self.full, Item::Published(buf, len), self.to.gone())?;
            (self.stream, self.empty) = (Stream::Sent, true);
            (moved.any, moved.wake) = (true, true);
            moved.carried = len;
        }
        let end = match self.stream {
            Stream::Unsent => Some(Item::Absent),
            Stream::Sent => Some(Item::End),
            Stream::Ended => None,
        };
        if let Some(end) = end.filter(|_| session.output_done(self.port) == 1) {
            send(&self.full, end, self.to.gone())?;
            self.stream = Stream::Ended;
            (moved.any, moved.wake) = (true, true);
        }
        if self.empty && self.stream != Stream::Ended {
            // A port with news that published nothing and has not ended is one its task would
            // write.
            let buf = match receive(&self.free, self.to.gone())? {
                None if !took => self.wait_for_free()?,
                buf => buf,
            };
            if let Some(buf) = buf {
                session.output_give(self.port, buf)?;
                (self.empty, moved.any) = (false, true);
            }
        }
        Ok(moved)
    }

    /// Ask the consumer to wake the producer when it gives a buffer back, then look again: one
    /// may have come back meanwhile.
    fn wait_for_free(&self) -> WcolResult<Option<Box<[u8]>>> {
        self.waiting.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let buf = receive(&self.free, self.to.gone())?;
        if buf.is_some() {
            self.waiting.store(false, Ordering::SeqCst);
        }
        Ok(buf)
    }
}

impl In {
    fn new(
        port: u32,
        from: Peer,
        full: Receiver<Item>,
        free: SyncSender<Box<[u8]>>,
        waiting: Waiting,
    ) -> Self {
        Self {
            port,
            from,
            full,
            free,
            waiting,
            state: Port::Holds,
        }
    }

    /// Give back the buffer the consumer has read, and give its empty port the next published
    /// buffer, or the end once every buffer before it is read.
    pub fn moves(&mut self, session: &mut StreamPoolSession) -> WcolResult<Moved> {
        let mut moved = Moved::default();
        if self.state == Port::Holds {
            if let Some(buf) = session.input_take(self.port) {
                let waited = give_back(&self.free, &self.waiting, buf)?;
                moved.wake = waited || matches!(self.from, Peer::Remote(_));
                (self.state, moved.any) = (Port::Empty, true);
            }
        }
        if self.state == Port::Empty {
            let Some(item) = receive(&self.full, self.from.gone())? else {
                return Ok(moved);
            };
            let given = match item {
                Item::Published(buf, len) => {
                    (self.state, moved.carried) = (Port::Holds, len);
                    session.input_give(self.port, buf, len, self.from.origin())
                }
                Item::End => {
                    self.state = Port::Closed;
                    session.input_end(self.port)
                }
                Item::Absent => {
                    self.state = Port::Closed;
                    session.input_absent(self.port)
                }
            };
            given?;
            moved.any = true;
        }
        Ok(moved)
    }
}

impl Sending {
    /// What the producer published next, if anything.
    pub fn next(&self) -> WcolResult<Option<Item>> {
        receive(&self.full, TASK_GONE)
    }

    /// The producer's buffer, its bytes sent: whether the producer waits for it, and needs a
    /// wake.
    pub fn give_back(&self, buf: Box<[u8]>) -> WcolResult<bool> {
        give_back(&self.free, &self.waiting, buf)
    }
}

impl Receiving {
    /// A buffer the consumer gave back, if any: where the next bytes land.
    pub fn free(&self) -> WcolResult<Option<Box<[u8]>>> {
        receive(&self.free, TASK_GONE)
    }

    /// Publish a buffer that holds the producer's bytes, or the stream's end.
    pub fn publish(&self, item: Item) -> WcolResult<()> {
        send(&self.full, item, TASK_GONE)
    }
}

/// Give a read buffer back to its producer: whether the producer waits for it
/// ([`Out::wait_for_free`]), and needs a wake.
fn give_back(
    free: &SyncSender<Box<[u8]>>,
    waiting: &AtomicBool,
    buf: Box<[u8]>,
) -> WcolResult<bool> {
    match free.try_send(buf) {
        // A producer that has ended takes nothing back: the buffer is freed here.
        Ok(()) | Err(TrySendError::Disconnected(_)) => {}
        Err(TrySendError::Full(_)) => return Err(full()),
    }
    fence(Ordering::SeqCst);
    Ok(waiting.swap(false, Ordering::SeqCst))
}

/// What it means to a transport's half that the task's end of the edge is gone: the task
/// stopped, for a reason that is its own and that its run tells.
const TASK_GONE: ErrorClass = ErrorClass::Retryable;

/// A queue has a place for every item its edge can hold at once: a full one is a bug.
fn full() -> WcolError {
    let why = "an edge queue is full, which its places rule out";
    WcolError::new(ErrorClass::Bug, why)
}

/// The queue's other end was dropped, which is of class `gone` to this one.
fn gone(gone: ErrorClass) -> WcolError {
    WcolError::new(gone, "an edge's other end is gone")
}

fn send<T>(queue: &SyncSender<T>, item: T, gone_is: ErrorClass) -> WcolResult<()> {
    queue.try_send(item).map_err(|err| match err {
        TrySendError::Full(_) => full(),
        TrySendError::Disconnected(_) => gone(gone_is),
    })
}

fn receive<T>(queue: &Receiver<T>, gone_is: ErrorClass) -> WcolResult<Option<T>> {
    match queue.try_recv() {
        Ok(item) => Ok(Some(item)),
        Err(TryRecvError::Empty) => Ok(None),
        Err(TryRecvError::Disconnected) => Err(gone(gone_is)),
    }
}

#[cfg(test)]
mod tests;
