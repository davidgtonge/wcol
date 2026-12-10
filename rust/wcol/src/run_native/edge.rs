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
//! - **An end goes with its task.** A producer ends once its stream's end is sent, with its
//!   last buffers still published or being read: what the consumer gives back then is freed,
//!   and what the free queue held went with the producer's end.
//! - **An edge between processes is an edge in each** (`run_procs`): the task here keeps its
//!   end, and the transport holds the far half of its queues ([`Sending`], [`Receiving`]), so
//!   each process keeps its own buffer: the producer's output slot, or the consumer's input
//!   slot. The task's end rings the transport ([`Peer::Remote`]) where it would wake a task,
//!   and the transport wakes the task from outside the executor.

use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TryRecvError, TrySendError};

use wcol_exec::transport::stream_pool::StreamPoolSession;

pub(crate) enum Item {
    Published(Box<[u8]>, usize),
    End,
    Absent,
}

/// A transport's doorbell for one end of an edge that crosses to another process.
pub(crate) type Ring = Box<dyn FnMut() + Send>;

/// Who an end tells when the other end has something new.
pub(crate) enum Peer {
    /// A task of this process, by index: woken.
    Task(usize),
    /// The transport carrying the edge to another process: rung.
    Remote(Ring),
}

impl Peer {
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
    /// The port holds no buffer: its buffers are published, or on their way back.
    pub empty: bool,
    /// A buffer was published, so the stream ends with `End`, not `Absent`.
    sent: bool,
    /// The stream's end is sent.
    pub ended: bool,
}

/// The consumer's end of an edge.
pub(super) struct In {
    pub port: u32,
    /// The producer.
    pub from: Peer,
    full: Receiver<Item>,
    free: SyncSender<Box<[u8]>>,
    /// The port holds no buffer.
    empty: bool,
    /// The consumer has the stream's end.
    pub closed: bool,
}

/// What one pass over an end did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Moved {
    /// A buffer or the stream's end changed hands.
    pub any: bool,
    /// The other end has something it did not: a published buffer or the end for the consumer,
    /// a free buffer for the producer.
    pub wake: bool,
    /// The consumer's port took a published buffer.
    pub carried: bool,
}

/// The transport's half of an edge whose producer is here and consumer in another process: it
/// takes what the producer publishes, and gives back each buffer once its bytes are sent.
// Used by the multiprocess host (`run_procs`), from the next commit.
#[allow(dead_code)]
pub(crate) struct Sending {
    full: Receiver<Item>,
    free: SyncSender<Box<[u8]>>,
}

/// The transport's half of an edge whose consumer is here and producer in another process: it
/// takes each buffer the consumer gives back, and publishes it again once it holds the next
/// bytes.
#[allow(dead_code)]
pub(crate) struct Receiving {
    full: SyncSender<Item>,
    free: Receiver<Box<[u8]>>,
}

/// The two queues of an edge: full and free.
type Queues = (
    (SyncSender<Item>, Receiver<Item>),
    (SyncSender<Box<[u8]>>, Receiver<Box<[u8]>>),
);

fn queues() -> Queues {
    (sync_channel(3), sync_channel(2))
}

/// An edge from `output` of task `from` to `input` of task `to`: each port holds one of its
/// buffers, and both queues are empty.
pub(super) fn edge(from: usize, output: u32, to: usize, input: u32) -> (Out, In) {
    let ((full_tx, full_rx), (free_tx, free_rx)) = queues();
    (
        Out::new(output, Peer::Task(to), full_tx, free_rx),
        In::new(input, Peer::Task(from), full_rx, free_tx),
    )
}

/// An edge from `output` of a task here to a consumer in another process, whose transport
/// `ring` tells: the producer's end, and the transport's half.
pub(super) fn sending(output: u32, ring: Ring) -> (Out, Sending) {
    let ((full_tx, full_rx), (free_tx, free_rx)) = queues();
    let far = Sending {
        full: full_rx,
        free: free_tx,
    };
    (Out::new(output, Peer::Remote(ring), full_tx, free_rx), far)
}

/// An edge from a producer in another process, whose transport `ring` tells, to `input` of a
/// task here: the transport's half, and the consumer's end.
pub(super) fn receiving(input: u32, ring: Ring) -> (Receiving, In) {
    let ((full_tx, full_rx), (free_tx, free_rx)) = queues();
    let far = Receiving {
        full: full_tx,
        free: free_rx,
    };
    (far, In::new(input, Peer::Remote(ring), full_rx, free_tx))
}

impl Out {
    fn new(port: u32, to: Peer, full: SyncSender<Item>, free: Receiver<Box<[u8]>>) -> Self {
        Self {
            port,
            to,
            full,
            free,
            empty: false,
            sent: false,
            ended: false,
        }
    }

    /// Publish what the port holds, send the stream's end once the producer is done, and give
    /// the port a free buffer if it has none.
    pub fn moves(&mut self, session: &mut StreamPoolSession) -> Result<Moved, String> {
        let mut moved = Moved::default();
        if let Some((buf, len)) = session.output_take(self.port) {
            send(&self.full, Item::Published(buf, len))?;
            (self.sent, self.empty, moved.any, moved.wake) = (true, true, true, true);
        }
        if !self.ended && session.output_done(self.port) == 1 {
            send(&self.full, if self.sent { Item::End } else { Item::Absent })?;
            (self.ended, moved.any, moved.wake) = (true, true, true);
        }
        if self.empty {
            if let Some(buf) = receive(&self.free)? {
                session
                    .output_give(self.port, buf)
                    .map_err(|err| err.to_string())?;
                (self.empty, moved.any) = (false, true);
            }
        }
        Ok(moved)
    }
}

impl In {
    fn new(port: u32, from: Peer, full: Receiver<Item>, free: SyncSender<Box<[u8]>>) -> Self {
        Self {
            port,
            from,
            full,
            free,
            empty: false,
            closed: false,
        }
    }

    /// Give back the buffer the consumer has read, and give its empty port the next published
    /// buffer, or the end once every buffer before it is read.
    pub fn moves(&mut self, session: &mut StreamPoolSession) -> Result<Moved, String> {
        let mut moved = Moved::default();
        if !self.empty {
            if let Some(buf) = session.input_take(self.port) {
                give_back(&self.free, buf)?;
                (self.empty, moved.any, moved.wake) = (true, true, true);
            }
        }
        if self.empty && !self.closed {
            let Some(item) = receive(&self.full)? else {
                return Ok(moved);
            };
            let given = match item {
                Item::Published(buf, len) => {
                    (self.empty, moved.carried) = (false, true);
                    session.input_give(self.port, buf, len)
                }
                Item::End => {
                    self.closed = true;
                    session.input_end(self.port)
                }
                Item::Absent => {
                    self.closed = true;
                    session.input_absent(self.port)
                }
            };
            given.map_err(|err| err.to_string())?;
            moved.any = true;
        }
        Ok(moved)
    }
}

// Used by the multiprocess host (`run_procs`), from the next commit.
#[allow(dead_code)]
impl Sending {
    /// What the producer published next, if anything.
    pub fn next(&self) -> Result<Option<Item>, String> {
        receive(&self.full)
    }

    /// The producer's buffer, its bytes sent.
    pub fn give_back(&self, buf: Box<[u8]>) -> Result<(), String> {
        give_back(&self.free, buf)
    }
}

#[allow(dead_code)]
impl Receiving {
    /// A buffer the consumer gave back, if any: where the next bytes land.
    pub fn free(&self) -> Result<Option<Box<[u8]>>, String> {
        receive(&self.free)
    }

    /// Publish a buffer that holds the producer's bytes, or the stream's end.
    pub fn publish(&self, item: Item) -> Result<(), String> {
        send(&self.full, item)
    }
}

/// Give a read buffer back to its producer.
fn give_back(free: &SyncSender<Box<[u8]>>, buf: Box<[u8]>) -> Result<(), String> {
    match free.try_send(buf) {
        // A producer that has ended takes nothing back: the buffer is freed here.
        Ok(()) | Err(TrySendError::Disconnected(_)) => Ok(()),
        Err(TrySendError::Full(_)) => {
            Err("an edge queue is full, which its places rule out".into())
        }
    }
}

fn send<T>(queue: &SyncSender<T>, item: T) -> Result<(), String> {
    queue.try_send(item).map_err(|err| match err {
        TrySendError::Full(_) => "an edge queue is full, which its places rule out".into(),
        TrySendError::Disconnected(_) => "an edge's other end is gone".into(),
    })
}

fn receive<T>(queue: &Receiver<T>) -> Result<Option<T>, String> {
    match queue.try_recv() {
        Ok(item) => Ok(Some(item)),
        Err(TryRecvError::Empty) => Ok(None),
        Err(TryRecvError::Disconnected) => Err("an edge's other end is gone".into()),
    }
}

#[cfg(test)]
mod tests;
