//! The connection between two processes of a run, carrying the edges that cross between them
//! under the edge contract of one process (`docs/native-host.md` sections 4 and 9).
//!
//! - **Each process keeps one of an edge's two buffers:** the producer's output slot here, the
//!   consumer's input slot there. A frame crosses only once the consumer has given its buffer
//!   back, a credit the consumer's side sends, so the reader always has a buffer to read the
//!   frame into, straight from the socket, and each edge has at most one frame on the
//!   connection. The writer gives the producer its buffer back once the frame is written.
//! - **Nothing grows.** Each process's connection to another has one writer and one reader.
//!   The writer is woken by a doorbell of one mark per edge, and waits on the socket while the
//!   kernel's buffer is full; the reader always has a place for what it reads.
//! - **The end follows the data,** as on one process: the writer takes an edge's end from the
//!   producer's queue only once every frame before it is sent.
//! - **`Bye` closes a direction.** A writer sends it once the run in its process is over and
//!   every end it carries is sent; the reader stops at it. A connection that closes before its
//!   `Bye` means the other process ended: the run fails with [`NativeError::Closed`]. A `Bye`
//!   while an edge to that process has not ended fails it with [`NativeError::Peer`]: its
//!   consumer finished, so nothing will take the rest.
//! - **A reader that fails stops its writer,** which would otherwise wait for credits that
//!   cannot come: the reader's error is the connection's.
//! - **A probe can tell when nothing moves** (`docs/native-host.md` section 9): each
//!   connection counts the messages it has sent and taken in, the reader once it has handed
//!   one on, and its bell says whether the writer waits for a mark.
//! - **What each frame costs is counted** ([`Traffic`]): socket calls, rings, the writer's
//!   sleeps and the events sent to the executor, on both sides of the connection.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Instant;

use super::message::{Header, HEADER};
use super::Traffic;
use crate::run_native::{Crossing, Event, Events, Far, Item, NativeError, Receiving, Sending};

/// A producer here published a frame or its end.
pub(super) const PUBLISHED: u8 = 1;
/// The consumer there gave its buffer back.
pub(super) const CREDITED: u8 = 2;
/// A consumer here gave its buffer back.
pub(super) const GAVE_BACK: u8 = 4;

/// What wakes a connection's writer: a mark on each edge that has news, the end of the run
/// here, and its reader's end. One mark per edge, so a bell never holds more than the graph
/// has edges. With what the connection has moved, for a probe to read.
pub(super) struct Bell {
    rung: Mutex<Rung>,
    bell: Condvar,
    /// Messages the writer has written.
    sent: AtomicU64,
    /// Messages the reader has read and handed on.
    received: AtomicU64,
}

struct Rung {
    /// Each edge's marks, by its index among the graph's edges.
    marks: Vec<u8>,
    /// The edges marked, each once.
    marked: Vec<u32>,
    known: Known,
    writing: Writing,
    /// Rings, and the writer's waits for one.
    rings: u64,
    sleeps: u64,
}

/// How the connection's writer stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Writing {
    Busy,
    /// It waits for a mark or news.
    Waiting,
    Stopped,
}

/// What a connection's writer knows beyond its marks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Known {
    /// The run here is over.
    over: bool,
    inbound: Inbound,
}

/// How the connection's reader stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Inbound {
    #[default]
    Reading,
    /// It read the other process's `Bye`: every consumer there has finished.
    SaidBye,
    /// It failed, and fails the run with its error.
    Broken,
}

impl Bell {
    pub fn new(edges: usize) -> Self {
        Self {
            rung: Mutex::new(Rung {
                marks: vec![0; edges],
                marked: Vec::new(),
                known: Known::default(),
                writing: Writing::Busy,
                rings: 0,
                sleeps: 0,
            }),
            bell: Condvar::new(),
            sent: AtomicU64::new(0),
            received: AtomicU64::new(0),
        }
    }

    pub fn ring(&self, edge: u32, mark: u8) {
        let mut rung = self.lock();
        rung.rings += 1;
        let Some(marks) = rung.marks.get_mut(edge as usize) else {
            // A credit for an edge the graph lacks: the writer refuses it as one it does not
            // carry.
            rung.marked.push(edge);
            self.bell.notify_one();
            return;
        };
        let new = *marks == 0;
        *marks |= mark;
        if new {
            rung.marked.push(edge);
        }
        self.bell.notify_one();
    }

    /// The run here is over.
    pub fn over(&self) {
        self.lock().known.over = true;
        self.bell.notify_one();
    }

    /// The connection's reader stopped: at the other process's `Bye`, or failing.
    fn inbound(&self, inbound: Inbound) {
        self.lock().known.inbound = inbound;
        self.bell.notify_one();
    }

    /// Wait for marks, or for news since `seen`: each marked edge and its marks, cleared, and
    /// what is known now.
    fn wait(&self, seen: Known, into: &mut Vec<(u32, u8)>) -> Known {
        let mut rung = self.lock();
        while rung.marked.is_empty() && rung.known == seen {
            rung.writing = Writing::Waiting;
            rung.sleeps += 1;
            rung = self.bell.wait(rung).unwrap_or_else(PoisonError::into_inner);
        }
        rung.writing = Writing::Busy;
        let Rung { marks, marked, .. } = &mut *rung;
        for edge in marked.drain(..) {
            let mark = marks.get_mut(edge as usize).map_or(0, std::mem::take);
            into.push((edge, mark));
        }
        rung.known
    }

    /// The writer has stopped: no mark will wake it again.
    fn stopped(&self) {
        self.lock().writing = Writing::Stopped;
    }

    /// Whether the writer waits with nothing marked, or has stopped: it moves nothing until a
    /// task here or a credit rings.
    pub fn idle(&self) -> bool {
        let rung = self.lock();
        match rung.writing {
            Writing::Busy => false,
            Writing::Waiting => rung.marked.is_empty(),
            Writing::Stopped => true,
        }
    }

    /// The rings, and the writer's waits for one.
    pub fn traffic(&self) -> Traffic {
        let rung = self.lock();
        Traffic {
            rings: rung.rings,
            sleeps: rung.sleeps,
            ..Traffic::default()
        }
    }

    /// The messages the connection has sent, and those it has taken in.
    pub fn moved(&self) -> (u64, u64) {
        let sent = self.sent.load(Ordering::SeqCst);
        (sent, self.received.load(Ordering::SeqCst))
    }

    fn lock(&self) -> MutexGuard<'_, Rung> {
        self.rung.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One connection's crossing edges, by graph edge index.
pub(super) struct Link {
    peer: u32,
    stream: UnixStream,
    bell: Arc<Bell>,
    events: Events,
    outgoing: BTreeMap<u32, Outgoing>,
    incoming: BTreeMap<u32, Incoming>,
}

struct Outgoing {
    /// The producer, by its index among this process's tasks.
    task: usize,
    sending: Sending,
    /// The consumer gave its buffer back, and no frame has gone since.
    credit: bool,
    /// A frame taken from the producer, waiting for a credit.
    waiting: Option<(Box<[u8]>, usize)>,
    ended: bool,
}

struct Incoming {
    /// The consumer, by its index among this process's tasks.
    task: usize,
    receiving: Receiving,
    ended: bool,
}

/// A link's writer and reader, running.
pub(super) type Running = (
    JoinHandle<Result<Traffic, NativeError>>,
    JoinHandle<Result<Traffic, NativeError>>,
);

impl Link {
    pub fn new(peer: u32, stream: UnixStream, bell: Arc<Bell>, events: Events) -> Self {
        Self {
            peer,
            stream,
            bell,
            events,
            outgoing: BTreeMap::new(),
            incoming: BTreeMap::new(),
        }
    }

    pub fn carry(&mut self, crossing: Crossing) {
        let edge = crossing.wire as u32;
        match crossing.far {
            Far::Sending(sending) => {
                let outgoing = Outgoing {
                    task: crossing.task,
                    sending,
                    credit: false,
                    waiting: None,
                    ended: false,
                };
                self.outgoing.insert(edge, outgoing);
            }
            Far::Receiving(receiving) => {
                let incoming = Incoming {
                    task: crossing.task,
                    receiving,
                    ended: false,
                };
                self.incoming.insert(edge, incoming);
            }
        }
    }

    /// Start the link's writer and reader, each on its own thread. Each fails the run here as
    /// it fails.
    pub fn start(self) -> io::Result<Running> {
        let reading = self.stream.try_clone()?;
        let writer = Writer {
            peer: self.peer,
            stream: self.stream,
            bell: Arc::clone(&self.bell),
            events: self.events.clone(),
            outgoing: self.outgoing,
            traffic: Traffic::default(),
        };
        let reader = Reader {
            peer: self.peer,
            stream: reading,
            bell: self.bell,
            events: self.events,
            incoming: self.incoming,
            traffic: Traffic::default(),
        };
        let writing = std::thread::Builder::new()
            .name(format!("to process {}", self.peer))
            .spawn(move || writer.run())?;
        let reading = std::thread::Builder::new()
            .name(format!("from process {}", self.peer))
            .spawn(move || reader.run())?;
        Ok((writing, reading))
    }
}

struct Writer {
    peer: u32,
    stream: UnixStream,
    bell: Arc<Bell>,
    events: Events,
    outgoing: BTreeMap<u32, Outgoing>,
    traffic: Traffic,
}

impl Writer {
    fn run(mut self) -> Result<Traffic, NativeError> {
        let written = self.write();
        self.bell.stopped();
        fail_on(&self.events, written.map(|()| self.traffic))
    }

    fn write(&mut self) -> Result<(), NativeError> {
        let mut marked = Vec::new();
        let mut known = Known::default();
        loop {
            known = self.bell.wait(known, &mut marked);
            if known.inbound == Inbound::Broken {
                return Ok(());
            }
            for (edge, marks) in marked.drain(..) {
                if marks & GAVE_BACK != 0 {
                    self.send(Header::Credit { edge }, &[])?;
                    self.traffic.credits_sent += 1;
                }
                if marks & (PUBLISHED | CREDITED) != 0 || marks == 0 {
                    self.pump(edge, marks & CREDITED != 0)?;
                }
            }
            let open = self.outgoing.iter().find(|(_, out)| !out.ended);
            match open.map(|(edge, _)| *edge) {
                None if known.over => return self.send(Header::Bye, &[]),
                Some(edge) if known.inbound == Inbound::SaidBye => {
                    let error = format!("said bye before edge {edge}'s end");
                    return Err(peer_error(self.peer, error));
                }
                _ => {}
            }
        }
    }

    /// Send `edge`'s frames while it has a credit, then its end once every frame is sent.
    fn pump(&mut self, edge: u32, credited: bool) -> Result<(), NativeError> {
        let peer = self.peer;
        let refuse = |error: String| peer_error(peer, format!("edge {edge}: {error}"));
        let out = self
            .outgoing
            .get_mut(&edge)
            .ok_or_else(|| refuse("a credit for an edge this connection does not carry".into()))?;
        // A consumer gives its buffer back once more after the end it read.
        out.credit |= credited && !out.ended;
        while !out.ended {
            if out.waiting.is_none() {
                match out.sending.next().map_err(refuse)? {
                    None => return Ok(()),
                    Some(Item::Published(buf, len)) => out.waiting = Some((buf, len)),
                    Some(end) => {
                        let header = match end {
                            Item::End => Header::End { edge },
                            _ => Header::Absent { edge },
                        };
                        let sent = &self.bell.sent;
                        send(&mut self.stream, &mut self.traffic, sent, peer, header, &[])?;
                        out.ended = true;
                        tell(&self.events, &mut self.traffic, Event::Release);
                        return Ok(());
                    }
                }
            }
            if !out.credit {
                return Ok(());
            }
            let (buf, len) = out.waiting.take().expect("a frame waits");
            let header = Header::Data {
                edge,
                len: len as u32,
            };
            send(
                &mut self.stream,
                &mut self.traffic,
                &self.bell.sent,
                peer,
                header,
                &buf[..len],
            )?;
            (self.traffic.frames_sent, self.traffic.bytes_sent) = (
                self.traffic.frames_sent + 1,
                self.traffic.bytes_sent + len as u64,
            );
            out.credit = false;
            // The producer is woken only if it waits for its buffer back (`edge.rs`).
            if out.sending.give_back(buf).map_err(refuse)? {
                tell(&self.events, &mut self.traffic, Event::Wake(out.task));
            }
        }
        Ok(())
    }

    fn send(&mut self, header: Header, payload: &[u8]) -> Result<(), NativeError> {
        send(
            &mut self.stream,
            &mut self.traffic,
            &self.bell.sent,
            self.peer,
            header,
            payload,
        )
    }
}

/// Write `header` and its frame's bytes, timed, and count the message `sent`.
fn send(
    stream: &mut UnixStream,
    traffic: &mut Traffic,
    sent: &AtomicU64,
    peer: u32,
    header: Header,
    payload: &[u8],
) -> Result<(), NativeError> {
    let writing = Instant::now();
    let mut socket = Counted {
        stream,
        calls: &mut traffic.writes,
    };
    let written = socket
        .write_all(&header.encode())
        .and_then(|()| socket.write_all(payload));
    traffic.write_time += writing.elapsed();
    written.map_err(|err| closed(peer, format!("writing: {err}")))?;
    sent.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

struct Reader {
    peer: u32,
    stream: UnixStream,
    /// This connection's writer's bell, which the credits ring.
    bell: Arc<Bell>,
    events: Events,
    incoming: BTreeMap<u32, Incoming>,
    traffic: Traffic,
}

impl Reader {
    fn run(mut self) -> Result<Traffic, NativeError> {
        let read = self.read();
        self.bell.inbound(match read {
            Ok(()) => Inbound::SaidBye,
            Err(_) => Inbound::Broken,
        });
        fail_on(&self.events, read.map(|()| self.traffic))
    }

    fn read(&mut self) -> Result<(), NativeError> {
        let peer = self.peer;
        loop {
            let mut header = [0u8; HEADER];
            let mut socket = Counted {
                stream: &mut self.stream,
                calls: &mut self.traffic.reads,
            };
            socket.read_exact(&mut header).map_err(|err| {
                let error = match err.kind() {
                    io::ErrorKind::UnexpectedEof => "closed before its end".into(),
                    _ => format!("reading: {err}"),
                };
                closed(peer, error)
            })?;
            let header = Header::decode(&header).map_err(|error| peer_error(peer, error))?;
            let bye = header == Header::Bye;
            match header {
                Header::Credit { edge } => self.bell.ring(edge, CREDITED),
                Header::Data { edge, len } => self.frame(edge, len as usize)?,
                Header::End { edge } => self.end(edge, Item::End)?,
                Header::Absent { edge } => self.end(edge, Item::Absent)?,
                Header::Bye if self.incoming.values().all(|into| into.ended) => {}
                Header::Bye => return Err(peer_error(peer, "said bye before every end".into())),
            }
            // Handed on: its wake or its credit is on its way.
            self.bell.received.fetch_add(1, Ordering::SeqCst);
            if bye {
                return Ok(());
            }
        }
    }

    /// Read a frame straight into the buffer its consumer gave back, and publish it.
    fn frame(&mut self, edge: u32, len: usize) -> Result<(), NativeError> {
        let peer = self.peer;
        let refuse = |error: String| peer_error(peer, format!("edge {edge}: {error}"));
        let into = incoming(&mut self.incoming, edge).map_err(refuse)?;
        let mut buf = into
            .receiving
            .free()
            .map_err(refuse)?
            .ok_or_else(|| refuse("a frame without a credit".into()))?;
        if len > buf.len() {
            return Err(refuse(format!("a frame of {len} bytes for {}", buf.len())));
        }
        let reading = Instant::now();
        let mut socket = Counted {
            stream: &mut self.stream,
            calls: &mut self.traffic.reads,
        };
        socket
            .read_exact(&mut buf[..len])
            .map_err(|err| closed(peer, format!("edge {edge}: reading: {err}")))?;
        self.traffic.read_time += reading.elapsed();
        (self.traffic.frames_received, self.traffic.bytes_received) = (
            self.traffic.frames_received + 1,
            self.traffic.bytes_received + len as u64,
        );
        into.receiving
            .publish(Item::Published(buf, len))
            .map_err(refuse)?;
        tell(&self.events, &mut self.traffic, Event::Wake(into.task));
        Ok(())
    }

    fn end(&mut self, edge: u32, end: Item) -> Result<(), NativeError> {
        let peer = self.peer;
        let refuse = |error: String| peer_error(peer, format!("edge {edge}: {error}"));
        let into = incoming(&mut self.incoming, edge).map_err(refuse)?;
        into.receiving.publish(end).map_err(refuse)?;
        into.ended = true;
        tell(&self.events, &mut self.traffic, Event::Wake(into.task));
        tell(&self.events, &mut self.traffic, Event::Release);
        Ok(())
    }
}

/// A socket whose calls are counted: each is one system call.
struct Counted<'a> {
    stream: &'a mut UnixStream,
    calls: &'a mut u64,
}

impl Write for Counted<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        *self.calls += 1;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        *self.calls += 1;
        self.stream.read(buf)
    }
}

/// Send the executor `event`, counted.
fn tell(events: &Events, traffic: &mut Traffic, event: Event) {
    traffic.events += 1;
    events.send(event);
}

/// An edge this connection carries in that has not ended.
fn incoming(incoming: &mut BTreeMap<u32, Incoming>, edge: u32) -> Result<&mut Incoming, String> {
    match incoming.get_mut(&edge) {
        Some(into) if !into.ended => Ok(into),
        Some(_) => Err("a frame after the end".into()),
        None => Err("an edge this connection does not carry".into()),
    }
}

fn peer_error(process: u32, error: String) -> NativeError {
    NativeError::Peer { process, error }
}

fn closed(process: u32, error: String) -> NativeError {
    NativeError::Closed { process, error }
}

/// Fail the run with a link's error, if it is still running, and hand the result on.
fn fail_on(events: &Events, result: Result<Traffic, NativeError>) -> Result<Traffic, NativeError> {
    if let Err(error) = &result {
        events.send(Event::Fail(error.clone()));
    }
    result
}

impl Traffic {
    pub(super) fn absorb(&mut self, other: Traffic) {
        self.frames_sent += other.frames_sent;
        self.bytes_sent += other.bytes_sent;
        self.credits_sent += other.credits_sent;
        self.frames_received += other.frames_received;
        self.bytes_received += other.bytes_received;
        self.write_time += other.write_time;
        self.read_time += other.read_time;
        self.writes += other.writes;
        self.reads += other.reads;
        self.rings += other.rings;
        self.sleeps += other.sleeps;
        self.events += other.events;
    }
}
