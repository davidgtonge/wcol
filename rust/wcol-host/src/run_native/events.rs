//! What threads outside the threaded executor tell it (`docs/native-host.md` section 5): the
//! reducer server's transport, which holds the far halves of the edges that cross to other
//! processes, sends [`Event`]s, and reads how far the run has got.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::Arc;

use super::NativeError;

/// What a thread outside the executor tells it.
pub enum Event {
    /// An edge end of task `at` moved: wake it.
    Wake(usize),
    /// A crossing end can wake no task again.
    Release,
    /// The outside failed: fail the run.
    Fail(NativeError),
}

/// Where threads outside the executor send it [`Event`]s, until the run is over, and how far
/// it has got.
#[derive(Clone)]
pub struct Events {
    events: SyncSender<Message>,
    passes: Arc<AtomicU64>,
}

/// The executor's side of [`Events`].
pub struct Outside {
    pub(super) events: Receiver<Message>,
    /// For the executor to stop the thread that reads `events` once the run is over.
    pub(super) own: SyncSender<Message>,
    /// Crossing ends that may still wake a task, each until its [`Event::Release`].
    pub(super) held: usize,
    pub(super) passes: Arc<AtomicU64>,
}

pub(super) enum Message {
    Event(Event),
    /// The run is over: sent by the executor itself.
    Over,
}

/// A channel of `capacity` events from outside the executor, for a run whose `held` crossing
/// ends may each wake a task until released. A full channel makes its sender wait.
pub fn outside(held: usize, capacity: usize) -> (Events, Outside) {
    let (tx, rx) = sync_channel(capacity.max(1));
    let passes = Arc::new(AtomicU64::new(0));
    let outside = Outside {
        events: rx,
        own: tx.clone(),
        held,
        passes: Arc::clone(&passes),
    };
    (Events { events: tx, passes }, outside)
}

impl Events {
    /// Send `event`. Once the run is over nothing reads it.
    pub fn send(&self, event: Event) {
        let _ = self.events.send(Message::Event(event));
    }

    /// The tasks' passes so far that made progress: moved data on an edge, took or completed
    /// I/O, or stepped. It rises while the run works, its spill included, and stops while
    /// every task waits, or one hangs.
    pub fn passes(&self) -> u64 {
        self.passes.load(Ordering::Relaxed)
    }
}
