//! Which reads the scan issues, into which buffers, and when a buffer is free: pure decisions
//! over the read window, the chunks being read, and the load queue. See `docs/scanner.md` §2.
//!
//! A chunk's bytes are read in order. Those from where its column has taken them to its cursor
//! are always in buffers, filled or being filled, so a column never finds a hole. A dropped
//! buffer is the latest read, so it holds the last bytes read of every chunk in it, and moving
//! their cursors back to it keeps that true.

/// A read's id. Ids only increase, so a later read has a larger id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Op(pub u64);

/// A read: `len` bytes of the file from `at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Read {
    pub op: Op,
    pub at: u64,
    pub len: usize,
}

impl Read {
    pub fn end(&self) -> u64 {
        self.at + self.len as u64
    }

    /// Whether byte `at` is one of the read's.
    pub fn holds(&self, at: u64) -> bool {
        self.at <= at && at < self.end()
    }
}

/// A read buffer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Buffer {
    #[default]
    Free,
    /// Lent to the host for a read.
    Reading(Read),
    /// Holding what it read.
    Filled(Read),
}

/// A chunk the scan reads: its bytes in the file, `start..end`, and how far they are read or
/// asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub start: u64,
    pub end: u64,
    pub cursor: u64,
}

impl Chunk {
    pub fn new(start: u64, end: u64) -> Self {
        Self {
            start,
            end,
            cursor: start,
        }
    }

    fn unread(&self) -> bool {
        self.cursor < self.end
    }
}

/// How reads are sized and bounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The most bytes a read takes.
    pub read_bytes: usize,
    /// The widest gap between adjacent chunks that one read bridges.
    pub gap_bytes: u64,
    /// The most buffers holding no byte the queue's head needs, after which only the head's
    /// reads are issued. Below the window, so the head always has a buffer to come.
    pub ahead: usize,
}

/// What to do next with the read window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// Read `len` bytes from `at` into free buffer `buffer`.
    Read { buffer: usize, at: u64, len: usize },
    /// Drop filled buffer `buffer`, the latest read: the queue's head needs a buffer, and no
    /// read in flight or buffer to free will give it one.
    Drop { buffer: usize },
}

/// The next thing to do with the read window, if anything. `chunks` are in the order to read
/// them ahead; `queue` lists, by index in `chunks`, those whose columns wait for a page, the
/// head first; `taken(i)` is how far chunk `i`'s column has taken its bytes. Release spent
/// buffers with [`release`] first.
pub fn next(
    buffers: &[Buffer],
    chunks: &[Chunk],
    queue: &[usize],
    taken: impl Fn(usize) -> u64,
    limits: Limits,
) -> Option<Next> {
    let free = buffers.iter().position(|b| *b == Buffer::Free);
    // The head and its next byte.
    let head = queue.first().map(|&h| (h, taken(h)));
    // Unread, that byte gets a buffer whatever else is held.
    if let Some((h, _)) = head.filter(|&(h, at)| at == chunks[h].cursor && chunks[h].unread()) {
        return match free {
            Some(buffer) => Some(read(buffer, chunks, h, limits)),
            None if buffers.iter().any(|b| matches!(b, Buffer::Reading(_))) => None,
            None => latest(buffers).map(|buffer| Next::Drop { buffer }),
        };
    }
    let free = free?;
    let waiting = buffers.iter().filter(|b| match b {
        Buffer::Free => false,
        Buffer::Reading(read) | Buffer::Filled(read) => !head.is_some_and(|(_, at)| read.holds(at)),
    });
    if waiting.count() >= limits.ahead {
        return None;
    }
    let mut order = queue.iter().copied().chain(0..chunks.len());
    let first = order.find(|&i| chunks[i].unread())?;
    Some(read(free, chunks, first, limits))
}

/// The filled buffer read last.
fn latest(buffers: &[Buffer]) -> Option<usize> {
    let filled = buffers.iter().enumerate().filter_map(|(i, b)| match b {
        Buffer::Filled(read) => Some((read.op, i)),
        _ => None,
    });
    filled.max().map(|(_, i)| i)
}

/// A read into `buffer` from chunk `first`'s cursor, running on into the chunks after it while
/// they are adjacent in the file, within the gap allowed, unread, and some of them fits.
fn read(buffer: usize, chunks: &[Chunk], first: usize, limits: Limits) -> Next {
    let at = chunks[first].cursor;
    let most = at.saturating_add(limits.read_bytes as u64);
    let mut end = chunks[first].end.min(most);
    for (chunk, after) in chunks[first..].iter().zip(&chunks[first + 1..]) {
        let joins = end == chunk.end
            && after.cursor == after.start
            && after.start >= chunk.end
            && after.start - chunk.end <= limits.gap_bytes
            && after.start < most;
        if !joins {
            break;
        }
        end = after.end.min(most);
    }
    Next::Read {
        buffer,
        at,
        len: (end - at) as usize,
    }
}

/// Lend free buffer `buffer` to `read`, and move on the cursor of every chunk whose next bytes
/// it holds.
pub fn issue(buffers: &mut [Buffer], chunks: &mut [Chunk], buffer: usize, read: Read) {
    debug_assert_eq!(buffers[buffer], Buffer::Free);
    buffers[buffer] = Buffer::Reading(read);
    for chunk in chunks.iter_mut().filter(|c| read.holds(c.cursor)) {
        chunk.cursor = chunk.end.min(read.end());
    }
}

/// Mark read `op` filled, returning its buffer; a completion for a read not in flight, stale
/// or a duplicate, changes nothing.
pub fn complete(buffers: &mut [Buffer], op: Op) -> Option<usize> {
    let buffer = buffers
        .iter()
        .position(|b| matches!(b, Buffer::Reading(read) if read.op == op))?;
    if let Buffer::Reading(read) = buffers[buffer] {
        buffers[buffer] = Buffer::Filled(read);
    }
    Some(buffer)
}

/// Free each filled buffer holding no read byte that a column has yet to take: gaps, and bytes
/// of chunks no longer read, hold nothing.
pub fn release(buffers: &mut [Buffer], chunks: &[Chunk], taken: impl Fn(usize) -> u64) {
    for buffer in buffers.iter_mut() {
        let Buffer::Filled(read) = *buffer else {
            continue;
        };
        let holds = |(i, chunk): (usize, &Chunk)| {
            let from = read.at.max(chunk.start);
            let to = read.end().min(chunk.cursor);
            from < to && taken(i) < to
        };
        if !chunks.iter().enumerate().any(holds) {
            *buffer = Buffer::Free;
        }
    }
}

/// Drop filled buffer `buffer`, the latest read, and move back the cursor of every chunk whose
/// last read bytes it holds, to the buffer's start or how far the chunk's bytes are taken.
pub fn drop_read(
    buffers: &mut [Buffer],
    chunks: &mut [Chunk],
    buffer: usize,
    taken: impl Fn(usize) -> u64,
) {
    let Buffer::Filled(read) = buffers[buffer] else {
        unreachable!("only a filled buffer is dropped");
    };
    debug_assert_eq!(latest(buffers), Some(buffer));
    buffers[buffer] = Buffer::Free;
    for (i, chunk) in chunks.iter_mut().enumerate() {
        if read.at < chunk.cursor && chunk.cursor <= read.end() {
            chunk.cursor = read.at.max(taken(i));
        }
    }
}

#[cfg(test)]
mod tests;
