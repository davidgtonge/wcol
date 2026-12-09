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
mod tests {
    use super::*;
    use crate::testing::Rng;

    const LIMITS: Limits = Limits {
        read_bytes: 10,
        gap_bytes: 2,
        ahead: 1,
    };

    fn chunks(ranges: &[(u64, u64)]) -> Vec<Chunk> {
        ranges.iter().map(|&(s, e)| Chunk::new(s, e)).collect()
    }

    fn reads(next: Option<Next>) -> (u64, usize) {
        match next {
            Some(Next::Read { at, len, .. }) => (at, len),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn reads_run_on_into_adjacent_unread_chunks() {
        let at_start = |c: &[Chunk]| reads(next(&[Buffer::Free], c, &[0], |i| c[i].start, LIMITS));
        // Adjacent, and across a gap of 2, but not 3.
        assert_eq!(
            at_start(&chunks(&[(0, 3), (3, 5), (7, 8), (11, 12)])),
            (0, 8)
        );
        assert_eq!(at_start(&chunks(&[(0, 3), (6, 8)])), (0, 3));
        // Up to the read's size.
        assert_eq!(at_start(&chunks(&[(0, 3), (3, 50)])), (0, 10));
        // Not into a chunk only its gap would reach.
        assert_eq!(at_start(&chunks(&[(0, 9), (11, 20)])), (0, 9));
        // Not into a chunk read in part, nor one before.
        let mut c = chunks(&[(0, 3), (3, 6), (6, 8)]);
        c[1].cursor = 4;
        assert_eq!(at_start(&c), (0, 3));
        assert_eq!(at_start(&chunks(&[(5, 7), (0, 5)])), (5, 2));
        // Within a chunk, from its cursor.
        let mut c = chunks(&[(0, 30)]);
        c[0].cursor = 25;
        assert_eq!(
            reads(next(&[Buffer::Free], &c, &[0], |_| 25, LIMITS)),
            (25, 5)
        );
    }

    #[test]
    fn issued_reads_move_on_the_cursors_of_the_chunks_they_hold() {
        let mut c = chunks(&[(0, 3), (3, 5), (7, 20), (30, 40)]);
        let mut buffers = [Buffer::Free];
        let read = Read {
            op: Op(1),
            at: 0,
            len: 10,
        };
        issue(&mut buffers, &mut c, 0, read);
        assert_eq!(buffers, [Buffer::Reading(read)]);
        let cursors: Vec<u64> = c.iter().map(|c| c.cursor).collect();
        assert_eq!(cursors, [3, 5, 10, 30]);
    }

    #[test]
    fn completions_for_reads_not_in_flight_change_nothing() {
        let read = |op| Read {
            op: Op(op),
            at: 0,
            len: 1,
        };
        let mut buffers = [
            Buffer::Reading(read(1)),
            Buffer::Free,
            Buffer::Reading(read(2)),
        ];
        assert_eq!(complete(&mut buffers, Op(2)), Some(2));
        let after = buffers;
        assert_eq!(complete(&mut buffers, Op(2)), None);
        assert_eq!(complete(&mut buffers, Op(7)), None);
        assert_eq!(buffers, after);
        assert_eq!(buffers[2], Buffer::Filled(read(2)));
    }

    #[test]
    fn a_buffer_is_free_once_its_read_bytes_are_taken() {
        let c = chunks(&[(0, 4), (6, 20)]);
        let mut c = c;
        let read = Read {
            op: Op(1),
            at: 0,
            len: 10,
        };
        let mut buffers = [Buffer::Free];
        issue(&mut buffers, &mut c, 0, read);
        complete(&mut buffers, Op(1));
        let after = |taken: [u64; 2]| {
            let mut b = buffers;
            release(&mut b, &c, |i| taken[i]);
            b[0] == Buffer::Free
        };
        assert!(!after([4, 9]));
        assert!(!after([3, 10]));
        // The gap holds nothing, nor does the rest of the second chunk, not read here.
        assert!(after([4, 10]));
        // Bytes of chunks no longer read hold nothing.
        let mut b = buffers;
        release(&mut b, &[], |_| 0);
        assert_eq!(b[0], Buffer::Free);
        // A read in flight is not freed.
        let mut b = [Buffer::Reading(read)];
        release(&mut b, &c, |i| c[i].end);
        assert_eq!(b[0], Buffer::Reading(read));
    }

    /// Reads other than the head's leave at most `ahead` buffers holding no byte it needs, and
    /// the head's are issued regardless.
    #[test]
    fn reading_ahead_never_takes_the_heads_buffers() {
        let limits = Limits { ahead: 2, ..LIMITS };
        let mut c = chunks(&[(0, 100), (200, 300), (400, 500)]);
        let mut buffers = [Buffer::Free; 3];
        let mut op = 0;
        let mut go = |buffers: &mut [Buffer], c: &mut [Chunk], queue: &[usize]| {
            let next = next(buffers, c, queue, |i| c[i].start, limits);
            let (at, len) = reads(next);
            let Some(Next::Read { buffer, .. }) = next else {
                unreachable!()
            };
            op += 1;
            issue(
                buffers,
                c,
                buffer,
                Read {
                    op: Op(op),
                    at,
                    len,
                },
            );
            at
        };
        // Nothing waits for a page: two buffers ahead, then nothing.
        assert_eq!(go(&mut buffers, &mut c, &[]), 0);
        assert_eq!(go(&mut buffers, &mut c, &[]), 10);
        assert_eq!(next(&buffers, &c, &[], |i| c[i].start, limits), None);
        // The third column waits: its read is the head's.
        assert_eq!(go(&mut buffers, &mut c, &[2]), 400);
        // The window is full.
        assert_eq!(next(&buffers, &c, &[2], |i| c[i].start, limits), None);
    }

    /// The design's example: three adjacent columns of two pages each, two buffers, one ahead.
    #[test]
    fn a_head_that_would_wait_forever_drops_the_latest_read() {
        let mut c = chunks(&[(0, 12), (12, 24), (24, 36)]);
        let mut buffers = [Buffer::Free; 2];
        let mut taken = [0, 12, 24];
        for (op, queue) in [(1, [0, 1, 2]), (2, [0, 1, 2])] {
            let next = next(&buffers, &c, &queue, |i| taken[i], LIMITS);
            let (at, len) = reads(next);
            let Some(Next::Read { buffer, .. }) = next else {
                unreachable!()
            };
            issue(
                &mut buffers,
                &mut c,
                buffer,
                Read {
                    op: Op(op),
                    at,
                    len,
                },
            );
            complete(&mut buffers, Op(op));
        }
        assert_eq!(c.iter().map(|c| c.cursor).collect::<Vec<_>>(), [12, 20, 24]);
        // A and B load their first pages; C needs its first.
        taken = [6, 18, 24];
        release(&mut buffers, &c, |i| taken[i]);
        assert!(buffers.iter().all(|b| matches!(b, Buffer::Filled(_))));
        let next = next(&buffers, &c, &[2], |i| taken[i], LIMITS);
        assert_eq!(next, Some(Next::Drop { buffer: 1 }));
        drop_read(&mut buffers, &mut c, 1, |i| taken[i]);
        // A's cursor goes back to the buffer's start, B's to what it has taken.
        assert_eq!(c.iter().map(|c| c.cursor).collect::<Vec<_>>(), [10, 18, 24]);
        assert_eq!(
            reads(super::next(&buffers, &c, &[2], |i| taken[i], LIMITS)),
            (24, 10)
        );
    }

    /// A drop moves back only the cursors of chunks whose last read bytes it held.
    #[test]
    fn a_drop_leaves_other_chunks_read() {
        let mut c = chunks(&[(0, 20), (100, 120)]);
        c[0].cursor = 10;
        c[1].cursor = 110;
        let read = |op, at| Read {
            op: Op(op),
            at,
            len: 10,
        };
        let mut buffers = [Buffer::Filled(read(1, 100)), Buffer::Filled(read(2, 0))];
        drop_read(&mut buffers, &mut c, 1, |i| [0, 100][i]);
        assert_eq!(buffers, [Buffer::Filled(read(1, 100)), Buffer::Free]);
        assert_eq!((c[0].cursor, c[1].cursor), (0, 110));
    }

    /// While a read is in flight, the head waits for it rather than dropping one.
    #[test]
    fn nothing_is_dropped_while_a_read_is_in_flight() {
        let c = chunks(&[(0, 10), (10, 20), (20, 30)]);
        let read = |op, at| Read {
            op: Op(op),
            at,
            len: 10,
        };
        let buffers = [Buffer::Filled(read(1, 0)), Buffer::Reading(read(2, 10))];
        assert_eq!(next(&buffers, &c, &[2], |i| c[i].start, LIMITS), None);
    }

    /// A column of the model: where it is in its chunk's pages.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum State {
        Waiting,
        Loaded,
        Done,
    }

    /// One model scan: row groups of chunks of pages, laid out at random; columns that load
    /// pages from filled buffers as the head of the queue, and batches that run pages out at
    /// random; reads completed in random order, some twice. Counts drops, reads that join
    /// chunks, and finished scans in `stats`.
    fn model(rng: &mut Rng, stats: &mut [usize; 3]) {
        let window = 1 + rng.below(5) as usize;
        let limits = Limits {
            read_bytes: 1 + rng.below(40) as usize,
            gap_bytes: rng.below(4),
            ahead: rng.below(window as u64) as usize,
        };
        let columns = 1 + rng.below(5) as usize;
        let mut at = 0;
        let mut groups: Vec<Vec<Vec<u64>>> = (0..1 + rng.below(4))
            .map(|_| {
                (0..columns)
                    .map(|_| {
                        at += [0, 0, 0, 1, 2, 5][rng.below(6) as usize];
                        let mut ends = vec![at];
                        for _ in 0..1 + rng.below(4) {
                            at += 1 + rng.below(3 * limits.read_bytes as u64);
                            ends.push(at);
                        }
                        ends
                    })
                    .collect()
            })
            .collect();
        // Row groups may be given in any order.
        if rng.below(3) == 0 {
            groups.reverse();
        }
        let mut c: Vec<Chunk> = groups
            .iter()
            .flatten()
            .map(|p| Chunk::new(p[0], *p.last().unwrap()))
            .collect();
        let mut pages: Vec<&[u64]> = groups.iter().flatten().map(|p| &p[1..]).collect();
        let mut taken: Vec<u64> = c.iter().map(|c| c.start).collect();
        let mut state = vec![State::Waiting; columns];
        let mut queue: Vec<usize> = (0..columns).collect();
        let mut buffers = vec![Buffer::Free; window];
        let mut op = 0;
        for steps in 0.. {
            assert!(steps < 1_000_000, "no end");
            release(&mut buffers, &c, |i| taken[i]);
            for (i, chunk) in c.iter().enumerate() {
                assert!(taken[i] <= chunk.cursor && chunk.cursor <= chunk.end);
                let mut at = taken[i];
                while at < chunk.cursor {
                    let held = buffers.iter().find_map(|b| match b {
                        Buffer::Reading(r) | Buffer::Filled(r) if r.holds(at) => Some(r.end()),
                        _ => None,
                    });
                    at = held.unwrap_or_else(|| panic!("a hole at {at} in {chunk:?}"));
                }
            }
            let head = queue.first().copied();
            let load = head.and_then(|h| {
                let at = taken[h];
                buffers.iter().find_map(|b| match b {
                    Buffer::Filled(r) if r.holds(at) => Some((h, r.end())),
                    _ => None,
                })
            });
            let next = next(&buffers, &c, &queue, |i| taken[i], limits);
            let reading: Vec<usize> = (0..window)
                .filter(|&b| matches!(buffers[b], Buffer::Reading(_)))
                .collect();
            let batch = queue.is_empty();
            match rng.below(4) {
                0 if load.is_some() => {
                    let (h, end) = load.unwrap();
                    let page = pages[h][0];
                    taken[h] = end.min(page);
                    if taken[h] == page {
                        pages[h] = &pages[h][1..];
                        state[h] = State::Loaded;
                        queue.remove(0);
                    }
                }
                1 if batch => {
                    if state.iter().all(|&s| s == State::Done) {
                        if c.len() == columns {
                            break;
                        }
                        c.drain(..columns);
                        pages.drain(..columns);
                        taken.drain(..columns);
                        state.fill(State::Waiting);
                        queue.extend(0..columns);
                        continue;
                    }
                    // A batch runs out the pages of some columns, at least one.
                    let loaded: Vec<usize> = (0..columns)
                        .filter(|&i| state[i] == State::Loaded)
                        .collect();
                    let first = loaded[rng.below(loaded.len() as u64) as usize];
                    for i in loaded {
                        if i == first || rng.below(3) == 0 {
                            state[i] = match pages[i].is_empty() {
                                true => State::Done,
                                false => State::Waiting,
                            };
                            if state[i] == State::Waiting {
                                queue.push(i);
                            }
                        }
                    }
                }
                2 if next.is_some() => match next.unwrap() {
                    Next::Read { buffer, at, len } => {
                        assert!(len > 0 && len <= limits.read_bytes);
                        let for_head = head.is_some_and(|h| at == taken[h]);
                        if !for_head {
                            let holds_head = |r: &Read| head.is_some_and(|h| r.holds(taken[h]));
                            let waiting = buffers.iter().filter(|b| match b {
                                Buffer::Free => false,
                                Buffer::Reading(r) | Buffer::Filled(r) => !holds_head(r),
                            });
                            assert!(waiting.count() < limits.ahead);
                        }
                        stats[1] += usize::from(
                            c.iter()
                                .filter(|c| c.start >= at && c.start < at + len as u64)
                                .count()
                                > 1,
                        );
                        op += 1;
                        issue(
                            &mut buffers,
                            &mut c,
                            buffer,
                            Read {
                                op: Op(op),
                                at,
                                len,
                            },
                        );
                    }
                    Next::Drop { buffer } => {
                        stats[0] += 1;
                        drop_read(&mut buffers, &mut c, buffer, |i| taken[i]);
                    }
                },
                3 if !reading.is_empty() => {
                    let Buffer::Reading(read) =
                        buffers[reading[rng.below(reading.len() as u64) as usize]]
                    else {
                        unreachable!()
                    };
                    assert!(complete(&mut buffers, read.op).is_some());
                    // Twice, now and then.
                    if rng.below(4) == 0 {
                        assert_eq!(complete(&mut buffers, read.op), None);
                    }
                }
                _ => {
                    let stuck = load.is_none() && !batch && next.is_none() && reading.is_empty();
                    assert!(!stuck, "deadlock: {buffers:?} {c:?} {queue:?} {taken:?}");
                }
            }
        }
        stats[2] += 1;
    }

    #[test]
    fn model_scans_take_every_byte_in_order_and_always_end() {
        let mut rng = Rng(21);
        // Drops, reads joining chunks, scans.
        let mut stats = [0; 3];
        for _ in 0..3000 {
            model(&mut rng, &mut stats);
        }
        let [drops, joined, scans] = stats;
        assert!(drops > 2000 && joined > 500 && scans == 3000, "{stats:?}");
    }
}
