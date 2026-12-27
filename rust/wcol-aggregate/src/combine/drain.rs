//! Draining a combiner: a flush's groups, or forwarded rows, written a frame at a time.

use super::{keyed, run_at, CombineError, Combiner, Common, Forwarded, Local, Mode};
use crate::frame::{self, Label, RawRows};
use crate::pack::Packing;
use crate::stream::HEADER_BYTES;
use crate::table::TableRows;
use core::mem::take;

/// A flush's frames, waiting to be taken: the groups `order[next..end]` go in them,
/// `partition`'s run first.
pub(super) struct Flush {
    next: usize,
    end: usize,
    partition: u32,
    /// Passed rows to put on the next frame (zero after the first).
    passed: u64,
}

impl Flush {
    /// `groups`, sorted by partition, `partition`'s first.
    pub(super) fn sorted(groups: usize, partition: u32, passed: u64) -> Self {
        Self {
            next: 0,
            end: groups,
            partition,
            passed,
        }
    }
}

/// Forwarding: rows join the Raw frames open in their partitions' slots.
pub(super) struct Forward {
    /// Each partition's Raw frame left open in its slot, if any.
    open: Box<[Option<Open>]>,
    drain: Drain,
}

/// What a forwarding combiner's next frame is.
#[derive(Clone, Copy)]
enum Drain {
    None,
    /// The lent batch's rows `order[next..end]` wait to join their frames, `partition`'s run
    /// first: the caller lends the batch again for each frame.
    Rows {
        next: usize,
        end: usize,
        partition: u32,
    },
    /// The open frames wait to be closed, `partition`'s first.
    Close {
        partition: u32,
    },
}

/// A partition's Raw frame, open in its slot for more forwarded rows: its room, and what it
/// holds.
#[derive(Clone, Copy)]
pub(super) struct Open {
    room: RawRows,
    held: RawRows,
}

/// What [`Combiner::next_frame_into`] did with the slot it was lent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wrote {
    /// `partition`'s frame, `len` bytes of it, header included, is closed: it goes.
    Frame { partition: u32, len: usize },
    /// Forwarded rows joined `partition`'s frame, open in the slot: the slot keeps it, and is
    /// lent for the partition again until it closes.
    Held { partition: u32 },
}

impl Combiner {
    /// Whether the next frame reads forwarded rows: the caller lends them to
    /// [`Self::next_frame_into`].
    pub fn needs_rows(&self) -> bool {
        match &self.mode {
            Mode::Local(_) => false,
            Mode::Forward(forward) => forward.needs_rows(),
        }
    }

    /// The partition of the frame [`Combiner::next_frame_into`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        match &self.mode {
            Mode::Local(local) => local.drain.as_ref().map(|flush| flush.partition),
            Mode::Forward(forward) => match forward.drain {
                Drain::None => None,
                Drain::Rows { partition, .. } | Drain::Close { partition } => Some(partition),
            },
        }
    }

    /// Write the next frame into `out`, the slot of its partition ([`Self::next_partition`]):
    /// the table's groups, or a frame closing, go whole; forwarded rows join their partition's
    /// Raw frame, open in the slot until it is full or closed. The last frame ends the flush,
    /// the table empty again; `None` when no flush has frames left. An `out` shorter than
    /// `frame_bytes` is backpressure: nothing written, drain unchanged. A forwarded drain
    /// reads its rows from `rows`, the [`Forwarded`] given to [`super::Forwarding::forward`].
    ///
    /// An open frame is the bytes of the slot it was opened in: the caller lends that slot,
    /// none of it sent, each time the partition is next, until the frame closes.
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<Wrote>, CombineError> {
        let c = &mut self.common;
        if out.len() < c.config.frame_bytes {
            return Ok(None);
        }
        match &mut self.mode {
            Mode::Forward(forward) => forward.next_frame(c, out, rows),
            Mode::Local(local) => {
                let Some((wrote, forward)) = local.next_frame(c, out)? else {
                    return Ok(None);
                };
                if let Some(forward) = forward {
                    self.mode = Mode::Forward(forward);
                }
                Ok(Some(wrote))
            }
        }
    }
}

impl Local {
    /// Write the flush's next frame into `out`, if one waits. With the last, the table is empty
    /// again, or gone for what forwards from here on ([`Local::refill`]).
    // Kept out of `next_frame_into`, as `Forward::join` is.
    #[inline(never)]
    fn next_frame(
        &mut self,
        c: &mut Common,
        out: &mut [u8],
    ) -> Result<Option<(Wrote, Option<Forward>)>, CombineError> {
        let Some(flush) = &mut self.drain else {
            return Ok(None);
        };
        let (schema, payload) = (&c.config.schema, c.config.frame_bytes - HEADER_BYTES);
        let (partition, groups) = (flush.partition, flush.end);
        let run = &c.order[flush.next..c.starts[partition as usize] as usize];
        let mut rows = TableRows {
            table: &self.table,
            ids: run.iter().copied(),
            at: self.table.states().starts(),
            row: &mut self.row,
        };
        let (n, _) = frame::fitting(schema, payload, &mut rows);
        if n == 0 {
            return Err(no_room());
        }
        rows.ids = run[..n].iter().copied();
        let len = frame::encode(out, schema, Label::NONE, take(&mut flush.passed), rows);
        c.stats.sent.note(len, n);
        if let Some(adapt) = &mut self.adapt {
            adapt.sent += len as u64;
        }
        flush.next += n;
        let wrote = Wrote::Frame { partition, len };
        if flush.next < groups {
            flush.partition = run_at(&c.starts, flush.next);
            return Ok(Some((wrote, None)));
        }
        // The table stays whole until its groups are written.
        self.drain = None;
        Ok(Some((wrote, self.refill(c, groups))))
    }
}

impl Forward {
    /// Forwarding, no frame open yet: `open` has a place for each partition's.
    pub(super) fn new(open: Box<[Option<Open>]>) -> Self {
        Self {
            open,
            drain: Drain::None,
        }
    }

    pub(super) fn busy(&self) -> bool {
        !matches!(self.drain, Drain::None)
    }

    pub(super) fn needs_rows(&self) -> bool {
        matches!(self.drain, Drain::Rows { .. })
    }

    /// Whether no frame waits, and none is open.
    pub(super) fn is_empty(&self) -> bool {
        !self.busy() && self.open.iter().all(Option::is_none)
    }

    /// Have the lent batch's `rows`, sorted by partition, `partition`'s first, join their frames.
    pub(super) fn sorted(&mut self, rows: usize, partition: u32) {
        self.drain = Drain::Rows {
            next: 0,
            end: rows,
            partition,
        };
    }

    /// Start closing the open frames ([`Combiner::close`]).
    pub(super) fn close(&mut self) {
        if !self.busy() {
            self.drain = self.close_from(0);
        }
    }

    /// The first partition's frame open from `from` on, to close.
    fn close_from(&self, from: usize) -> Drain {
        let open = self.open[from..].iter().position(Option::is_some);
        open.map_or(Drain::None, |after| Drain::Close {
            partition: (from + after) as u32,
        })
    }

    /// Put the lent batch's next rows in their partition's frame, or close the next open one,
    /// in `out`, if either waits. Passed rows go on the next frame to close.
    fn next_frame(
        &mut self,
        c: &mut Common,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<Wrote>, CombineError> {
        let (wrote, then) = match self.drain {
            Drain::None => return Ok(None),
            Drain::Close { partition } => {
                let wrote = self.closed(c, out, partition)?;
                (wrote, self.close_from(partition as usize + 1))
            }
            Drain::Rows {
                next,
                end,
                partition,
            } => {
                let rows =
                    rows.ok_or(CombineError::Internal("a forwarded drain without its rows"))?;
                let (n, wrote) = self.join(c, out, rows, partition, next)?;
                let next = next + n;
                let then = match next < end {
                    true => Drain::Rows {
                        next,
                        end,
                        partition: run_at(&c.starts, next),
                    },
                    false => Drain::None,
                };
                (wrote, then)
            }
        };
        self.drain = then;
        Ok(Some(wrote))
    }

    /// Put `partition`'s forwarded rows, its run of the order from `next`, in its frame open in
    /// `out`, opening one there if it has none, as many as fit; then close the frame if it is
    /// full, or these rows cannot join it. Returns how many rows went in, and what was written.
    // Kept out of `next_frame`, so the row-at-a-time key reads are inlined into the loop
    // that writes them.
    #[inline(never)]
    fn join(
        &mut self,
        c: &mut Common,
        out: &mut [u8],
        rows: &Forwarded,
        partition: u32,
        next: usize,
    ) -> Result<(usize, Wrote), CombineError> {
        let schema = &c.config.schema;
        // The inputs `forward` laid the rows out by.
        if rows.inputs.len() != schema.aggs().len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        let p = partition as usize;
        let ids = &c.order[next..c.starts[p] as usize];
        let keyed = keyed(schema, rows);
        let open = match self.open[p] {
            Some(open) => {
                let head = &out[frame::raw_parts(schema, open.room)[3]..];
                if !c.shape.joins(head, rows.inputs) {
                    return Ok((0, self.closed(c, out, partition)?));
                }
                open
            }
            None => {
                let key_len = match schema.packing() {
                    Packing::Fixed(fixed) => fixed.key_len(),
                    // Room for keys as long as these on average, and for the first.
                    Packing::Canonical => {
                        let lens = ids.iter().map(|&row| keyed(row).0.len());
                        let first = lens.clone().next().unwrap_or(0);
                        lens.sum::<usize>().div_ceil(ids.len().max(1)).max(first)
                    }
                };
                let (head, row) = (c.shape.head_bytes(rows.inputs.len()), c.shape.row_bytes());
                let payload = c.config.frame_bytes - HEADER_BYTES;
                let room =
                    frame::raw_room(schema, payload, head, row, key_len).ok_or_else(no_room)?;
                let inputs = frame::raw_parts(schema, room)[3];
                c.shape.put_head(&mut out[inputs..], rows.inputs);
                Open {
                    room,
                    held: RawRows::default(),
                }
            }
        };
        let keys = ids.iter().map(
            #[inline(always)]
            |&row| keyed(row),
        );
        let held = frame::put_raw_keys(out, schema, open.room, open.held, keys);
        if held.rows == 0 {
            return Err(no_room());
        }
        let n = held.rows - open.held.rows;
        let inputs = frame::raw_parts(schema, open.room)[3];
        let (cap, at) = (open.room.rows, open.held.rows);
        let section = &mut out[inputs..];
        c.shape.put_rows(section, cap, at, rows.inputs, &ids[..n]);
        self.open[p] = Some(Open { held, ..open });
        if n < ids.len() || held.rows == cap {
            return Ok((n, self.closed(c, out, partition)?));
        }
        Ok((n, Wrote::Held { partition }))
    }

    /// Close `partition`'s open frame in `out`, with the passed rows not yet sent.
    fn closed(
        &mut self,
        c: &mut Common,
        out: &mut [u8],
        partition: u32,
    ) -> Result<Wrote, CombineError> {
        let Open { room, held } = self.open[partition as usize]
            .take()
            .ok_or(CombineError::Internal("a frame closed that is not open"))?;
        let passed = take(&mut c.passed);
        let len = frame::close_raw(out, &c.config.schema, room, held, passed);
        c.stats.sent.note(len, held.rows);
        Ok(Wrote::Frame { partition, len })
    }
}

fn no_room() -> CombineError {
    CombineError::Internal("a group does not fit an empty frame")
}
