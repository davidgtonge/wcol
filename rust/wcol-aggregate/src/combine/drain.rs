//! Draining a combiner: a flush's groups, or forwarded rows, written a frame at a time.

use super::{keyed, run_at, CombineError, Combiner, Forwarded, COMBINING};
use crate::bypass;
use crate::frame::{self, Label, RawRows};
use crate::pack::Packing;
use crate::stream::HEADER_BYTES;
use crate::table::{clear, TableRows};

/// What `order` holds, while its frames are taken.
#[derive(Clone, Copy)]
pub(super) enum Source {
    /// A flush's group ids; `rows` went into them, and `sent` bytes of frames went before them,
    /// for Adaptive.
    Table { rows: u64, sent: u64 },
    /// A lent batch's rows, which the caller lends again for each frame.
    Forwarded,
}

pub(super) enum Drain {
    None,
    /// `order[next..end]` waits to be written, `partition`'s run first.
    Frames {
        source: Source,
        next: usize,
        end: usize,
        partition: u32,
        /// Passed rows to put on the next frame (zero after the first).
        passed: u64,
    },
    /// The open Raw frames wait to be closed, `partition`'s first.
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

impl Drain {
    pub(super) fn busy(&self) -> bool {
        !matches!(self, Drain::None)
    }
}

impl Combiner {
    /// Whether the next frame reads forwarded rows: the caller lends them to
    /// [`Self::next_frame_into`].
    pub fn needs_rows(&self) -> bool {
        matches!(
            self.drain,
            Drain::Frames {
                source: Source::Forwarded,
                ..
            }
        )
    }

    /// The partition of the frame [`Combiner::next_frame_into`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        match self.drain {
            Drain::None => None,
            Drain::Frames { partition, .. } | Drain::Close { partition } => Some(partition),
        }
    }

    /// Write the next frame into `out`, the slot of its partition ([`Self::next_partition`]):
    /// the table's groups, or a frame closing, go whole; forwarded rows join their partition's
    /// Raw frame, open in the slot until it is full or closed. The last frame ends the flush,
    /// the table empty again; `None` when no flush has frames left. An `out` shorter than
    /// `frame_bytes` is backpressure: nothing written, drain unchanged. A forwarded drain
    /// reads its rows from `rows`, the [`Forwarded`] given to [`Self::forward`].
    ///
    /// An open frame is the bytes of the slot it was opened in: the caller lends that slot,
    /// none of it sent, each time the partition is next, until the frame closes.
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<Wrote>, CombineError> {
        if out.len() < self.config.frame_bytes {
            return Ok(None);
        }
        let (source, next, end, partition, passed) = match self.drain {
            Drain::None => return Ok(None),
            Drain::Close { partition } => {
                let wrote = self.closed(out, partition)?;
                self.drain = match self.open_from(partition + 1) {
                    Some(partition) => Drain::Close { partition },
                    None => Drain::None,
                };
                return Ok(Some(wrote));
            }
            Drain::Frames {
                source,
                next,
                end,
                partition,
                passed,
            } => (source, next, end, partition, passed),
        };
        let (n, wrote) = match (source, rows) {
            (Source::Table { .. }, _) => {
                let (schema, payload) =
                    (&self.config.schema, self.config.frame_bytes - HEADER_BYTES);
                let Some(table) = self.table.as_ref() else {
                    return Err(CombineError::Internal("a table drain without its table"));
                };
                let run = &self.order[next..self.starts[partition as usize] as usize];
                let mut rows = TableRows {
                    table,
                    ids: run.iter().copied(),
                    at: table.states().starts(),
                    row: &mut self.row,
                };
                let (n, _) = frame::fitting(schema, payload, &mut rows);
                if n == 0 {
                    return Err(no_room());
                }
                rows.ids = run[..n].iter().copied();
                let len = frame::encode(out, schema, Label::NONE, passed, rows);
                self.stats.sent.note(len, n);
                (n, Wrote::Frame { partition, len })
            }
            (Source::Forwarded, Some(rows)) => self.join(out, rows, partition, next)?,
            (Source::Forwarded, None) => {
                return Err(CombineError::Internal("a forwarded drain without its rows"));
            }
        };
        let next = next + n;
        if next < end {
            self.drain = Drain::Frames {
                source,
                next,
                end,
                partition: run_at(&self.starts, next),
                passed: 0,
            };
            return Ok(Some(wrote));
        }
        // The table stays whole until its groups are written.
        self.drain = Drain::None;
        if let (Source::Table { rows, sent }, Some(table)) = (source, self.table.as_mut()) {
            clear(table);
            self.intake = bypass::next(self.intake, COMBINING);
            table.set_find(self.intake.find());
            self.maybe_adapt(rows, end, self.stats.sent.bytes - sent);
        }
        Ok(Some(wrote))
    }

    /// Put `partition`'s forwarded rows, its run of the order from `next`, in its frame open in
    /// `out`, opening one there if it has none, as many as fit; then close the frame if it is
    /// full, or these rows cannot join it. Returns how many rows went in, and what was written.
    // Kept out of `next_frame_into`, so the row-at-a-time key reads are inlined into the loop
    // that writes them.
    #[inline(never)]
    fn join(
        &mut self,
        out: &mut [u8],
        rows: &Forwarded,
        partition: u32,
        next: usize,
    ) -> Result<(usize, Wrote), CombineError> {
        let schema = &self.config.schema;
        // The inputs `forward` laid the rows out by.
        if rows.inputs.len() != schema.aggs().len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        let p = partition as usize;
        let ids = &self.order[next..self.starts[p] as usize];
        let keyed = keyed(schema, rows);
        let open = match self.open[p] {
            Some(open) => {
                let head = &out[frame::raw_parts(schema, open.room)[3]..];
                if !self.shape.joins(head, rows.inputs) {
                    return Ok((0, self.closed(out, partition)?));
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
                let (head, row) = (
                    self.shape.head_bytes(rows.inputs.len()),
                    self.shape.row_bytes(),
                );
                let payload = self.config.frame_bytes - HEADER_BYTES;
                let room =
                    frame::raw_room(schema, payload, head, row, key_len).ok_or_else(no_room)?;
                let inputs = frame::raw_parts(schema, room)[3];
                self.shape.put_head(&mut out[inputs..], rows.inputs);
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
        self.shape
            .put_rows(section, cap, at, rows.inputs, &ids[..n]);
        self.open[p] = Some(Open { held, ..open });
        if n < ids.len() || held.rows == cap {
            return Ok((n, self.closed(out, partition)?));
        }
        Ok((n, Wrote::Held { partition }))
    }

    /// Close `partition`'s open frame in `out`, with the passed rows not yet sent.
    fn closed(&mut self, out: &mut [u8], partition: u32) -> Result<Wrote, CombineError> {
        let Open { room, held } = self.open[partition as usize]
            .take()
            .ok_or(CombineError::Internal("a frame closed that is not open"))?;
        let passed = core::mem::take(&mut self.passed);
        let len = frame::close_raw(out, &self.config.schema, room, held, passed);
        self.stats.sent.note(len, held.rows);
        Ok(Wrote::Frame { partition, len })
    }
}

fn no_room() -> CombineError {
    CombineError::Internal("a group does not fit an empty frame")
}
