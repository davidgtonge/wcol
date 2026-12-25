//! A partition's rebuild: its segments read back a block at a time, their groups upserted as
//! an input frame's are.

use super::blocks::take_block;
use super::output::output_table;
use super::{next_partition, room, start_spill, Rebuild, READ};
use crate::agg;
use crate::machine::{issue, make_room, upserted};
use crate::run::{self, Next, Segment, Shape};
use crate::table::{upsert, Batch};
use crate::{filled, Charge, Error, Io, Reducer, Then};

/// One move of the rebuild: apply the decoded groups of the block at hand, decode its next
/// ones, or find the next block, reading the segment's next bytes as it needs and taking the
/// segment its header links once it is exhausted.
pub(crate) fn rebuild(r: &mut Reducer) -> Result<(), Error> {
    let b = rebuilding(r)?;
    let (block, decoded, next) = (b.cursor.block, b.decoded.1, b.next);
    let (segment, fetched, shape) = (b.segment, b.cursor.fetched, b.shape);
    if block.n > 0 {
        if next < decoded {
            r.charge(Charge::Upsert);
            return apply_block(r);
        }
        if decoded < block.n {
            r.charge(Charge::Decode);
            return decode_block(r);
        }
        let b = rebuilding_mut(r)?;
        b.cursor.pos += block.len;
        (b.cursor.block, b.decoded, b.next) = (run::Block::default(), (0, 0), 0);
        return Ok(());
    }
    if fetched == 0 {
        return read_segment(r);
    }
    let shape = match shape {
        Some(shape) => shape,
        None => open_segment(r, segment)?,
    };
    let room = room(&r.config);
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let unread = &r.ws.read[b.cursor.pos..b.cursor.end];
    let (place, more) = (run::place(b.cursor), b.cursor.fetched < segment.bytes);
    match run::next(unread, place, more, shape, room, &mut r.ws.decoded) {
        Next::Block(block) => b.cursor.block = block,
        Next::Refill => read_segment(r)?,
        Next::Exhausted => {
            r.stats.spill.read.runs += 1;
            match b.previous.take() {
                Some(previous) => {
                    (b.segment, b.shape) = (previous, None);
                    b.cursor = run::Cursor::default();
                }
                None => end_rebuild(r)?,
            }
        }
        Next::Corrupt => return Err(Error::CorruptRun(segment.run)),
    }
    Ok(())
}

pub(super) const NO_REBUILD: Error = Error::Internal("no partition to rebuild");

fn rebuilding(r: &Reducer) -> Result<&Rebuild, Error> {
    r.rebuild.as_ref().ok_or(NO_REBUILD)
}

fn rebuilding_mut(r: &mut Reducer) -> Result<&mut Rebuild, Error> {
    r.rebuild.as_mut().ok_or(NO_REBUILD)
}

/// The read the rebuild issued has filled `len` bytes after the `keep` left unread.
pub(crate) fn read_done(b: &mut Rebuild, keep: usize, len: usize) {
    b.cursor = run::after_read(b.cursor, keep, len);
    b.read += len as u64;
}

/// The bytes a table holding `held` now would hold with every group of the partition being
/// rebuilt, were the rest of its segments to fill it as fast as those read so far did: more
/// than it needs when later segments repeat earlier keys. `held` outside a rebuild.
pub(crate) fn projected(r: &Reducer, held: usize) -> usize {
    match &r.rebuild {
        Some(b) if b.read > 0 => {
            let at = held as u128 * u128::from(b.bytes.max(b.read)) / u128::from(b.read);
            usize::try_from(at).unwrap_or(usize::MAX)
        }
        _ => held,
    }
}

/// Every segment of the partition is read: output its groups, or, when it split, spill the
/// rest of them to its children too.
fn end_rebuild(r: &mut Reducer) -> Result<(), Error> {
    match (r.target, r.table.is_empty()) {
        (Some(_), false) => start_spill(r, Then::Finish, None),
        (Some(_), true) => {
            next_partition(r);
            Ok(())
        }
        (None, _) => {
            output_table(r);
            Ok(())
        }
    }
}

/// Read the segment's next bytes into the read buffer, after those still unread: take the
/// block kept in memory there, or have the host fill the buffer. The first read from the host
/// allocates the buffer, as the first spill the spill block.
fn read_segment(r: &mut Reducer) -> Result<(), Error> {
    let b = r.rebuild.as_ref().ok_or(NO_REBUILD)?;
    let segment = b.segment;
    let at = segment.offset + b.cursor.fetched;
    if at < segment.memory {
        return take_block(r, segment.run, at);
    }
    // A kept block taken as the buffer holds its own length: the host fills a whole one.
    if r.ws.read.len() < r.config.io_bytes {
        r.ws.read = Box::default();
        r.ws.read = filled(r.config.io_bytes, 0).map_err(|_| Error::OutOfMemory)?;
    }
    let b = r.rebuild.as_ref().ok_or(NO_REBUILD)?;
    let (keep, len) = run::refill(&mut r.ws.read, b.cursor, segment.bytes);
    r.stats.spill.read.bytes += len as u64;
    issue(
        r,
        Io::Read {
            run: segment.run,
            offset: at - segment.memory,
            until: segment.offset + segment.bytes - segment.memory,
            keep,
            len,
        },
    );
    Ok(())
}

/// The segment's first read is in: take its widths and the segment before it from its header,
/// and its blocks from after it. A header that does not describe these columns at widths they
/// take is a corrupt run.
fn open_segment(r: &mut Reducer, segment: Segment) -> Result<Shape, Error> {
    let (s, corrupt) = (&r.config.schema, Error::CorruptRun(segment.run));
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let columns = s.columns().columns();
    let bytes = &r.ws.read[b.cursor.pos..b.cursor.end];
    let (previous, description) = run::header(bytes, s.run_key(), columns).ok_or(corrupt)?;
    let widths = &mut r.ws.widths[READ * columns..][..columns];
    if !s.columns().described(description, widths) {
        return Err(corrupt);
    }
    let shape = s.run_shape(widths);
    b.cursor.pos += run::header_len(columns);
    (b.shape, b.previous) = (Some(shape), previous);
    Ok(shape)
}

/// Decode the block's next groups into the workspace, as many as a frame's slice holds: each
/// key's start in the block's keys, its hash, and its row, its sketches located in the block's
/// sketch bytes.
fn decode_block(r: &mut Reducer) -> Result<(), Error> {
    let (s, rw, columns) = (
        &r.config.schema,
        r.dims.row_words,
        r.config.schema.columns(),
    );
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let shape = b.shape.ok_or(Error::Internal("a block of no segment"))?;
    let (cursor, from) = (b.cursor, b.decoded.1);
    let n = cursor.block.n;
    let to = (from + r.dims.frame_rows).min(n);
    let ws = &mut r.ws;
    let block = laid_out(&ws.read, &ws.decoded, cursor);
    let widths = &ws.widths[READ * columns.columns()..][..columns.columns()];
    let sketches = &block[run::sketch_bytes(block, shape, n)];
    for (j, i) in (from..to).enumerate() {
        ws.key_offsets[j] = run::key_in(block, shape, n, i).start as u32;
        ws.hashes[j] = run::hash(block, shape, n, i);
    }
    let rows = &mut ws.rows[..(to - from) * rw];
    for (c, &w) in widths.iter().enumerate() {
        let w = usize::from(w);
        let values = &run::column(block, shape, widths, n, c)[from * w..to * w];
        columns.get_column(c, w, values, rows, rw);
    }
    if shape.sketches > 0 {
        for (j, i) in (from..to).enumerate() {
            let at = run::sketches_in(block, shape, n, i).start;
            agg::locate_held(s.aggs(), &mut rows[j * rw..][..rw], sketches, at);
        }
    }
    ws.key_offsets[to - from] = run::key_in(block, shape, n, to - 1).end as u32;
    r.stats.spill.read.records += (to - from) as u64;
    (b.decoded, b.next) = ((from, to), from);
    Ok(())
}

/// Apply the decoded groups not yet applied, growing the table or spilling when it fills, as an
/// input frame's rows are.
fn apply_block(r: &mut Reducer) -> Result<(), Error> {
    let rw = r.dims.row_words;
    let b = rebuilding(r)?;
    let shape = b.shape.ok_or(Error::Internal("a block of no segment"))?;
    let (cursor, (start, end)) = (b.cursor, b.decoded);
    let (from, to, n) = (b.next - start, end - start, cursor.block.n);
    let ws = &mut r.ws;
    let block = laid_out(&ws.read, &ws.decoded, cursor);
    let batch = Batch {
        key_offsets: &ws.key_offsets[from..=to],
        keys: &block[run::keys(block, shape, n)],
        hashes: &ws.hashes[from..to],
        rows: &ws.rows[from * rw..to * rw],
        sketches: &block[run::sketch_bytes(block, shape, n)],
    };
    let before = r.table.len();
    let consumed = upsert(&mut r.table, batch, &mut ws.ids);
    let consumed = consumed.map_err(Error::Aggregate)?;
    let applied = upserted(r, consumed, before, to - from)?;
    rebuilding_mut(r)?.next += applied;
    make_room(r, consumed)
}

/// The block at `cursor`, as laid out: where it lies in the read buffer `read`, or, for an LZ4
/// block, `decoded` from it.
fn laid_out<'a>(read: &'a [u8], decoded: &'a [u8], cursor: run::Cursor) -> &'a [u8] {
    match cursor.block.decoded {
        Some(len) => &decoded[..len],
        None => &read[cursor.pos..cursor.pos + cursor.block.len],
    }
}
