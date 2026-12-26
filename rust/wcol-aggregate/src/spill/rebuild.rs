//! A partition's rebuild: its segments read back a block at a time, their groups upserted as
//! an input frame's are.

use super::blocks::take_block;
use super::output::output_table;
use super::{next_partition, room, start_spill, Rebuild, READ};
use crate::agg;
use crate::machine::{issue, make_room, upserted};
use crate::run::{self, Next, Shape};
use crate::schema::Schema;
use crate::table::{upsert, Batch};
use crate::{filled, oom, Charge, Dims, Error, Io, Reducer, Then, Workspace};

/// One move of the rebuild: apply the decoded groups of the block at hand, decode its next
/// ones, or find the next block, reading the segment's next bytes as it needs and taking the
/// segment its header links once it is exhausted.
pub(crate) fn rebuild(r: &mut Reducer) -> Result<(), Error> {
    let b = r.rebuild.as_ref().ok_or(NO_REBUILD)?;
    let (block, decoded, next) = (b.cursor.block, b.decoded.1, b.next);
    let (segment, fetched) = (b.segment, b.cursor.fetched);
    if block.n > 0 {
        if next < decoded {
            r.meter.charge(Charge::Upsert);
            return apply_block(r);
        }
        if decoded < block.n {
            r.meter.charge(Charge::Decode);
            let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
            let groups = decode_block(&r.setup.config.schema, &r.setup.dims, b, &mut r.ws)?;
            r.meter.stats.spill.read.records += groups as u64;
            return Ok(());
        }
        let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
        b.cursor.pos += block.len;
        (b.cursor.block, b.decoded, b.next) = (run::Block::default(), (0, 0), 0);
        return Ok(());
    }
    if fetched == 0 {
        return read_segment(r);
    }
    let room = room(&r.setup.config);
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let shape = match b.shape {
        Some(shape) => shape,
        None => open_segment(&r.setup.config.schema, b, &mut r.ws)?,
    };
    let unread = &r.ws.read[b.cursor.pos..b.cursor.end];
    let (place, more) = (run::place(b.cursor), b.cursor.fetched < segment.bytes);
    match run::next(unread, place, more, shape, room, &mut r.ws.decoded) {
        Next::Block(block) => b.cursor.block = block,
        Next::Refill => read_segment(r)?,
        Next::Exhausted => {
            r.meter.stats.spill.read.runs += 1;
            match b.previous.take() {
                Some(previous) => {
                    (b.segment, b.shape) = (previous, None);
                    b.cursor = run::Cursor::default();
                }
                None => end_intake(r)?,
            }
        }
        Next::Corrupt => return Err(Error::CorruptRun(segment.run)),
    }
    Ok(())
}

const NO_REBUILD: Error = Error::Internal("no partition to rebuild");

/// The read the rebuild issued has filled `len` bytes after the `keep` left unread.
pub(crate) fn read_done(b: &mut Rebuild, keep: usize, len: usize) {
    b.cursor = run::after_read(b.cursor, keep, len);
    b.read += len as u64;
}

/// The bytes a table holding `held` now would hold with every group of the partition being
/// rebuilt, `rebuild`, were the rest of its segments to fill it as fast as those read so far
/// did: more than it needs when later segments repeat earlier keys. `held` outside a rebuild.
pub(crate) fn projected(rebuild: Option<&Rebuild>, held: usize) -> usize {
    match rebuild {
        Some(b) if b.read > 0 => {
            let at = held as u128 * u128::from(b.bytes.max(b.read)) / u128::from(b.read);
            usize::try_from(at).unwrap_or(usize::MAX)
        }
        _ => held,
    }
}

/// The table has taken every row it will, the streams' or those of the partition being
/// rebuilt: output its groups, or, when spills split them, spill the rest of them to those
/// partitions too.
pub(crate) fn end_intake(r: &mut Reducer) -> Result<(), Error> {
    match (r.target, r.resident.table.is_empty()) {
        (Some(_), false) => return start_spill(r, Then::Finish, None),
        (Some(_), true) => next_partition(r),
        (None, _) => output_table(r),
    }
    Ok(())
}

/// Read the segment's next bytes into the read buffer, after those still unread: take the
/// block kept in memory there, or have the host fill the buffer. The first read from the host
/// allocates the buffer, as the first spill the spill block.
fn read_segment(r: &mut Reducer) -> Result<(), Error> {
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let (segment, cursor) = (b.segment, b.cursor);
    let at = segment.offset + cursor.fetched;
    if at < segment.memory {
        let len = take_block(&mut r.spills.blocks, b, &mut r.ws.read, at)?;
        r.meter.stats.spill.read.bytes += len as u64;
        return Ok(());
    }
    // A kept block taken as the buffer holds its own length: the host fills a whole one.
    if r.ws.read.len() < r.setup.config.io_bytes {
        r.ws.read = Box::default();
        r.ws.read = filled(r.setup.config.io_bytes, 0).map_err(oom)?;
    }
    let (keep, len) = run::refill(&mut r.ws.read, cursor, segment.bytes);
    r.meter.stats.spill.read.bytes += len as u64;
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

/// The first read of `b`'s segment is in `ws.read`: take its widths and the segment before it
/// from its header, and its blocks from after it. A header that does not describe `s`'s
/// columns at widths they take is a corrupt run.
fn open_segment(s: &Schema, b: &mut Rebuild, ws: &mut Workspace) -> Result<Shape, Error> {
    let corrupt = Error::CorruptRun(b.segment.run);
    let columns = s.columns().columns();
    let bytes = &ws.read[b.cursor.pos..b.cursor.end];
    let (previous, description) = run::header(bytes, s.run_key(), columns).ok_or(corrupt)?;
    let widths = &mut ws.widths[READ * columns..][..columns];
    if !s.columns().described(description, widths) {
        return Err(corrupt);
    }
    let shape = s.run_shape(widths);
    b.cursor.pos += run::header_len(columns);
    (b.shape, b.previous) = (Some(shape), previous);
    Ok(shape)
}

/// Decode the next groups of the block `b` is at into the workspace, as many as a frame's
/// slice holds: each key's start in the block's keys, its hash, and its row, its sketches
/// located in the block's sketch bytes. How many it decoded.
fn decode_block(
    s: &Schema,
    dims: &Dims,
    b: &mut Rebuild,
    ws: &mut Workspace,
) -> Result<usize, Error> {
    let (rw, columns) = (dims.row_words, s.columns());
    let shape = b.shape.ok_or(NO_SEGMENT)?;
    let (cursor, from) = (b.cursor, b.decoded.1);
    let n = cursor.block.n;
    let to = (from + dims.frame_rows).min(n);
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
    (b.decoded, b.next) = ((from, to), from);
    Ok(to - from)
}

const NO_SEGMENT: Error = Error::Internal("a block of no segment");

/// Apply the decoded groups not yet applied, growing the table or spilling when it fills, as an
/// input frame's rows are.
fn apply_block(r: &mut Reducer) -> Result<(), Error> {
    let rw = r.setup.dims.row_words;
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let shape = b.shape.ok_or(NO_SEGMENT)?;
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
    let before = r.resident.table.len();
    let consumed = upsert(&mut r.resident.table, batch, &mut ws.ids);
    let consumed = consumed.map_err(Error::Aggregate)?;
    b.next += upserted(
        &r.resident.table,
        &mut r.meter.stats,
        consumed,
        before,
        to - from,
    )?;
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
