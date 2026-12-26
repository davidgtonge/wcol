//! A partition's rebuild: its segments read back a block at a time, their groups upserted as
//! an input frame's are.

use super::blocks::{take_block, Blocks};
use super::{room, Open, Rebuild, READ};
use crate::agg;
use crate::machine::{short, upserted};
use crate::run::{self, Next, Shape};
use crate::schema::Schema;
use crate::table::{upsert, Batch, Consumed, GroupTable};
use crate::{filled, oom, Charge, Error, Meter, ReduceStats, Setup, Short, Source, Workspace};

/// Why a rebuild stopped taking its partition's rows.
pub(crate) enum Rebuilt {
    /// The table has no room for the next.
    Short(Short),
    /// The next are the host's to read.
    Read(Read),
    /// There are no more.
    Ended,
}

/// Take the rows of `b`'s partition: apply the decoded groups of the block at hand, decode its next
/// ones, and find the next block, reading the segment's next bytes as it needs and taking the
/// segment its header links once it is exhausted, until the table stops.
pub(crate) fn rebuild(
    setup: &Setup,
    b: &mut Rebuild,
    blocks: &mut Blocks,
    table: &mut GroupTable,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Rebuilt, Error> {
    let (schema, io_bytes) = (&setup.config.schema, setup.config.io_bytes);
    let room = room(&setup.config);
    loop {
        if b.cursor.fetched == 0 {
            if let Some(read) = read_segment(io_bytes, b, blocks, ws, meter)? {
                return Ok(Rebuilt::Read(read));
            }
        }
        let shape = match &b.open {
            Some(open) => open.shape,
            None => {
                b.open = Some(open_segment(schema, b, ws)?);
                continue;
            }
        };
        let (block, decoded) = (b.cursor.block, b.decoded.1);
        if b.next < decoded {
            meter.charge(Charge::Upsert);
            let consumed = apply_block(shape, b, table, ws, &mut meter.stats)?;
            if let Some(short) = short(consumed) {
                return Ok(Rebuilt::Short(short));
            }
            continue;
        }
        if decoded < block.n {
            meter.charge(Charge::Decode);
            let groups = decode_block(setup, shape, b, ws);
            meter.stats.spill.read.records += groups as u64;
            continue;
        }
        if block.n > 0 {
            b.cursor.pos += block.len;
            (b.cursor.block, b.decoded, b.next) = (run::Block::default(), (0, 0), 0);
        }
        let unread = &ws.read[b.cursor.pos..b.cursor.end];
        let (place, more) = (run::place(b.cursor), b.cursor.fetched < b.segment.bytes);
        match run::next(unread, place, more, shape, room, &mut ws.decoded) {
            Next::Block(block) => b.cursor.block = block,
            Next::Refill => {
                if let Some(read) = read_segment(io_bytes, b, blocks, ws, meter)? {
                    return Ok(Rebuilt::Read(read));
                }
            }
            Next::Exhausted => {
                meter.stats.spill.read.runs += 1;
                let Some(previous) = b.open.take().and_then(|open| open.previous) else {
                    return Ok(Rebuilt::Ended);
                };
                (b.segment, b.cursor) = (previous, run::Cursor::default());
            }
            Next::Corrupt => return Err(Error::CorruptRun(b.segment.run)),
        }
    }
}

/// Bytes of spill run `run` to read into the read buffer, `len` of them after the `keep` left
/// from its last block: from `offset`, their segment ending at `until`.
#[derive(Clone, Copy)]
pub(crate) struct Read {
    pub run: u64,
    pub offset: u64,
    pub until: u64,
    pub keep: usize,
    pub len: usize,
}

impl Rebuild {
    /// Whether decoded groups wait to be applied.
    #[cfg(debug_assertions)]
    pub(crate) fn has_rows(&self) -> bool {
        self.next < self.decoded.1
    }
}

/// `b`'s reader now that its next `len` bytes fill the read buffer after the `keep` left unread.
pub(crate) fn read_done(b: &mut Rebuild, keep: usize, len: usize) {
    b.cursor = run::after_read(b.cursor, keep, len);
    b.read += len as u64;
}

/// The bytes a table holding `held` now would hold with every group of `source`, when it is a
/// partition, were the rest of its segments to fill it as fast as those read so far did: more
/// than it needs when later segments repeat earlier keys. `held` for the streams.
pub(crate) fn projected(source: Source, held: usize) -> usize {
    match source {
        Source::Partition { bytes, read } if read > 0 => {
            let at = held as u128 * u128::from(bytes.max(read)) / u128::from(read);
            usize::try_from(at).unwrap_or(usize::MAX)
        }
        Source::Partition { .. } | Source::Streams => held,
    }
}

/// Read the segment's next bytes into the read buffer, after those still unread: take the block
/// kept in memory there, or have the host fill the buffer, which nothing reads before it has. The
/// first read from the host allocates the buffer, as the first spill the spill block.
fn read_segment(
    io_bytes: usize,
    b: &mut Rebuild,
    blocks: &mut Blocks,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Option<Read>, Error> {
    let (read, stats) = (&mut ws.read, &mut meter.stats.spill);
    let segment = b.segment;
    let at = segment.offset + b.cursor.fetched;
    if at < segment.memory {
        stats.read.bytes += take_block(blocks, b, read, at)? as u64;
        return Ok(None);
    }
    // A kept block taken as the buffer holds its own length: the host fills a whole one.
    if read.len() < io_bytes {
        *read = Box::default();
        *read = filled(io_bytes, 0).map_err(oom)?;
    }
    let (keep, len) = run::refill(read, b.cursor, segment.bytes);
    stats.read.bytes += len as u64;
    Ok(Some(Read {
        run: segment.run,
        offset: at - segment.memory,
        until: segment.offset + segment.bytes - segment.memory,
        keep,
        len,
    }))
}

/// The first read of `b`'s segment is in `ws.read`: take its widths and the segment before it
/// from its header, and its blocks from after it. A header that does not describe `s`'s
/// columns at widths they take is a corrupt run.
fn open_segment(s: &Schema, b: &mut Rebuild, ws: &mut Workspace) -> Result<Open, Error> {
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
    Ok(Open { shape, previous })
}

/// Decode the next groups of the block `b` is at, laid out as `shape`, into the workspace, as
/// many as a frame's slice holds: each key's start in the block's keys, its hash, and its row,
/// its sketches located in the block's sketch bytes. How many it decoded.
fn decode_block(setup: &Setup, shape: Shape, b: &mut Rebuild, ws: &mut Workspace) -> usize {
    let (s, dims) = (&setup.config.schema, &setup.dims);
    let (rw, columns) = (dims.row_words, s.columns());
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
    to - from
}

/// Apply the decoded groups not yet applied, as far as the table has room, as an input frame's
/// rows are.
fn apply_block(
    shape: Shape,
    b: &mut Rebuild,
    table: &mut GroupTable,
    ws: &mut Workspace,
    stats: &mut ReduceStats,
) -> Result<Consumed, Error> {
    // `record` holds one row.
    let rw = ws.record.len();
    let (cursor, (start, end)) = (b.cursor, b.decoded);
    let (from, to, n) = (b.next - start, end - start, cursor.block.n);
    let block = laid_out(&ws.read, &ws.decoded, cursor);
    let batch = Batch {
        key_offsets: &ws.key_offsets[from..=to],
        keys: &block[run::keys(block, shape, n)],
        hashes: &ws.hashes[from..to],
        rows: &ws.rows[from * rw..to * rw],
        sketches: &block[run::sketch_bytes(block, shape, n)],
    };
    let before = table.len();
    let consumed = upsert(table, batch, &mut ws.ids).map_err(Error::Aggregate)?;
    b.next += upserted(table, stats, consumed, before, to - from)?;
    Ok(consumed)
}

/// The block at `cursor`, as laid out: where it lies in the read buffer `read`, or, for an LZ4
/// block, `decoded` from it.
fn laid_out<'a>(read: &'a [u8], decoded: &'a [u8], cursor: run::Cursor) -> &'a [u8] {
    match cursor.block.decoded {
        Some(len) => &decoded[..len],
        None => &read[cursor.pos..cursor.pos + cursor.block.len],
    }
}
