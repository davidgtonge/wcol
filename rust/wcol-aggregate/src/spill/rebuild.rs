//! A partition's rebuild: its segments read back a block at a time, their groups upserted as
//! an input frame's are.

use core::ops::Range;

use super::blocks::{take_block, Blocks};
use super::decoded::Decoded;
use super::{room, Form, Open, Reading, Rebuild, SpillStats, Spills};
use crate::agg;
use crate::frame::RowsOut;
use crate::receive::take;
use crate::run::{self, Next};
use crate::schema::Schema;
use crate::state::{Setup, Source};
use crate::table::{GroupTable, Short};
use crate::{filled, oom, Error, ReduceStats};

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
///
/// The one loop that takes [`Decoded`]'s rows in parts, not through [`Decoded::next`]: it runs
/// for each block, which may hold only a few groups, and with `next` in it ClickBench's Q16, of
/// such blocks, ran 0.24% more instructions (arm64). What stops a slice going over rows that wait
/// is here [`Decoded::take`], which refuses it, and the tests that take 7 rows a slice.
pub(crate) fn rebuild(
    setup: &Setup,
    b: &mut Rebuild,
    spills: &mut Spills,
    table: &mut GroupTable,
    decoded: &mut Decoded,
    ids: &mut [u32],
    stats: &mut ReduceStats,
) -> Result<Rebuilt, Error> {
    let (schema, io_bytes) = (&setup.config.schema, setup.config.io_bytes);
    let (blocks, reading) = (&mut spills.blocks, &mut spills.reading);
    let room = room(&setup.config);
    loop {
        if b.cursor.fetched == 0 {
            if let Some(read) = read_segment(io_bytes, b, blocks, reading, &mut stats.spill)? {
                return Ok(Rebuilt::Read(read));
            }
        }
        let shape = match &b.open {
            Some(open) => open.shape,
            None => {
                b.open = Some(open_segment(schema, b, reading)?);
                continue;
            }
        };
        let n = b.cursor.block.n;
        if n > 0 {
            if decoded.waiting() {
                let block = laid_out(reading, b.cursor);
                let keys = &block[run::keys(block, shape, n)];
                let sketches = &block[run::sketch_bytes(block, shape, n)];
                let batch = decoded.batch(keys, sketches);
                let (applied, short) = take(batch, table, ids, stats)?;
                decoded.applied(applied);
                if let Some(short) = short {
                    return Ok(Rebuilt::Short(short));
                }
                continue;
            }
            if decoded.end() < n {
                let (groups, out) = decoded.take()?;
                stats.spill.read.records += groups.len() as u64;
                let block = laid_out(reading, b.cursor);
                let form = Form {
                    schema,
                    shape,
                    widths: &reading.widths,
                };
                decode_block(form, block, n, groups, out);
                continue;
            }
            b.cursor.pos += b.cursor.block.len;
            b.cursor.block = run::Block::default();
        }
        let unread = &reading.bytes[b.cursor.pos..b.cursor.end];
        let (place, more) = (run::place(b.cursor), b.cursor.fetched < b.segment.bytes);
        match run::next(unread, place, more, shape, room, &mut reading.unzipped) {
            Next::Block(block) => {
                decoded.begin(block.n)?;
                b.cursor.block = block;
            }
            Next::Refill => {
                if let Some(read) = read_segment(io_bytes, b, blocks, reading, &mut stats.spill)? {
                    return Ok(Rebuilt::Read(read));
                }
            }
            Next::Exhausted => {
                stats.spill.read.runs += 1;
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
    reading: &mut Reading,
    stats: &mut SpillStats,
) -> Result<Option<Read>, Error> {
    let (read, segment) = (&mut reading.bytes, b.segment);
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

/// The first read of `b`'s segment is in `reading`: take its widths and the segment before it
/// from its header, and its blocks from after it. A header that does not describe `s`'s
/// columns at widths they take is a corrupt run.
fn open_segment(s: &Schema, b: &mut Rebuild, reading: &mut Reading) -> Result<Open, Error> {
    let corrupt = Error::CorruptRun(b.segment.run);
    let columns = s.columns().columns();
    let bytes = &reading.bytes[b.cursor.pos..b.cursor.end];
    let (previous, description) = run::header(bytes, s.run_key(), columns).ok_or(corrupt)?;
    let widths = &mut reading.widths;
    if !s.columns().described(description, widths) {
        return Err(corrupt);
    }
    let shape = s.run_shape(widths);
    b.cursor.pos += run::header_len(columns);
    Ok(Open { shape, previous })
}

/// Decode groups `groups` of the `n` of `block` into `out`: each key's start in the block's keys,
/// its hash, and its row, its sketches located in the block's sketch bytes.
fn decode_block(form: Form, block: &[u8], n: usize, groups: Range<usize>, out: RowsOut) {
    let Form {
        schema: s,
        shape,
        widths,
    } = form;
    let RowsOut {
        key_offsets,
        hashes,
        states: rows,
    } = out;
    let (from, to, rw) = (groups.start, groups.end, s.row_words());
    let sketches = &block[run::sketch_bytes(block, shape, n)];
    for (j, i) in (from..to).enumerate() {
        key_offsets[j] = run::key_in(block, shape, n, i).start as u32;
        hashes[j] = run::hash(block, shape, n, i);
    }
    for (c, &w) in widths.iter().enumerate() {
        let w = usize::from(w);
        let values = &run::column(block, shape, widths, n, c)[from * w..to * w];
        s.columns().get_column(c, w, values, rows, rw);
    }
    if shape.sketches > 0 {
        for (j, i) in (from..to).enumerate() {
            let at = run::sketches_in(block, shape, n, i).start;
            agg::locate_held(s.aggs(), &mut rows[j * rw..][..rw], sketches, at);
        }
    }
    key_offsets[to - from] = run::key_in(block, shape, n, to - 1).end as u32;
}

/// The block at `cursor`, as laid out: where it was read, or, for an LZ4 block, unzipped.
fn laid_out(reading: &Reading, cursor: run::Cursor) -> &[u8] {
    match cursor.block.decoded {
        Some(len) => &reading.unzipped[..len],
        None => &reading.bytes[cursor.pos..cursor.pos + cursor.block.len],
    }
}
