//! Writing a run: the resident groups, by partition, a block at a time, kept in memory or given
//! to the host.

use super::blocks::{keep, place, Place};
use super::{room, Writing, PARTS};
use crate::agg;
use crate::run::{self, Segment, Shape};
use crate::schema::Schema;
use crate::table::GroupTable;
use crate::{Charge, Common, Error, Spill, SpillWait};

/// The partition of the group at `written` in the resident groups' order.
fn partition_at(bounds: &[usize; PARTS + 1], written: usize) -> usize {
    bounds.partition_point(|&start| start <= written) - 1
}

/// Keep blocks of `spill` in memory until its next step is the host's, and say what: to write a
/// block, to grant room to keep one, or to seal the run once all are written. None when the host
/// holds nothing of the run, so has nothing to seal.
pub(crate) fn spill(r: &mut Common, spill: &mut Spill) -> Result<Option<SpillWait>, Error> {
    r.meter.charge(Charge::Other);
    while spill.written < r.resident.table.len() {
        let goes = place(&r.setup, r.resident.held, &r.spills.blocks, spill.run);
        if let Place::Ask(extra) = goes {
            return Ok(Some(SpillWait::KeepBlocks { extra }));
        }
        let (len, groups) = put_block(r, spill)?;
        let spilled = &mut r.meter.stats.spill;
        spilled.spilled.records += groups as u64;
        spilled.spilled.bytes += len as u64;
        if let Place::Host = goes {
            return Ok(Some(SpillWait::Write { len, groups }));
        }
        spill.run = keep(
            &mut r.spills.blocks,
            spill.run,
            &r.spills.writing.bytes[..len],
        )?;
        spill.written += groups;
        spilled.in_memory += len as u64;
    }
    Ok((spill.run.memory < spill.run.bytes).then_some(SpillWait::Seal))
}

/// Put the next block of resident groups, by partition, each partition's first block after its
/// segment's header, in the spill buffer: its bytes, and its groups.
fn put_block(r: &mut Common, spill: &Spill) -> Result<(usize, usize), Error> {
    let (s, table) = (&r.setup.config.schema, &r.resident.table);
    let (spills, scratch) = (&mut r.spills, &mut r.scratch);
    let Spill { run, written, .. } = *spill;
    let p = partition_at(&spills.segments.bounds, written);
    let at = match written == spills.segments.bounds[p] {
        true => {
            spills.segments.starts[p] = run.bytes;
            let previous = spills.partitions[spill.target.first() + p].newest;
            put_header(s, &mut spills.writing, previous, &mut scratch.state)
        }
        false => 0,
    };
    let room = room(&r.setup.config);
    let widths = &spills.writing.widths;
    let shape = s.run_shape(widths);
    let ids = &r.resident.order[written..spills.segments.bounds[p + 1]];
    let (groups, key_bytes) = fitting(table, s, shape, room, ids, &mut scratch.record);
    // A block holds a longest group, so every write takes at least one.
    if groups == 0 {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let (ids, block) = (&ids[..groups], &mut spills.writing.bytes[at..at + room]);
    let mut fill = run::Fill::new(groups, key_bytes);
    let keys = run::keys_mut(block, shape, fill);
    let key_len = table.put_keys(ids.iter().copied(), keys.ends, keys.bytes, keys.hashes);
    debug_assert_eq!(key_len, keys.bytes.len());
    if shape.sketches > 0 {
        for &id in ids {
            table.row(id as usize, &mut scratch.record);
            let held = agg::row_held(s.aggs(), &scratch.record, table.sketches());
            run::put_sketches(block, shape, &mut fill, held);
        }
    }
    for c in 0..widths.len() {
        let region = run::column_mut(block, shape, widths, groups, c);
        table.states().gather(c, ids, region);
    }
    let place = run.bytes + at as u64 - spills.segments.starts[p];
    let len = at + run::finish(block, place, shape, fill, &mut scratch.zipped);
    Ok((len, groups))
}

/// Write a segment's header, linking its partition's `previous` segment, at the widths of the
/// run being written, at the start of the spill block; its length. `state` holds the columns'
/// description meanwhile.
fn put_header(
    s: &Schema,
    writing: &mut Writing,
    previous: Option<Segment>,
    state: &mut [u8],
) -> usize {
    // `state` holds a row's words, and a column takes at least one.
    let description = &mut state[..2 * s.columns().columns()];
    s.columns().describe(&writing.widths, description);
    run::put_header(&mut writing.bytes, s.run_key(), previous, description)
}

/// How many of the resident groups `ids`, from the first, a block of `room` bytes holds, and
/// their varying keys' bytes; `row` takes each one's states, to find its sketches.
fn fitting(
    table: &GroupTable,
    s: &Schema,
    shape: Shape,
    room: usize,
    ids: &[u32],
    row: &mut [u64],
) -> (usize, usize) {
    let (fixed, mut used, mut key_bytes) = (shape.fixed(), run::HEAD, 0);
    if !shape.varies() {
        return (ids.len().min((room - used) / fixed), 0);
    }
    for (n, &id) in ids.iter().enumerate() {
        let id = id as usize;
        let sketch_bytes = match shape.sketches {
            0 => 0,
            _ => {
                table.row(id, row);
                agg::row_held(s.aggs(), row, table.sketches())
                    .map(<[u8]>::len)
                    .sum()
            }
        };
        let key = shape.key_bytes(table.key(id).len());
        used += fixed + key + sketch_bytes;
        if used > room {
            return (n, key_bytes);
        }
        key_bytes += key;
    }
    (ids.len(), key_bytes)
}
