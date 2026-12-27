//! Writing a run: the resident groups, by partition, a block at a time, kept in memory or given
//! to the host.

use super::blocks::{keep, place, Place};
use super::{room, Form, Spills, Writing, PARTS};
use crate::agg;
use crate::run::{self, Segment};
use crate::state::{Resident, Setup, Spill, SpillScratch, SpillWait};
use crate::table::GroupTable;
use crate::Error;

/// The partition of the group at `written` in the resident groups' order.
fn partition_at(bounds: &[usize; PARTS + 1], written: usize) -> usize {
    bounds.partition_point(|&start| start <= written) - 1
}

/// Keep blocks of `spill` in memory until its next step is the host's, and say what: to write a
/// block, to grant room to keep one, or to seal the run once all are written. None when the host
/// holds nothing of the run, so has nothing to seal.
pub(crate) fn spill(
    setup: &Setup,
    resident: &Resident,
    spills: &mut Spills,
    spill: &mut Spill,
    scratch: &mut SpillScratch,
) -> Result<Option<SpillWait>, Error> {
    while spill.written < resident.table.len() {
        let goes = place(setup, resident.held, &spills.blocks, spill.run);
        if let Place::Ask(extra) = goes {
            return Ok(Some(SpillWait::KeepBlocks { extra }));
        }
        let (len, groups) = put_block(setup, resident, spills, spill, scratch)?;
        if let Place::Host = goes {
            return Ok(Some(SpillWait::Write { len, groups }));
        }
        let block = &spills.writing.bytes[..len];
        spill.run = keep(&mut spills.blocks, spill.run, block)?;
        spill.written += groups;
    }
    Ok((spill.run.memory < spill.run.bytes).then_some(SpillWait::Seal))
}

/// Put `spill`'s next block of the resident groups in the spill buffer, its partition's first
/// after its segment's header: its bytes, and its groups.
// Not part of the spill's loop: in its caller, small blocks took a tenth of a percent more
// instructions of a query that spills much (Q16, 2026-12-27), for want of registers.
#[inline(never)]
fn put_block(
    setup: &Setup,
    resident: &Resident,
    spills: &mut Spills,
    spill: &Spill,
    scratch: &mut SpillScratch,
) -> Result<(usize, usize), Error> {
    let Writing {
        bytes,
        widths,
        segments,
        order,
    } = &mut spills.writing;
    let schema = &setup.config.schema;
    let form = Form {
        schema,
        shape: schema.run_shape(widths),
        widths,
    };
    let (run, written) = (spill.run, spill.written);
    let p = partition_at(&segments.bounds, written);
    let at = match written == segments.bounds[p] {
        true => {
            segments.starts[p] = run.bytes;
            let previous = spills.partitions[spill.target.first() + p].newest;
            put_header(form, previous, bytes, &mut scratch.state)
        }
        false => 0,
    };
    let left = &order[written..segments.bounds[p + 1]];
    let room = room(&setup.config);
    let groups = first(form, &resident.table, left, room, &mut scratch.row);
    // A block holds a longest group, so every write takes at least one.
    if groups.ids.is_empty() {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let place = run.bytes + at as u64 - segments.starts[p];
    let len = encode(form, groups, place, &mut bytes[at..at + room], scratch);
    Ok((at + len, groups.ids.len()))
}

/// Write a segment's header, linking its partition's `previous` segment, at the start of `out`:
/// its length. `state` holds the columns' description meanwhile.
fn put_header(form: Form, previous: Option<Segment>, out: &mut [u8], state: &mut [u8]) -> usize {
    let s = form.schema;
    // `state` holds a row's words, and a column takes at least one.
    let description = &mut state[..2 * form.widths.len()];
    s.columns().describe(form.widths, description);
    run::put_header(out, s.run_key(), previous, description)
}

/// The groups of a block: `ids` of `table`, whose varying keys take `key_bytes`.
#[derive(Clone, Copy)]
struct Groups<'a> {
    table: &'a GroupTable,
    ids: &'a [u32],
    key_bytes: usize,
}

/// The first of `table`'s groups `ids`, as many as a block of `room` bytes holds; `row` takes
/// each one's states, to find its sketches.
fn first<'a>(
    form: Form,
    table: &'a GroupTable,
    ids: &'a [u32],
    room: usize,
    row: &mut [u64],
) -> Groups<'a> {
    let (s, shape) = (form.schema, form.shape);
    let (fixed, mut used, mut key_bytes) = (shape.fixed(), run::HEAD, 0);
    let of = |n: usize, key_bytes| Groups {
        table,
        ids: &ids[..n],
        key_bytes,
    };
    if !shape.varies() {
        return of(ids.len().min((room - used) / fixed), 0);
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
            return of(n, key_bytes);
        }
        key_bytes += key;
    }
    of(ids.len(), key_bytes)
}

/// Write `groups`, which fit `out`, as the block `place` bytes into its segment: its length.
fn encode(
    form: Form,
    groups: Groups,
    place: u64,
    out: &mut [u8],
    scratch: &mut SpillScratch,
) -> usize {
    let (Form { schema, shape, .. }, Groups { table, ids, .. }) = (form, groups);
    let mut fill = run::Fill::new(ids.len(), groups.key_bytes);
    let keys = run::keys_mut(out, shape, fill);
    let key_len = table.put_keys(ids.iter().copied(), keys.ends, keys.bytes, keys.hashes);
    debug_assert_eq!(key_len, keys.bytes.len());
    if shape.sketches > 0 {
        for &id in ids {
            table.row(id as usize, &mut scratch.row);
            let held = agg::row_held(schema.aggs(), &scratch.row, table.sketches());
            run::put_sketches(out, shape, &mut fill, held);
        }
    }
    for c in 0..form.widths.len() {
        let region = run::column_mut(out, shape, form.widths, ids.len(), c);
        table.states().gather(c, ids, region);
    }
    run::finish(out, place, shape, fill, &mut scratch.zipped)
}
