//! Output of the table's groups, which are whole: pairs folded into their groups, the groups
//! cut and sent a frame at a time.

use super::Fold;
use crate::agg::{self, merge_row, Agg, AggError};
use crate::fold;
use crate::frame;
use crate::grow::refit;
use crate::machine::table_rows;
use crate::pack::{Packing, CANONICAL, MAX_FIXED};
use crate::rank;
use crate::schema::{group_hash, Schema};
use crate::stream::HEADER_BYTES;
use crate::table::{
    self, clear, retain_counts, retain_ids, upsert, Batch, Consumed, FoldError, GroupTable, Part,
    Short,
};
use crate::{Charge, Common, Error, Folded, Group, Resident, Sent};

/// Cut the table's groups, which are whole, to those the output keeps: those a HAVING drops gone,
/// then a cut to any's first still owed, or a rank's, which sorts no more than it must. They go
/// in table order, straight from the table.
pub(crate) fn cut_groups(r: &mut Common) {
    r.meter.charge(Charge::Finalize);
    let (config, scratch) = (&r.setup.config, &mut r.scratch);
    let Resident { table, order, .. } = &mut r.resident;
    if let Some(having) = config.limit.having {
        let word = agg::row_words(&config.schema.aggs()[..having.aggregate]);
        retain_counts(table, word, having.min..=having.max, order);
    }
    let kept = table.len().min(r.owed);
    if kept < table.len() {
        let first = &mut order[..kept];
        for (id, slot) in first.iter_mut().enumerate() {
            *slot = id as u32;
        }
        retain_ids(table, first);
    }
    r.owed -= kept;
    if let Some(rank) = r.setup.dims.rank {
        let (top, key) = (&mut scratch.top, &mut scratch.held.key);
        rank::cut_table(table, rank.word, config.ties(), top, order, key);
    }
}

/// Fold the table's pairs, every pair of their groups, into them, in place: what the table is
/// short of for that, if it is, and nothing folded yet. Pairs of one group alone fold as
/// [`fold_one`] folds them. Each pair is a group's once: a pair spilled twice met itself in this
/// partition's rebuild, whose table holds each key once.
///
/// When the table has too narrow a column ([`table::fold_widen`]), or too little arena
/// ([`table::fold_room`]), for what folding its pairs adds up to, it asks to grow first, as a
/// merge that stops would, and folds once the host grants it; refused, it spills the pairs,
/// splitting them, and each partition folds fewer.
pub(crate) fn fold(r: &mut Common) -> Result<Option<Short>, Error> {
    r.meter.charge(Charge::Finalize);
    if let Some(w) = table::fold_widen(&r.resident.table, &r.setup.config.schema) {
        return Ok(Some(Short::Wide(w)));
    }
    let (t, order) = (&mut r.resident.table, &mut r.resident.order);
    let (s, scratch) = (&r.setup.config.schema, &mut r.scratch);
    let groups = table::group_pairs(t, s, order);
    if groups == 1 {
        return fold_alone(r, Fold::Ends).map(|()| None);
    }
    if table::fold_room(t, s, order, groups, &mut scratch.record).is_some() {
        table::reindex(t);
        return Ok(Some(Short::Of(Part::Sketches)));
    }
    let rows = r.decoded.staging();
    let staging = (rows, &mut scratch.ids[..], &mut scratch.sink);
    let order = (&mut order[..], groups);
    table::fold_pairs(t, s, order, s.output().packing(), staging).map_err(|error| match error {
        FoldError::Aggregate(error) => Error::Aggregate(error),
        FoldError::NoRoom => Error::Internal("a fold stopped short of the room it checked"),
    })?;
    Ok(None)
}

/// Fold the table's pairs, every one of one group, into [`Common::folded`], which holds any
/// count or sum at its widest, so they never want for room. There the group goes on in the next
/// partition's pairs; or, where its fold `ends`, the emptied table holds it.
pub(crate) fn fold_one(r: &mut Common, ends: Fold) -> Result<(), Error> {
    r.meter.charge(Charge::Finalize);
    let (t, order) = (&mut r.resident.table, &mut r.resident.order);
    if table::group_pairs(t, &r.setup.config.schema, order) != 1 {
        return Err(Error::Internal("pairs split by their hash hold two groups"));
    }
    fold_alone(r, ends)
}

/// [`fold_one`], the pairs known to be of one group.
fn fold_alone(r: &mut Common, ends: Fold) -> Result<(), Error> {
    let (t, s) = (&r.resident.table, &r.setup.config.schema);
    let len = fold_into(s, t, &mut r.folded, &mut r.scratch.record)?;
    r.folded.key_len = match ends {
        Fold::Continues => Some(len),
        Fold::Ends => {
            unfold(r, len)?;
            None
        }
    };
    Ok(())
}

/// Fold the table's pairs, every one of one group, into the group `folded` holds, as a partition
/// before left it, or start it, keyed as [`crate::schema::Schema::output`] stores it
/// ([`crate::schema::Schema::pair_group`]): its key's length. A pair's contribution merges into
/// it ([`fold::contribute`]); when every aggregate is a COUNT(DISTINCT), that is counting the
/// present values, reading no state.
fn fold_into(
    s: &Schema,
    t: &GroupTable,
    folded: &mut Folded,
    record: &mut [u64],
) -> Result<usize, Error> {
    let pair = t.key(0);
    let at = s.pair_group(pair).map_or(0, |(at, _)| at);
    let out = s.output().packing();
    let mut key = [0; MAX_FIXED];
    // A canonical pair's group part packs when its group's key does.
    let group = match (s.packing(), out) {
        (Packing::Canonical, Packing::Fixed(_)) => {
            let len = out.stored_len(&CANONICAL, &pair[..at]);
            out.store(&CANONICAL, &pair[..at], &mut key);
            &key[..len]
        }
        _ => &pair[..at],
    };
    let g = &mut folded.group;
    match folded.key_len {
        Some(len) if g.key[..len] != *group => {
            return Err(Error::Internal("pairs split by their hash hold two groups"))
        }
        Some(_) => {}
        None => {
            g.key[..group.len()].copy_from_slice(group);
            g.hash = group_hash(s, pair);
            g.row.fill(0);
            g.sketches.clear();
        }
    }
    let present = |id: usize| s.pair_group(t.key(id)).is_some_and(|(_, present)| present);
    if s.counts_only() {
        // Each word, a COUNT(DISTINCT), counts the present values.
        let values = (0..t.len()).filter(|&id| present(id)).count() as u64;
        g.row.iter_mut().for_each(|count| *count += values);
        return Ok(group.len());
    }
    for id in 0..t.len() {
        t.row(id, record);
        fold::contribute(s, present(id), record);
        merge_into(s.aggs(), g, record, t.sketches())?;
    }
    Ok(group.len())
}

/// The group of [`Common::folded`], which every pair of it folded into, its key `len` bytes, as
/// the emptied table's one group, its columns widened to hold it: an empty table widens in
/// place, storing its pairs ([`refit`]).
fn unfold(r: &mut Common, len: usize) -> Result<(), Error> {
    clear(&mut r.resident.table);
    loop {
        let g = &r.folded.group;
        let batch = Batch {
            key_offsets: &[0, len as u32],
            keys: &g.key[..len],
            hashes: &[g.hash],
            rows: &g.row,
            sketches: g.sketches.bytes(),
        };
        table::store_as(
            &mut r.resident.table,
            r.setup.config.schema.output().packing(),
        );
        match upsert(&mut r.resident.table, batch, &mut r.scratch.ids) {
            Ok(Consumed::All) => return Ok(()),
            Ok(Consumed::Stopped(0, Short::Wide(w))) => {
                table::store_as(&mut r.resident.table, r.setup.config.schema.packing());
                refit(&r.setup, &mut r.resident, &mut r.meter, w)?;
            }
            _ => return Err(Error::Internal("a group does not fit its own table again")),
        }
    }
}

/// The table's groups from `next` as one frame, as many as fit it, read where they lie; none once
/// every group is sent.
pub(crate) fn send(r: &mut Common, next: usize) -> Result<Option<Sent>, Error> {
    r.meter.charge(Charge::Finalize);
    let (setup, table) = (&r.setup, &r.resident.table);
    if next == table.len() {
        return Ok(None);
    }
    let row = &mut r.scratch.written;
    let mut rows = table_rows(table, &setup.written_at, row, next..table.len());
    let (groups, bytes) = frame::fitting(setup.config.written(), setup.dims.payload, &mut rows);
    // An empty frame takes a group's row and sketches at their largest: only a key longer than a
    // frame holds does not fit it.
    if groups == 0 {
        return Err(Error::KeyTooLong);
    }
    r.meter.charge(Charge::Output);
    let bytes = HEADER_BYTES + bytes;
    Ok(Some(Sent { groups, bytes }))
}

/// The table's groups are output, or carried: empty it, storing keys as the schema does again
/// where its pairs folded ([`table::store_as`]), for the next partition.
pub(crate) fn output_done(r: &mut Common) {
    clear(&mut r.resident.table);
    table::store_as(&mut r.resident.table, r.setup.config.schema.packing());
}

/// Merge `row`, whose sketches are in `sketches`, into `g`, moving `g`'s sketches to its spare
/// arena first when its own is full.
fn merge_into(aggs: &[Agg], g: &mut Group, row: &[u64], sketches: &[u8]) -> Result<(), Error> {
    match merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches) {
        Err(AggError::Full) => {}
        result => return result.map_err(Error::Aggregate),
    }
    g.spare.clear();
    agg::copy_held(aggs, &mut g.row, g.sketches.bytes(), &mut g.spare)
        .map_err(|_| Error::Internal("a group's sketches do not fit its spare arena"))?;
    core::mem::swap(&mut g.sketches, &mut g.spare);
    merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches).map_err(|error| match error {
        AggError::Full => Error::Internal("a group's moved sketches leave no room to merge"),
        error => Error::Aggregate(error),
    })
}

/// Start `g` afresh on `row`, whose sketches are in `sketches`, its key's hash `hash`; the
/// caller sets its key.
pub(super) fn hold(
    aggs: &[Agg],
    g: &mut Group,
    hash: u64,
    row: &[u64],
    sketches: &[u8],
) -> Result<(), Error> {
    g.hash = hash;
    g.row.copy_from_slice(row);
    g.sketches.clear();
    agg::copy_held(aggs, &mut g.row, sketches, &mut g.sketches)
        .map_err(|_| Error::Internal("a row's sketches do not fit an empty group"))
}
