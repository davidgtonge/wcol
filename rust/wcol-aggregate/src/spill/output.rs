//! Output of the table's groups, which are whole: pairs folded into their groups, the groups
//! cut and sent a frame at a time.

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
    self, clear, retain_counts, retain_ids, upsert, Batch, Consumed, Find, FoldError, GroupTable,
    Part, Short,
};
use crate::{Error, Folded, Group, ReduceStats, Resident, Scratch, Sent, Setup};

/// Cut the table's groups, which are whole, to those the output keeps: those a HAVING drops gone,
/// then a cut to any's first still owed, or a rank's, which sorts no more than it must. They go
/// in table order, straight from the table.
pub(crate) fn cut_groups(
    setup: &Setup,
    resident: &mut Resident,
    owed: &mut Option<usize>,
    scratch: &mut Scratch,
) {
    let config = &setup.config;
    let Resident { table, order, .. } = resident;
    if let Some(having) = config.limit.having {
        let word = agg::row_words(&config.schema.aggs()[..having.aggregate]);
        retain_counts(table, word, having.min..=having.max, order);
    }
    if let Some(owed) = owed {
        if *owed < table.len() {
            let first = &mut order[..*owed];
            for (id, slot) in first.iter_mut().enumerate() {
                *slot = id as u32;
            }
            retain_ids(table, first);
        }
        *owed -= table.len();
    }
    if let Some(rank) = setup.dims.rank {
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
pub(crate) fn fold(
    s: &Schema,
    resident: &mut Resident,
    folded: &mut Folded,
    staged: &mut [u64],
    scratch: &mut Scratch,
) -> Result<Option<Short>, Error> {
    let (t, order) = (&mut resident.table, &mut resident.order);
    if let Some(w) = table::fold_widen(t, s) {
        return Ok(Some(Short::Wide(w)));
    }
    let groups = table::group_pairs(t, s, order);
    if groups == 1 {
        return fold_into(s, t, folded, &mut scratch.record).map(|()| None);
    }
    if table::fold_room(t, s, order, groups, &mut scratch.record).is_some() {
        table::reindex(t);
        return Ok(Some(Short::Of(Part::Sketches)));
    }
    let staging = (staged, &mut scratch.ids[..], &mut scratch.sink);
    let order = (&mut order[..], groups);
    table::fold_pairs(t, s, order, s.output().packing(), staging).map_err(|error| match error {
        FoldError::Aggregate(error) => Error::Aggregate(error),
        FoldError::NoRoom => Error::Internal("a fold stopped short of the room it checked"),
    })?;
    Ok(None)
}

/// Fold the table's pairs, every one of one group, into `folded`, which holds any count or sum at
/// its widest, so they never want for room. The group goes on in the next partition's pairs, or
/// is output ([`unfold`]).
pub(crate) fn fold_one(
    s: &Schema,
    resident: &mut Resident,
    folded: &mut Folded,
    row: &mut [u64],
) -> Result<(), Error> {
    if table::group_pairs(&mut resident.table, s, &mut resident.order) != 1 {
        return Err(Error::Internal("pairs split by their hash hold two groups"));
    }
    fold_into(s, &resident.table, folded, row)
}

/// Fold the table's pairs, every one of one group, into the group `folded` holds, as a partition
/// before left it, or start it, keyed as [`crate::schema::Schema::output`] stores it
/// ([`crate::schema::Schema::pair_group`]). A pair's contribution merges into it
/// ([`fold::contribute`]); when every aggregate is a COUNT(DISTINCT), that is counting the present
/// values, reading no state.
fn fold_into(
    s: &Schema,
    t: &GroupTable,
    folded: &mut Folded,
    record: &mut [u64],
) -> Result<(), Error> {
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
    folded.key_len = Some(group.len());
    let present = |id: usize| s.pair_group(t.key(id)).is_some_and(|(_, present)| present);
    if s.counts_only() {
        // Each word, a COUNT(DISTINCT), counts the present values.
        let values = (0..t.len()).filter(|&id| present(id)).count() as u64;
        g.row.iter_mut().for_each(|count| *count += values);
        return Ok(());
    }
    for id in 0..t.len() {
        t.row(id, record);
        fold::contribute(s, present(id), record);
        merge_into(s.aggs(), g, record, t.sketches())?;
    }
    Ok(())
}

/// The group `folded` holds, if any, as the emptied table's one group, its columns widened to
/// hold it: an empty table widens in place, storing its pairs ([`refit`]).
pub(crate) fn unfold(
    setup: &Setup,
    resident: &mut Resident,
    folded: &mut Folded,
    ids: &mut [u32],
    stats: &mut ReduceStats,
) -> Result<(), Error> {
    let Some(len) = folded.key_len.take() else {
        return Ok(());
    };
    let (s, g) = (&setup.config.schema, &folded.group);
    clear(&mut resident.table, Find::ByKey);
    loop {
        let batch = Batch {
            key_offsets: &[0, len as u32],
            keys: &g.key[..len],
            hashes: &[g.hash],
            rows: &g.row,
            sketches: g.sketches.bytes(),
        };
        table::store_as(&mut resident.table, s.output().packing());
        match upsert(&mut resident.table, batch, ids) {
            Ok(Consumed::All) => return Ok(()),
            Ok(Consumed::Stopped(0, Short::Wide(w))) => {
                table::store_as(&mut resident.table, s.packing());
                refit(setup, resident, stats, w)?;
            }
            _ => return Err(Error::Internal("a group does not fit its own table again")),
        }
    }
}

/// The table's groups from `next` as one frame, as many as fit it, read where they lie, each
/// through `row`; none once every group is sent.
pub(crate) fn send(
    setup: &Setup,
    table: &GroupTable,
    next: usize,
    row: &mut [u64],
) -> Result<Option<Sent>, Error> {
    if next == table.len() {
        return Ok(None);
    }
    let mut rows = table_rows(table, &setup.written_at, row, next..table.len());
    let (groups, bytes) = frame::fitting(setup.config.written(), setup.dims.payload, &mut rows);
    // An empty frame takes a group's row and sketches at their largest: only a key longer than a
    // frame holds does not fit it.
    if groups == 0 {
        return Err(Error::KeyTooLong);
    }
    let bytes = HEADER_BYTES + bytes;
    Ok(Some(Sent { groups, bytes }))
}

/// The table's groups are output, or carried: empty it, storing keys as the schema does again
/// where its pairs folded ([`table::store_as`]), for the next partition.
pub(crate) fn output_done(s: &Schema, table: &mut GroupTable) {
    clear(table, Find::ByKey);
    table::store_as(table, s.packing());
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
