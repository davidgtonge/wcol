//! Output of the table's groups, which are whole: pairs folded into their groups, the groups
//! cut and sent a frame at a time.

use super::{ends, next_partition, Fold};
use crate::agg::{self, merge_row, Agg, AggError};
use crate::fold;
use crate::frame;
use crate::grow::{ask_to_grow, ask_to_widen, refit};
use crate::machine::table_rows;
use crate::pack::{Packing, CANONICAL, MAX_FIXED};
use crate::rank;
use crate::schema::{group_hash, Schema};
use crate::stream::HEADER_BYTES;
use crate::table::{
    self, clear, retain_counts, retain_ids, upsert, Batch, Consumed, FoldError, GroupTable, Part,
};
use crate::{
    Carry, Charge, Error, Group, Meter, Phase, Reducer, Resident, Sent, Setup, Work, Workspace,
};

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's. Pairs fold into their groups first ([`fold`]). Groups go in table order,
/// straight from the table, those a HAVING drops gone and a rank having cut them first without
/// sorting them all, or a cut to any to the first it still owes.
pub(super) fn output_table(r: &mut Reducer) -> Phase {
    match r.setup.config.schema.pairs() {
        true => Phase::Folding(None),
        false => output_groups(r),
    }
}

fn output_groups(r: &mut Reducer) -> Phase {
    r.meter.charge(Charge::Finalize);
    let (config, ws) = (&r.setup.config, &mut r.ws);
    let Resident { table, order, .. } = &mut r.resident;
    if let Some(having) = config.limit.having {
        let word = agg::row_words(&config.schema.aggs()[..having.aggregate]);
        retain_counts(table, word, having.min..=having.max, order);
    }
    if let Carry::Owed(owed) = r.carry {
        let kept = table.len().min(owed);
        if kept < table.len() {
            let first = &mut order[..kept];
            for (id, slot) in first.iter_mut().enumerate() {
                *slot = id as u32;
            }
            retain_ids(table, first);
        }
        r.carry = Carry::Owed(owed - kept);
    }
    if let Some(rank) = r.setup.dims.rank {
        let key = &mut ws.held.key;
        rank::cut_table(table, rank.word, config.ties(), &mut ws.top, order, key);
    }
    Phase::Sending { next: 0, io: None }
}

/// Fold the table's pairs into their groups, in place, and output the groups. Pairs of one
/// group fold into [`Reducer::folded`] instead, which holds any count or sum at its widest: a
/// partition whose pairs are one group's, split by their own hash ([`Fold`]), leaves the group
/// there for the next one's to fold into, and the last outputs it from the emptied table. Each
/// pair is a group's once: a pair spilled twice met itself in this partition's rebuild, whose
/// table holds each key once.
///
/// When the table has too narrow a column ([`table::fold_widen`]), or too little arena
/// ([`table::fold_room`]), for what folding its pairs adds up to, it asks to grow first, as a
/// merge that stops would, and folds once the host grants it; refused, it spills the pairs,
/// splitting them, and each partition folds fewer. A partition of one group's pairs, which
/// fold into [`Reducer::folded`], widens nothing.
pub(crate) fn fold(r: &mut Reducer) -> Result<Phase, Error> {
    r.meter.charge(Charge::Finalize);
    let grouped = r.setup.config.schema.output().grouped();
    let carried = match r.carry {
        Carry::Group(len) => Some(len),
        Carry::Nothing | Carry::Owed(_) => None,
    };
    let ends = ends(&r.source);
    let parted = ends == Fold::Continues || carried.is_some();
    if grouped && !parted {
        if let Some(w) = table::fold_widen(&r.resident.table, &r.setup.config.schema) {
            return ask_to_widen(r, Work::Fold, w);
        }
    }
    let (t, order) = (&mut r.resident.table, &mut r.resident.order);
    let (s, ws) = (&r.setup.config.schema, &mut r.ws);
    let groups = table::group_pairs(t, s, order);
    if groups == 1 {
        let len = fold_one(s, t, carried, &mut r.folded, &mut ws.record)?;
        return Ok(match ends {
            Fold::Continues => {
                r.carry = Carry::Group(len);
                output_done(r)
            }
            Fold::Ends => {
                r.carry = Carry::Nothing;
                unfold(r, len)?;
                output_groups(r)
            }
        });
    }
    if parted {
        return Err(Error::Internal("pairs split by their hash hold two groups"));
    }
    if table::fold_room(t, s, order, groups, &mut ws.record).is_some() {
        table::reindex(t);
        return ask_to_grow(r, Work::Fold, Part::Sketches);
    }
    let staging = (&mut ws.rows[..], &mut ws.ids[..], &mut ws.sink);
    let order = (&mut order[..], groups);
    table::fold_pairs(t, s, order, s.output().packing(), staging).map_err(|error| match error {
        FoldError::Aggregate(error) => Error::Aggregate(error),
        FoldError::NoRoom => Error::Internal("a fold stopped short of the room it checked"),
    })?;
    Ok(output_groups(r))
}

/// Fold the table's pairs, every one of one group, into `g`, which holds the group a partition
/// before left, its key `carried` bytes, or starts it, keyed as
/// [`crate::schema::Schema::output`] stores it ([`crate::schema::Schema::pair_group`]): its
/// key's length. A pair's contribution merges into it ([`fold::contribute`]); when every
/// aggregate is a COUNT(DISTINCT), that is counting the present values, reading no state.
fn fold_one(
    s: &Schema,
    t: &GroupTable,
    carried: Option<usize>,
    g: &mut Group,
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
    match carried {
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

/// [`Reducer::folded`], which every pair of its group folded into, its key `len` bytes, as the
/// emptied table's one group, its columns widened to hold it: an empty table widens in place,
/// storing its pairs ([`refit`]).
fn unfold(r: &mut Reducer, len: usize) -> Result<(), Error> {
    clear(&mut r.resident.table);
    loop {
        let g = &r.folded;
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
        match upsert(&mut r.resident.table, batch, &mut r.ws.ids) {
            Ok(Consumed::All) => return Ok(()),
            Ok(Consumed::Narrow(0, w)) => {
                table::store_as(&mut r.resident.table, r.setup.config.schema.packing());
                refit(&r.setup, &mut r.resident, &mut r.meter, w)?;
            }
            _ => return Err(Error::Internal("a group does not fit its own table again")),
        }
    }
}

/// The table's groups from `next` as one frame, as many as fit it, read where they lie; none once
/// every group is sent.
pub(crate) fn send(
    setup: &Setup,
    table: &GroupTable,
    next: usize,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Option<Sent>, Error> {
    if next == table.len() {
        return Ok(None);
    }
    let mut rows = table_rows(table, &setup.written_at, ws, next..table.len());
    let (groups, bytes) = frame::fitting(setup.config.written(), setup.dims.payload, &mut rows);
    // An empty frame takes a group's row and sketches at their largest: only a key longer than a
    // frame holds does not fit it.
    if groups == 0 {
        return Err(Error::KeyTooLong);
    }
    meter.charge(Charge::Output);
    let bytes = HEADER_BYTES + bytes;
    Ok(Some(Sent { groups, bytes }))
}

/// The table's groups are output, or carried: empty it, storing keys as the schema does again
/// where its pairs folded ([`table::store_as`]), for the next partition.
pub(crate) fn output_done(r: &mut Reducer) -> Phase {
    clear(&mut r.resident.table);
    table::store_as(&mut r.resident.table, r.setup.config.schema.packing());
    match r.carry {
        // A cut to any has output every group it keeps: the partitions left go unread.
        Carry::Owed(0) => Phase::Closing(None),
        _ => next_partition(r),
    }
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
