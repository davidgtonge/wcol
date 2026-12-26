//! Output of the table's groups, which are whole: pairs folded into their groups, the groups
//! cut and sent a frame at a time.

use super::{next_partition, Fold};
use crate::agg::{self, merge_row, Agg, AggError};
use crate::fold;
use crate::frame;
use crate::grow::{ask_to_grow, ask_to_widen, refit};
use crate::machine::{issue, table_rows};
use crate::pack::{Packing, CANONICAL, MAX_FIXED};
use crate::rank;
use crate::schema::{group_hash, Schema};
use crate::stream::HEADER_BYTES;
use crate::table::{
    self, clear, retain_counts, retain_ids, upsert, Batch, Consumed, FoldError, GroupTable, Part,
};
use crate::{Charge, Error, Group, Io, Phase, Reducer, Resident, Workspace};

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's. Pairs fold into their groups first ([`fold`]). Groups go in table order,
/// straight from the table, those a HAVING drops gone and a rank having cut them first without
/// sorting them all, or a cut to any to the first it still owes.
pub(super) fn output_table(r: &mut Reducer) {
    match r.setup.config.schema.pairs() {
        true => r.phase = Phase::Folding,
        false => output_groups(r),
    }
}

fn output_groups(r: &mut Reducer) {
    r.meter.charge(Charge::Finalize);
    let (config, ws) = (&r.setup.config, &mut r.ws);
    let Resident { table, order, .. } = &mut r.resident;
    if let Some(having) = config.limit.having {
        let word = agg::row_words(&config.schema.aggs()[..having.aggregate]);
        retain_counts(table, word, having.min..=having.max, order);
    }
    if let Some(owed) = r.owed {
        let kept = table.len().min(owed);
        if kept < table.len() {
            let first = &mut order[..kept];
            for (id, slot) in first.iter_mut().enumerate() {
                *slot = id as u32;
            }
            retain_ids(table, first);
        }
        r.owed = Some(owed - kept);
    }
    if let Some(rank) = r.setup.dims.rank {
        let key = &mut ws.held.key;
        rank::cut_table(table, rank.word, config.ties(), &mut ws.top, order, key);
    }
    r.phase = Phase::Sending { next: 0 };
}

/// Fold the table's pairs into their groups, in place, and output the groups. Pairs of one
/// group fold into `ws.folded` instead, which holds any count or sum at its widest: a
/// partition whose pairs are one group's, split by their own hash ([`Fold`]), leaves the group
/// there for the next one's to fold into, and the last outputs it from the emptied table. Each
/// pair is a group's once: a pair spilled twice met itself in this partition's rebuild, whose
/// table holds each key once.
///
/// When the table has too narrow a column ([`table::fold_widen`]), or too little arena
/// ([`table::fold_room`]), for what folding its pairs adds up to, it asks to grow first, as a
/// merge that stops would, and folds once the host grants it; refused, it spills the pairs,
/// splitting them, and each partition folds fewer. A partition of one group's pairs, which
/// fold into `ws.folded`, widens nothing.
pub(crate) fn fold(r: &mut Reducer) -> Result<(), Error> {
    r.meter.charge(Charge::Finalize);
    let grouped = r.setup.config.schema.output().grouped();
    let one_group = !grouped || r.fold == Fold::Continues || r.carried.is_some();
    if !one_group {
        if let Some(w) = table::fold_widen(&r.resident.table, &r.setup.config.schema) {
            return ask_to_widen(r, w);
        }
    }
    let (t, order) = (&mut r.resident.table, &mut r.resident.order);
    let (s, ws) = (&r.setup.config.schema, &mut r.ws);
    let groups = table::group_pairs(t, s, order);
    if groups == 1 {
        fold_one(s, t, ws, &mut r.carried)?;
        match r.fold {
            Fold::Continues => output_done(r),
            Fold::Ends => {
                unfold_carried(r)?;
                output_groups(r);
            }
        }
        return Ok(());
    }
    if r.fold == Fold::Continues || r.carried.is_some() {
        return Err(Error::Internal("pairs split by their hash hold two groups"));
    }
    if table::fold_room(t, s, order, groups, &mut ws.record).is_some() {
        table::reindex(t);
        return ask_to_grow(r, Part::Sketches);
    }
    let staging = (&mut ws.rows[..], &mut ws.ids[..], &mut ws.sink);
    let order = (&mut order[..], groups);
    table::fold_pairs(t, s, order, s.output().packing(), staging).map_err(|error| match error {
        FoldError::Aggregate(error) => Error::Aggregate(error),
        FoldError::NoRoom => Error::Internal("a fold stopped short of the room it checked"),
    })?;
    output_groups(r);
    Ok(())
}

/// Fold the table's pairs, every one of one group, into `ws.folded`, which holds the group a
/// partition before left, or starts it, keyed as [`crate::schema::Schema::output`] stores it
/// ([`crate::schema::Schema::pair_group`]). A pair's contribution merges into it
/// ([`fold::contribute`]); when every aggregate is a COUNT(DISTINCT), that is counting the
/// present values, reading no state.
fn fold_one(
    s: &Schema,
    t: &GroupTable,
    ws: &mut Workspace,
    carried: &mut Option<usize>,
) -> Result<(), Error> {
    let (pair, g) = (t.key(0), &mut ws.folded);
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
    match *carried {
        Some(len) if g.key[..len] != *group => {
            return Err(Error::Internal("pairs split by their hash hold two groups"))
        }
        Some(_) => {}
        None => {
            g.key[..group.len()].copy_from_slice(group);
            (g.hash, *carried) = (group_hash(s, pair), Some(group.len()));
            g.row.fill(0);
            g.sketches.clear();
        }
    }
    let present = |id: usize| s.pair_group(t.key(id)).is_some_and(|(_, present)| present);
    if s.counts_only() {
        // Each word, a COUNT(DISTINCT), counts the present values.
        let values = (0..t.len()).filter(|&id| present(id)).count() as u64;
        g.row.iter_mut().for_each(|count| *count += values);
        return Ok(());
    }
    for id in 0..t.len() {
        t.row(id, &mut ws.record);
        fold::contribute(s, present(id), &mut ws.record);
        merge_into(s.aggs(), g, &ws.record, t.sketches())?;
    }
    Ok(())
}

/// The group the partitions of one group's pairs folded into, in `ws.folded`, back as the
/// emptied table's one group, its columns widened to hold it: an empty table widens in place,
/// storing its pairs ([`refit`]).
fn unfold_carried(r: &mut Reducer) -> Result<(), Error> {
    let len = r
        .carried
        .take()
        .ok_or(Error::Internal("no carried group"))?;
    clear(&mut r.resident.table);
    loop {
        let g = &r.ws.folded;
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

/// Send the table's groups from `next` as one frame, as many as fit it, read where they lie;
/// or, every group sent, empty the table for the next partition.
pub(crate) fn send(r: &mut Reducer, next: usize) -> Result<(), Error> {
    let end = r.resident.table.len();
    if next == end {
        output_done(r);
        return Ok(());
    }
    let mut rows = table_rows(&r.resident.table, &r.setup.written_at, &mut r.ws, next..end);
    let (groups, bytes) = frame::fitting(r.setup.config.written(), r.setup.dims.payload, &mut rows);
    // An empty frame takes a group's row and sketches at their largest: only a key longer than a
    // frame holds does not fit it.
    if groups == 0 {
        return Err(Error::KeyTooLong);
    }
    r.meter.charge(Charge::Output);
    issue(
        r,
        Io::Output {
            groups,
            bytes: HEADER_BYTES + bytes,
        },
    );
    Ok(())
}

/// The table's groups are output, or carried: empty it, storing keys as the schema does again
/// where its pairs folded ([`table::store_as`]), for the next partition.
fn output_done(r: &mut Reducer) {
    clear(&mut r.resident.table);
    table::store_as(&mut r.resident.table, r.setup.config.schema.packing());
    match r.owed {
        // A cut to any has output every group it keeps: the partitions left go unread.
        Some(0) => r.phase = Phase::Closing,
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
