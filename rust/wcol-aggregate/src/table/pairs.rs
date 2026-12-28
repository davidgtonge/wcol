//! Folding a table of COUNT(DISTINCT) pairs into its groups.

use core::ops::Range;

use super::index::EMPTY;
use super::keys::Store;
use super::resize::compact_len;
use super::GroupTable;
use crate::agg::{self, Agg, AggError};
use crate::arena::{self, Arena, Kind};
use crate::columns::{Merged, Widen};
use crate::fold;
use crate::key;
use crate::pack::{Packing, CANONICAL, MAX_FIXED};
use crate::schema::{group_hash, AggKind, Schema};
use crate::sketch;

/// The bit of a pair's word in [`group_pairs`]'s `order` that says its value is present; the
/// rest is its group's number.
const PRESENT: u32 = 1 << 31;

/// The most pairs a table holds, so that each one's group's number leaves [`PRESENT`] free
/// ([`Schema::most_groups`]).
pub(crate) const MOST_PAIRS: usize = PRESENT as usize - 1;

/// A group's sum in [`held_bound`] whose first sketch is dense.
const DENSE_FIRST: u32 = u32::MAX;

/// The table's pairs by group, until they fold ([`group_pairs`]): nothing else can write the order
/// that says it.
pub(crate) struct Grouped<'a> {
    /// Each pair's group and whether its value is present, then room for a word a group.
    order: &'a mut [u32],
    groups: usize,
}

impl Grouped<'_> {
    pub(crate) fn groups(&self) -> usize {
        self.groups
    }
}

/// Find the group of each of the table's pairs, of `s`, and return how many groups there are:
/// index the first pair of each group by its group part's hash ([`part_hash`]), in place of the
/// pairs, so that each later pair of a group finds it by its group part. Groups are numbered as
/// their first pairs come: `order[id]` holds pair `id`'s group's number, and [`PRESENT`] when
/// its value is. Ungrouped, its pairs are the one group's, and nothing is written. The table then
/// finds no pair by its key: [`fold_pairs`] folds them, or it is cleared, or its pairs are grouped
/// again.
pub(crate) fn group_pairs<'a>(t: &mut GroupTable, s: &Schema, order: &'a mut [u32]) -> Grouped<'a> {
    let n = t.len;
    assert!(n <= MOST_PAIRS, "{n} pairs");
    if !s.output().grouped() {
        // Every pair is of the one group, which [`crate::spill::fold`] folds alone.
        let groups = usize::from(n > 0);
        return Grouped { order, groups };
    }
    let pairs = &mut order[..n];
    t.index.tags.fill(EMPTY);
    let (keys, mut slots) = (&t.keys, t.index.slots());
    let mut groups = 0;
    for id in 0..n {
        let key = keys.key(id);
        let (at, present) = s.pair_group(key).expect("a table of pairs");
        let hash = part_hash(s, key, at);
        // Each group's first pair is indexed, and matched by its group part alone.
        let same = |first: usize| {
            let other = keys.key(first);
            s.pair_group(other)
                .is_some_and(|(len, _)| other[..len] == key[..at])
        };
        let g = match slots.find(hash, same) {
            Ok(slot) => pairs[slots.ids[slot] as usize] & !PRESENT,
            Err(slot) => {
                slots.put(slot, hash, id);
                groups += 1;
                groups - 1
            }
        };
        pairs[id] = g | if present { PRESENT } else { 0 };
    }
    let groups = groups as usize;
    Grouped { order, groups }
}

/// A hash of pair `key`'s group part, its first `at` bytes, that [`group_pairs`] indexes the
/// pairs by: a packed group part's bytes eight at a time, cheaper than its group's hash
/// ([`group_hash`]), which folds field by field; a canonical one's, its group's hash.
fn part_hash(s: &Schema, key: &[u8], at: usize) -> u64 {
    match s.packing() {
        Packing::Fixed(_) => {
            let words = key[..at].chunks(8).map(|bytes| {
                let mut word = [0; 8];
                word[..bytes.len()].copy_from_slice(bytes);
                u64::from_le_bytes(word)
            });
            words.fold(key::Fold::START, key::Fold::word).finish()
        }
        Packing::Canonical => group_hash(s, key),
    }
}

/// A column of the table's pairs, of `s`, too narrow for what folding them may add up to, in
/// any group: a COUNT(DISTINCT)'s count, as many as there are pairs, or a count or sum, all of
/// its pairs' ([`Columns::fold_widen`]). Known before the pairs are grouped, so that a table
/// widens first, and groups once.
///
/// [`Columns::fold_widen`]: crate::columns::Columns::fold_widen
pub(crate) fn fold_widen(t: &GroupTable, s: &Schema) -> Option<Widen> {
    let distinct = |a: usize| s.specs()[a].kind == AggKind::CountDistinct;
    t.states.fold_widen(t.len, distinct)
}

/// `grouped`, if the table's arena has room to fold its pairs so, of `s`: for the held states their
/// merges may take ([`held_bound`]). If not, they are grouped again once it has. `row` holds a
/// row.
pub(crate) fn fold_room<'a>(
    t: &GroupTable,
    s: &Schema,
    grouped: Grouped<'a>,
    row: &mut [u64],
) -> Option<Grouped<'a>> {
    let Grouped { order, groups } = grouped;
    let held = agg::spans(s.aggs()).filter(|(agg, _)| agg.held().is_some());
    let bound = held.map(|(agg, span)| held_bound(t, (agg, span), (&mut *order, groups), row));
    let bound = bound.fold(0, usize::saturating_add);
    (bound <= arena::room(&t.sketches)).then_some(Grouped { order, groups })
}

/// The most bytes merging the held states of `agg`, words `span` of a row, of the table's pairs
/// into their groups, none of which has any yet, allocates in the arena: a text MIN or MAX
/// keeps a copy of a value at each merge, or none; a group's sketch grows as its pairs'
/// entries add up ([`sketch::fold_bytes`]), summed in `order` after the pairs, a
/// group's with [`PRESENT`] when one is dense, unless its first is dense: then the rest merge
/// into its copy where it lies ([`DENSE_FIRST`]).
fn held_bound(
    t: &GroupTable,
    (agg, span): (Agg, Range<usize>),
    (order, groups): (&mut [u32], usize),
    row: &mut [u64],
) -> usize {
    let (n, empty) = (t.len, [0; 2]);
    let (pairs, sums) = order[..n + groups].split_at_mut(n);
    let (mut copies, sketches, bytes) = (0, agg.held() == Some(Kind::Sketch), t.sketches.bytes());
    sums.fill(0);
    for (id, &pair) in pairs.iter().enumerate() {
        t.states.row(id, row);
        let (w, g) = (&row[span.clone()], (pair & !PRESENT) as usize);
        if w[0] == 0 {
            continue;
        }
        if !sketches {
            copies += agg::held_growth(agg, &empty, &t.sketches, w, bytes);
            continue;
        }
        let src = agg::held_in(Kind::Sketch, w, bytes);
        let (sum, dense) = (sums[g] & !PRESENT, sums[g] & PRESENT);
        sums[g] = match (sums[g], sketch::sparse_entries(src)) {
            (DENSE_FIRST, _) => DENSE_FIRST,
            (0, None) => DENSE_FIRST,
            (_, None) => sums[g] | PRESENT,
            // Past `SPARSE_MAX` entries, any more count alike; a sketch counts once it is
            // there, entries or none.
            (_, Some(e)) => dense | sum.saturating_add(e.max(1) as u32).min(!PRESENT),
        };
    }
    let grown = sums.iter().map(|&sum| match sum {
        0 => 0,
        DENSE_FIRST => sketch::DENSE_BYTES,
        _ => sketch::fold_bytes((sum & !PRESENT) as usize, sum & PRESENT != 0),
    });
    copies + grown.fold(0, usize::saturating_add)
}

/// Fold the table's pairs, of `s`, as `grouped`, in place: group `g` becomes group id `g`, its
/// key its first pair's group part stored as `out` stores keys ([`Schema::output`]'s packing),
/// its hash its group's, and its states the merge of its pairs' contributions
/// ([`fold::contribute`]), which `rows`, `ids` and `staged`, a frame's worth of rows, stage a
/// slice of pairs at a time. A group's first pair comes no later than its id, so every slot a
/// group takes was read first. The index keeps its slots, each now naming its group.
///
/// The columns and the arena must hold what folding adds up to ([`fold_widen`], [`fold_room`]):
/// a slice that
/// stops short of it fails the fold, as the table then holds part of it.
pub(crate) fn fold_pairs(
    t: &mut GroupTable,
    s: &Schema,
    Grouped { order, groups }: Grouped,
    out: &Packing,
    (rows, ids, staged): (&mut [u64], &mut [u32], &mut Arena),
) -> Result<(), FoldError> {
    let n = t.len;
    let slice = ids.len().min(rows.len() / t.states.row_words().max(1));
    match s.counts_only() {
        true => fold_counts(t, order, groups, (rows, &mut ids[..slice]))?,
        false => fold_states(t, s, &order[..n], (rows, &mut ids[..slice], staged))?,
    }
    let pairs = &order[..n];
    fold_keys(t, s, pairs, out);
    let slots = t.index.slots();
    for (tag, id) in slots.tags.iter().zip(slots.ids.iter_mut()) {
        if *tag != EMPTY {
            *id = pairs[*id as usize] & !PRESENT;
        }
    }
    compact_len(t, groups);
    Ok(())
}

/// Fold pairs whose every aggregate is a COUNT(DISTINCT): each group's count is how many of
/// its pairs have a value, counted in `order` after the pairs, then merged into the group as
/// one row, `rows` and `ids` holding a slice of groups at a time.
fn fold_counts(
    t: &mut GroupTable,
    order: &mut [u32],
    groups: usize,
    (rows, ids): (&mut [u64], &mut [u32]),
) -> Result<(), FoldError> {
    let (n, rw) = (t.len, t.states.row_words());
    let (pairs, counts) = order[..n + groups].split_at_mut(n);
    counts.fill(0);
    for &pair in pairs.iter().filter(|&&pair| pair & PRESENT != 0) {
        counts[(pair & !PRESENT) as usize] += 1;
    }
    t.states.empty(0..groups);
    for start in (0..groups).step_by(ids.len()) {
        let end = (start + ids.len()).min(groups);
        let rows = &mut rows[..(end - start) * rw];
        for ((row, id), g) in rows
            .chunks_exact_mut(rw)
            .zip(ids.iter_mut())
            .zip(start..end)
        {
            row.fill(u64::from(counts[g]));
            *id = g as u32;
        }
        merge(t, &ids[..end - start], rows, &[])?;
    }
    Ok(())
}

/// Fold each pair's contribution ([`fold::contribute`]) into its group, a slice of pairs at a
/// time staged in `rows`, `ids` and `staged`: a group is emptied before its first pair merges.
fn fold_states(
    t: &mut GroupTable,
    s: &Schema,
    pairs: &[u32],
    (rows, ids, staged): (&mut [u64], &mut [u32], &mut Arena),
) -> Result<(), FoldError> {
    let (n, rw, aggs) = (t.len, t.states.row_words(), s.aggs());
    let (mut start, mut made) = (0, 0);
    while start < n {
        let end = (start + ids.len()).min(n);
        for (i, slot) in ids[..end - start].iter_mut().enumerate() {
            *slot = (start + i) as u32;
        }
        let rows = &mut rows[..(end - start) * rw];
        let slice = ids[..end - start].iter().copied();
        t.states.put_rows(slice, (t.states.starts(), rw), rows);
        staged.clear();
        let mut taken = 0;
        for (row, &pair) in rows.chunks_exact_mut(rw).zip(&pairs[start..end]) {
            fold::contribute(s, pair & PRESENT != 0, row);
            // Held states move out of the arena their groups' merge into.
            if agg::copy_held(aggs, row, t.sketches.bytes(), staged).is_err() {
                break;
            }
            ids[taken] = pair & !PRESENT;
            taken += 1;
        }
        if taken == 0 {
            return Err(FoldError::NoRoom);
        }
        let firsts = ids[..taken].iter().map(|&g| g as usize + 1).max();
        let firsts = firsts.unwrap_or(0).max(made);
        t.states.empty(made..firsts);
        made = firsts;
        merge(t, &ids[..taken], &rows[..taken * rw], staged.bytes())?;
        start += taken;
    }
    staged.clear();
    Ok(())
}

/// Merge `rows`, whose held states are in `sketches`, into groups `ids`, all of them.
fn merge(t: &mut GroupTable, ids: &[u32], rows: &[u64], sketches: &[u8]) -> Result<(), FoldError> {
    match t.states.merge(ids, 0, rows, &mut t.sketches, sketches) {
        Ok(Merged::All) => Ok(()),
        Ok(Merged::Stopped(..)) => Err(FoldError::NoRoom),
        Err(error) => Err(FoldError::Aggregate(error)),
    }
}

/// Why [`fold_pairs`] failed: a merge's own error, or room the columns or arena lacked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FoldError {
    Aggregate(AggError),
    NoRoom,
}

/// Move each group's first pair's group part, as `out` stores it, to the group's id, with its
/// group's hash. A group's first pair comes no later than its id, and its key no earlier than
/// every key before it, so each is read before anything is written over it: an arena's
/// offsets are read a pair ahead of the writes.
fn fold_keys(t: &mut GroupTable, s: &Schema, pairs: &[u32], out: &Packing) {
    let (hashes, store) = (&mut t.keys.hashes, &mut t.keys.store);
    let first = |id: usize, made: usize| (pairs[id] & !PRESENT) as usize == made;
    let mut made = 0;
    match (store, out) {
        (Store::Fixed(p), Packing::Fixed(to)) => {
            let (from, len) = (p.packing.key_len(), to.key_len());
            for id in 0..pairs.len() {
                if first(id, made) {
                    hashes[made] = group_hash(s, &p.bytes[id * from..][..from]);
                    p.bytes.copy_within(id * from..id * from + len, made * len);
                    made += 1;
                }
            }
            p.packing = to.clone();
        }
        (Store::Var(c), _) => {
            let (mut start, mut at) = (0, 0);
            for id in 0..pairs.len() {
                let end = c.offsets[id + 1] as usize;
                if first(id, made) {
                    let key = &c.bytes[start..end];
                    hashes[made] = group_hash(s, key);
                    let group = &key[..s.pair_group(key).map_or(key.len(), |(len, _)| len)];
                    let len = out.stored_len(&CANONICAL, group);
                    let mut stored = [0; MAX_FIXED];
                    match out {
                        Packing::Canonical => {
                            let group = group.len();
                            c.bytes.copy_within(start..start + group, at);
                        }
                        Packing::Fixed(_) => {
                            out.store(&CANONICAL, group, &mut stored);
                            c.bytes[at..at + len].copy_from_slice(&stored[..len]);
                        }
                    }
                    at += len;
                    // Within the arena, whose length fits a `u32`.
                    c.offsets[made + 1] = at as u32;
                    made += 1;
                }
                start = end;
            }
        }
        (Store::Fixed(_), Packing::Canonical) => unreachable!("packed pairs fold to packed groups"),
    }
}

/// Have the empty table store keys as `packing` says, packed keys of another length in the
/// same bytes: a table of packed pairs stores the groups they fold into as [`fold_pairs`]
/// does, and pairs again once those are output. Its sizes are its pairs': it grows, shrinks
/// and is released storing them.
pub(crate) fn store_as(t: &mut GroupTable, packing: &Packing) {
    assert!(t.is_empty(), "a table holding groups stores keys as it did");
    if let (Store::Fixed(p), Packing::Fixed(fixed)) = (&mut t.keys.store, packing) {
        p.packing = fixed.clone();
    }
}
