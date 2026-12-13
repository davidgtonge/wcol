//! Spilling and merging, as reducer phases.
//!
//! A run is the groups of one spill sorted by stored key, in [`run`] blocks after the run's
//! header. A table's run holds each state column at the table's width for it; a pass's run at
//! the widths that hold any group it can make from its inputs' ([`crate::columns`]). A pass
//! reads each input's widths from its header, and a header that does not describe these
//! columns at widths they take fails the job. Runs are written a block at a time: a spill
//! gathers each column's values of the block's groups into its region, and a pass puts each
//! group it makes. They are read through one buffer per merge input, the groups taken where
//! they lie in a whole block; a block cut off at the buffer's end waits, out of the heap, for
//! the next read.
//!
//! A merge pass takes up to `fan_in` runs into a new run, or, after the streams end and when one
//! pass can take every run, into output frames. It takes as many as it holds merge blocks for,
//! at least two: a pass that holds fewer than it would take asks the host for the rest first
//! ([`start_pass`]), and merges with what it holds if refused. Fewer runs a pass is more passes,
//! never a failure. A min-heap of inputs picks the next group; ties go to the oldest run, so
//! the merge order is deterministic. Groups with equal keys are
//! combined with the same [`merge_row`] that resident aggregation uses. A group goes to the
//! sink once a different key arrives; if it does not fit the sink's buffer, the buffer is sent
//! first. After a pass the merged runs are discarded.
//!
//! The groups still resident when the streams end are not written: the final pass sorts them
//! and takes them from memory, as one more input, the newest. So a reducer writes only what its
//! table could not hold. Kept, they hold their table's bytes, and the passes ask the host for
//! their merge blocks. Refused, the resident groups spill as the earlier ones did, and the
//! passes that finish, the table empty for good, release it first: its bytes hold merge blocks
//! instead.
//!
//! A group's sketches are read where they lie in its block; a held group copies them into its
//! own arena ([`crate::Group`]).
//!
//! A run counts only once the host has sealed it. Until then, what it holds is still held
//! elsewhere: the resident groups are cleared, or a pass's inputs discarded, only after the
//! seal completes.
//!
//! When the run limit is reached, a spill first merges runs into one to make room.
//!
//! A pass merges runs of like size ([`order_pass`]). Merging the oldest instead would bring each
//! merged run back to the front of the queue after a few passes, to be rewritten whole with a
//! few new runs: the bytes written would grow with the square of the spills. Runs of like size
//! rewrite each byte about once per order of magnitude, in powers of `fan_in`.
//!
//! Rows of (group, value) pairs merge as groups do, and fold into their groups only in the
//! final pass ([`crate::fold`]): the held pair is complete once a different key arrives, and a
//! group once a pair of another group arrives, its pairs being adjacent in key order.
//!
//! When nothing spilled, the final pass reads the resident table instead of runs: pairs sorted
//! as a spill sorts them, groups in table order.
//!
//! A ranked output's final pass offers each complete group to the rank ([`rank::offer`]),
//! which keeps records of the first in rank order; they are output once the pass ends, so the
//! runs are read once. Only keys too long for the rank's arena take more rounds, each a
//! pass over the runs.
//!
//! A block [`run::next`] calls corrupt (one longer than a buffer holds, a check that does not
//! match, varying bytes not framed as a run's, or a run that ends partway through a block)
//! fails the job before any of its groups is used, and so does a group out of merge order,
//! which a block read from the wrong place gives.

use core::cmp::Ordering;

use crate::agg::{self, merge_row, Agg, AggError};
use crate::bytes::copy_short;
use crate::fold;
use crate::frame;
use crate::heap::{sift_down, sift_up};
use crate::key;
use crate::pack::MAX_FIXED;
use crate::rank;
use crate::run::{self, Next, Shape};
use crate::schema::{Keys, Schema};
use crate::table::{self, clear, GroupTable, Part};
use crate::{
    filled, issue, output, AfterSeal, Error, Group, Growth, Io, Merge, Phase, Reducer, Run, Sink,
    Source, Stage, Then,
};

/// What a reducer's spill moved, counted as each write, read and pass is issued: a failed one
/// fails the job, so nothing counted is undone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillStats {
    /// Runs spilled from the table: the groups written to them and their bytes.
    pub spilled: Volume,
    /// Runs merge passes wrote, one a pass: the groups merged into them and their bytes.
    pub merged: Volume,
    /// Runs passes read, each once a pass: the groups taken from them and the bytes read.
    pub read: Volume,
    /// Spills started while receiving because the host refused to grow the table.
    pub refused: Triggers,
    /// Spills started while receiving because the table was already at its planned size.
    /// The rest of `spilled.runs` are resident groups spilled once the streams end, the host
    /// having refused the merge blocks to keep them.
    pub at_size: Triggers,
    /// Passes the host refused merge blocks for, which merged the runs the blocks they held
    /// took: fewer than `fan_in`, in more passes.
    pub blocks_refused: u64,
    /// Passes over runs that send output: one, or a rank's rounds.
    pub final_passes: u64,
    /// Distinct keys the final passes over runs took: their groups, or their (group, value)
    /// pairs, once a pass.
    pub output_keys: u64,
    /// The most bytes this reducer's sealed runs held at once, before discards. Summed across
    /// reducers, an upper bound on what they held at once.
    pub peak_run_bytes: u64,
}

/// Spills started while receiving, by what the full table needed: room for more groups, key
/// bytes or sketch bytes, or a wider state column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Triggers {
    pub groups: u64,
    pub keys: u64,
    pub sketches: u64,
    pub widen: u64,
}

impl Triggers {
    pub fn total(&self) -> u64 {
        self.groups + self.keys + self.sketches + self.widen
    }

    /// The spills for want of the table's `part`.
    pub(crate) fn of(&mut self, part: Part) -> &mut u64 {
        match part {
            Part::Groups => &mut self.groups,
            Part::Keys => &mut self.keys,
            Part::Sketches => &mut self.sketches,
        }
    }

    fn absorb(&mut self, other: Self) {
        self.groups += other.groups;
        self.keys += other.keys;
        self.sketches += other.sketches;
        self.widen += other.widen;
    }
}

/// Runs, groups (`records`) and bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Volume {
    pub runs: u64,
    pub records: u64,
    pub bytes: u64,
}

impl SpillStats {
    pub fn absorb(&mut self, other: Self) {
        self.spilled.absorb(other.spilled);
        self.merged.absorb(other.merged);
        self.read.absorb(other.read);
        self.refused.absorb(other.refused);
        self.at_size.absorb(other.at_size);
        self.blocks_refused += other.blocks_refused;
        self.final_passes += other.final_passes;
        self.output_keys += other.output_keys;
        self.peak_run_bytes += other.peak_run_bytes;
    }
}

impl Volume {
    fn absorb(&mut self, other: Self) {
        self.runs += other.runs;
        self.records += other.records;
        self.bytes += other.bytes;
    }
}

/// A merge input in the heap, and where its next group's key lies in the merge buffers: found
/// once per group, so that comparisons need not find it.
#[derive(Clone, Copy, Default)]
pub(crate) struct Entry {
    input: usize,
    key_start: usize,
    key_end: usize,
}

pub(crate) fn start_spill(r: &mut Reducer, then: Then) -> Result<(), Error> {
    // The first spill allocates the spill block: a reducer that never spills never holds it.
    // Passes, which merge what spills make, allocate the merge blocks ([`open_pass`]).
    if r.ws.spill.is_empty() {
        r.ws.spill = filled(r.config.io_bytes, 0).map_err(|_| Error::OutOfMemory)?;
    }
    if r.runs.len() == r.config.max_runs {
        // At least two runs, so a pass merging them into one makes room.
        return start_pass(r, then);
    }
    r.charge(crate::Charge::Finalize);
    sort_groups(&r.table, &mut r.ws.order);
    let at = widths_at(r, r.config.fan_in);
    r.table.states().widths(&mut r.ws.widths[at]);
    r.stats.spill.spilled.runs += 1;
    r.phase = Phase::Spilling {
        run: new_run(r),
        written: 0,
        then,
    };
    Ok(())
}

/// Write the next buffer of resident groups, in key order, or seal the run once all are
/// written.
pub(crate) fn spill(r: &mut Reducer, run: Run, written: usize, then: Then) -> Result<(), Error> {
    let len = r.table.len();
    if written == len {
        r.phase = Phase::Sealing {
            run,
            after: AfterSeal::Spill(then),
        };
        return Ok(());
    }
    if run.bytes == 0 {
        put_header(r);
    }
    let (at, room, out) = (block_at(r, run), room(r), widths_at(r, r.config.fan_in));
    let (s, ws, table) = (&r.config.schema, &mut r.ws, &r.table);
    let (widths, shape) = (&ws.widths[out], ws.shapes[r.config.fan_in]);
    let ids = &ws.order[written..len];
    let groups = fitting(table, s, shape, room, ids, &mut ws.record);
    // A block holds a longest group, so every write takes at least one.
    if groups == 0 {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let (ids, block) = (&ids[..groups], &mut ws.spill[at..at + room]);
    let mut fill = run::Fill::new(groups);
    for &id in ids {
        let row = &mut ws.record;
        if shape.sketches > 0 {
            table.row(id as usize, row);
        }
        let sketches = agg::row_sketches(s.aggs(), row, table.sketches());
        run::put_key(block, shape, &mut fill, table.key(id as usize), sketches);
    }
    for c in 0..widths.len() {
        let region = run::column_mut(block, shape, widths, groups, c);
        table.states().gather(c, ids, region);
    }
    let filled = at + run::finish(block, shape, widths, fill);
    let spilled = &mut r.stats.spill.spilled;
    spilled.records += groups as u64;
    spilled.bytes += filled as u64;
    issue(
        r,
        Io::Write {
            run: run.id,
            len: filled,
            groups,
        },
    );
    Ok(())
}

/// `run` is sealed: register it and release what it now holds.
pub(crate) fn sealed(r: &mut Reducer, run: Run, after: AfterSeal) -> Result<(), Error> {
    r.runs.push(run);
    // Most right after a pass's run is sealed, while the runs it merged are still held.
    let held = r.runs.iter().map(|run| run.bytes).sum();
    let peak = &mut r.stats.spill.peak_run_bytes;
    *peak = (*peak).max(held);
    match after {
        AfterSeal::Spill(then) => {
            clear(&mut r.table);
            match then {
                Then::Receive => r.phase = Phase::Receiving,
                Then::Finish => return start_pass(r, Then::Finish),
            }
        }
        AfterSeal::Pass { inputs, then } => r.phase = Phase::Discarding { left: inputs, then },
    }
    Ok(())
}

/// Start a merge pass: ask the host for the merge blocks to take as many runs as one pass may
/// when the reducer holds fewer ([`Growth::Blocks`]), or open it. A pass that finishes, the
/// table empty and never filled again, first releases the table, whose bytes then hold blocks.
pub(crate) fn start_pass(r: &mut Reducer, then: Then) -> Result<(), Error> {
    if matches!(then, Then::Finish) && r.released.is_none() && r.table.is_empty() {
        r.released = Some(r.table_memory());
        let freed = table::release(&mut r.table).map_err(|_| Error::Internal("a table's size"))?;
        r.blocks = r.blocks.saturating_add(freed / r.config.io_bytes);
    }
    let wanted = r.runs.len().min(r.config.fan_in);
    if r.blocks >= wanted {
        return open_pass(r, then);
    }
    r.phase = Phase::Opening { then };
    issue(
        r,
        Io::Grow {
            growth: Growth::Blocks(wanted),
            extra: (wanted - r.blocks) * r.config.io_bytes,
            temporary: 0,
        },
    );
    Ok(())
}

/// Open a merge pass over the runs the merge blocks the reducer holds take, allocating those
/// it does not hold yet. It sends output frames, the resident groups merged in, only when it
/// finishes and takes every run; otherwise it writes a new run.
pub(crate) fn open_pass(r: &mut Reducer, then: Then) -> Result<(), Error> {
    let blocks = r.blocks.min(r.runs.len()).min(r.config.fan_in);
    let len = blocks * r.config.io_bytes;
    if r.ws.merge.len() < len {
        // Freed before the new blocks are allocated, so the two are never held at once: a pass
        // reads its inputs' first blocks afresh, so nothing in the old ones is kept.
        r.ws.merge = Box::default();
        r.ws.merge = filled(len, 0).map_err(|_| Error::OutOfMemory)?;
    }
    let inputs = order_pass(&mut r.runs, blocks);
    let last = matches!(then, Then::Finish) && inputs == r.runs.len();
    let (sink, resident) = match last {
        false => {
            r.stats.spill.merged.runs += 1;
            let sink = Sink::Run {
                run: new_run(r),
                fill: run::Fill::default(),
                then,
            };
            (sink, None)
        }
        true => {
            r.charge(crate::Charge::Finalize);
            sort_groups(&r.table, &mut r.ws.order);
            (output_sink(r), Some(0))
        }
    };
    r.phase = pass(r, runs(inputs, resident), sink);
    Ok(())
}

/// A pass over the first `inputs` runs, and the resident groups from `resident`, from their
/// start.
fn runs(inputs: usize, resident: Option<usize>) -> Source {
    Source::Runs {
        inputs,
        opened: 0,
        heap_len: 0,
        resident,
        last: 0,
    }
}

/// Output the resident groups, none of which spilled: a final pass over the table. Pairs go in
/// key order, so that each group's pairs are adjacent and fold, unless the pairs have no group
/// parts: then they are all of the one group, and fold in table order. Groups are already
/// whole, so they go in table order, a rank having cut them first without sorting them all.
pub(crate) fn output_table(r: &mut Reducer) {
    let sink = match r.config.schema.keys() {
        Keys::Pairs { .. } => {
            r.charge(crate::Charge::Finalize);
            if r.config.schema.group_layout().fixed() == 0 {
                table_order(&mut r.ws.order[..r.table.len()]);
            } else {
                sort_groups(&r.table, &mut r.ws.order);
            }
            output_sink(r)
        }
        Keys::Groups(_) => {
            r.charge(crate::Charge::Finalize);
            let ws = &mut r.ws;
            if let Some(rank) = r.dims.rank {
                rank::cut_table(
                    &mut r.table,
                    rank.word,
                    r.config.ties(),
                    &mut ws.top,
                    &mut ws.order,
                    &mut ws.held.key,
                );
            }
            table_order(&mut ws.order[..r.table.len()]);
            Sink::Output {
                stage: Stage::Frames,
                folded: None,
            }
        }
    };
    r.phase = pass(r, Source::Table { next: 0 }, sink);
}

/// The sink of a final pass over complete groups: output frames, or the rank's first round
/// when the query ranks.
fn output_sink(r: &Reducer) -> Sink {
    let stage = match r.dims.rank {
        Some(_) => Stage::Counts {
            round: rank::Round::default(),
        },
        None => Stage::Frames,
    };
    Sink::Output {
        stage,
        folded: None,
    }
}

/// Move the runs the next pass merges to the front of `runs`, which is oldest first, and
/// return how many there are. Every run, when one pass can take them all. Otherwise the oldest
/// `fan_in` runs of the lowest tier holding two or more, a run's tier being its size's order of
/// magnitude in powers of `fan_in`; when every tier holds one run, the two smallest. Both the
/// chosen runs and the rest keep their order, and nothing is allocated.
pub(crate) fn order_pass(runs: &mut [Run], fan_in: usize) -> usize {
    if runs.len() <= fan_in {
        return runs.len();
    }
    let tier = |run: &Run| run.bytes.max(1).ilog(fan_in as u64);
    // The tiers held, lowest first: at most one per bit of a size, so this is linear in the runs.
    let above = |t: Option<u32>| {
        let held = runs.iter().map(tier);
        held.filter(|&held| t.is_none_or(|t| held > t)).min()
    };
    let crowded = core::iter::successors(above(None), |&t| above(Some(t)))
        .find(|&t| runs.iter().filter(|run| tier(run) == t).count() >= 2);
    // The tiers taken. When every tier differs, the two lowest hold the two smallest runs.
    let (low, high) = match crowded {
        Some(t) => (t, t),
        None => {
            let low = runs.iter().map(tier).min().unwrap_or(0);
            let next = runs.iter().map(tier).filter(|&t| t > low).min();
            (low, next.unwrap_or(low))
        }
    };
    let mut chosen = 0;
    for at in 0..runs.len() {
        if chosen < fan_in && (low..=high).contains(&tier(&runs[at])) {
            runs[chosen..=at].rotate_right(1);
            chosen += 1;
        }
    }
    chosen
}

/// A pass over `source` from its start.
fn pass(r: &mut Reducer, source: Source, sink: Sink) -> Phase {
    if let Source::Runs { inputs, .. } = source {
        r.ws.inputs[..inputs].fill(run::Cursor::default());
        let stats = &mut r.stats.spill;
        stats.read.runs += inputs as u64;
        stats.final_passes += u64::from(matches!(sink, Sink::Output { .. }));
    }
    Phase::Merging(Merge {
        source,
        sink,
        held: None,
        buffered: 0,
    })
}

/// One merge step: read an input's first block, or take the next group into the held group,
/// sending the buffer first when the group it ends does not fit.
pub(crate) fn merge(r: &mut Reducer, mut m: Merge) -> Result<(), Error> {
    match m.source {
        Source::Runs { inputs, opened, .. } if opened < inputs => {
            read_block(r, opened);
            return Ok(());
        }
        Source::Runs {
            inputs,
            opened,
            heap_len,
            resident,
            ..
        } => match first_input(r, heap_len, resident) {
            None => return drain(r, m),
            Some(Input::Run(c)) => {
                if take_record(r, &mut m, c)? {
                    let heap_len = advance_input(r, heap_len, c)?;
                    m.source = Source::Runs {
                        inputs,
                        opened,
                        heap_len,
                        resident,
                        last: c,
                    };
                }
            }
            Some(Input::Resident(next)) => {
                if take_resident(r, &mut m, next)? {
                    m.source = Source::Runs {
                        inputs,
                        opened,
                        heap_len,
                        resident: Some(next + 1),
                        last: inputs,
                    };
                }
            }
        },
        Source::Table { next } if next == r.table.len() => return drain(r, m),
        Source::Table { next } => {
            if take_resident(r, &mut m, next)? {
                m.source = Source::Table { next: next + 1 };
            }
        }
        Source::Kept { next, round, .. } if next == round.kept() => return drain(r, m),
        Source::Kept {
            next,
            round,
            inputs,
        } => {
            let held = match m.held {
                Some(held) => held,
                None => hold_kept(r, next)?,
            };
            m.held = Some(held);
            if put(r, &mut m, Held::Merged(held))? {
                m.held = None;
                m.source = Source::Kept {
                    next: next + 1,
                    round,
                    inputs,
                };
            }
        }
    }
    r.phase = Phase::Merging(m);
    Ok(())
}

/// Where a pass over runs takes its next group from.
enum Input {
    /// The run at the top of the heap.
    Run(usize),
    /// The resident group at this place in `ws.order`.
    Resident(usize),
}

/// The input whose next group comes first in key order, the heap's run on equal keys as it is
/// older; none once every input is exhausted. Every run not exhausted is in the heap, as a
/// pass waits for each read it issues.
fn first_input(r: &Reducer, heap_len: usize, resident: Option<usize>) -> Option<Input> {
    let resident = resident.filter(|&next| next < r.table.len());
    let run = (heap_len > 0).then(|| r.ws.heap[0]);
    match (run, resident) {
        (Some(e), Some(next)) => {
            let group = r.table.key(r.ws.order[next] as usize);
            Some(match key::cmp(&r.ws.merge[e.key_start..e.key_end], group) {
                Ordering::Greater => Input::Resident(next),
                _ => Input::Run(e.input),
            })
        }
        (Some(e), None) => Some(Input::Run(e.input)),
        (None, Some(next)) => Some(Input::Resident(next)),
        (None, None) => None,
    }
}

/// Every input is exhausted: put the held group, then the folded one, send the buffer, then end
/// the pass.
fn drain(r: &mut Reducer, mut m: Merge) -> Result<(), Error> {
    if m.held.is_some() {
        put_held(r, &mut m)?;
    } else if let Some(folded) = m.sink.folded() {
        if put(r, &mut m, Held::Folded(folded))? {
            set_folded(&mut m, None);
        }
    } else if m.buffered > 0 {
        flush(r, &m)?;
    } else {
        end_pass(r, m);
        return Ok(());
    }
    r.phase = Phase::Merging(m);
    Ok(())
}

/// Take input `c`'s next group: merge it into the held group if their keys are equal, or else
/// put the held group and hold this one. False, having taken nothing, when putting the held
/// group sent the buffer instead.
///
/// Groups leave the heap in strictly increasing (key, input) order, as every run is sorted by
/// key and a read waits for its block. A group that is not after the one taken last was read
/// from the wrong place, such as an earlier block: the run is corrupt, as merging it would
/// count it twice.
fn take_record(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<bool, Error> {
    // An input in the heap is at a group of a whole block.
    let key = entry(r, c).key();
    if let (Some(held), Source::Runs { last, .. }) = (m.held, m.source) {
        let order = key::cmp(&r.ws.merge[key.clone()], &r.ws.held.key[..held]);
        if order.then(c.cmp(&last)) != Ordering::Greater {
            return Err(Error::CorruptRun(r.runs[c].id));
        }
    }
    let same = m
        .held
        .is_some_and(|held| r.ws.held.key[..held] == r.ws.merge[key.clone()]);
    if !same && m.held.is_some() && !put_held(r, m)? {
        return Ok(false);
    }
    let (at, s, cursor) = (widths_at(r, c), &r.config.schema, r.ws.inputs[c]);
    let (shape, start) = (r.ws.shapes[c], c * r.config.io_bytes + cursor.pos);
    let (ws, aggs, (n, i)) = (&mut r.ws, s.aggs(), (cursor.block.n, cursor.group));
    let b = &ws.merge[start..start + cursor.block.len];
    run::state(b, shape, &ws.widths[at.clone()], n, i, &mut ws.state);
    s.columns()
        .get_state(&ws.widths[at], &ws.state, &mut ws.record);
    let sketches = &b[run::sketches(b, shape, n, i)];
    agg::locate_sketches(aggs, &mut ws.record, sketches);
    if same {
        merge_into(aggs, &mut ws.held, &ws.record, sketches)?;
    } else {
        ws.held.key[..key.len()].copy_from_slice(&ws.merge[key.clone()]);
        hold(aggs, &mut ws.held, &ws.record, sketches)?;
        m.held = Some(key.len());
        let output = matches!(m.sink, Sink::Output { .. });
        r.stats.spill.output_keys += u64::from(output);
    }
    r.stats.spill.read.records += 1;
    r.ws.inputs[c].group += 1;
    Ok(true)
}

/// Start `g` afresh on `row`, whose sketches are in `sketches`; the caller sets its key.
fn hold(aggs: &[Agg], g: &mut Group, row: &[u64], sketches: &[u8]) -> Result<(), Error> {
    g.row.copy_from_slice(row);
    g.sketches.clear();
    agg::copy_sketches(aggs, &mut g.row, sketches, &mut g.sketches)
        .map_err(|_| Error::Internal("a row's sketches do not fit an empty group"))
}

/// Merge `row`, whose sketches are in `sketches`, into `g`, moving `g`'s sketches to its spare
/// arena first when its own is full.
fn merge_into(aggs: &[Agg], g: &mut Group, row: &[u64], sketches: &[u8]) -> Result<(), Error> {
    match merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches) {
        Err(AggError::Full) => {}
        result => return result.map_err(Error::Aggregate),
    }
    g.spare.clear();
    agg::copy_sketches(aggs, &mut g.row, g.sketches.bytes(), &mut g.spare)
        .map_err(|_| Error::Internal("a group's sketches do not fit its spare arena"))?;
    core::mem::swap(&mut g.sketches, &mut g.spare);
    merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches).map_err(|error| match error {
        AggError::Full => Error::Internal("a group's moved sketches leave no room to merge"),
        error => Error::Aggregate(error),
    })
}

/// Where run `c`'s widths are in `ws.widths`: a merge input's, or at `fan_in` the run being
/// written's.
fn widths_at(r: &Reducer, c: usize) -> core::ops::Range<usize> {
    let columns = r.config.schema.columns().columns();
    c * columns..(c + 1) * columns
}

/// Write the header of the run being written, at its widths in `ws.widths`, at the start of the
/// spill block, and set what its groups hold.
fn put_header(r: &mut Reducer) {
    let (out, s) = (widths_at(r, r.config.fan_in), &r.config.schema);
    let ws = &mut r.ws;
    let widths = &ws.widths[out.clone()];
    ws.shapes[r.config.fan_in] = s.run_shape(widths);
    // `state` holds a row's words, and a column takes at least one.
    let columns = &mut ws.state[..2 * out.len()];
    s.columns().describe(widths, columns);
    run::put_header(&mut ws.spill, s.run_key(), columns);
}

/// Where the next block of `run` goes in the spill block: after the run's header, when it is the
/// run's first.
fn block_at(r: &Reducer, run: Run) -> usize {
    match run.bytes {
        0 => run::header_len(r.config.schema.columns().columns()),
        _ => 0,
    }
}

/// The most bytes a block takes: a merge input's buffer, less a run's header, which the first
/// read also holds.
fn room(r: &Reducer) -> usize {
    r.config.io_bytes - run::header_len(r.config.schema.columns().columns())
}

/// How many of the resident groups `ids`, from the first, a block of `room` bytes holds; `row`
/// takes each one's states, to find its sketches.
fn fitting(
    table: &GroupTable,
    s: &Schema,
    shape: Shape,
    room: usize,
    ids: &[u32],
    row: &mut [u64],
) -> usize {
    let (fixed, mut used) = (shape.fixed(), run::HEAD);
    if !shape.varies() {
        return ids.len().min((room - used) / fixed.max(1));
    }
    for (n, &id) in ids.iter().enumerate() {
        let id = id as usize;
        let sketch_bytes = match shape.sketches {
            0 => 0,
            _ => {
                table.row(id, row);
                agg::row_sketches(s.aggs(), row, table.sketches())
                    .map(<[u8]>::len)
                    .sum()
            }
        };
        used += fixed + run::varying(shape, table.key(id).len(), sketch_bytes);
        if used > room {
            return n;
        }
    }
    ids.len()
}

/// Input `c`'s first read is in: take its run's widths from the run's header, and its blocks
/// from after it. A header that does not describe these columns at widths they take is a
/// corrupt run.
fn open_input(r: &mut Reducer, c: usize) -> Result<(), Error> {
    let (at, s, io) = (widths_at(r, c), &r.config.schema, r.config.io_bytes);
    let (ws, corrupt) = (&mut r.ws, Error::CorruptRun(r.runs[c].id));
    let cursor = &mut ws.inputs[c];
    let block = &ws.merge[c * io..][cursor.pos..cursor.end];
    let columns = s.columns().columns();
    let description = run::header(block, s.run_key(), columns).ok_or(corrupt)?;
    if !s
        .columns()
        .described(description, &mut ws.widths[at.clone()])
    {
        return Err(corrupt);
    }
    ws.shapes[c] = s.run_shape(&ws.widths[at]);
    cursor.pos += run::header_len(columns);
    Ok(())
}

/// Hold group `i` of those a ranked final pass kept, from its record, as a merge holds a run's;
/// its key is this many bytes.
fn hold_kept(r: &mut Reducer, i: usize) -> Result<usize, Error> {
    let (ws, aggs) = (&mut r.ws, r.config.schema.aggs());
    let record = ws.kept[i].record(&ws.arena);
    let (key, (state, sketches)) = (
        rank::record_key(record),
        rank::record_parts(record, r.dims.row_words),
    );
    rank::get_words(state, &mut ws.record);
    agg::locate_sketches(aggs, &mut ws.record, sketches);
    ws.held.key[..key.len()].copy_from_slice(key);
    hold(aggs, &mut ws.held, &ws.record, sketches)?;
    Ok(key.len())
}

/// Take the resident group `next` in `ws.order`: merge it into the held group if their keys
/// are equal, which only a run's group can make them, or else put the held group and hold
/// this one. False, having taken nothing, when putting the held group sent the buffer instead.
fn take_resident(r: &mut Reducer, m: &mut Merge, next: usize) -> Result<bool, Error> {
    let id = r.ws.order[next] as usize;
    let same = m
        .held
        .is_some_and(|held| r.ws.held.key[..held] == *r.table.key(id));
    if !same && m.held.is_some() && !put_held(r, m)? {
        return Ok(false);
    }
    let (ws, table, aggs) = (&mut r.ws, &r.table, r.config.schema.aggs());
    let key = table.key(id);
    table.row(id, &mut ws.record);
    if same {
        merge_into(aggs, &mut ws.held, &ws.record, table.sketches())?;
    } else {
        ws.held.key[..key.len()].copy_from_slice(key);
        hold(aggs, &mut ws.held, &ws.record, table.sketches())?;
        m.held = Some(key.len());
        // Counted as a run's record is: in the final pass over runs.
        let runs = matches!(m.source, Source::Runs { .. });
        r.stats.spill.output_keys += u64::from(runs);
    }
    Ok(true)
}

/// Input `c`, at the top of the heap of `heap_len`, has moved past a group: sift it down if its
/// buffer holds another, or else take it out of the heap until its next block arrives, if any.
/// The heap's new length.
fn advance_input(r: &mut Reducer, mut heap_len: usize, c: usize) -> Result<usize, Error> {
    let next = next(r, c);
    if let Next::Block(_) = next {
        r.ws.heap[0] = entry(r, c);
    } else {
        heap_len -= 1;
        r.ws.heap.swap(0, heap_len);
    }
    sift_down(&mut r.ws.heap[..heap_len], 0, less(&r.ws.merge));
    match next {
        Next::Refill => read_block(r, c),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
        Next::Block(_) | Next::Exhausted => {}
    }
    Ok(heap_len)
}

/// Input `c`'s buffer has just been read into: add it to the heap if it holds a group.
pub(crate) fn push_input(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<(), Error> {
    let Source::Runs {
        opened, heap_len, ..
    } = &mut m.source
    else {
        return Err(Error::Internal("a read for no run"));
    };
    // Inputs are opened in turn, each by its first read.
    if c >= *opened {
        open_input(r, c)?;
    }
    *opened = (*opened).max(c + 1);
    match next(r, c) {
        Next::Block(_) => {
            r.ws.heap[*heap_len] = entry(r, c);
            sift_up(&mut r.ws.heap[..=*heap_len], *heap_len, less(&r.ws.merge));
            *heap_len += 1;
        }
        Next::Exhausted => {}
        // A read fills the buffer or ends the run, and a buffer holds a longest block.
        Next::Refill => return Err(Error::Internal("a read left no whole block")),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
    }
    Ok(())
}

/// Discard the runs the last pass merged, at the front of the runs, then continue: spill the
/// full table the pass made room for, merge again, or close once every run has been merged
/// into the output.
pub(crate) fn discard(r: &mut Reducer, left: usize, then: Then) -> Result<(), Error> {
    if left > 0 {
        let run = r.runs[0].id;
        issue(r, Io::Discard { run });
    } else if r.runs.is_empty() {
        r.phase = Phase::Closing;
    } else {
        match then {
            Then::Receive if !r.table.is_empty() => start_spill(r, then)?,
            Then::Receive => return Err(Error::Internal("a pass made room for no groups")),
            Then::Finish => start_pass(r, then)?,
        }
    }
    Ok(())
}

fn end_pass(r: &mut Reducer, m: Merge) {
    let inputs = match m.source {
        Source::Runs { inputs, .. } | Source::Kept { inputs, .. } => inputs,
        Source::Table { .. } => 0,
    };
    let finished = Phase::Discarding {
        left: inputs,
        then: Then::Finish,
    };
    r.phase = match (m.source, m.sink) {
        (_, Sink::Run { run, then, .. }) => Phase::Sealing {
            run,
            after: AfterSeal::Pass { inputs, then },
        },
        // A rank's round has kept the first groups after the earlier rounds': output them.
        (
            _,
            Sink::Output {
                stage: Stage::Counts { round },
                ..
            },
        ) => Phase::Merging(Merge {
            source: Source::Kept {
                next: 0,
                round,
                inputs,
            },
            sink: Sink::Output {
                stage: Stage::Frames,
                folded: None,
            },
            held: None,
            buffered: 0,
        }),
        // Another round, when long keys left room for fewer than the rank keeps.
        (Source::Kept { mut round, .. }, Sink::Output { .. }) => {
            let ws = &mut r.ws;
            let mut top = rank::Top {
                kept: &mut ws.kept,
                arena: &mut ws.arena,
                ties: r.config.ties(),
            };
            match rank::end_round(&mut top, &mut round) {
                true => finished,
                false => {
                    let sink = Sink::Output {
                        stage: Stage::Counts { round },
                        folded: None,
                    };
                    pass(r, runs(inputs, Some(0)), sink)
                }
            }
        }
        (_, Sink::Output { .. }) => finished,
    };
}

/// Whether input `c` has a group to take: the next of its block's, or else the first of the
/// next block, once its buffer holds that whole.
fn next(r: &mut Reducer, c: usize) -> Next {
    let (room, io, run_bytes) = (room(r), r.config.io_bytes, r.runs[c].bytes);
    let cursor = &mut r.ws.inputs[c];
    if cursor.group < cursor.block.n {
        return Next::Block(cursor.block);
    }
    cursor.pos += cursor.block.len;
    (cursor.block, cursor.group) = (run::Block::default(), 0);
    let unread = &r.ws.merge[c * io..][cursor.pos..cursor.end];
    let next = run::next(unread, cursor.fetched < run_bytes, r.ws.shapes[c], room);
    if let Next::Block(block) = next {
        cursor.block = block;
    }
    next
}

fn read_block(r: &mut Reducer, c: usize) {
    let (cursor, run) = (r.ws.inputs[c], r.runs[c]);
    let io = r.config.io_bytes;
    let block = &mut r.ws.merge[c * io..][..io];
    let (keep, len) = run::refill(block, cursor, run.bytes);
    r.stats.spill.read.bytes += len as u64;
    issue(
        r,
        Io::Read {
            run: run.id,
            offset: cursor.fetched,
            cursor: c,
            keep,
            len,
        },
    );
}

/// Input `c`'s heap entry, for the group at its place.
fn entry(r: &Reducer, c: usize) -> Entry {
    let cursor = r.ws.inputs[c];
    let start = c * r.config.io_bytes + cursor.pos;
    let b = &r.ws.merge[start..start + cursor.block.len];
    let key = run::key(b, r.ws.shapes[c], cursor.block.n, cursor.group);
    Entry {
        input: c,
        key_start: start + key.start,
        key_end: start + key.end,
    }
}

impl Entry {
    fn key(self) -> core::ops::Range<usize> {
        self.key_start..self.key_end
    }
}

/// Orders heap entries by their key, then by input index (the oldest run first).
fn less(merge: &[u8]) -> impl Fn(Entry, Entry) -> bool + '_ {
    let key = move |e: Entry| &merge[e.key_start..e.key_end];
    move |a, b| key::cmp(key(a), key(b)).then(a.input.cmp(&b.input)) == Ordering::Less
}

/// Which held group to put, and its key's length: the merge's, or the group a final pass folds
/// pairs into.
#[derive(Clone, Copy)]
enum Held {
    Merged(usize),
    Folded(usize),
}

/// Put the held group in the sink's buffer, as [`put`] does. When the sink outputs pairs, fold
/// the held pair into its group instead, putting the folded group first if the pair is of
/// another. True when the held group was taken; false, having taken nothing, when the buffer
/// was sent instead.
///
/// A pair folds by its canonical parts: a packed one is unpacked, the folded group's key being
/// canonical.
fn put_held(r: &mut Reducer, m: &mut Merge) -> Result<bool, Error> {
    let held = m.held.ok_or(Error::Internal("no held group"))?;
    let mut unpacked = [0; MAX_FIXED];
    let (schema, ws) = (&r.config.schema, &mut r.ws);
    // Only pairs fold: any other key goes as it is stored.
    let pair = schema
        .pairs()
        .then(|| schema.packing().unpack(&ws.held.key[..held], &mut unpacked));
    let value_at = pair.and_then(|pair| schema.pair_value_at(pair));
    let (Sink::Output { folded, .. }, Some(value_at), Some(pair)) = (m.sink, value_at, pair) else {
        let put = put(r, m, Held::Merged(held))?;
        if put {
            m.held = None;
        }
        return Ok(put);
    };
    let same = folded == Some(value_at) && ws.folded.key[..value_at] == pair[..value_at];
    match folded.filter(|_| !same) {
        None => {
            let (row, sketches) = (&mut ws.held.row, ws.held.sketches.bytes());
            fold_pair(schema, pair, value_at, row, sketches, &mut ws.folded, same)?;
        }
        Some(folded) => {
            // The folded group goes first, which takes the whole reducer: the pair is unpacked
            // again after it, once a group rather than once a pair.
            if !put(r, m, Held::Folded(folded))? {
                return Ok(false);
            }
            let (schema, ws) = (&r.config.schema, &mut r.ws);
            let pair = schema.packing().unpack(&ws.held.key[..held], &mut unpacked);
            let (row, sketches) = (&mut ws.held.row, ws.held.sketches.bytes());
            fold_pair(schema, pair, value_at, row, sketches, &mut ws.folded, false)?;
        }
    }
    m.held = None;
    set_folded(m, Some(value_at));
    Ok(true)
}

/// Fold `pair`, a held pair unpacked with its row `row`, into the folded group when `same`,
/// else start the folded group with it.
fn fold_pair(
    schema: &Schema,
    pair: &[u8],
    value_at: usize,
    row: &mut [u64],
    sketches: &[u8],
    folded: &mut Group,
    same: bool,
) -> Result<(), Error> {
    fold::contribute(schema, pair, value_at, row);
    if same {
        merge_into(schema.aggs(), folded, row, sketches)
    } else {
        folded.key[..value_at].copy_from_slice(&pair[..value_at]);
        hold(schema.aggs(), folded, row, sketches)
    }
}

fn set_folded(m: &mut Merge, to: Option<usize>) {
    if let Sink::Output { folded, .. } = &mut m.sink {
        *folded = to;
    }
}

/// Put a held group in the sink's buffer, or, when it does not fit, send the buffer instead.
/// True when the group was put, which includes a rank's round offering it; the caller then lets
/// go of it.
fn put(r: &mut Reducer, m: &mut Merge, which: Held) -> Result<bool, Error> {
    if let (Sink::Run { run, fill, .. }, Source::Runs { inputs, .. }) = (&m.sink, m.source) {
        if run.bytes == 0 && fill.n == 0 {
            // Every input is open before the first group is put.
            let (end, out) = (widths_at(r, inputs).start, widths_at(r, r.config.fan_in));
            let (merged, written) = r.ws.widths.split_at_mut(out.start);
            let columns = r.config.schema.columns();
            columns.merged(&merged[..end], &mut written[..out.len()]);
            put_header(r);
        }
    }
    let (d, n, s) = (r.dims, m.buffered, &r.config.schema);
    let (fan_in, out, room) = (r.config.fan_in, widths_at(r, r.config.fan_in), room(r));
    let at = match m.sink {
        Sink::Run { run, .. } => block_at(r, run),
        Sink::Output { .. } => 0,
    };
    let ws = &mut r.ws;
    let (key, group) = match which {
        Held::Merged(len) => (&ws.held.key[..len], &ws.held),
        Held::Folded(len) => (&ws.folded.key[..len], &ws.folded),
    };
    let (row, sketches, aggs) = (&group.row[..], group.sketches.bytes(), s.aggs());
    let put = match &mut m.sink {
        Sink::Run { fill, .. } => {
            let (shape, widths) = (ws.shapes[fan_in], &ws.widths[out]);
            if !s.columns().put_state(widths, row, &mut ws.state) {
                return Err(Error::Internal(
                    "a merged group's states do not fit its run's widths",
                ));
            }
            let sketches = agg::row_sketches(aggs, row, sketches);
            let var = run::varying(shape, key.len(), sketches.clone().map(<[u8]>::len).sum());
            if fill.n == 0 {
                let average = if fill.average == 0 { var } else { fill.average };
                fill.cap = run::cap(shape, room, var, average);
            }
            let fits = fill.fits(shape, room, var);
            if fits {
                let (block, state) = (&mut ws.spill[at..at + room], &ws.state[..shape.state]);
                run::put(block, shape, widths, fill, key, state, sketches);
            }
            fits
        }
        Sink::Output {
            stage: Stage::Counts { round },
            ..
        } => {
            // A rank's round runs only under a rank.
            let count = d.rank.map_or(0, |rank| row[rank.word]);
            let mut top = rank::Top {
                kept: &mut ws.kept,
                arena: &mut ws.arena,
                ties: r.config.ties(),
            };
            let (state, sketches) = (
                &mut ws.state[..8 * row.len()],
                agg::row_sketches(aggs, row, sketches),
            );
            rank::put_words(row, state);
            rank::offer(&mut top, round, count, key, state, sketches);
            return Ok(true);
        }
        Sink::Output {
            stage: Stage::Frames,
            ..
        } => {
            let row = match &r.emit_from {
                Some(from) => {
                    pad(from, row, &mut ws.padded);
                    &ws.padded[..]
                }
                None => row,
            };
            // The workspace holds a frame's groups: at most `frame_rows` of them, their string
            // values and sketches within a payload.
            let mut frame = frame::Staged {
                key_offsets: &mut ws.key_offsets,
                keys: &mut ws.keys,
                hashes: &mut ws.hashes,
                rows: &mut ws.rows,
                sketches: &mut ws.sink,
                packing: r.config.schema.output_packing(),
            };
            let fits = frame::stage(
                r.config.written(),
                d.payload,
                &mut frame,
                n,
                key,
                row,
                sketches,
            )
            .map_err(|_| Error::Internal("a frame's sketches do not fit its sink"))?;
            fits
        }
    };
    if put {
        m.buffered += 1;
    } else if n == 0 {
        // An empty block takes a longest group, and an empty frame a group's row and sketches
        // at their largest: only a key longer than a frame holds fits neither.
        return Err(match m.sink {
            Sink::Output { .. } => Error::KeyTooLong,
            Sink::Run { .. } => Error::Internal("a group does not fit an empty block"),
        });
    } else {
        flush(r, m)?;
    }
    Ok(put)
}

/// `row`, an output row, padded to [`crate::Config::emit`] in `out`, as `from` maps its words.
fn pad(from: &[Option<u32>], row: &[u64], out: &mut [u64]) {
    for (word, from) in out.iter_mut().zip(from) {
        *word = from.map_or(0, |at| row[at as usize]);
    }
}

fn flush(r: &mut Reducer, m: &Merge) -> Result<(), Error> {
    let n = m.buffered;
    match m.sink {
        Sink::Run { run, fill, .. } => {
            let (at, room, out) = (block_at(r, run), room(r), widths_at(r, r.config.fan_in));
            let ws = &mut r.ws;
            let (block, shape) = (&mut ws.spill[at..at + room], ws.shapes[r.config.fan_in]);
            let filled = at + run::finish(block, shape, &ws.widths[out], fill);
            let merged = &mut r.stats.spill.merged;
            merged.records += n as u64;
            merged.bytes += filled as u64;
            issue(
                r,
                Io::Write {
                    run: run.id,
                    len: filled,
                    groups: n,
                },
            );
        }
        Sink::Output {
            stage: Stage::Frames,
            ..
        } => output(r, n),
        Sink::Output {
            stage: Stage::Counts { .. },
            ..
        } => return Err(Error::Internal("a rank's round buffers no groups")),
    }
    Ok(())
}

fn new_run(r: &mut Reducer) -> Run {
    let id = r.next_run;
    r.next_run += 1;
    Run { id, bytes: 0 }
}

/// Words of `ws.order` a group: while sorting, each group's sort word as two; after, its id.
pub(crate) const ORDER_WORDS: usize = 2;

/// Put the table's group ids in key order at the start of `order`, which holds [`ORDER_WORDS`]
/// a group. Each group sorts as one word: its key's first 8 bytes, big-endian and zero-padded,
/// with its id in the low bits the ids need. Keys order as bytes ([`key::cmp`]), so words that
/// differ above the ids order their keys, and comparing them reads no key: on a table larger
/// than the cache, reading two keys a comparison is two misses. Only groups whose words tie
/// above the ids compare their keys.
fn sort_groups(t: &GroupTable, order: &mut [u32]) {
    let n = t.len();
    let ids = u64::MAX >> (u64::BITS - (usize::BITS - (n.max(2) - 1).leading_zeros()));
    let (words, _) = order[..ORDER_WORDS * n].as_chunks_mut::<ORDER_WORDS>();
    for (id, word) in words.iter_mut().enumerate() {
        let w = (prefix(t.key(id)) & !ids) | id as u64;
        *word = [(w >> 32) as u32, w as u32];
    }
    let word = |w: &[u32; ORDER_WORDS]| (u64::from(w[0]) << 32) | u64::from(w[1]);
    words.sort_unstable_by_key(word);
    let id = |w: &[u32; ORDER_WORDS]| (word(w) & ids) as usize;
    for tied in words.chunk_by_mut(|a, b| (word(a) ^ word(b)) & !ids == 0) {
        if tied.len() > 1 {
            tied.sort_unstable_by(|a, b| key::cmp(t.key(id(a)), t.key(id(b))));
        }
    }
    // Id `i` lands in word `i / 2`, which step `i / 2` has already read.
    for i in 0..n {
        order[i] = order[ORDER_WORDS * i + 1] & ids as u32;
    }
}

/// A key's first 8 bytes as a big-endian word, zero-padded: a shorter key orders first among
/// those it begins, as [`key::cmp`] has it, and ties there are broken by the whole keys.
fn prefix(key: &[u8]) -> u64 {
    let (mut word, n) = ([0; 8], key.len().min(8));
    copy_short(&mut word[..n], &key[..n]);
    u64::from_be_bytes(word)
}

fn table_order(order: &mut [u32]) {
    for (id, slot) in order.iter_mut().enumerate() {
        *slot = id as u32;
    }
}

#[cfg(test)]
mod tests {
    use crate::testutil::hll::Hll;

    use super::*;
    use crate::pack::CANONICAL;
    use crate::sketch::Slot;
    use crate::testutil::{open, upsert, Groups, Rng};

    #[test]
    fn groups_sort_as_their_keys_do() {
        // Few byte values and a shared 8-byte start: words tie above the ids, and short keys
        // begin longer ones. Sizes about powers of two change the bits the ids take.
        let mut rng = Rng::new(5);
        for n in [1, 2, 3, 4, 5, 255, 256, 257, 1000] {
            let mut keys: Vec<Vec<u8>> = Vec::new();
            while keys.len() < n {
                let len = rng.below(14) as usize;
                let mut key: Vec<u8> = (0..len).map(|_| rng.below(3) as u8).collect();
                if rng.below(2) == 0 {
                    key = [b"shared-8".as_slice(), &key].concat();
                }
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
            let mut rows = Groups::new(1);
            for key in &keys {
                rows.push(key, &[1]);
            }
            let mut t = open(n, n * 64 + 64, 0, &[Agg::Count], &CANONICAL).unwrap();
            upsert(&mut t, rows.all()).unwrap();
            let mut order = vec![0; ORDER_WORDS * n];
            sort_groups(&t, &mut order);
            let got: Vec<&[u8]> = order[..n].iter().map(|&id| t.key(id as usize)).collect();
            let mut expect: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
            expect.sort_by(|a, b| key::cmp(a, b));
            assert_eq!(got, expect, "{n} groups");
        }
    }

    /// Runs of these sizes, oldest first, with ids from 0.
    fn runs(sizes: &[u64]) -> Vec<Run> {
        (0..)
            .zip(sizes)
            .map(|(id, &bytes)| Run { id, bytes })
            .collect()
    }

    /// The pass's inputs and then the rest, as ids.
    fn ordered(sizes: &[u64], fan_in: usize) -> (Vec<u64>, Vec<u64>) {
        let mut runs = runs(sizes);
        let inputs = order_pass(&mut runs, fan_in);
        let ids: Vec<u64> = runs.iter().map(|run| run.id).collect();
        (ids[..inputs].to_vec(), ids[inputs..].to_vec())
    }

    #[test]
    fn one_pass_takes_every_run_it_can() {
        assert_eq!(ordered(&[9000, 3, 70], 3), (vec![0, 1, 2], vec![]));
    }

    #[test]
    fn a_pass_takes_the_oldest_runs_of_the_lowest_tier_holding_two() {
        // Tiers in powers of 4: 0 has run 1; 3 has runs 0, 2 and 3; 4 has runs 4 and 5.
        let sizes = [100, 2, 200, 150, 300, 400];
        assert_eq!(ordered(&sizes, 4), (vec![0, 2, 3], vec![1, 4, 5]));
        // Two are enough: 3 has runs 1 and 3, below 4's runs 2, 4 and 5.
        let sizes = [2, 100, 300, 150, 400, 500];
        assert_eq!(ordered(&sizes, 4), (vec![1, 3], vec![0, 2, 4, 5]));
        // No more than `fan_in` of them.
        let sizes = [10, 12, 5000, 9, 11, 13, 7000, 14];
        assert_eq!(ordered(&sizes, 4), (vec![0, 1, 3, 4], vec![2, 5, 6, 7]));
    }

    #[test]
    fn when_every_tier_differs_a_pass_takes_the_two_smallest() {
        // Tiers in powers of 2: 9, 1 and 5.
        assert_eq!(ordered(&[1000, 3, 50], 2), (vec![1, 2], vec![0]));
    }

    /// A group taking two small sketches of new values at a time, each growing from empty to
    /// dense, abandons a slot at every doubling and fills its arena: the sketches move to the
    /// spare and the merge goes on. At every step they are the model's sketches of their values.
    #[test]
    fn a_group_whose_arena_fills_moves_its_sketches_to_the_spare_and_merges_on() {
        let spec = |column| crate::schema::AggSpec {
            kind: crate::schema::APPROX_DISTINCT,
            column,
            agg: Agg::Sketch,
        };
        let schema = crate::schema::Schema::new(1, 0, 0, vec![spec(1), spec(2)]).unwrap();
        let aggs = schema.aggs();
        let mut g = Group::new(Some(8), &schema).unwrap();
        let (mut all, mut moves) = ([Hll::new(), Hll::new()], 0);
        for i in 0..1_000 {
            let (mut row, mut sketches) = (Vec::new(), Vec::new());
            for (j, all) in all.iter_mut().enumerate() {
                let mut part = Hll::new();
                for v in 8 * i..8 * i + 8 {
                    let v = v + j as i64 * 1_000_000;
                    part.insert_i64(v);
                    all.insert_i64(v);
                }
                let sketch = encoded(&part);
                let at = sketches.len();
                row.extend([1, Slot::of(at..at + sketch.len()).word()]);
                sketches.extend(sketch);
            }
            let arena = g.sketches.bytes().as_ptr();
            match i {
                0 => hold(aggs, &mut g, &row, &sketches),
                _ => merge_into(aggs, &mut g, &row, &sketches),
            }
            .unwrap();
            moves += usize::from(g.sketches.bytes().as_ptr() != arena);
            let got: Vec<_> = agg::row_sketches(aggs, &g.row, g.sketches.bytes()).collect();
            assert_eq!(got, all.each_ref().map(encoded), "after {i} merges");
        }
        assert_eq!(encoded(&all[0])[0], 1, "the sketches end dense");
        assert!(moves >= 2, "the arena filled {moves} times");
    }

    fn encoded(hll: &Hll) -> Vec<u8> {
        let mut bytes = Vec::new();
        hll.encode(&mut bytes);
        bytes
    }
}
