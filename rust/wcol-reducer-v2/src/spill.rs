//! Spilling and merging, as reducer phases.
//!
//! A run is the groups of one spill sorted by canonical key, as [`run`] records. Runs are
//! written a buffer of whole records at a time and read through one block per merge input; a
//! record cut off at a block's end waits, out of the heap, for the next read.
//!
//! A merge pass takes up to `fan_in` runs into a new run, or, once one pass can take every run
//! and nothing is resident, into output frames. A min-heap of inputs picks the next record;
//! ties go to the oldest run, so the merge order is deterministic. Groups with equal keys are
//! combined with the same [`merge_row`] that resident aggregation uses. A group goes to the
//! sink once a different key arrives; if it does not fit the sink's buffer, the buffer is sent
//! first. After a pass the merged runs are discarded.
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
//! A record [`run::next`] calls corrupt (a key longer than any group's, a check that does not
//! match, or a run that ends partway through a record) fails the job before it is used.

use core::cmp::Ordering;

use crate::agg::merge_row;
use crate::fold;
use crate::heap::{sift_down, sift_up};
use crate::key;
use crate::pwcl::{self, Keys};
use crate::rank;
use crate::run::{self, Next};
use crate::table::{clear, GroupTable};
use crate::{
    encode_output, issue, AfterSeal, Error, Io, Merge, Phase, Reducer, Run, Sink, Source, Stage,
    Then,
};

/// A merge input in the heap, and where its next record's key lies in the merge blocks: found
/// once per record, so that comparisons need not parse records.
#[derive(Clone, Copy, Default)]
pub(crate) struct Entry {
    input: usize,
    key_start: usize,
    key_end: usize,
}

pub(crate) fn start_spill(r: &mut Reducer, then: Then) {
    if r.runs.len() == r.config.max_runs {
        // At least two runs, so a pass merging them into one makes room.
        start_pass(r, then);
        return;
    }
    sort_groups(&r.table, &mut r.ws.order[..r.table.len()]);
    r.phase = Phase::Spilling {
        run: new_run(r),
        written: 0,
        then,
    };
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
    let (mut filled, mut groups) = (0, 0);
    for &id in &r.ws.order[written..len] {
        let (key, row) = (r.table.key(id as usize), r.table.row(id as usize));
        match run::put(&mut r.ws.spill[filled..], key, row) {
            Some(record) => (filled, groups) = (filled + record, groups + 1),
            None => break,
        }
    }
    // The buffer holds a longest record, so every write takes at least one group.
    if groups == 0 {
        return Err(Error::Internal(
            "a group does not fit an empty spill buffer",
        ));
    }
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
pub(crate) fn sealed(r: &mut Reducer, run: Run, after: AfterSeal) {
    r.runs.push(run);
    match after {
        AfterSeal::Spill(then) => {
            clear(&mut r.table);
            match then {
                Then::Receive => r.phase = Phase::Receiving,
                Then::Finish => start_pass(r, Then::Finish),
            }
        }
        AfterSeal::Pass { inputs, then } => r.phase = Phase::Discarding { left: inputs, then },
    }
}

/// Start a merge pass. It sends output frames only when it takes every run and no resident
/// groups are still to be spilled; otherwise it writes a new run.
pub(crate) fn start_pass(r: &mut Reducer, then: Then) {
    let inputs = order_pass(&mut r.runs, r.config.fan_in);
    let last = matches!(then, Then::Finish) && r.table.is_empty() && inputs == r.runs.len();
    let sink = match last {
        false => Sink::Run {
            run: new_run(r),
            filled: 0,
            then,
        },
        true => output_sink(r),
    };
    let source = Source::Runs {
        inputs,
        opened: 0,
        heap_len: 0,
    };
    r.phase = pass(r, source, sink);
}

/// Output the resident groups, none of which spilled: a final pass over the table. Pairs go in
/// key order, so that each group's pairs are adjacent and fold. Groups are already whole, so
/// they go in table order, a rank having cut them first without sorting them all.
pub(crate) fn output_table(r: &mut Reducer) {
    let n = r.table.len();
    let sink = match r.config.schema.keys() {
        Keys::Pairs { .. } => {
            sort_groups(&r.table, &mut r.ws.order[..n]);
            output_sink(r)
        }
        Keys::Groups(_) => {
            let ws = &mut r.ws;
            if let Some(rank) = r.dims.rank {
                rank::cut_table(
                    &mut r.table,
                    rank.word,
                    &mut ws.top,
                    &mut ws.order,
                    &mut ws.held_key,
                );
            }
            table_order(&mut ws.order[..r.table.len()]);
            Sink::Output {
                stage: Stage::Frames {
                    cut: rank::Cut::All,
                },
                folded: None,
            }
        }
    };
    r.phase = pass(r, Source::Table { next: 0 }, sink);
}

/// The sink of a final pass over complete groups: output frames, after counting the groups
/// when the query ranks.
fn output_sink(r: &Reducer) -> Sink {
    let stage = match r.dims.rank {
        Some(_) => Stage::Counts { len: 0 },
        None => Stage::Frames {
            cut: rank::Cut::All,
        },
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
        Source::Runs { heap_len: 0, .. } => return drain(r, m),
        Source::Runs {
            inputs,
            opened,
            heap_len,
        } => {
            let c = r.ws.heap[0].input;
            if take_record(r, &mut m, c)? {
                let heap_len = advance_input(r, heap_len, c)?;
                m.source = Source::Runs {
                    inputs,
                    opened,
                    heap_len,
                };
            }
        }
        Source::Table { next } if next == r.table.len() => return drain(r, m),
        Source::Table { next } => {
            if take_resident(r, &mut m, next)? {
                m.source = Source::Table { next: next + 1 };
            }
        }
    }
    r.phase = Phase::Merging(m);
    Ok(())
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

/// Take input `c`'s next record: merge it into the held group if their keys are equal, or else
/// put the held group and hold this one. False, having taken nothing, when putting the held
/// group sent the buffer instead.
fn take_record(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<bool, Error> {
    let d = r.dims;
    let base = c * r.config.io_bytes;
    // An input in the heap has a whole record at its position.
    let (key, row, end) = run::parts(&r.ws.merge, base + r.ws.inputs[c].pos, d.row_words);
    let same = m
        .held
        .is_some_and(|held| r.ws.held_key[..held] == r.ws.merge[key.clone()]);
    if same {
        let ws = &mut r.ws;
        run::get_row(&ws.merge[row.clone()], &mut ws.record);
        let aggs = r.config.schema.aggs();
        merge_row(aggs, &mut ws.held_row, &ws.record).map_err(Error::Aggregate)?;
    } else {
        if m.held.is_some() && !put_held(r, m)? {
            return Ok(false);
        }
        let ws = &mut r.ws;
        ws.held_key[..key.len()].copy_from_slice(&ws.merge[key.clone()]);
        run::get_row(&ws.merge[row.clone()], &mut ws.held_row);
        m.held = Some(key.len());
    }
    r.ws.inputs[c].pos = end - base;
    Ok(true)
}

/// Hold the resident group `next` in key order, putting the held one first. A resident group is
/// complete, so it never merges into the held one. False, having taken nothing, when putting the
/// held group sent the buffer instead.
fn take_resident(r: &mut Reducer, m: &mut Merge, next: usize) -> Result<bool, Error> {
    if m.held.is_some() && !put_held(r, m)? {
        return Ok(false);
    }
    let id = r.ws.order[next] as usize;
    let key = r.table.key(id);
    r.ws.held_key[..key.len()].copy_from_slice(key);
    r.ws.held_row.copy_from_slice(r.table.row(id));
    m.held = Some(key.len());
    Ok(true)
}

/// Input `c`, at the top of the heap of `heap_len`, has moved past a record: sift it down if its
/// block holds another whole one, or else take it out of the heap until its next block arrives,
/// if any. The heap's new length.
fn advance_input(r: &mut Reducer, mut heap_len: usize, c: usize) -> Result<usize, Error> {
    let next = next(r, c);
    if next == Next::Record {
        r.ws.heap[0] = entry(r, c);
    } else {
        heap_len -= 1;
        r.ws.heap.swap(0, heap_len);
    }
    sift_down(&mut r.ws.heap[..heap_len], 0, less(&r.ws.merge));
    match next {
        Next::Refill => read_block(r, c),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
        Next::Record | Next::Exhausted => {}
    }
    Ok(heap_len)
}

/// Input `c`'s block has just been read: add it to the heap if it holds a record.
pub(crate) fn push_input(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<(), Error> {
    let Source::Runs {
        opened, heap_len, ..
    } = &mut m.source
    else {
        return Err(Error::Internal("a read for no run"));
    };
    *opened = (*opened).max(c + 1);
    match next(r, c) {
        Next::Record => {
            r.ws.heap[*heap_len] = entry(r, c);
            sift_up(&mut r.ws.heap[..=*heap_len], *heap_len, less(&r.ws.merge));
            *heap_len += 1;
        }
        Next::Exhausted => {}
        // A read fills the block or ends the run, and a block holds a longest record.
        Next::Refill => return Err(Error::Internal("a read left no whole record")),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
    }
    Ok(())
}

/// Discard the runs the last pass merged, at the front of the runs, then continue: spill the
/// resident groups if the pass made room for them, merge again, or close once every run has
/// been merged into the output.
pub(crate) fn discard(r: &mut Reducer, left: usize, then: Then) -> Result<(), Error> {
    if left > 0 {
        let run = r.runs[0].id;
        issue(r, Io::Discard { run });
    } else if r.runs.is_empty() {
        r.phase = Phase::Closing;
    } else if !r.table.is_empty() {
        start_spill(r, then);
    } else {
        match then {
            Then::Finish => start_pass(r, Then::Finish),
            // Receiving passes only make room for a full table to spill.
            Then::Receive => return Err(Error::Internal("a pass made room for no groups")),
        }
    }
    Ok(())
}

fn end_pass(r: &mut Reducer, m: Merge) {
    let (inputs, again) = match m.source {
        Source::Runs { inputs, .. } => (
            inputs,
            Source::Runs {
                inputs,
                opened: 0,
                heap_len: 0,
            },
        ),
        Source::Table { .. } => (0, Source::Table { next: 0 }),
    };
    r.phase = match m.sink {
        Sink::Run { run, then, .. } => Phase::Sealing {
            run,
            after: AfterSeal::Pass { inputs, then },
        },
        // Pass B takes the same groups again, now knowing which to output.
        Sink::Output {
            stage: Stage::Counts { len },
            ..
        } => {
            let stage = Stage::Frames {
                cut: rank::cut(&r.ws.top, len),
            };
            let sink = Sink::Output {
                stage,
                folded: None,
            };
            pass(r, again, sink)
        }
        Sink::Output {
            stage: Stage::Frames { .. },
            ..
        } => Phase::Discarding {
            left: inputs,
            then: Then::Finish,
        },
    };
}

/// What input `c`'s block holds next.
fn next(r: &Reducer, c: usize) -> Next {
    let (cursor, d) = (r.ws.inputs[c], r.dims);
    let unread = &r.ws.merge[c * r.config.io_bytes..][cursor.pos..cursor.end];
    let more = cursor.fetched < r.runs[c].bytes;
    run::next(unread, more, d.row_words, d.max_key)
}

fn read_block(r: &mut Reducer, c: usize) {
    let (cursor, run) = (r.ws.inputs[c], r.runs[c]);
    let io = r.config.io_bytes;
    let block = &mut r.ws.merge[c * io..][..io];
    let (keep, len) = run::refill(block, cursor, run.bytes);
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

/// Input `c`'s heap entry, for the whole record at its position.
fn entry(r: &Reducer, c: usize) -> Entry {
    let at = c * r.config.io_bytes + r.ws.inputs[c].pos;
    let (key, ..) = run::parts(&r.ws.merge, at, r.dims.row_words);
    Entry {
        input: c,
        key_start: key.start,
        key_end: key.end,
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
fn put_held(r: &mut Reducer, m: &mut Merge) -> Result<bool, Error> {
    let held = m.held.ok_or(Error::Internal("no held group"))?;
    let value_at = r.config.schema.pair_value_at(&r.ws.held_key[..held]);
    let (Sink::Output { folded, .. }, Some(value_at)) = (m.sink, value_at) else {
        let put = put(r, m, Held::Merged(held))?;
        if put {
            m.held = None;
        }
        return Ok(put);
    };
    let ws = &r.ws;
    let same = folded == Some(value_at) && ws.folded_key[..value_at] == ws.held_key[..value_at];
    if let Some(folded) = folded.filter(|_| !same) {
        if !put(r, m, Held::Folded(folded))? {
            return Ok(false);
        }
    }
    let (ws, schema) = (&mut r.ws, &r.config.schema);
    let pair = &ws.held_key[..held];
    fold::contribute(schema, pair, value_at, &mut ws.held_row);
    if same {
        merge_row(schema.aggs(), &mut ws.folded_row, &ws.held_row).map_err(Error::Aggregate)?;
    } else {
        ws.folded_key[..value_at].copy_from_slice(&pair[..value_at]);
        ws.folded_row.copy_from_slice(&ws.held_row);
    }
    m.held = None;
    set_folded(m, Some(value_at));
    Ok(true)
}

fn set_folded(m: &mut Merge, to: Option<usize>) {
    if let Sink::Output { folded, .. } = &mut m.sink {
        *folded = to;
    }
}

/// Put a held group in the sink's buffer, or, when it does not fit, send the buffer instead.
/// True when the group was put, which includes pass A observing its count and frames dropping
/// a group the cut does not admit; the caller then lets go of it.
fn put(r: &mut Reducer, m: &mut Merge, which: Held) -> Result<bool, Error> {
    let (d, n) = (r.dims, m.buffered);
    let ws = &mut r.ws;
    let (key, row) = match which {
        Held::Merged(len) => (&ws.held_key[..len], &ws.held_row[..]),
        Held::Folded(len) => (&ws.folded_key[..len], &ws.folded_row[..]),
    };
    // Without a rank, the sink is a run or frames under `Cut::All`: neither reads the count.
    let count = d.rank.map_or(0, |rank| row[rank.word]);
    let put = match &mut m.sink {
        Sink::Run { filled, .. } => match run::put(&mut ws.spill[*filled..], key, row) {
            Some(len) => {
                *filled += len;
                true
            }
            None => false,
        },
        Sink::Output {
            stage: Stage::Counts { len },
            ..
        } => {
            *len = rank::observe(&mut ws.top, *len, count);
            return Ok(true);
        }
        Sink::Output {
            stage: Stage::Frames { cut },
            ..
        } => {
            // Admitted only once the group is put: a group that waits for a flush is admitted
            // again. A group not admitted leaves the cut as it was.
            let mut after = *cut;
            if !rank::admit(&mut after, count) {
                return Ok(true);
            }
            let start = ws.key_offsets[n] as usize;
            let end = start + key.len();
            let fits = pwcl::fits_frame(r.config.schema.output(), n + 1, end);
            if fits {
                // A frame's groups fit the workspace: at most `frame_rows` of them, and their
                // string values within a payload.
                debug_assert!(n < d.frame_rows && end <= ws.keys.len());
                ws.keys[start..end].copy_from_slice(key);
                ws.key_offsets[n + 1] = end as u32;
                ws.rows[n * d.row_words..][..d.row_words].copy_from_slice(row);
                *cut = after;
            }
            fits
        }
    };
    if put {
        m.buffered += 1;
    } else if n == 0 {
        // An empty buffer takes a longest group, so sending it could not make room.
        return Err(Error::Internal("a group does not fit an empty sink"));
    } else {
        flush(r, m)?;
    }
    Ok(put)
}

fn flush(r: &mut Reducer, m: &Merge) -> Result<(), Error> {
    let n = m.buffered;
    match m.sink {
        Sink::Run { run, filled, .. } => issue(
            r,
            Io::Write {
                run: run.id,
                len: filled,
                groups: n,
            },
        ),
        Sink::Output {
            stage: Stage::Frames { .. },
            ..
        } => {
            let len = encode_output(r, n);
            issue(r, Io::Output { len });
        }
        Sink::Output {
            stage: Stage::Counts { .. },
            ..
        } => return Err(Error::Internal("pass A buffers no groups")),
    }
    Ok(())
}

fn new_run(r: &mut Reducer) -> Run {
    let id = r.next_run;
    r.next_run += 1;
    Run { id, bytes: 0 }
}

fn sort_groups(t: &GroupTable, order: &mut [u32]) {
    table_order(order);
    order.sort_unstable_by(|&a, &b| key::cmp(t.key(a as usize), t.key(b as usize)));
}

fn table_order(order: &mut [u32]) {
    for (id, slot) in order.iter_mut().enumerate() {
        *slot = id as u32;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
