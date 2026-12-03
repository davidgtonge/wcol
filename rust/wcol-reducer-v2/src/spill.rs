//! Spilling and merging, as reducer phases.
//!
//! A run is the groups of one spill sorted by canonical key, as [`run`] records. Runs are
//! written a buffer of whole records at a time and read through one block per merge input; a
//! record cut off at a block's end waits, out of the heap, for the next read.
//!
//! A merge pass takes the oldest `fan_in` runs into a new run, or, once one pass can take every
//! run and nothing is resident, into output frames. A min-heap of inputs picks the next record;
//! ties go to the oldest run, so the merge order is deterministic. Groups with equal keys are
//! combined with the same [`merge_row`] that resident aggregation uses. A group goes to the
//! sink once a different key arrives; if it does not fit the sink's buffer, the buffer is sent
//! first. After a pass the merged runs are discarded.
//!
//! A run counts only once the host has sealed it. Until then, what it holds is still held
//! elsewhere: the resident groups are cleared, or a pass's inputs discarded, only after the
//! seal completes.
//!
//! When the run limit is reached, a spill first merges the oldest runs into one to make room.
//!
//! A record [`run::next`] calls corrupt (a key longer than any group's, a check that does not
//! match, or a run that ends partway through a record) fails the job before it is used.

use core::cmp::Ordering;

use crate::agg::merge_row;
use crate::bytes::be_u64;
use crate::run::{self, Next};
use crate::table::{clear, Batch, GroupTable};
use crate::{
    issue, pwcl, unsent_passed_rows, AfterSeal, Error, Io, Merge, Phase, Reducer, Run, Sink, Then,
};

/// A merge input in the heap, and where its next record's key lies in the merge blocks: found
/// once per record, so that comparisons need not parse records.
#[derive(Clone, Copy, Default)]
pub(crate) struct Entry {
    input: usize,
    key_start: usize,
    key_end: usize,
}

pub(crate) fn start_spill(r: &mut Reducer, then: Then) -> Result<(), Error> {
    if r.runs.len() == r.config.max_runs {
        // Merging at least two runs into one makes room; a single run cannot shrink.
        if r.runs.len() < 2 {
            return Err(Error::TooManyRuns);
        }
        start_pass(r, then);
        return Ok(());
    }
    sort_groups(&r.table, &mut r.ws.order[..r.table.len()]);
    r.phase = Phase::Spilling {
        run: new_run(r),
        written: 0,
        then,
    };
    Ok(())
}

/// Write the next buffer of resident groups, in key order, or seal the run once all are
/// written.
pub(crate) fn spill(r: &mut Reducer, run: Run, written: usize, then: Then) {
    let len = r.table.len();
    if written == len {
        r.phase = Phase::Sealing {
            run,
            after: AfterSeal::Spill(then),
        };
        return;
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
    issue(
        r,
        Io::Write {
            run: run.id,
            len: filled,
            groups,
        },
    );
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
    let inputs = r.runs.len().min(r.config.fan_in);
    r.ws.inputs[..inputs].fill(run::Cursor::default());
    let last = matches!(then, Then::Finish) && r.table.is_empty() && inputs == r.runs.len();
    let sink = if last {
        Sink::Frames
    } else {
        Sink::Run {
            run: new_run(r),
            filled: 0,
        }
    };
    r.phase = Phase::Merging(Merge {
        inputs,
        opened: 0,
        heap_len: 0,
        sink,
        held: None,
        buffered: 0,
        then,
    });
}

/// One merge step: read an input's first block, or take the next record into the held group,
/// sending the buffer first when the group it ends does not fit.
pub(crate) fn merge(r: &mut Reducer, mut m: Merge) -> Result<(), Error> {
    if m.opened < m.inputs {
        read_block(r, m.opened);
        return Ok(());
    }
    if m.heap_len == 0 {
        return drain(r, m);
    }
    let c = r.ws.heap[0].input;
    if take_record(r, &mut m, c)? {
        advance_input(r, &mut m, c)?;
    }
    r.phase = Phase::Merging(m);
    Ok(())
}

/// Every input is exhausted: put the held group, send the buffer, then end the pass.
fn drain(r: &mut Reducer, mut m: Merge) -> Result<(), Error> {
    if m.held.is_some() {
        put_held(r, &mut m)?;
    } else if m.buffered > 0 {
        flush(r, &m);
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
    let base = c * d.block;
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

/// Input `c`, at the top of the heap, has moved past a record: sift it down if its block holds
/// another whole one, or else take it out of the heap until its next block arrives, if any.
fn advance_input(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<(), Error> {
    let next = next(r, c);
    if next == Next::Record {
        r.ws.heap[0] = entry(r, c);
    } else {
        m.heap_len -= 1;
        r.ws.heap.swap(0, m.heap_len);
    }
    sift_down(&mut r.ws.heap[..m.heap_len], 0, less(&r.ws.merge));
    match next {
        Next::Refill => read_block(r, c),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
        Next::Record | Next::Exhausted => {}
    }
    Ok(())
}

/// Input `c`'s block has just been read: add it to the heap if it holds a record.
pub(crate) fn push_input(r: &mut Reducer, m: &mut Merge, c: usize) -> Result<(), Error> {
    match next(r, c) {
        Next::Record => {
            r.ws.heap[m.heap_len] = entry(r, c);
            sift_up(&mut r.ws.heap[..=m.heap_len], m.heap_len, less(&r.ws.merge));
            m.heap_len += 1;
        }
        Next::Exhausted => {}
        // A read fills the block or ends the run, and a block holds a longest record.
        Next::Refill => return Err(Error::Internal("a read left no whole record")),
        Next::Corrupt => return Err(Error::CorruptRun(r.runs[c].id)),
    }
    Ok(())
}

/// Discard the runs the last pass merged, then continue: spill the resident groups if the pass
/// made room for them, merge again, or close once every run has been merged into the output.
pub(crate) fn discard(r: &mut Reducer, left: usize, then: Then) -> Result<(), Error> {
    if left > 0 {
        let run = r.runs[0].id;
        issue(r, Io::Discard { run });
    } else if r.runs.is_empty() {
        r.phase = Phase::Closing;
    } else if !r.table.is_empty() {
        start_spill(r, then)?;
    } else {
        start_pass(r, Then::Finish);
    }
    Ok(())
}

fn end_pass(r: &mut Reducer, m: Merge) {
    let (inputs, then) = (m.inputs, m.then);
    r.phase = match m.sink {
        Sink::Run { run, .. } => Phase::Sealing {
            run,
            after: AfterSeal::Pass { inputs, then },
        },
        Sink::Frames => Phase::Discarding { left: inputs, then },
    };
}

/// What input `c`'s block holds next.
fn next(r: &Reducer, c: usize) -> Next {
    let (cursor, d) = (r.ws.inputs[c], r.dims);
    let unread = &r.ws.merge[c * d.block..][cursor.pos..cursor.end];
    let more = cursor.fetched < r.runs[c].bytes;
    run::next(unread, more, d.row_words, d.max_key)
}

fn read_block(r: &mut Reducer, c: usize) {
    let (cursor, run) = (r.ws.inputs[c], r.runs[c]);
    let block = &mut r.ws.merge[c * r.dims.block..][..r.dims.block];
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
    let at = c * r.dims.block + r.ws.inputs[c].pos;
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
    move |a, b| cmp_keys(key(a), key(b)).then(a.input.cmp(&b.input)) == Ordering::Less
}

fn sift_up<T: Copy>(heap: &mut [T], mut i: usize, less: impl Fn(T, T) -> bool) {
    while i > 0 {
        let parent = (i - 1) / 2;
        if !less(heap[i], heap[parent]) {
            break;
        }
        heap.swap(i, parent);
        i = parent;
    }
}

fn sift_down<T: Copy>(heap: &mut [T], mut i: usize, less: impl Fn(T, T) -> bool) {
    loop {
        let left = 2 * i + 1;
        if left >= heap.len() {
            return;
        }
        let right = left + 1;
        let child = if right < heap.len() && less(heap[right], heap[left]) {
            right
        } else {
            left
        };
        if !less(heap[child], heap[i]) {
            return;
        }
        heap.swap(i, child);
        i = child;
    }
}

/// Put the held group in the sink's buffer, or, when it does not fit, send the buffer instead.
/// True when the group was put.
fn put_held(r: &mut Reducer, m: &mut Merge) -> Result<bool, Error> {
    let (d, n) = (r.dims, m.buffered);
    let held = m.held.ok_or(Error::Internal("no held group"))?;
    let ws = &mut r.ws;
    let (key, row) = (&ws.held_key[..held], &ws.held_row[..]);
    let put = match &mut m.sink {
        Sink::Run { filled, .. } => match run::put(&mut ws.spill[*filled..], key, row) {
            Some(len) => {
                *filled += len;
                true
            }
            None => false,
        },
        Sink::Frames => {
            let start = ws.key_offsets[n] as usize;
            let end = start + key.len();
            let fits = pwcl::fits_frame(&r.config.schema, n + 1, end);
            if fits {
                // A frame's groups fit the workspace: at most `frame_rows` of them, and their
                // string values within a payload.
                debug_assert!(n < d.frame_rows && end <= ws.keys.len());
                ws.keys[start..end].copy_from_slice(key);
                ws.key_offsets[n + 1] = end as u32;
                ws.rows[n * d.row_words..][..d.row_words].copy_from_slice(row);
            }
            fits
        }
    };
    if put {
        m.buffered += 1;
        m.held = None;
    } else if n == 0 {
        // An empty buffer takes a longest group, so sending it could not make room.
        return Err(Error::Internal("a group does not fit an empty sink"));
    } else {
        flush(r, m);
    }
    Ok(put)
}

fn flush(r: &mut Reducer, m: &Merge) {
    let n = m.buffered;
    match m.sink {
        Sink::Run { run, filled } => issue(
            r,
            Io::Write {
                run: run.id,
                len: filled,
                groups: n,
            },
        ),
        Sink::Frames => {
            let rw = r.dims.row_words;
            let passed = unsent_passed_rows(r);
            let ws = &mut r.ws;
            let batch = Batch {
                key_offsets: &ws.key_offsets[..=n],
                keys: &ws.keys,
                rows: &ws.rows[..n * rw],
            };
            let len = pwcl::encode(
                &mut ws.frame,
                &mut ws.cells,
                &r.config.schema,
                passed,
                batch,
            );
            issue(r, Io::Output { len, rows: n });
        }
    }
}

fn new_run(r: &mut Reducer) -> Run {
    let id = r.next_run;
    r.next_run += 1;
    Run { id, bytes: 0 }
}

fn sort_groups(t: &GroupTable, order: &mut [u32]) {
    for (id, slot) in order.iter_mut().enumerate() {
        *slot = id as u32;
    }
    order.sort_unstable_by(|&a, &b| cmp_keys(t.key(a as usize), t.key(b as usize)));
}

/// The byte order of two keys, as comparing the slices gives, eight bytes at a time: keys are
/// short, and a library call per comparison costs more than comparing them inline.
fn cmp_keys(a: &[u8], b: &[u8]) -> Ordering {
    let n = a.len().min(b.len());
    let mut at = 0;
    while at + 8 <= n {
        match be_u64(a, at).cmp(&be_u64(b, at)) {
            Ordering::Equal => at += 8,
            unequal => return unequal,
        }
    }
    for (x, y) in a[at..n].iter().zip(&b[at..n]) {
        if x != y {
            return x.cmp(y);
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::Rng;

    #[test]
    fn keys_compare_as_their_bytes_do() {
        let mut rng = Rng::new(3);
        let mut keys: Vec<Vec<u8>> = (0..300)
            .map(|_| {
                let x = rng.next();
                // Short alphabets and lengths, so many keys share prefixes or are prefixes.
                let len = (x % 21) as usize;
                (0..len).map(|i| (x >> (i % 8 * 3)) as u8 % 3).collect()
            })
            .collect();
        keys.push(Vec::new());
        for a in &keys {
            for b in &keys {
                assert_eq!(cmp_keys(a, b), a.cmp(b), "{a:?} vs {b:?}");
            }
        }
    }

    #[test]
    fn the_heap_yields_inputs_in_key_then_index_order() {
        let mut rng = Rng::new(11);
        let keys: Vec<u64> = (0..40).map(|_| rng.below(7)).collect();
        let less = |a: u32, b: u32| (keys[a as usize], a) < (keys[b as usize], b);
        let mut heap = vec![0u32; keys.len()];
        for (len, c) in (0..keys.len() as u32).enumerate() {
            heap[len] = c;
            sift_up(&mut heap[..=len], len, less);
        }
        let mut popped = Vec::new();
        for len in (1..=keys.len()).rev() {
            popped.push(heap[0]);
            heap.swap(0, len - 1);
            sift_down(&mut heap[..len - 1], 0, less);
        }
        let mut expect: Vec<u32> = (0..keys.len() as u32).collect();
        expect.sort_by_key(|&c| (keys[c as usize], c));
        assert_eq!(popped, expect);
    }
}
