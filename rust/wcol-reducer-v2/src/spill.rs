//! Spilling and merging, as reducer phases.
//!
//! A run is the groups of one spill sorted by canonical key: one record per group, its key and
//! row words in big-endian, so comparing two records' key bytes orders them exactly as their
//! key words order. Runs are written `io_records` records at a time and read in blocks of as
//! many.
//!
//! A merge pass takes the oldest `fan_in` runs into a new run, or, once one pass can take every
//! run and nothing is resident, into output frames. A min-heap of inputs picks the next record;
//! ties go to the oldest run, so the merge order is deterministic. Groups with equal keys are
//! combined with the same [`merge_row`] that resident aggregation uses. After a pass the merged
//! runs are discarded.
//!
//! A run counts only once the host has sealed it. Until then, what it holds is still held
//! elsewhere: the resident groups are cleared, or a pass's inputs discarded, only after the
//! seal completes.
//!
//! When the run limit is reached, a spill first merges the oldest runs into one to make room.

use crate::agg::merge_row;
use crate::pwcl;
use crate::table::{clear, GroupTable};
use crate::{
    issue, unsent_passed_rows, AfterSeal, Cursor, Dims, Error, Io, Merge, Phase, Reducer, Run,
    Sink, Then,
};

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
        run: take_run_id(r),
        written: 0,
        then,
    };
    Ok(())
}

pub(crate) fn spill(r: &mut Reducer, run: u64, written: usize, then: Then) {
    let len = r.table.len();
    if written < len {
        let n = (len - written).min(r.config.io_records);
        let rec = r.dims.record;
        let ids = &r.ws.order[written..written + n];
        for (out, &id) in r.ws.spill.chunks_exact_mut(rec).zip(ids) {
            put_record(out, r.table.key(id as usize), r.table.row(id as usize));
        }
        issue(r, Io::Write { run, len: n * rec });
        return;
    }
    r.phase = Phase::Sealing {
        run: Run {
            id: run,
            groups: len as u64,
        },
        after: AfterSeal::Spill(then),
    };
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
    r.cursors[..inputs].fill(Cursor::default());
    let last = matches!(then, Then::Finish) && r.table.is_empty() && inputs == r.runs.len();
    let sink = if last {
        Sink::Frames
    } else {
        Sink::Run {
            id: take_run_id(r),
            groups: 0,
        }
    };
    r.phase = Phase::Merging(Merge {
        inputs,
        opened: 0,
        heap_len: 0,
        sink,
        held: false,
        buffered: 0,
        then,
    });
}

/// One merge step: read an input's first block, flush a full sink, or move one record.
pub(crate) fn merge(r: &mut Reducer, mut m: Merge) -> Result<(), Error> {
    let d = r.dims;
    if m.opened < m.inputs {
        read_block(r, m.opened);
        return Ok(());
    }
    let capacity = match m.sink {
        Sink::Run { .. } => r.config.io_records,
        Sink::Frames => d.frame_rows,
    };
    if m.buffered == capacity {
        flush(r, m.sink, m.buffered);
        return Ok(());
    }
    if m.heap_len == 0 {
        // Every input is exhausted: send the held group, then the buffer, then end the pass.
        if m.held {
            push_held(r, m.sink, m.buffered);
            (m.held, m.buffered) = (false, m.buffered + 1);
            r.phase = Phase::Merging(m);
        } else if m.buffered > 0 {
            flush(r, m.sink, m.buffered);
        } else {
            end_pass(r, m);
        }
        return Ok(());
    }
    let c = r.heap[0] as usize;
    let at = c * d.block + r.cursors[c].pos;
    get_record(&r.ws.merge[at..at + d.record], &mut r.ws.record);
    let kw = d.key_words;
    if m.held && r.ws.held[..kw] == r.ws.record[..kw] {
        let aggs = r.config.schema.aggs();
        merge_row(aggs, &mut r.ws.held[kw..], &r.ws.record[kw..]).map_err(Error::Aggregate)?;
    } else {
        if m.held {
            push_held(r, m.sink, m.buffered);
            m.buffered += 1;
        }
        r.ws.held.copy_from_slice(&r.ws.record);
        m.held = true;
    }
    r.cursors[c].pos += d.record;
    let input_less = less(&r.cursors, &r.ws.merge, d);
    if r.cursors[c].pos < r.cursors[c].end {
        sift_down(&mut r.heap[..m.heap_len], 0, input_less);
    } else {
        // The block is used up: leave the heap until its next block arrives, if any.
        m.heap_len -= 1;
        r.heap.swap(0, m.heap_len);
        sift_down(&mut r.heap[..m.heap_len], 0, input_less);
        if r.cursors[c].fetched < run_bytes(r, c) {
            read_block(r, c);
        }
    }
    r.phase = Phase::Merging(m);
    Ok(())
}

/// Add input `c`, whose block has just been read, to the heap; returns the new heap length.
pub(crate) fn push_input(r: &mut Reducer, heap_len: usize, c: usize) -> usize {
    r.heap[heap_len] = c as u32;
    let input_less = less(&r.cursors, &r.ws.merge, r.dims);
    sift_up(&mut r.heap[..=heap_len], heap_len, input_less);
    heap_len + 1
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
        Sink::Run { id, groups } => Phase::Sealing {
            run: Run { id, groups },
            after: AfterSeal::Pass { inputs, then },
        },
        Sink::Frames => Phase::Discarding { left: inputs, then },
    };
}

fn read_block(r: &mut Reducer, c: usize) {
    let (cursor, run) = (r.cursors[c], r.runs[c]);
    let len = (run_bytes(r, c) - cursor.fetched).min(r.dims.block as u64) as usize;
    let (run, offset) = (run.id, cursor.fetched);
    issue(
        r,
        Io::Read {
            run,
            offset,
            cursor: c,
            len,
        },
    );
}

fn run_bytes(r: &Reducer, c: usize) -> u64 {
    r.runs[c].groups * r.dims.record as u64
}

/// Orders inputs by their next record's key, then by input index (the oldest run first).
fn less<'a>(cursors: &'a [Cursor], merge: &'a [u8], d: Dims) -> impl Fn(u32, u32) -> bool + 'a {
    let key = move |c: u32| {
        let at = c as usize * d.block + cursors[c as usize].pos;
        &merge[at..at + 8 * d.key_words]
    };
    move |a, b| (key(a), a) < (key(b), b)
}

fn sift_up(heap: &mut [u32], mut i: usize, less: impl Fn(u32, u32) -> bool) {
    while i > 0 {
        let parent = (i - 1) / 2;
        if !less(heap[i], heap[parent]) {
            break;
        }
        heap.swap(i, parent);
        i = parent;
    }
}

fn sift_down(heap: &mut [u32], mut i: usize, less: impl Fn(u32, u32) -> bool) {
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

fn push_held(r: &mut Reducer, sink: Sink, at: usize) {
    let (kw, rw) = (r.dims.key_words, r.dims.row_words);
    let (key, row) = r.ws.held.split_at(kw);
    match sink {
        Sink::Run { .. } => {
            let rec = r.dims.record;
            put_record(&mut r.ws.spill[at * rec..][..rec], key, row);
        }
        Sink::Frames => {
            r.ws.keys[at * kw..][..kw].copy_from_slice(key);
            r.ws.rows[at * rw..][..rw].copy_from_slice(row);
        }
    }
}

fn flush(r: &mut Reducer, sink: Sink, n: usize) {
    match sink {
        Sink::Run { id, .. } => issue(
            r,
            Io::Write {
                run: id,
                len: n * r.dims.record,
            },
        ),
        Sink::Frames => {
            let (kw, rw) = (r.dims.key_words, r.dims.row_words);
            let passed = unsent_passed_rows(r);
            let ws = &mut r.ws;
            let (keys, rows) = (&ws.keys[..n * kw], &ws.rows[..n * rw]);
            let len = pwcl::encode(
                &mut ws.frame,
                &mut ws.cells,
                &r.config.schema,
                passed,
                keys,
                rows,
                n,
            );
            issue(r, Io::Output { len, rows: n });
        }
    }
}

fn take_run_id(r: &mut Reducer) -> u64 {
    let id = r.next_run;
    r.next_run += 1;
    id
}

fn sort_groups(t: &GroupTable, order: &mut [u32]) {
    for (id, slot) in order.iter_mut().enumerate() {
        *slot = id as u32;
    }
    order.sort_unstable_by(|&a, &b| t.key(a as usize).cmp(t.key(b as usize)));
}

fn put_record(out: &mut [u8], key: &[u64], row: &[u64]) {
    for (bytes, w) in out.chunks_exact_mut(8).zip(key.iter().chain(row)) {
        bytes.copy_from_slice(&w.to_be_bytes());
    }
}

fn get_record(bytes: &[u8], words: &mut [u64]) {
    for (w, b) in words.iter_mut().zip(bytes.chunks_exact(8)) {
        let mut be = [0; 8];
        be.copy_from_slice(b);
        *w = u64::from_be_bytes(be);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::cmp::Ordering;

    fn words(seed: u64, n: usize) -> Vec<u64> {
        let mut x = seed | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                // Small values, values with the top bit set, and exact ties.
                match x % 4 {
                    0 => x % 3,
                    1 => u64::MAX - x % 3,
                    _ => x,
                }
            })
            .collect()
    }

    fn record(key: &[u64], row: &[u64]) -> Vec<u8> {
        let mut out = vec![0; 8 * (key.len() + row.len())];
        put_record(&mut out, key, row);
        out
    }

    #[test]
    fn record_bytes_order_keys_as_their_words_do() {
        let keys: Vec<Vec<u64>> = (0..60).map(|i| words(i, 3)).collect();
        for a in &keys {
            for b in &keys {
                let (ra, rb) = (record(a, &[9]), record(b, &[7]));
                assert_eq!(ra[..24].cmp(&rb[..24]), a.cmp(b), "{a:x?} vs {b:x?}");
            }
        }
    }

    #[test]
    fn records_round_trip() {
        let (key, row) = (words(3, 4), words(5, 6));
        let mut back = vec![0; 10];
        get_record(&record(&key, &row), &mut back);
        assert_eq!(back, [key, row].concat());
    }

    #[test]
    fn the_heap_yields_inputs_in_key_then_index_order() {
        let keys = words(11, 40).iter().map(|w| w % 7).collect::<Vec<_>>();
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

    #[test]
    fn ties_compare_equal_across_byte_order() {
        // The heap breaks key ties by input index, never by row bytes.
        let (a, b) = (record(&[1, 2], &[5]), record(&[1, 2], &[3]));
        assert_eq!(a[..16].cmp(&b[..16]), Ordering::Equal);
    }
}
