//! The lab's pipeline, the whole computation: each scan combines its batches by a [`Scan`]
//! strategy and writes frames for the reducer ports, and each port's production [`Reducer`]
//! merges what every scan sent, spilling and rebuilding partitions as its budget says, to its
//! output. A reducer-side cache ([`Reduce::Cache`]) sits in front of a port's reducer, on the
//! rows the scans forward raw.

use std::collections::{HashMap, HashSet};

use crate::agg::{Agg, NO_GROUP};
use crate::combine::{
    route, CombineMode, CombineStats, Combiner, CombinerConfig, Forwarded, Route,
};
use crate::frame::{self, Label, Rows};
use crate::schema::Schema;
use crate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};
use crate::table;
use crate::{columns::Widths, pack::Packing};
use crate::{input_lend, input_reclaim, step, Action, Config, Event, Limit, ReduceStats, Reducer};

use super::cache::{Cache, CacheConfig, CacheStats, Evicted};
use super::work::{Column, Keyed, Work};

/// How a scan combines.
#[derive(Clone, Copy, Debug)]
pub enum Scan {
    /// The production combiner of `budget` bytes, in a mode.
    Combiner { mode: CombineMode, budget: usize },
    /// A cache, whose cold rows the production combiner forwards.
    Cache(CacheSetup),
}

#[derive(Clone, Copy, Debug)]
pub struct CacheSetup {
    pub config: CacheConfig,
    /// Keys found before their rows update their slots ([`Cache::find`]).
    pub segment: usize,
    /// Evicted groups a buffer holds before they are sent.
    pub staged: usize,
    /// Cold rows the forwarding combiner sorts at once.
    pub forward_rows: usize,
}

/// How each port reduces.
#[derive(Clone, Copy, Debug)]
pub enum Reduce {
    /// The production reducer of a target: a quarter of it its table, the rest blocks kept in
    /// memory, at most three tables' worth (`wcol-exec`'s `split`).
    Table { target: usize },
    /// The production reducer with a table of `window` bytes and the rest of the target its
    /// blocks. Before main's #15 (this branch up to f5c760fb) that is #20's window, forced; since
    /// #15 a receiving table may grow to half of table and blocks before its first spill, so it
    /// is main's reducer at a small starting size.
    Window { target: usize, window: usize },
    /// A cache in front of a window reducer, on the rows routed to the port.
    Cache {
        target: usize,
        window: usize,
        cache: CacheSetup,
    },
}

/// What a run did, exactly.
#[derive(Debug, Default)]
pub struct Totals {
    pub rows: u64,
    pub combine: CombineStats,
    pub cache: CacheStats,
    /// Frames the scans sent: their rows and bytes, States and Raw.
    pub states: frame::FrameStats,
    pub raw: frame::FrameStats,
    pub reduce: ReduceStats,
    pub front: CacheStats,
    /// Frames the reducer-side caches sent their reducers.
    pub front_states: frame::FrameStats,
    /// Bytes the scan's combining held, and the reducers' most at once.
    pub scan_bytes: usize,
    pub front_bytes: usize,
    pub groups_out: u64,
}

/// Frames for each port, end to end.
type Ports = Vec<Vec<u8>>;

/// The bytes of a combiner config: the most groups `budget` holds ([`Combiner::bytes_for`]).
pub fn combiner_config(
    schema: &Schema,
    budget: usize,
    ports: u32,
    mode: CombineMode,
) -> CombinerConfig {
    let mut c = CombinerConfig {
        schema: schema.clone(),
        groups: 1,
        key_bytes: 0,
        sketch_bytes: schema.max_sketch_bytes(),
        partitions: ports,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode,
    };
    let fits = |c: &mut CombinerConfig, groups: usize| {
        c.groups = groups;
        c.key_bytes = key_bytes(schema, groups);
        Combiner::bytes_for(c).is_ok_and(|b| b <= budget)
    };
    let (mut lo, mut hi) = (1usize, 1usize << 30);
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        match fits(&mut c, mid) {
            true => lo = mid,
            false => hi = mid - 1,
        }
    }
    fits(&mut c, lo);
    c
}

/// A table's key arena for `groups`, as `wcol-exec` plans it: 64 bytes of strings a group.
fn key_bytes(schema: &Schema, groups: usize) -> usize {
    match schema.packing() {
        Packing::Fixed(_) => schema.max_key_bytes(),
        Packing::Canonical => groups * (schema.key_fixed() + 64) + schema.max_key_bytes(),
    }
}

/// A reducer of `schema` reading `inputs` streams, its table `table` bytes and its blocks the
/// rest of `target`, at most `blocks_cap`.
pub fn reducer_config(
    schema: &Schema,
    inputs: usize,
    table: usize,
    target: usize,
    blocks_cap: usize,
) -> Config {
    let narrowest = schema.state_bytes(Widths::Narrowest);
    let bytes = |g| {
        table::bytes_for(
            g,
            key_bytes(schema, g),
            Config::min_sketch_bytes(schema),
            narrowest,
            schema.packing(),
        )
    };
    let (mut lo, mut hi) = (64usize, 1usize << 30);
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        match bytes(mid).is_ok_and(|b| b <= table) {
            true => lo = mid,
            false => hi = mid - 1,
        }
    }
    let held = bytes(lo).expect("a table");
    Config {
        schema: schema.clone(),
        inputs,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups: lo,
        start_groups: lo.min(4096),
        key_bytes: key_bytes(schema, lo),
        sketch_bytes: Config::min_sketch_bytes(schema),
        io_bytes: (256 << 10).max(Config::min_io_bytes(schema)),
        block_memory: target.saturating_sub(held).min(blocks_cap),
        limit: Limit::default(),
    }
}

/// Each scan's frames for each of `ports` ports: the scans in turn, each by `scan`.
pub fn scan(work: &Work, scan: Scan, ports: u32, t: &mut Totals) -> Vec<Ports> {
    t.rows = work.rows();
    let sent = work
        .scans
        .iter()
        .map(|batches| scan_one(work, batches, scan, ports, t));
    sent.collect()
}

/// Each port's output: its reducer of `reduce` reading every scan's frames for it, `sent`, or,
/// for a reducer-side cache, the cache's frames over `fronted`, the port's rows ([`split`]).
/// `grant` grants every growth the reducers ask for, up to their configs; refused, they spill.
pub fn reduce(
    work: &Work,
    sent: &[Ports],
    fronted: &[Work],
    reduce: Reduce,
    grant: bool,
    t: &mut Totals,
) -> Vec<Vec<u8>> {
    let ports = sent.first().map_or(fronted.len(), Vec::len);
    let s = &work.schema;
    let mut outputs = Vec::with_capacity(ports);
    for p in 0..ports {
        let streams: Vec<&[u8]> = sent.iter().map(|ports| ports[p].as_slice()).collect();
        let n = streams.len();
        let (out, stats) = match reduce {
            Reduce::Table { target } => {
                let config = reducer_config(s, n, target / 4, target, 3 * target / 4);
                reduce_one(&streams, config, grant)
            }
            Reduce::Window { target, window } => reduce_one(
                &streams,
                reducer_config(s, n, window, target, target),
                grant,
            ),
            Reduce::Cache {
                target,
                window,
                cache,
            } => {
                let stream = front(&fronted[p], cache, t);
                reduce_one(
                    &[&stream],
                    reducer_config(s, 1, window, target, target),
                    grant,
                )
            }
        };
        t.reduce.absorb(stats);
        outputs.push(out);
    }
    outputs
}

/// The frames one scan sends each port.
fn scan_one(work: &Work, batches: &[Keyed], scan: Scan, ports: u32, t: &mut Totals) -> Ports {
    let mut out = Out::new(ports);
    let rows = work.batch_rows();
    let (mut ids, mut groups) = (vec![0u32; rows], vec![NO_GROUP; rows]);
    match scan {
        Scan::Combiner { mode, budget } => {
            let config = combiner_config(&work.schema, budget, ports, mode);
            t.scan_bytes = t
                .scan_bytes
                .max(Combiner::bytes_for(&config).expect("a config"));
            let mut c = Combiner::new(config).expect("a combiner");
            let all: Vec<u32> = (0..rows as u32).collect();
            for b in batches {
                combine(work, b, &mut c, &mut out, &all, &mut ids, &mut groups);
            }
            c.flush();
            out.drain(&mut c, None);
            t.combine.absorb(c.stats());
        }
        Scan::Cache(setup) => {
            let mut cached = Cached::new(work, setup, ports);
            t.scan_bytes = t.scan_bytes.max(cached.bytes());
            for b in batches {
                cached.batch(work, b, &mut out, &mut ids, &mut groups);
            }
            cached.finish(&mut out);
            absorb_cache(&mut t.cache, cached.cache.stats);
            t.combine.absorb(cached.forward.stats());
        }
    }
    t.states.absorb(out.states);
    t.raw.absorb(out.raw);
    out.end()
}

/// Combine `b` in the production combiner `c`, as the scan does: give its keys groups, update
/// their rows, flush when the table is full, and forward once the combiner forwards.
#[allow(clippy::too_many_arguments)]
fn combine(
    work: &Work,
    b: &Keyed,
    c: &mut Combiner,
    out: &mut Out,
    all: &[u32],
    ids: &mut [u32],
    groups: &mut [u32],
) {
    let n = b.keys();
    let mut k = 0;
    while k < n {
        if c.forwarding() {
            forward(work, b, c, &all[b.heads[k] as usize..b.rows()], out);
            return;
        }
        let given = c
            .group_ids(&b.key_offsets[k..], &b.keys, &b.hashes[k..], &mut ids[k..n])
            .expect("group ids");
        let rows = b.heads[k] as usize..end_of(b, k + given);
        for r in rows.clone() {
            groups[r] = ids[b.refs[r] as usize];
        }
        let inputs = work.inputs(b, rows.clone());
        let taken = c.update(&groups[rows.clone()], &inputs).expect("an update");
        assert_eq!(taken, rows.len(), "no held states");
        k += given;
        if k < n {
            c.flush();
            out.drain(c, None);
        }
    }
}

/// The row after key `k - 1`'s last: the end of the keys before `k`.
fn end_of(b: &Keyed, k: usize) -> usize {
    b.heads.get(k).map_or(b.rows(), |&h| h as usize)
}

/// Forward rows `kept` of `b` in Raw frames through `c`, a forwarding combiner.
fn forward(work: &Work, b: &Keyed, c: &mut Combiner, kept: &[u32], out: &mut Out) {
    let inputs = work.inputs(b, 0..b.rows());
    let rows = Forwarded {
        key_offsets: &b.key_offsets,
        keys: &b.keys,
        hashes: &b.hashes,
        refs: &b.refs,
        inputs: &inputs,
    };
    let mut rest = kept;
    while !rest.is_empty() {
        let next = c.forward(&rows, rest).expect("a forward");
        out.drain(c, Some(&rows));
        rest = match next {
            None => &[],
            Some(row) => &rest[rest.partition_point(|&r| r < row)..],
        };
    }
}

/// Frames on their way to the ports, and what they carried.
struct Out {
    ports: Ports,
    scratch: Vec<u8>,
    states: frame::FrameStats,
    raw: frame::FrameStats,
}

impl Out {
    fn new(ports: u32) -> Self {
        Self {
            ports: vec![Vec::new(); ports as usize],
            scratch: vec![0; MAX_FRAME],
            states: frame::FrameStats::default(),
            raw: frame::FrameStats::default(),
        }
    }

    fn put(&mut self, port: usize, len: usize, rows: usize, raw: bool) {
        self.ports[port].extend_from_slice(&self.scratch[..len]);
        match raw {
            true => self.raw.note(len, rows),
            false => self.states.note(len, rows),
        }
    }

    /// Take every frame `c` has to send.
    fn drain(&mut self, c: &mut Combiner, rows: Option<&Forwarded>) {
        let before = c.stats().sent;
        while let Some((port, len)) = c.next_frame_into(&mut self.scratch, rows).expect("a frame") {
            self.ports[port as usize].extend_from_slice(&self.scratch[..len]);
        }
        let after = c.stats().sent;
        let mut sent = after;
        sent.frames -= before.frames;
        sent.rows -= before.rows;
        sent.bytes -= before.bytes;
        match rows {
            Some(_) => self.raw.absorb(sent),
            None => self.states.absorb(sent),
        }
    }

    /// End every port's stream.
    fn end(mut self) -> Ports {
        for port in &mut self.ports {
            let at = port.len();
            port.resize(at + HEADER_BYTES, 0);
            write_header(&mut port[at..], FrameKind::End, 0);
        }
        self.ports
    }
}

/// A scan's cache, the combiner forwarding its cold rows, and the states on their way: evicted
/// groups, and cold runs folded.
struct Cached {
    cache: Cache,
    forward: Combiner,
    evicted: Evicted,
    runs: Evicted,
    sort: Sort,
    segment: usize,
    cold: Vec<u32>,
    schema: Schema,
    forward_bytes: usize,
}

impl Cached {
    fn new(work: &Work, setup: CacheSetup, ports: u32) -> Self {
        let schema = work.schema.clone();
        let forward = combiner_config(&schema, 1, ports, CombineMode::PartitionForward);
        let forward = CombinerConfig {
            groups: setup.forward_rows.max(1),
            ..forward
        };
        let staged = setup.staged.max(setup.segment);
        let forward_bytes = Combiner::bytes_for(&forward).expect("a config");
        let (room, rw) = (setup.config.key_room, schema.row_words());
        Self {
            forward_bytes,
            cache: Cache::new(&schema, setup.config, setup.segment),
            forward: Combiner::new(forward).expect("a forwarding combiner"),
            evicted: Evicted::new(staged, room, rw),
            runs: Evicted::new(staged, room, rw),
            sort: Sort {
                order: vec![0; staged],
                starts: vec![0; ports as usize + 1],
                next: vec![0; ports as usize + 1],
                ports,
            },
            segment: setup.segment,
            cold: Vec::with_capacity(work.batch_rows()),
            schema,
        }
    }

    /// Bytes it holds: the cache, the forwarding combiner's sort, the buffers of states and
    /// their sort, and the cold rows' list.
    fn bytes(&self) -> usize {
        let sort = &self.sort;
        self.cache.bytes()
            + self.forward_bytes
            + self.evicted.bytes()
            + self.runs.bytes()
            + 4 * (sort.order.capacity() + 2 * sort.starts.capacity() + self.cold.capacity())
    }

    fn batch(
        &mut self,
        work: &Work,
        b: &Keyed,
        out: &mut Out,
        ids: &mut [u32],
        groups: &mut [u32],
    ) {
        self.cold.clear();
        let n = b.keys();
        let mut k = 0;
        while k < n {
            let keys = k..(k + self.segment).min(n);
            for buf in [&mut self.evicted, &mut self.runs] {
                if buf.room() < keys.len() {
                    self.sort.send(buf, &self.schema, out);
                }
            }
            let ids = &mut ids[keys.clone()];
            self.cache
                .find(b, keys.clone(), ids, &mut self.evicted, &mut self.runs);
            self.cache.take_states(&mut self.evicted);
            let rows = b.heads[k] as usize..end_of(b, keys.end);
            let cold = self.cold.len();
            for r in rows.clone() {
                let id = ids[b.refs[r] as usize - k];
                groups[r] = id;
                if id == NO_GROUP {
                    self.cold.push(r as u32);
                }
            }
            // A segment of cold rows alone, as unique keys give, updates nothing.
            if self.cold.len() - cold < rows.len() {
                let inputs = work.inputs(b, rows.clone());
                let cache = &mut self.cache;
                cache.update(&groups[rows], &inputs).expect("an update");
            }
            self.cache.release(ids, &mut self.runs);
            k = keys.end;
        }
        if !self.cold.is_empty() {
            let cold = core::mem::take(&mut self.cold);
            forward(work, b, &mut self.forward, &cold, out);
            self.cold = cold;
        }
    }

    /// Send every cached group, then whatever waits.
    fn finish(&mut self, out: &mut Out) {
        let mut s = 0;
        while s < self.cache.slots() {
            if self.evicted.room() == 0 {
                self.sort.send(&mut self.evicted, &self.schema, out);
            }
            s = self.cache.flush(s, &mut self.evicted);
        }
        self.sort.send(&mut self.evicted, &self.schema, out);
        self.sort.send(&mut self.runs, &self.schema, out);
    }
}

/// The counting sort of waiting states by port.
struct Sort {
    order: Vec<u32>,
    starts: Vec<u32>,
    next: Vec<u32>,
    ports: u32,
}

impl Sort {
    /// Send the states waiting in `buf` in States frames, each to its port, and empty it.
    fn send(&mut self, buf: &mut Evicted, schema: &Schema, out: &mut Out) {
        if buf.is_empty() {
            return;
        }
        let (starts, next) = (&mut self.starts, &mut self.next);
        starts.fill(0);
        for &h in &buf.hashes {
            starts[route(h, self.ports) as usize + 1] += 1;
        }
        for p in 1..starts.len() {
            starts[p] += starts[p - 1];
        }
        next.copy_from_slice(starts);
        for (i, &h) in buf.hashes.iter().enumerate() {
            let p = route(h, self.ports) as usize;
            self.order[next[p] as usize] = i as u32;
            next[p] += 1;
        }
        let payload = MAX_FRAME - HEADER_BYTES;
        for p in 0..self.ports as usize {
            let mut ids = &self.order[starts[p] as usize..starts[p + 1] as usize];
            while !ids.is_empty() {
                let mut rows = Staged {
                    ev: buf,
                    ids,
                    rw: schema.row_words(),
                };
                let (fit, _) = frame::fitting(schema, payload, &mut rows);
                let rows = Staged {
                    ids: &ids[..fit],
                    ..rows
                };
                let len = frame::encode(&mut out.scratch, schema, Label::NONE, 0, rows);
                out.put(p, len, fit, false);
                ids = &ids[fit..];
            }
        }
        buf.clear();
    }
}

/// Evicted groups `ids`, read where they wait.
struct Staged<'a> {
    ev: &'a Evicted,
    ids: &'a [u32],
    rw: usize,
}

impl Rows for Staged<'_> {
    fn count(&self) -> usize {
        self.ids.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.ev.key(self.ids[i] as usize)
    }

    fn hash(&self, i: usize) -> u64 {
        self.ev.hashes[self.ids[i] as usize]
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        let at = self.ids[i] as usize * self.rw;
        (&self.ev.rows[at..at + words], &[])
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        for (to, &id) in out.chunks_exact_mut(8 * words).zip(self.ids) {
            let row = &self.ev.rows[id as usize * self.rw..][..words];
            frame::put_words(row, to);
        }
    }
}

fn absorb_cache(t: &mut CacheStats, s: CacheStats) {
    t.keys += s.keys;
    t.hits += s.hits;
    t.admitted += s.admitted;
    t.evicted += s.evicted;
    t.cold += s.cold;
    t.pinned += s.pinned;
    t.long += s.long;
    t.cold_rows += s.cold_rows;
    t.runs += s.runs;
    t.run_rows += s.run_rows;
    t.compares += s.compares;
    t.flushed += s.flushed;
}

/// A reducer-side cache over a port's rows, `port`: its batches as they arrive. Returns the
/// stream it sends the port's reducer.
fn front(port: &Work, setup: CacheSetup, t: &mut Totals) -> Vec<u8> {
    let mut out = Out::new(1);
    let mut cached = Cached::new(port, setup, 1);
    t.front_bytes = t.front_bytes.max(cached.bytes());
    let rows = port.batch_rows();
    let (mut ids, mut groups) = (vec![0u32; rows], vec![NO_GROUP; rows]);
    for b in port.scans.iter().flatten() {
        cached.batch(port, b, &mut out, &mut ids, &mut groups);
    }
    cached.finish(&mut out);
    absorb_cache(&mut t.front, cached.cache.stats);
    t.front_states.absorb(out.states);
    out.end().swap_remove(0)
}

/// Each of `ports` ports' rows, as a scan forwarding every row sends them: a batch of each
/// scan's batch in turn, its rows routed to the port. Lab set-up, run as a stage of its own so
/// its cost can be subtracted.
pub fn split(work: &Work, ports: u32) -> Vec<Work> {
    let mut fronted: Vec<Work> = (0..ports)
        .map(|_| Work {
            schema: work.schema.clone(),
            inputs: work.inputs.clone(),
            scans: vec![Vec::new()],
        })
        .collect();
    let most = work.scans.iter().map(Vec::len).max().unwrap_or(0);
    for i in 0..most {
        for b in work.scans.iter().filter_map(|batches| batches.get(i)) {
            for (p, port) in fronted.iter_mut().enumerate() {
                port.scans[0].push(only_port(b, p as u32, ports));
            }
        }
    }
    fronted
}

/// The rows of `b` routed to port `p`, keyed again.
fn only_port(b: &Keyed, p: u32, ports: u32) -> Keyed {
    let mut k = Keyed {
        key_offsets: vec![0],
        keys: Vec::new(),
        hashes: Vec::new(),
        heads: Vec::new(),
        refs: Vec::new(),
        values: b
            .values
            .iter()
            .map(|c| match c {
                Column::I64(_) => Column::I64(Vec::new()),
                Column::I32(_) => Column::I32(Vec::new()),
            })
            .collect(),
        present: vec![Vec::new(); b.present.len()],
    };
    for key in 0..b.keys() {
        if route(b.hashes[key], ports) != p {
            continue;
        }
        let last = k.keys().checked_sub(1);
        let same = last.is_some_and(|l| k.hashes[l] == b.hashes[key] && k.key(l) == b.key(key));
        if !same {
            k.keys.extend_from_slice(b.key(key));
            k.key_offsets.push(k.keys.len() as u32);
            k.hashes.push(b.hashes[key]);
            k.heads.push(k.refs.len() as u32);
        }
        for r in b.rows_of(key) {
            k.refs.push((k.keys() - 1) as u32);
            for (c, to) in k.values.iter_mut().enumerate() {
                match to {
                    Column::I64(v) => v.push(b.values[c].get(r)),
                    Column::I32(v) => v.push(b.values[c].get(r) as i32),
                }
                k.present[c].push(b.present[c][r]);
            }
        }
    }
    k
}

/// Run the production reducer over `inputs`, a stream each, to the end, its spills kept by
/// this host in memory and every growth granted.
pub fn reduce_one(inputs: &[&[u8]], config: Config, grant: bool) -> (Vec<u8>, ReduceStats) {
    let mut r = Reducer::new(config).expect("a reducer");
    let mut runs: HashMap<u64, Vec<u8>> = HashMap::new();
    let (mut fed, mut ended) = (vec![0; inputs.len()], vec![false; inputs.len()]);
    let mut next = 0;
    let mut out = Vec::new();
    let mut event = Event::Poll;
    loop {
        event = match step(&mut r, event) {
            Action::NeedInput => {
                let (i, input) = (next, inputs[next]);
                next = (next + 1) % inputs.len();
                if ended[i] {
                    Event::Poll
                } else if fed[i] == input.len() {
                    ended[i] = true;
                    Event::InputEnded { stream: i }
                } else {
                    let mut buf = input_reclaim(&mut r, i)
                        .unwrap_or_else(|| vec![0; 2 * MAX_FRAME].into_boxed_slice());
                    // Whole frames, as the native host's slots hold them.
                    let len = whole_frames(&input[fed[i]..], buf.len());
                    buf[..len].copy_from_slice(&input[fed[i]..fed[i] + len]);
                    input_lend(&mut r, i, buf, len).expect("the reducer takes the next buffer");
                    fed[i] += len;
                    Event::Poll
                }
            }
            Action::Write { op, run, bytes } => {
                runs.entry(run).or_default().extend_from_slice(bytes);
                Event::Done(op)
            }
            Action::Seal { op, .. } => Event::Done(op),
            Action::Grow { op, .. } => match grant {
                true => Event::Done(op),
                false => Event::Refused(op),
            },
            Action::Read {
                op,
                run,
                offset,
                buf,
                ..
            } => {
                let at = offset as usize;
                buf.copy_from_slice(&runs[&run][at..at + buf.len()]);
                Event::Done(op)
            }
            Action::Output { op, mut frame } => {
                let at = out.len();
                out.resize(at + frame.bytes(), 0);
                frame.write(&mut out[at..]);
                Event::Done(op)
            }
            Action::Finished => return (out, r.stats()),
            Action::Failed(error) => panic!("the reducer failed: {error:?}"),
        };
    }
}

/// The bytes of the whole frames that start `bytes` and fit `room`.
fn whole_frames(bytes: &[u8], room: usize) -> usize {
    let mut at = 0;
    while at + HEADER_BYTES <= bytes.len() {
        let header: &[u8; HEADER_BYTES] =
            bytes[at..at + HEADER_BYTES].try_into().expect("a header");
        let whole = wcol_data::wcs_frame::read_header(header)
            .expect("a frame")
            .whole();
        if at + whole > room {
            break;
        }
        at += whole;
    }
    at
}

/// The hashes of the rows reaching `port`'s reducer from the scans' streams `sent`, a frame
/// from each scan in turn: the arrivals a reducer's decision to partition sees.
pub fn arrivals(schema: &Schema, sent: &[Ports], port: usize) -> Vec<u64> {
    let (mut key_offsets, mut hashes, mut rows) = (Vec::new(), Vec::new(), Vec::new());
    let mut at = vec![0; sent.len()];
    let mut out = Vec::new();
    while sent.iter().zip(&at).any(|(s, &a)| a < s[port].len()) {
        for (s, a) in sent.iter().zip(at.iter_mut()) {
            let stream = &s[port];
            if *a >= stream.len() {
                continue;
            }
            let header: &[u8; HEADER_BYTES] =
                stream[*a..*a + HEADER_BYTES].try_into().expect("a header");
            let whole = wcol_data::wcs_frame::read_header(header)
                .expect("a frame")
                .whole();
            let payload = &stream[*a + HEADER_BYTES..*a + whole];
            *a += whole;
            if payload.is_empty() {
                continue;
            }
            let f = frame::open(payload, schema).expect("a scan's frame");
            key_offsets.resize(f.rows + 1, 0);
            hashes.resize(f.rows, 0);
            rows.resize(f.rows * schema.row_words(), 0);
            frame::decode_rows(
                payload,
                schema,
                &f,
                0..f.rows,
                &mut key_offsets,
                &mut hashes,
                &mut rows,
            );
            out.extend_from_slice(&hashes);
        }
    }
    out
}

// --- Checking --------------------------------------------------------------------------------

/// Check the reducers' `outputs` against `work`'s rows: every group once, with its states.
/// Pairs check their groups' count and their distinct values' total.
pub fn check(work: &Work, outputs: &[Vec<u8>]) -> Result<u64, String> {
    let schema = &work.schema;
    let out_schema = schema.output();
    let rw = out_schema.row_words();
    let mut got: HashMap<Vec<u8>, Vec<u64>> = HashMap::new();
    let (mut key_offsets, mut hashes, mut rows) = (Vec::new(), Vec::new(), Vec::new());
    for stream in outputs {
        let mut at = 0;
        while at < stream.len() {
            let header: &[u8; HEADER_BYTES] =
                stream[at..at + HEADER_BYTES].try_into().expect("a header");
            let h = wcol_data::wcs_frame::read_header(header).map_err(|e| format!("{e:?}"))?;
            let payload = &stream[at + HEADER_BYTES..at + h.whole()];
            at += h.whole();
            if payload.is_empty() {
                continue;
            }
            let f = frame::open(payload, out_schema).map_err(|e| format!("{e:?}"))?;
            key_offsets.resize(f.rows + 1, 0);
            hashes.resize(f.rows, 0);
            rows.resize(f.rows * rw, 0);
            frame::decode_rows(
                payload,
                out_schema,
                &f,
                0..f.rows,
                &mut key_offsets,
                &mut hashes,
                &mut rows,
            );
            let keys = f.keys(payload);
            for i in 0..f.rows {
                let key = keys[key_offsets[i] as usize..key_offsets[i + 1] as usize].to_vec();
                let row = &rows[i * rw..(i + 1) * rw];
                match (got.get_mut(&key), schema.pairs()) {
                    (None, _) => drop(got.insert(key, row.to_vec())),
                    // Pairs go to reducers by pair: a group's pairs counted by each.
                    (Some(sum), true) => sum.iter_mut().zip(row).for_each(|(s, r)| *s += r),
                    (Some(_), false) => return Err("a group output twice".into()),
                }
            }
        }
    }
    if schema.pairs() {
        // Each group's distinct present values.
        let mut want: HashMap<Vec<u8>, HashSet<Vec<u8>>> = HashMap::new();
        for b in work.scans.iter().flatten() {
            for k in 0..b.keys() {
                let key = b.key(k);
                let (at, present) = schema.pair_group(key).expect("a pair");
                let values = want.entry(key[..at].to_vec()).or_default();
                if present {
                    values.insert(key.to_vec());
                }
            }
        }
        if got.len() != want.len() {
            return Err(format!("{} groups, expected {}", got.len(), want.len()));
        }
        for (group, values) in &want {
            let row = got.get(group).ok_or("a group missing")?;
            if row.iter().any(|&count| count != values.len() as u64) {
                return Err(format!(
                    "group {group:?}: {row:?}, expected {}",
                    values.len()
                ));
            }
        }
        return Ok(got.len() as u64);
    }
    // Each aggregate's rows and its integer sum.
    let mut want: HashMap<Vec<u8>, Vec<(u64, i128)>> = HashMap::new();
    for b in work.scans.iter().flatten() {
        for r in 0..b.rows() {
            let key = b.key(b.refs[r] as usize);
            let acc = want
                .entry(key.to_vec())
                .or_insert_with(|| vec![(0, 0); work.inputs.len()]);
            for (a, input) in work.inputs.iter().enumerate() {
                let value = input.map(|c| (b.present[c][r] == 1).then(|| b.values[c].get(r)));
                match value {
                    None => acc[a].0 += 1,
                    Some(None) => {}
                    Some(Some(v)) => {
                        acc[a].0 += 1;
                        acc[a].1 += i128::from(v);
                    }
                }
            }
        }
    }
    if want.len() != got.len() {
        return Err(format!("{} groups, expected {}", got.len(), want.len()));
    }
    for (key, acc) in &want {
        let row = got.get(key).ok_or("a group missing")?;
        let mut w = 0;
        for (&agg, &(count, sum)) in schema.aggs().iter().zip(acc) {
            let ok = match agg {
                Agg::Count => row[w] == count,
                Agg::SumInt => {
                    row[w] == count
                        && (row[w + 1] as u128 | (row[w + 2] as u128) << 64) as i128 == sum
                }
                _ => false,
            };
            if !ok {
                return Err(format!("group {key:?}: {:?}, expected {acc:?}", row));
            }
            w += agg.words();
        }
    }
    Ok(got.len() as u64)
}
