//! Shared by the examples: a heap tracker and an in-memory host for the reducer.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use wcol_aggregate::frame::Origin;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::MAX_FRAME;
use wcol_aggregate::{
    input_lend, input_reclaim, step, Action, Config, Event, Limit, ReduceStats, Reducer,
};

struct Tracking;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`; the counters only observe it"
)]
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(live, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Tracking = Tracking;

/// Bytes the program holds now.
pub fn live() -> usize {
    LIVE.load(Relaxed)
}

/// The most bytes held at once since the last [`reset_peak`].
pub fn peak() -> usize {
    PEAK.load(Relaxed)
}

pub fn reset_peak() {
    PEAK.store(live(), Relaxed);
}

#[derive(Default)]
pub struct RunStats {
    pub spilled: usize,
    pub writes: usize,
    pub reads: usize,
}

/// The config every example runs the reducer with.
pub fn config(schema: Schema, inputs: usize, groups: usize) -> Config {
    // Each group's fixed key bytes, and 64 bytes of string values on average; never less than
    // one longest key. Sketches as the reduce task plans them: 256 bytes each, never less than one
    // row's longest.
    let strings = if schema.string_parts() > 0 { 64 } else { 0 };
    let per_group = schema.key_fixed() + strings;
    let sketches = groups.saturating_mul(schema.sketches() * 256);
    let record = Config::min_io_bytes(&schema);
    Config {
        key_bytes: groups.saturating_mul(per_group).max(schema.max_key_bytes()),
        sketch_bytes: sketches.max(Config::min_sketch_bytes(&schema)),
        schema,
        inputs,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups,
        // Opened at full size, as the reducer was measured before tables grew.
        start_groups: groups,
        // 4096 records of numeric keys, or one string key's longest record.
        io_bytes: (4096 * record).min(1 << 20).max(record),
        block_memory: 0,
        limit: Limit::default(),
    }
}

/// Run the reducer under `config` over `inputs` to the end, keeping spill runs in memory.
pub fn run(inputs: &[Vec<u8>], config: Config) -> (Vec<u8>, RunStats) {
    let (out, stats, _) = run_full(inputs, config);
    (out, stats)
}

/// [`run`] with exclusive reducer buckets.
pub fn run_full(inputs: &[Vec<u8>], config: Config) -> (Vec<u8>, RunStats, ReduceStats) {
    let mut stats = RunStats::default();
    let mut r = Reducer::new(config).unwrap();
    let mut runs: HashMap<u64, Vec<u8>> = HashMap::new();
    let (mut fed, mut ended) = (vec![0; inputs.len()], vec![false; inputs.len()]);
    let mut next = 0;
    let mut out = Vec::new();
    let mut event = Event::Poll;
    loop {
        event = match step(&mut r, event) {
            Action::NeedInput => {
                let (i, input) = (next, &inputs[next]);
                next = (next + 1) % inputs.len();
                if ended[i] {
                    Event::Poll
                } else if fed[i] == input.len() {
                    ended[i] = true;
                    Event::InputEnded { stream: i }
                } else {
                    // The buffer the stream gives back, refilled: chunks cut frames, which the
                    // reducer carries.
                    let mut buf = input_reclaim(&mut r, i)
                        .unwrap_or_else(|| vec![0; 2 * MAX_FRAME].into_boxed_slice());
                    let len = buf.len().min(input.len() - fed[i]);
                    buf[..len].copy_from_slice(&input[fed[i]..fed[i] + len]);
                    input_lend(&mut r, i, buf, len, Origin::Outside)
                        .expect("the reducer takes the next buffer");
                    fed[i] += len;
                    Event::Poll
                }
            }
            Action::Write { op, run, bytes } => {
                runs.entry(run).or_default().extend_from_slice(bytes);
                stats.spilled += bytes.len();
                stats.writes += 1;
                Event::Done(op)
            }
            Action::Seal { op, .. } => Event::Done(op),
            // An example has no budget: every growth up to the config's size goes ahead.
            Action::Grow { op, .. } => Event::Done(op),
            Action::Read {
                op,
                run,
                offset,
                buf,
                ..
            } => {
                let at = offset as usize;
                buf.copy_from_slice(&runs[&run][at..at + buf.len()]);
                stats.reads += 1;
                Event::Done(op)
            }
            Action::Output { op, mut frame } => {
                let at = out.len();
                out.resize(at + frame.bytes(), 0);
                frame.write(&mut out[at..]);
                Event::Done(op)
            }
            Action::Finished => return (out, stats, r.stats()),
            Action::Failed(error) => panic!("the reducer failed: {error:?}"),
        };
    }
}

/// A xorshift generator: deterministic input for the examples.
pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

pub fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}
