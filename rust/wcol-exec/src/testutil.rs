//! What the crate's tests share: a catalog and queries over it, scans' streams of partial frames,
//! their groups read back, and a stream pool driven as the TypeScript host drives it.

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::frame;
use wcol_aggregate::frame::Rows;
use wcol_aggregate::pack::MAX_FIXED;
use wcol_aggregate::raw::{Column, Values};
use wcol_aggregate::schema::{read_key, Part, Schema};
use wcol_aggregate::stream::{FrameKind, HEADER_BYTES};

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use crate::program::types::{AggExpr, AggKind};
use crate::tasks::scan::combine::testing::scan_stream;
use crate::transport::spill::{
    decode_grow, decode_run_put_open, decode_run_read_open, GrowPlan, RunParts, RUN_PART_BYTES,
    SPILL_OP_GROW, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};
use crate::transport::stream_pool::{
    StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::OwnedWcolBatch;

pub(crate) const URL: u32 = 0;
pub(crate) const REGION: u32 = 1;
pub(crate) const USER: u32 = 2;
pub(crate) const PRICE: u32 = 3;
pub(crate) const INPUTS: usize = 4;
/// The host's input slots for a reducer.
pub(crate) const SLOT_BYTES: u32 = 64 * 1024;
/// Shorter than the longest frame, so a task's frames are cut to it and its outputs span
/// slots, yet a frame of one group of two sketches at their largest fits.
pub(crate) const OUTPUT_SLOT_BYTES: u32 = 40_000;
pub(crate) const STEP_WORK: u32 = 64;
/// Rows per scan batch: one partial each.
pub(crate) const BATCH_ROWS: usize = 2000;

pub(crate) fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("URL", ColumnKind::Text, 6),
        column("RegionID", ColumnKind::Number, 1),
        column("UserID", ColumnKind::Number, 2),
        column("Price", ColumnKind::Number, 5),
    ]
}

pub(crate) fn agg(kind: AggKind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

pub(crate) fn aggregates() -> Vec<AggExpr> {
    vec![
        agg(AggKind::CountStar, None),
        agg(AggKind::Sum, Some(PRICE)),
        agg(AggKind::Min, Some(USER)),
        agg(AggKind::Max, Some(PRICE)),
        agg(AggKind::Avg, Some(REGION)),
        agg(AggKind::Count, Some(URL)),
    ]
}

/// A query's GROUP BY and aggregates.
#[derive(Clone, Copy)]
pub(crate) struct Query {
    pub(crate) group_by: &'static [u32],
    pub(crate) aggregates: fn() -> Vec<AggExpr>,
}

/// GROUP BY (text, int), every aggregate but the distinct ones.
pub(crate) const GROUPS: Query = Query {
    group_by: &[URL, REGION],
    aggregates,
};

/// One scan's stream for `query` over `batches` of rows drawn from `distinct` rows' values.
/// Values are multiples of a quarter, so float sums are exact in any order.
pub(crate) fn scan(query: Query, input: usize, batches: usize, distinct: usize) -> Vec<u8> {
    let batches = (0..batches).map(|b| {
        let rows = (0..BATCH_ROWS).map(|r| ((input * 7 + b) * BATCH_ROWS + r) * 7919 % distinct);
        let rows: Vec<usize> = rows.collect();
        let (mut offsets, mut text) = (vec![0u32], Vec::new());
        for &g in &rows {
            text.extend_from_slice(format!("https://example.com/{}", g / 3).as_bytes());
            offsets.push(text.len() as u32);
        }
        let present = |every: usize| rows.iter().map(|&g| u8::from(g % every != 3)).collect();
        let mut batch = OwnedWcolBatch::empty();
        batch.push_utf8_column(URL, offsets, text, present(29));
        batch.push_i64_column(
            REGION,
            rows.iter().map(|&g| (g % 3) as i64).collect(),
            present(31),
        );
        let users = rows
            .iter()
            .map(|&g| (g as i64 * 1_000_003) % 999_983 - 500_000);
        batch.push_i64_column(USER, users.collect(), present(11));
        let prices = rows.iter().map(|&g| ((g * 13) % 41) as f64 / 4.0 - 5.0);
        batch.push_f64_column(PRICE, prices.collect(), present(7));
        batch.set_row_count(rows.len()).unwrap();
        batch
    });
    stream_of(query, batches)
}

/// A scan's stream for `query` over `batches` of the catalog's columns, as its combiner sends
/// them to one reducer, then End.
pub(crate) fn stream_of(query: Query, batches: impl Iterator<Item = OwnedWcolBatch>) -> Vec<u8> {
    scan_stream(query.group_by, &(query.aggregates)(), &catalog(), batches).1
}

pub(crate) fn scans(query: Query, batches: usize, distinct: usize) -> Vec<Vec<u8>> {
    (0..INPUTS)
        .map(|i| scan(query, i, batches, distinct))
        .collect()
}

/// Each WCS frame of `bytes`: its kind and payload.
pub(crate) fn wcs_frames(bytes: &[u8]) -> impl Iterator<Item = (FrameKind, &[u8])> {
    wcol_aggregate::stream::split(bytes).map(|frame| {
        let (frame, whole) = frame.unwrap();
        (frame.kind, &whole[HEADER_BYTES..])
    })
}

/// Run `program` over `inputs` as the TypeScript host does, its runs in R2's equal parts,
/// serving spill with `serve`: the output and each output slot's length as published, or the
/// pool's error.
pub(crate) fn run_pool(
    program: &[u8],
    inputs: &[Vec<u8>],
    serve: impl FnMut(&mut StreamPoolSession),
) -> Result<(Vec<u8>, Vec<usize>), String> {
    run_pool_in(RunParts::Equal(RUN_PART_BYTES), program, inputs, serve)
}

/// [`run_pool`] on a host whose runs take `parts`.
pub(crate) fn run_pool_in(
    parts: RunParts,
    program: &[u8],
    inputs: &[Vec<u8>],
    serve: impl FnMut(&mut StreamPoolSession),
) -> Result<(Vec<u8>, Vec<usize>), String> {
    let s = open_pool(parts, program, inputs.len())?;
    drive_pool(s, inputs, serve)
}

/// A session of `program` with `inputs` input ports and one output, as [`run_pool_in`] opens
/// it.
pub(crate) fn open_pool(
    parts: RunParts,
    program: &[u8],
    inputs: usize,
) -> Result<StreamPoolSession, String> {
    let n = inputs as u32;
    StreamPoolSession::open_graph(program, n, 1, SLOT_BYTES, OUTPUT_SLOT_BYTES, 1, parts)
        .map_err(|e| e.to_string())
}

/// Drive open session `s` over `inputs`, as [`run_pool`] does. An empty input is a producer that
/// never opened its edge: the host seals the task, which marks that port absent.
pub(crate) fn drive_pool(
    s: StreamPoolSession,
    inputs: &[Vec<u8>],
    serve: impl FnMut(&mut StreamPoolSession),
) -> Result<(Vec<u8>, Vec<usize>), String> {
    drive_pool_growing(s, inputs, serve, |_| true)
}

/// [`drive_pool`], answering each growth the session asks for with `grant`: granted, or
/// refused.
pub(crate) fn drive_pool_growing(
    mut s: StreamPoolSession,
    inputs: &[Vec<u8>],
    mut serve: impl FnMut(&mut StreamPoolSession),
    mut grant: impl FnMut(GrowPlan) -> bool,
) -> Result<(Vec<u8>, Vec<usize>), String> {
    let (mut fed, mut ended) = (vec![0; inputs.len()], vec![false; inputs.len()]);
    let (mut out, mut slots) = (Vec::new(), Vec::new());
    loop {
        for (i, input) in inputs.iter().enumerate() {
            let port = i as u32;
            if ended[i] || s.input_free(port) == 0 {
                continue;
            }
            if input.is_empty() {
                s.input_absent(port).unwrap();
                ended[i] = true;
                continue;
            }
            if fed[i] == input.len() {
                s.input_end(port).unwrap();
                ended[i] = true;
                continue;
            }
            // Odd sizes, so frames straddle slots.
            let take = (SLOT_BYTES as usize - 1000 * i).min(input.len() - fed[i]);
            // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
            let dst = unsafe { std::slice::from_raw_parts_mut(s.input_ptr(port), take) };
            dst.copy_from_slice(&input[fed[i]..fed[i] + take]);
            s.input_commit(port, take as u32).unwrap();
            fed[i] += take;
        }
        let free: Vec<u32> = (0..inputs.len() as u32).map(|p| s.input_free(p)).collect();
        let status = s.step(STEP_WORK);
        if status & STEP_FAILED != 0 {
            return Err(s.error().unwrap_or("failed").to_string());
        }
        // A host may wait after a step without progress, so a step that frees a slot says so.
        if status & STEP_PROGRESS == 0 {
            for (port, was) in free.iter().enumerate() {
                let now = s.input_free(port as u32);
                assert!(
                    now <= *was,
                    "a step freed input slot {port} without progress"
                );
            }
        }
        if status & STEP_SPILL_EXEC != 0 {
            // A growth goes to `grant`, which Workers' stream pool would grant; `serve` serves
            // the rest.
            if s.spill_op() == SPILL_OP_GROW {
                let plan = decode_grow(s.spill_append_bytes()).unwrap();
                s.complete_spill(grant(plan)).map_err(|e| e.to_string())?;
            } else {
                serve(&mut s);
            }
            continue;
        }
        let len = s.output_len(0) as usize;
        if len > 0 {
            // SAFETY: the slot holds `len` readable bytes until `output_release`.
            out.extend_from_slice(unsafe { std::slice::from_raw_parts(s.output_ptr(0), len) });
            s.output_release(0).unwrap();
            slots.push(len);
        } else if status & STEP_FINISHED != 0 {
            assert_eq!(s.output_done(0), 1);
            return Ok((out, slots));
        } else {
            assert!(
                status & STEP_PROGRESS != 0 || ended.iter().any(|e| !e),
                "pool stalled"
            );
        }
    }
}

/// The R2 host in memory: runs by key, and every put's plan.
#[derive(Default)]
pub(crate) struct SpillHost {
    pub(crate) runs: HashMap<String, Vec<u8>>,
    /// Each put's (key, part, last, bytes).
    pub(crate) puts: Vec<(String, u32, bool, usize)>,
    pub(crate) reads: usize,
    /// Runs committed: what the host reports as the task's spill runs.
    pub(crate) commits: usize,
    /// Fail the put with this index.
    pub(crate) fail_put: Option<usize>,
    /// Flip a byte in the read with this index.
    pub(crate) corrupt_read: Option<usize>,
    /// The bytes of each output slot the session published.
    pub(crate) slots: Vec<usize>,
}

impl SpillHost {
    /// Serve the session's spill operation as `spill-r2-pool-driver.ts` does.
    pub(crate) fn serve(&mut self, s: &mut StreamPoolSession) {
        match s.spill_op() {
            SPILL_OP_RUN_PUT => {
                let plan = decode_run_put_open(s.spill_append_bytes()).unwrap();
                let body = s.spill_run_upload_body();
                assert_eq!(body.len() as u64, plan.byte_length, "part length");
                if self.fail_put == Some(self.puts.len()) {
                    self.puts
                        .push((plan.object_key, plan.part, plan.last, body.len()));
                    return s.complete_spill(false).unwrap();
                }
                let run = self.runs.entry(plan.object_key.clone()).or_default();
                if plan.part == 1 {
                    run.clear();
                }
                run.extend_from_slice(body);
                self.puts
                    .push((plan.object_key, plan.part, plan.last, body.len()));
            }
            SPILL_OP_RUN_COMMIT => self.commits += 1,
            SPILL_OP_RUN_READ => {
                let plan = decode_run_read_open(s.spill_append_bytes()).unwrap();
                let run = &self.runs[&plan.object_key];
                let end = plan.offset + u64::from(plan.length);
                assert!(
                    end <= plan.until && plan.until <= run.len() as u64,
                    "segment end"
                );
                let (at, len) = (plan.offset as usize, plan.length as usize);
                let slot = s.spill_run_read_slot(len).unwrap();
                // SAFETY: the session hands out `len` writable bytes until `complete_spill`.
                let dst = unsafe { std::slice::from_raw_parts_mut(slot, len) };
                dst.copy_from_slice(&run[at..at + len]);
                if self.corrupt_read == Some(self.reads) {
                    dst[len / 2] ^= 0x10;
                }
                self.reads += 1;
            }
            op => panic!("unsupported spill op {op}"),
        }
        s.complete_spill(true).unwrap();
    }
}

/// Recorded outputs, a line each: name, length and FNV-1a digest.
const GOLDEN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/golden/task_outputs.txt"
);
/// Tests run on threads of one process, and `WCOL_UPDATE_GOLDEN` rewrites one file.
static GOLDEN_FILE: Mutex<()> = Mutex::new(());

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &b| {
        (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// `bytes` are the output recorded as `name`. The records are the outputs at 4344ed1, the last
/// commit to run the old engine too, where they matched its finaliser byte for byte and its
/// hash reducer group for group on unranked runs. `WCOL_UPDATE_GOLDEN=1` records `bytes`
/// instead.
pub(crate) fn assert_golden(name: &str, bytes: &[u8]) {
    let line = format!("{name} {} {:016x}", bytes.len(), fnv1a(bytes));
    let _file = GOLDEN_FILE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let text = std::fs::read_to_string(GOLDEN).unwrap_or_default();
    let mut lines: BTreeMap<&str, &str> = text
        .lines()
        .filter_map(|l| Some((l.split(' ').next()?, l)))
        .collect();
    if std::env::var_os("WCOL_UPDATE_GOLDEN").is_some() {
        lines.insert(name, &line);
        let out: String = lines.values().map(|l| format!("{l}\n")).collect();
        std::fs::write(GOLDEN, out).unwrap();
        return;
    }
    assert_eq!(
        lines.get(name).copied(),
        Some(line.as_str()),
        "{name}: regenerate with WCOL_UPDATE_GOLDEN=1"
    );
}

/// A key part as a frame holds it, in key order: NULL, then
/// integers, floats and bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum KeyPart {
    Null,
    Int(i128),
    Float(u64),
    Bytes(Vec<u8>),
}

impl KeyPart {
    fn rank(&self) -> u8 {
        match self {
            KeyPart::Null => 0,
            KeyPart::Int(_) => 1,
            KeyPart::Float(_) => 2,
            KeyPart::Bytes(_) => 3,
        }
    }
}

impl Ord for KeyPart {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (KeyPart::Int(a), KeyPart::Int(b)) => a.cmp(b),
            (KeyPart::Float(a), KeyPart::Float(b)) => {
                f64::from_bits(*a).total_cmp(&f64::from_bits(*b))
            }
            (KeyPart::Bytes(a), KeyPart::Bytes(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

impl PartialOrd for KeyPart {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// One aggregate's state: its count, the field its kind keeps, and a held state's bytes: approx
/// distinct's sketch, a text MIN or MAX's value.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Stat {
    pub(crate) count: u64,
    pub(crate) sum_i: i128,
    pub(crate) min_i: i128,
    pub(crate) max_i: i128,
    pub(crate) sum_f: f64,
    pub(crate) min_f: f64,
    pub(crate) max_f: f64,
    pub(crate) held: Option<Vec<u8>>,
}

/// A group of a frame: its key and each aggregate's state.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Group {
    pub(crate) key: Vec<KeyPart>,
    pub(crate) stats: Vec<Stat>,
}

/// The groups of `payload`, a frame of `schema`: a Raw frame's rows each a group of its own,
/// of the states a reducer merges them into.
pub(crate) fn groups_of(schema: &Schema, payload: &[u8]) -> Vec<Group> {
    let header = frame::open(payload, schema).unwrap();
    let (n, rw) = (header.rows, schema.row_words());
    let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
    frame::decode_keys(payload, schema, &header, 0..n, &mut offsets, &mut hashes);
    let (keys, inputs) = (header.keys(payload), header.inputs(payload, schema));
    let mut row = vec![0; rw];
    let mut states = frame::Groups::new(payload, schema, header, &mut row);
    let mut canonical = [0; MAX_FIXED];
    (0..n)
        .map(|i| {
            let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
            let key = schema.packing().unpack(stored, &mut canonical);
            let stats = match (&mut states, inputs) {
                (Some(states), _) => {
                    let (w, sketches) = states.row(i, rw);
                    let spans = agg::spans(schema.aggs());
                    spans
                        .map(|(g, span)| stat_of(g, &w[span], sketches))
                        .collect()
                }
                (None, Some(inputs)) => (schema.aggs().iter().enumerate())
                    .map(|(a, &g)| raw_stat(g, inputs.column(a, i)))
                    .collect(),
                (None, None) => unreachable!("a frame holds states or inputs"),
            };
            Group {
                key: read_key(schema, key).map(key_part).collect(),
                stats,
            }
        })
        .collect()
}

fn key_part(part: Part) -> KeyPart {
    match part {
        Part::Null => KeyPart::Null,
        Part::Int(v) => KeyPart::Int(v.into()),
        Part::Float(v) => KeyPart::Float(v.to_bits()),
        Part::Bytes(b) => KeyPart::Bytes(b.to_vec()),
    }
}

/// One aggregate's state `w`, its sketch in `sketches`.
fn stat_of(g: Agg, w: &[u64], sketches: &[u8]) -> Stat {
    let mut stat = Stat::default();
    match agg::read(g, w) {
        State::Count(count) => stat.count = count,
        State::Int { count, value } => {
            stat.count = count;
            if count > 0 {
                put_int(&mut stat, g, value);
            }
        }
        State::Float { count, value } => {
            stat.count = count;
            if count > 0 {
                put_float(&mut stat, g, value);
            }
        }
    }
    if let Some(kind) = g.held() {
        stat.held = Some(agg::held_in(kind, w, sketches).to_vec());
    }
    stat
}

/// The first row of `column`, a Raw frame's input of `g`, as the state a reducer merges it
/// into: its value plus the offset, counted once; nothing when NULL; COUNT(*) counts it.
fn raw_stat(g: Agg, column: Column) -> Stat {
    let present = column.present.is_none_or(|p| p[0] != 0);
    let mut stat = Stat {
        count: u64::from(present),
        ..Stat::default()
    };
    let (int, float) = (i128::from(column.offset), f64::from(column.offset));
    let word = |b: &[u8]| u64::from_le_bytes(b[..8].try_into().unwrap());
    let half = |b: &[u8]| u32::from_le_bytes(b[..4].try_into().unwrap());
    match (present, column.values) {
        (false, _) | (_, Values::None) => {}
        (_, Values::I64(b)) => put_int(&mut stat, g, i128::from(word(b) as i64) + int),
        (_, Values::I32(b)) => put_int(&mut stat, g, i128::from(half(b) as i32) + int),
        (_, Values::Bool(b)) => put_int(&mut stat, g, i128::from(b[0]) + int),
        (_, Values::F64(b)) => put_float(&mut stat, g, f64::from_bits(word(b)) + float),
        (_, Values::F32(b)) => put_float(&mut stat, g, f64::from(f32::from_bits(half(b))) + float),
    }
    stat
}

fn put_int(stat: &mut Stat, g: Agg, value: i128) {
    match g {
        Agg::SumInt => stat.sum_i = value,
        Agg::MinInt => stat.min_i = value,
        _ => stat.max_i = value,
    }
}

/// A float MIN or MAX holds DuckDB's representative of its value ([`agg::canonical`]).
fn put_float(stat: &mut Stat, g: Agg, value: f64) {
    match g {
        Agg::SumFloat => stat.sum_f = value,
        Agg::MinFloat => stat.min_f = agg::canonical(value),
        _ => stat.max_f = agg::canonical(value),
    }
}
