//! The stream pool running reducer v2, driven as the TypeScript host drives it, against the
//! engine's hash reducer on the same program.

use std::collections::{BTreeMap, HashMap, HashSet};

use wcol_reducer_v2::agg::Agg;
use wcol_reducer_v2::stream::{HEADER_BYTES, MAX_PAYLOAD};

use crate::stream_pool::{
    StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_engine::for_v2::graph::plan_operator;
use wcol_engine::for_v2::ir::{CatalogColumn, ColumnKind};
use wcol_engine::for_v2::program::{
    decode_hash_reducer_program, encode_hash_reducer_program, to_ir, HashReducerProgram,
};
use wcol_engine::for_v2::program::{AggExpr, AggKind};
use wcol_engine::for_v2::query::BatchQuery;
use wcol_engine::for_v2::query::{PartialKeyPart, SelectionMask};
use wcol_engine::for_v2::spill::{
    decode_run_put_open, decode_run_read_open, RUN_PART_BYTES, SPILL_OP_RUN_COMMIT,
    SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};
use wcol_engine::for_v2::stream::OwnedWcolBatch;
use wcol_engine::for_v2::stream::{encode_frame, FRAME_END, FRAME_PARTIAL};
use wcol_engine::for_v2::stream::{partial_snapshot_from_wire, partial_state_payloads};

const URL: u32 = 0;
const REGION: u32 = 1;
const USER: u32 = 2;
const PRICE: u32 = 3;
const INPUTS: usize = 4;
/// The host's input slots for a reducer.
const SLOT_BYTES: u32 = 64 * 1024;
/// Smaller than a frame, so v2's outputs span slots.
const OUTPUT_SLOT_BYTES: u32 = 20_000;
const STEP_WORK: u32 = 64;
/// Rows per scan batch: one partial each.
const BATCH_ROWS: usize = 2000;

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    };
    vec![
        column("URL", ColumnKind::Text, 6),
        column("RegionID", ColumnKind::Number, 1),
        column("UserID", ColumnKind::Number, 2),
        column("Price", ColumnKind::Number, 5),
    ]
}

fn agg(kind: AggKind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

fn aggregates() -> Vec<AggExpr> {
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
struct Query {
    group_by: &'static [u32],
    aggregates: fn() -> Vec<AggExpr>,
}

/// GROUP BY (text, int), every aggregate but the distinct ones.
const GROUPS: Query = Query {
    group_by: &[URL, REGION],
    aggregates,
};

/// Which reducer runs a program.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reducer {
    Engine,
    V2,
}

#[derive(Clone, Copy)]
struct Run {
    query: Query,
    reducer: Reducer,
    /// The spill target; `None` is spill off (the engine only).
    spill: Option<u64>,
    fetch: Option<u64>,
    rank: Option<u32>,
}

fn program(run: Run) -> Vec<u8> {
    let program = HashReducerProgram {
        producer_count: INPUTS as u32,
        catalog: catalog(),
        group_by: run.query.group_by.to_vec(),
        aggregates: (run.query.aggregates)(),
        skip: 0,
        fetch: run.fetch,
        rank: run.rank,
        group_budget: 0,
        spill: run.spill.map(|target| (target, 2)),
    };
    match run.reducer {
        Reducer::Engine => encode_hash_reducer_program(&program),
        Reducer::V2 => super::encode_program(&program),
    }
}

/// One scan's stream for `query`: a partial per batch of its rows, drawn from `distinct` rows'
/// values, then End. Values are multiples of a quarter, so float sums are exact in any order.
fn scan(query: Query, input: usize, batches: usize, distinct: usize) -> Vec<u8> {
    let aggregates = to_ir::aggregates(&(query.aggregates)()).unwrap();
    let mut out = Vec::new();
    let mut frame = vec![0; MAX_PAYLOAD + HEADER_BYTES];
    for b in 0..batches {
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
        let (group_by, catalog) = (query.group_by, catalog());
        let mut partial =
            BatchQuery::from_ir(&[], group_by, &aggregates, None, 0, false, &catalog).unwrap();
        let mut cols = Vec::new();
        let view = batch.view_with(&mut cols);
        partial
            .consume(&view, &SelectionMask::all(rows.len()))
            .unwrap();
        let state = partial.finish_partial_state();
        for payload in partial_state_payloads(&state, MAX_PAYLOAD).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &payload, &mut frame).unwrap();
            out.extend_from_slice(&frame[..n]);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    out.extend_from_slice(&frame[..n]);
    out
}

fn scans(query: Query, batches: usize, distinct: usize) -> Vec<Vec<u8>> {
    (0..INPUTS)
        .map(|i| scan(query, i, batches, distinct))
        .collect()
}

/// `inputs`, the scans' streams for `query`, as a v2 reducer reads them: each engine partial
/// as the v2 frames of the same groups.
fn v2_inputs(query: Query, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let schema = v2_config(query).schema;
    let mut frame = vec![0; MAX_PAYLOAD + HEADER_BYTES];
    let reframe = |stream: &Vec<u8>| {
        let mut out = Vec::new();
        for (kind, payload) in wcs_frames(stream) {
            let payloads = match kind {
                FRAME_PARTIAL => {
                    let snapshot = partial_snapshot_from_wire(payload).unwrap();
                    super::frames::frames_of(&schema, &snapshot).unwrap()
                }
                _ => vec![payload.to_vec()],
            };
            for payload in payloads {
                let n = encode_frame(kind, 0, &payload, &mut frame).unwrap();
                out.extend_from_slice(&frame[..n]);
            }
        }
        out
    };
    inputs.iter().map(reframe).collect()
}

/// Each WCS frame of `bytes`: its kind and payload.
fn wcs_frames(bytes: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    let mut at = 0;
    core::iter::from_fn(move || {
        (at < bytes.len()).then(|| {
            let len = u32::from_le_bytes(bytes[at + 8..at + 12].try_into().unwrap()) as usize;
            let frame = (
                bytes[at + 5],
                &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len],
            );
            at += HEADER_BYTES + len;
            frame
        })
    })
}

/// The v2 config of `query`'s program.
fn v2_config(query: Query) -> wcol_reducer_v2::Config {
    let program = program(Run {
        query,
        ..V2_SPILLED
    });
    let (_, mut body) = plan_operator(&program).unwrap();
    let decoded = decode_hash_reducer_program(&mut body).unwrap();
    super::config(&decoded, 1).unwrap()
}

/// The R2 host in memory: runs by key, and every put's plan.
#[derive(Default)]
struct Host {
    runs: HashMap<String, Vec<u8>>,
    /// Each put's (key, part, last, bytes).
    puts: Vec<(String, u32, bool, usize)>,
    reads: usize,
    /// The spill runs the session reported after each operation, as progress records read them.
    reported: Vec<u64>,
    /// Fail the put with this index.
    fail_put: Option<usize>,
    /// Flip a byte in the read with this index.
    corrupt_read: Option<usize>,
    /// The bytes of each output slot the session published.
    slots: Vec<usize>,
}

impl Host {
    /// Serve the session's spill operation as `spill-r2-pool-driver.ts` does.
    fn serve(&mut self, s: &mut StreamPoolSession) {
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
            SPILL_OP_RUN_COMMIT => {}
            SPILL_OP_RUN_READ => {
                let plan = decode_run_read_open(s.spill_append_bytes()).unwrap();
                let run = &self.runs[&plan.object_key];
                assert_eq!(plan.byte_length, run.len() as u64, "run length");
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
        self.reported
            .push(wcol_engine::for_v2::query::last_spill_runs());
    }
}

/// Run `program` over `inputs` as the TypeScript host does: the output, or the pool's error.
/// An empty input is a scan that never opened its edge: the host seals the reducer, which
/// marks that port absent.
fn run_pool(program: &[u8], inputs: &[Vec<u8>], host: &mut Host) -> Result<Vec<u8>, String> {
    let mut s = StreamPoolSession::open_graph(
        program,
        1 << 20,
        INPUTS as u32,
        1,
        SLOT_BYTES,
        OUTPUT_SLOT_BYTES,
        1,
    )
    .map_err(|e| e.to_string())?;
    let (mut fed, mut ended) = (vec![0; inputs.len()], vec![false; inputs.len()]);
    let mut out = Vec::new();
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
        let status = s.step(STEP_WORK);
        if status & STEP_FAILED != 0 {
            return Err(s.error().unwrap_or("failed").to_string());
        }
        if status & STEP_SPILL_EXEC != 0 {
            host.serve(&mut s);
            continue;
        }
        let len = s.output_len(0) as usize;
        if len > 0 {
            // SAFETY: the slot holds `len` readable bytes until `output_release`.
            out.extend_from_slice(unsafe { std::slice::from_raw_parts(s.output_ptr(0), len) });
            s.output_release(0).unwrap();
            host.slots.push(len);
        } else if status & STEP_FINISHED != 0 {
            assert_eq!(s.output_done(0), 1);
            return Ok(out);
        } else {
            assert!(
                status & STEP_PROGRESS != 0 || ended.iter().any(|e| !e),
                "pool stalled"
            );
        }
    }
}

/// Every output group's key and, per aggregate, its count and the field merges and
/// finalisation read.
type Summary = BTreeMap<Vec<PartialKeyPart>, Vec<(u64, Value)>>;

#[derive(Clone, Debug, PartialEq)]
enum Value {
    /// An integer, a float's bits, or 0 where nothing is read.
    Word(i128),
    /// A sketch, as the engine encodes it.
    Sketch(Vec<u8>),
}

/// The groups of `bytes`, the output of `reducer` running `query`.
fn summarize(query: Query, reducer: Reducer, bytes: &[u8]) -> Summary {
    let config = v2_config(query);
    let mut summary = Summary::new();
    for (kind, payload) in wcs_frames(bytes) {
        if kind == FRAME_PARTIAL {
            let snapshot = match reducer {
                Reducer::Engine => partial_snapshot_from_wire(payload).unwrap(),
                Reducer::V2 => super::frames::snapshot_of(config.schema.output(), payload).unwrap(),
            };
            for g in snapshot.groups {
                let stats = config.schema.output().aggs().iter().zip(&g.stats);
                let stats = stats
                    .map(|(agg, s)| {
                        // Merges skip an empty state, so its value is never read.
                        let word = match agg {
                            _ if s.count == 0 => 0,
                            Agg::Count => 0,
                            Agg::SumInt => s.sum_i,
                            Agg::MinInt => s.min_i,
                            Agg::MaxInt => s.max_i,
                            Agg::SumFloat => s.sum_f.to_bits().into(),
                            Agg::MinFloat => s.min_f.to_bits().into(),
                            Agg::MaxFloat => s.max_f.to_bits().into(),
                            Agg::Sketch => {
                                let mut bytes = Vec::new();
                                s.sketch.as_ref().expect("a sketch").encode(&mut bytes);
                                return (s.count, Value::Sketch(bytes));
                            }
                        };
                        (s.count, Value::Word(word))
                    })
                    .collect();
                assert!(summary.insert(g.key, stats).is_none(), "group sent twice");
            }
        }
    }
    summary
}

/// Under a rank each may keep different groups tied at the cutoff: the same number of groups
/// of each count, the same groups above the lowest count kept, and the same states for every
/// group both keep.
fn agree(engine: &Summary, v2: &Summary, rank: Option<u32>) -> bool {
    let Some(rank) = rank.map(|r| r as usize) else {
        return engine == v2;
    };
    let counts = |s: &Summary| {
        let mut counts: Vec<u64> = s.values().map(|stats| stats[rank].0).collect();
        counts.sort_unstable();
        counts
    };
    let cutoff = counts(v2).first().copied().unwrap_or(0);
    let above = |s: &Summary| {
        s.iter()
            .filter(|(_, stats)| stats[rank].0 > cutoff)
            .map(|(key, stats)| (key.clone(), stats.clone()))
            .collect::<Vec<_>>()
    };
    counts(engine) == counts(v2)
        && above(engine) == above(v2)
        && engine
            .iter()
            .all(|(key, stats)| v2.get(key).is_none_or(|s| s == stats))
}

const ENGINE: Run = Run {
    query: GROUPS,
    reducer: Reducer::Engine,
    spill: None,
    fetch: None,
    rank: None,
};
const V2_RESIDENT: Run = Run {
    reducer: Reducer::V2,
    spill: Some(16 << 20),
    ..ENGINE
};
/// The smallest target: v2's table holds a few hundred groups.
const V2_SPILLED: Run = Run {
    spill: Some(1),
    ..V2_RESIDENT
};

/// v2's output and the engine's for `v2`'s program: the host v2 spilled to, and v2's output.
fn compare(v2: Run, inputs: &[Vec<u8>]) -> (Host, Summary) {
    let engine = Run {
        query: v2.query,
        fetch: v2.fetch,
        rank: v2.rank,
        ..ENGINE
    };
    let engine_output = run_pool(&program(engine), inputs, &mut Host::default()).unwrap();
    let expected = summarize(v2.query, Reducer::Engine, &engine_output);
    let mut host = Host::default();
    let v2_inputs = v2_inputs(v2.query, inputs);
    let v2_output = run_pool(&program(v2), &v2_inputs, &mut host).unwrap();
    let got = summarize(v2.query, Reducer::V2, &v2_output);
    assert!(!got.is_empty());
    assert!(
        agree(&expected, &got, v2.rank),
        "{} groups from the engine, {} from v2",
        expected.len(),
        got.len()
    );
    (host, got)
}

/// Output frames share slots: a slot is published short only when the next frame does not
/// fit, so no two neighbours would fit one. Only while v2 waits on nothing but the slot, as a
/// resident reducer's output does.
fn assert_slots_are_packed(host: &Host) {
    assert!(!host.slots.is_empty());
    for pair in host.slots.windows(2) {
        assert!(
            pair[0] + pair[1] > OUTPUT_SLOT_BYTES as usize,
            "slots of {:?} bytes",
            host.slots
        );
    }
}

/// Every run's parts are numbered from 1, equal and full but the last.
fn assert_parts_are_r2_shaped(host: &Host) {
    let mut part_of: HashMap<&str, u32> = HashMap::new();
    for (key, part, last, len) in &host.puts {
        let expected = part_of.entry(key).or_insert(0);
        *expected += 1;
        assert_eq!(part, expected, "{key}");
        assert!(
            *last || *len == RUN_PART_BYTES,
            "{key} part {part} of {len} bytes"
        );
        assert!(*len > 0);
    }
}

#[test]
fn a_resident_v2_reducer_matches_the_engine() {
    let (host, _) = compare(V2_RESIDENT, &scans(GROUPS, 3, 4000));
    assert!(host.puts.is_empty());
}

#[test]
fn a_spilling_v2_reducer_matches_the_engine() {
    let (host, _) = compare(V2_SPILLED, &scans(GROUPS, 4, 12_000));
    let runs: std::collections::HashSet<_> = host.puts.iter().map(|p| &p.0).collect();
    assert!(
        runs.len() > 16,
        "{} runs: the merge has more than one pass",
        runs.len()
    );
    assert!(host.reads > runs.len());
    // Reported while the merge still reads them, not only once v2 finishes.
    assert!(host.reported.windows(2).all(|w| w[0] <= w[1]));
    assert_eq!(host.reported.last(), Some(&(runs.len() as u64)));
    assert!(runs
        .iter()
        .all(|key| key.starts_with("wcol-spill/0000000000000003/")));
    assert_parts_are_r2_shaped(&host);
}

#[test]
fn a_ranked_v2_reducer_keeps_the_engines_top_groups() {
    let inputs = scans(GROUPS, 3, 6000);
    for run in [V2_RESIDENT, V2_SPILLED] {
        compare(
            Run {
                fetch: Some(25),
                rank: Some(0),
                ..run
            },
            &inputs,
        );
    }
}

#[test]
fn a_failed_spill_operation_fails_the_pool() {
    let mut host = Host {
        fail_put: Some(2),
        ..Host::default()
    };
    let inputs = v2_inputs(GROUPS, &scans(GROUPS, 2, 6000));
    let error = run_pool(&program(V2_SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.contains("Io("), "{error}");
}

#[test]
fn a_corrupt_run_fails_the_pool() {
    let mut host = Host {
        corrupt_read: Some(0),
        ..Host::default()
    };
    let inputs = v2_inputs(GROUPS, &scans(GROUPS, 2, 6000));
    let error = run_pool(&program(V2_SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.contains("CorruptRun"), "{error}");
}

#[test]
fn a_scan_that_sent_a_partition_nothing_is_an_absent_port() {
    let mut inputs = scans(GROUPS, 3, 4000);
    inputs[1].clear();
    for run in [V2_RESIDENT, V2_SPILLED] {
        compare(run, &inputs);
    }
}

#[test]
fn a_v2_program_needs_one_input_port_per_scan_and_absent_ports_that_had_no_input() {
    let program = program(V2_SPILLED);
    let open = |inputs| {
        StreamPoolSession::open_graph(&program, 1 << 20, inputs, 1, SLOT_BYTES, SLOT_BYTES, 1)
    };
    assert!(open(INPUTS as u32 + 1).is_err());
    let mut s = open(INPUTS as u32).unwrap();
    let bytes = &scan(GROUPS, 0, 1, 10)[..100];
    // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
    unsafe { std::slice::from_raw_parts_mut(s.input_ptr(0), bytes.len()) }.copy_from_slice(bytes);
    s.input_commit(0, bytes.len() as u32).unwrap();
    assert_eq!(s.step(STEP_WORK) & STEP_FAILED, 0);
    s.input_absent(0).unwrap();
    assert_eq!(s.step(STEP_WORK) & STEP_FAILED, STEP_FAILED);
    assert!(
        s.error().unwrap().contains("AbsentAfterInput"),
        "{:?}",
        s.error()
    );
}

#[test]
fn a_count_distinct_matches_the_engine_resident_spilled_and_ranked() {
    let users = || vec![agg(AggKind::CountDistinct, Some(USER))];
    let urls = || vec![agg(AggKind::CountDistinct, Some(URL))];
    let q9 = || {
        vec![
            agg(AggKind::Sum, Some(PRICE)),
            agg(AggKind::CountStar, None),
            agg(AggKind::Avg, Some(REGION)),
            agg(AggKind::CountDistinct, Some(USER)),
        ]
    };
    let query = |group_by, aggregates| Query {
        group_by,
        aggregates,
    };
    // Q4; Q5 and S2, whose text the scans hash; Q8; Q9; and Q13, ranked by its distinct count.
    let queries = [
        (query(&[], users), None),
        (query(&[], urls), None),
        (query(&[REGION], users), None),
        (query(&[REGION], q9), None),
        (query(&[URL], users), Some(0)),
    ];
    for (query, rank) in queries {
        let inputs = scans(query, 3, 6000);
        for run in [V2_RESIDENT, V2_SPILLED] {
            let run = Run {
                query,
                fetch: rank.map(|_| 10),
                rank,
                ..run
            };
            let (host, _) = compare(run, &inputs);
            assert_eq!(host.puts.is_empty(), run.spill == V2_RESIDENT.spill);
        }
    }
}

#[test]
fn approx_distinct_matches_the_engine_resident_and_spilled() {
    let a2 = || vec![agg(AggKind::ApproxDistinct, Some(USER))];
    let a3 = || {
        vec![
            agg(AggKind::Sum, Some(PRICE)),
            agg(AggKind::CountStar, None),
            agg(AggKind::Avg, Some(REGION)),
            agg(AggKind::ApproxDistinct, Some(USER)),
        ]
    };
    let a4 = || {
        vec![
            agg(AggKind::ApproxDistinct, Some(USER)),
            agg(AggKind::ApproxDistinct, Some(PRICE)),
        ]
    };
    let query = |group_by, aggregates| Query {
        group_by,
        aggregates,
    };
    // A2 to A4 by region, whose sketches of users are dense but the NULL region's; and A2 by
    // URL, a few users each, whose sketches are sparse.
    let queries = [
        (query(&[REGION], a2), 60_000),
        (query(&[REGION], a3), 60_000),
        (query(&[REGION], a4), 60_000),
        (query(&[URL], a2), 600),
    ];
    let mut tags = HashSet::new();
    for (query, distinct) in queries {
        let inputs = scans(query, 5, distinct);
        for run in [V2_RESIDENT, V2_SPILLED] {
            let (host, got) = compare(Run { query, ..run }, &inputs);
            assert_eq!(host.puts.is_empty(), run.spill == V2_RESIDENT.spill);
            if run.spill == V2_RESIDENT.spill {
                assert_slots_are_packed(&host);
            }
            tags.extend(got.values().flatten().filter_map(|(_, value)| match value {
                Value::Sketch(bytes) => Some(bytes[0]),
                Value::Word(_) => None,
            }));
        }
    }
    assert_eq!(tags, HashSet::from([0, 1]), "sparse and dense sketches");
}
