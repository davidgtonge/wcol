//! The stream pool running reducer v2, driven as the TypeScript host drives it, against the
//! engine's hash reducer on the same program.

use std::collections::{BTreeMap, HashMap, HashSet};

use wcol_reducer_v2::agg::Agg;

use crate::stream_pool::{StreamPoolSession, STEP_FAILED};
use crate::testutil::{
    self, agg, catalog, reframe, scan, scans, wcs_frames, Query, SpillHost, GROUPS, INPUTS,
    OUTPUT_SLOT_BYTES, PRICE, REGION, SLOT_BYTES, STEP_WORK, URL, USER,
};
use wcol_engine::for_v2::graph::plan_operator;
use wcol_engine::for_v2::program::{
    decode_hash_reducer_program, encode_hash_reducer_program, AggKind, HashReducerProgram,
};
use wcol_engine::for_v2::query::PartialKeyPart;
use wcol_engine::for_v2::spill::RUN_PART_BYTES;
use wcol_engine::for_v2::stream::{partial_snapshot_from_wire, FRAME_PARTIAL};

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
        emit_aggregates: None,
    };
    match run.reducer {
        Reducer::Engine => encode_hash_reducer_program(&program),
        Reducer::V2 => super::encode_program(&program),
    }
}

/// `inputs`, the scans' streams for `query`, as a v2 reducer reads them.
fn v2_inputs(query: Query, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    reframe(&v2_config(query).schema, inputs)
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

/// Run `program` over `inputs`, `host` serving its spill and keeping its slots.
fn run_pool(program: &[u8], inputs: &[Vec<u8>], host: &mut SpillHost) -> Result<Vec<u8>, String> {
    let (out, slots) = testutil::run_pool(program, inputs, |s| host.serve(s))?;
    host.slots = slots;
    Ok(out)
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
fn compare(v2: Run, inputs: &[Vec<u8>]) -> (SpillHost, Summary) {
    let engine = Run {
        query: v2.query,
        fetch: v2.fetch,
        rank: v2.rank,
        ..ENGINE
    };
    let engine_output = run_pool(&program(engine), inputs, &mut SpillHost::default()).unwrap();
    let expected = summarize(v2.query, Reducer::Engine, &engine_output);
    let mut host = SpillHost::default();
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
fn assert_slots_are_packed(host: &SpillHost) {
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
fn assert_parts_are_r2_shaped(host: &SpillHost) {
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
    let mut host = SpillHost {
        fail_put: Some(2),
        ..SpillHost::default()
    };
    let inputs = v2_inputs(GROUPS, &scans(GROUPS, 2, 6000));
    let error = run_pool(&program(V2_SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.contains("Io("), "{error}");
}

#[test]
fn a_corrupt_run_fails_the_pool() {
    let mut host = SpillHost {
        corrupt_read: Some(0),
        ..SpillHost::default()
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
