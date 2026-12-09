//! The stream pool running reducer v2, driven as the TypeScript host drives it. Each run is
//! checked against every group of its scans, as an unranked resident reducer sends them; those
//! summaries are recorded (`testutil::assert_golden`). Where a test runs its input unranked, the
//! summary was the engine hash reducer's, group for group.

use std::collections::{BTreeMap, HashMap, HashSet};

use wcol_reducer_v2::agg::Agg;

use crate::stream_pool::{StreamPoolSession, STEP_FAILED};
use crate::testutil::{
    self, agg, assert_golden, catalog, reframe, scan, scans, wcs_frames, Query, SpillHost, GROUPS,
    INPUTS, OUTPUT_SLOT_BYTES, PRICE, REGION, SLOT_BYTES, STEP_WORK, URL, USER,
};
use wcol_engine::for_v2::program::plan_operator;
use wcol_engine::for_v2::program::{decode_hash_reducer_program, AggKind, HashReducerProgram};
use wcol_engine::for_v2::query::PartialKeyPart;
use wcol_engine::for_v2::spill::RUN_PART_BYTES;
use wcol_engine::for_v2::stream::FRAME_PARTIAL;

#[derive(Clone, Copy)]
struct Run {
    query: Query,
    /// The spill target.
    spill: u64,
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
        spill: Some((run.spill, 2)),
        emit_aggregates: None,
    };
    super::encode_program(&program)
}

/// `inputs`, the scans' streams for `query`, as a v2 reducer reads them.
fn v2_inputs(query: Query, inputs: &[Vec<u8>]) -> Vec<Vec<u8>> {
    reframe(&v2_config(query).schema, inputs)
}

/// The v2 config of `query`'s program.
fn v2_config(query: Query) -> wcol_reducer_v2::Config {
    let program = program(Run { query, ..SPILLED });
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

/// The groups of `bytes`, a reducer's output for `query`.
fn summarize(query: Query, bytes: &[u8]) -> Summary {
    let config = v2_config(query);
    let mut summary = Summary::new();
    for (kind, payload) in wcs_frames(bytes) {
        if kind == FRAME_PARTIAL {
            let snapshot = super::frames::snapshot_of(config.schema.output(), payload).unwrap();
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

/// Unranked, `got` is every group. Ranked, it is `fetch` of them (all if fewer), and no group
/// left out has a higher count than one kept; groups tied at the cutoff may go either way.
/// Every group kept has its states in `all`.
fn keeps(all: &Summary, got: &Summary, run: Run) -> bool {
    let Some(rank) = run.rank.map(|r| r as usize) else {
        return got == all;
    };
    let least = got.values().map(|stats| stats[rank].0).min().unwrap_or(0);
    let fetch = run.fetch.map_or(all.len(), |f| (f as usize).min(all.len()));
    got.len() == fetch
        && got.iter().all(|(key, stats)| all.get(key) == Some(stats))
        && all
            .iter()
            .all(|(key, stats)| got.contains_key(key) || stats[rank].0 <= least)
}

const RESIDENT: Run = Run {
    query: GROUPS,
    spill: 16 << 20,
    fetch: None,
    rank: None,
};
/// The smallest target: v2's table holds a few hundred groups.
const SPILLED: Run = Run {
    spill: 1,
    ..RESIDENT
};

/// Every group of `query` over `inputs`, as an unranked resident reducer sends them: the
/// summary recorded as `name`.
fn all_groups(name: &str, query: Query, inputs: &[Vec<u8>]) -> Summary {
    let run = Run { query, ..RESIDENT };
    let output = run_pool(
        &program(run),
        &v2_inputs(query, inputs),
        &mut SpillHost::default(),
    )
    .unwrap();
    let all = summarize(query, &output);
    assert!(!all.is_empty());
    assert_golden(name, format!("{all:?}").as_bytes());
    all
}

/// `run` over `inputs`, against every group (recorded as `name`): the host it spilled to, and
/// the groups it sent.
fn compare(name: &str, run: Run, inputs: &[Vec<u8>]) -> (SpillHost, Summary) {
    let all = all_groups(name, run.query, inputs);
    let mut host = SpillHost::default();
    let output = run_pool(&program(run), &v2_inputs(run.query, inputs), &mut host).unwrap();
    let got = summarize(run.query, &output);
    assert!(
        keeps(&all, &got, run),
        "{} groups in all, {} sent",
        all.len(),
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
fn a_resident_v2_reducer_sends_every_group() {
    let (host, _) = compare("reducer_groups", RESIDENT, &scans(GROUPS, 3, 4000));
    assert!(host.puts.is_empty());
}

#[test]
fn a_spilling_v2_reducer_sends_every_group() {
    let (host, _) = compare("reducer_many_groups", SPILLED, &scans(GROUPS, 4, 12_000));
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
fn a_ranked_v2_reducer_keeps_the_top_groups() {
    let inputs = scans(GROUPS, 3, 6000);
    for run in [RESIDENT, SPILLED] {
        compare(
            "reducer_ranked",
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
    let error = run_pool(&program(SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.contains("Io("), "{error}");
}

#[test]
fn a_corrupt_run_fails_the_pool() {
    let mut host = SpillHost {
        corrupt_read: Some(0),
        ..SpillHost::default()
    };
    let inputs = v2_inputs(GROUPS, &scans(GROUPS, 2, 6000));
    let error = run_pool(&program(SPILLED), &inputs, &mut host).unwrap_err();
    assert!(error.contains("CorruptRun"), "{error}");
}

#[test]
fn a_scan_that_sent_a_partition_nothing_is_an_absent_port() {
    let mut inputs = scans(GROUPS, 3, 4000);
    inputs[1].clear();
    for run in [RESIDENT, SPILLED] {
        compare("reducer_absent_port", run, &inputs);
    }
}

#[test]
fn a_v2_program_needs_one_input_port_per_scan_and_absent_ports_that_had_no_input() {
    let program = program(SPILLED);
    let open =
        |inputs| StreamPoolSession::open_graph(&program, inputs, 1, SLOT_BYTES, SLOT_BYTES, 1);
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
fn a_count_distinct_is_every_groups_resident_spilled_and_ranked() {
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
    for (i, (query, rank)) in queries.into_iter().enumerate() {
        let inputs = scans(query, 3, 6000);
        for run in [RESIDENT, SPILLED] {
            let run = Run {
                query,
                fetch: rank.map(|_| 10),
                rank,
                ..run
            };
            let (host, _) = compare(&format!("reducer_distinct_{i}"), run, &inputs);
            assert_eq!(host.puts.is_empty(), run.spill == RESIDENT.spill);
        }
    }
}

#[test]
fn approx_distinct_is_every_groups_resident_and_spilled() {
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
    for (i, (query, distinct)) in queries.into_iter().enumerate() {
        let inputs = scans(query, 5, distinct);
        for run in [RESIDENT, SPILLED] {
            let (host, got) = compare(
                &format!("reducer_approx_{i}"),
                Run { query, ..run },
                &inputs,
            );
            assert_eq!(host.puts.is_empty(), run.spill == RESIDENT.spill);
            if run.spill == RESIDENT.spill {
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
