//! The v2 finaliser in the stream pool, driven as the TypeScript host drives it, against the
//! engine's finaliser over the same scans: the same rows, and for a merge the same row frames,
//! byte for byte.

use wcol_reducer_v2::stream::MAX_FRAME;
use wcol_reducer_v2::Reducer;

use super::{config, task_bytes};
use crate::finalise::{encode_finalise_program, FinaliseInput, FinaliseProgram};
use crate::port_budget::Slots;
use crate::reducer_v2::schema;
use crate::stream_pool::StreamPoolSession;
use crate::testutil::{
    agg, catalog, reframe, run_pool, scan, scans, stream_of, Query, SpillHost, BATCH_ROWS, GROUPS,
    INPUTS, PRICE, REGION, URL, USER,
};
use std::sync::Arc;

use wcol_engine::for_v2::program::{
    encode_coordinator_program, encode_finalize_program, encode_shard_export_program, AggExpr,
    AggKind, CoordinatorStep, ExportColumn, SortKey, SortTarget,
};
use wcol_engine::for_v2::rows::{RowBatchWcsEgress, RowBatchWcsIngress};
use wcol_engine::for_v2::spill::RUN_PART_BYTES;
use wcol_engine::for_v2::stream::{
    encode_frame, DictEntries, DictionaryValues, OwnedWcolBatch, FRAME_END,
};

/// The planner's group target, a reducer's and a merging finaliser's.
const TARGET: u64 = 16 << 20;

/// A merging finaliser of `INPUTS` producers.
fn program(query: Query) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: INPUTS as u32,
        input: FinaliseInput::Merge {
            spill_target: TARGET,
            partition: INPUTS as u32,
        },
        catalog: catalog(),
        group_by: query.group_by.to_vec(),
        aggregates: (query.aggregates)(),
        steps: Vec::new(),
    }
}

fn no_spill(_: &mut StreamPoolSession) {
    panic!("this finaliser's table holds its groups");
}

/// The rows of `p` over `inputs`, the scans' engine partials, `serve` serving its spill; or
/// its error.
fn v2_rows_of(
    p: &FinaliseProgram,
    inputs: &[Vec<u8>],
    serve: impl FnMut(&mut StreamPoolSession),
) -> Result<Vec<u8>, String> {
    let schema = schema(&p.group_by, &p.aggregates, &p.catalog).unwrap();
    let inputs = reframe(&schema, inputs);
    run_pool(&encode_finalise_program(p), &inputs, serve).map(|(rows, _)| rows)
}

/// A merging finaliser's rows for `query` over `inputs`, or its error.
fn v2_rows(query: Query, inputs: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    v2_rows_of(&program(query), inputs, no_spill)
}

/// The engine finaliser's rows over `inputs`.
fn engine_rows(inputs: &[Vec<u8>]) -> Vec<u8> {
    let engine = encode_finalize_program(inputs.len() as u32, &[]);
    let (rows, _) = run_pool(&engine, inputs, no_spill).unwrap();
    assert!(!rows.is_empty());
    rows
}

/// Both finalisers give the same rows for `query` over `inputs`.
fn assert_same_rows(query: Query, inputs: &[Vec<u8>]) {
    assert_eq!(v2_rows(query, inputs).unwrap(), engine_rows(inputs));
}

fn query(group_by: &'static [u32], aggregates: fn() -> Vec<AggExpr>) -> Query {
    Query {
        group_by,
        aggregates,
    }
}

#[test]
fn grouped_rows_equal_the_engines() {
    assert_same_rows(GROUPS, &scans(GROUPS, 3, 5000));
}

#[test]
fn rows_without_group_by_equal_the_engines() {
    let q = query(&[], crate::testutil::aggregates);
    assert_same_rows(q, &scans(q, 2, 5000));
}

#[test]
fn a_float_key_orders_as_the_engines() {
    let q = query(&[PRICE], || vec![agg(AggKind::CountStar, None)]);
    assert_same_rows(q, &scans(q, 2, 5000));
}

#[test]
fn count_distinct_pairs_fold_as_the_engines() {
    let grouped = query(&[REGION], || {
        vec![
            agg(AggKind::CountDistinct, Some(USER)),
            agg(AggKind::CountStar, None),
        ]
    });
    let ungrouped = query(&[], || vec![agg(AggKind::CountDistinct, Some(USER))]);
    for q in [grouped, ungrouped] {
        assert_same_rows(q, &scans(q, 2, 5000));
    }
}

#[test]
fn approx_distinct_estimates_as_the_engines() {
    let q = query(&[REGION], || {
        vec![
            agg(AggKind::ApproxDistinct, Some(USER)),
            agg(AggKind::Count, Some(PRICE)),
        ]
    });
    assert_same_rows(q, &scans(q, 3, 5000));
}

#[test]
fn no_rows_are_one_row_without_group_by_and_none_with_it() {
    for q in [query(&[], crate::testutil::aggregates), GROUPS] {
        let mut empty = OwnedWcolBatch::empty();
        empty.set_row_count(0).unwrap();
        let passed_none = vec![stream_of(q, std::iter::once(empty)); INPUTS];
        assert_same_rows(q, &passed_none);
        // The engine refuses producers that sent no partial at all; v2 gives the same rows.
        let mut frame = vec![0; 64];
        let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
        let (ended, absent) = (vec![frame[..n].to_vec(); INPUTS], vec![Vec::new(); INPUTS]);
        let rows = v2_rows(q, &passed_none).unwrap();
        assert_eq!(v2_rows(q, &ended).unwrap(), rows);
        assert_eq!(v2_rows(q, &absent).unwrap(), rows);
    }
}

/// A batch of `rows`: REGION 0..3 and USER `users(row)`, the rest NULL.
fn batch(rows: usize, users: impl Fn(usize) -> Option<i64> + Clone) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    let nulls = vec![0; rows];
    batch.push_utf8_column(URL, vec![0; rows + 1], Vec::new(), nulls.clone());
    batch.push_i64_column(
        REGION,
        (0..rows).map(|r| (r % 3) as i64).collect(),
        vec![1; rows],
    );
    let user = (0..rows).map(users);
    batch.push_i64_column(
        USER,
        user.clone().map(|u| u.unwrap_or(0)).collect(),
        user.map(|u| u8::from(u.is_some())).collect(),
    );
    batch.push_f64_column(PRICE, vec![0.0; rows], nulls);
    batch.set_row_count(rows).unwrap();
    batch
}

/// One batch of 300 rows per input for `q`.
fn batches_of(q: Query, users: fn(usize) -> Option<i64>) -> Vec<Vec<u8>> {
    (0..INPUTS)
        .map(|_| stream_of(q, std::iter::once(batch(300, users))))
        .collect()
}

fn edge_query(group_by: &'static [u32]) -> Query {
    query(group_by, || {
        vec![
            agg(AggKind::Sum, Some(USER)),
            agg(AggKind::Min, Some(PRICE)),
            agg(AggKind::Sum, Some(PRICE)),
            agg(AggKind::Avg, Some(PRICE)),
            agg(AggKind::Max, Some(USER)),
        ]
    })
}

#[test]
fn a_sum_past_i64_is_text_and_an_all_null_float_column_an_integer_one_as_the_engines() {
    // About 100 rows of 1e17 a group in each input: sums past i64 in every group.
    let q = edge_query(&[REGION]);
    assert_same_rows(q, &batches_of(q, |_| Some(100_000_000_000_000_000)));
    // Some groups' USER all NULL: those groups' SUM and MAX are NULL.
    assert_same_rows(q, &batches_of(q, |r| (r % 3 != 1).then_some(r as i64)));
}

#[test]
fn a_key_column_of_only_nulls_is_an_integer_one_as_the_engines() {
    // URL, a text key, is NULL in every row.
    let q = edge_query(&[URL, REGION]);
    assert_same_rows(q, &batches_of(q, |r| Some(r as i64)));
}

#[test]
fn a_finaliser_on_the_wrong_ports_is_refused() {
    let p = FinaliseProgram {
        producer_count: INPUTS as u32 + 1,
        ..program(GROUPS)
    };
    let error = run_pool(
        &encode_finalise_program(&p),
        &vec![Vec::new(); INPUTS],
        no_spill,
    );
    assert!(error.unwrap_err().contains("input ports"));
}

/// Both finalisers' output for `query` over `inputs`, then `steps`: the same bytes.
fn assert_same_tail(query: Query, steps: Vec<CoordinatorStep>, inputs: &[Vec<u8>]) -> Vec<u8> {
    let engine = encode_finalize_program(inputs.len() as u32, &steps);
    let (expected, _) = run_pool(&engine, inputs, no_spill).unwrap();
    let p = FinaliseProgram {
        steps,
        ..program(query)
    };
    assert_eq!(v2_rows_of(&p, inputs, no_spill).unwrap(), expected);
    expected
}

fn sort(column: u32, descending: bool) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        descending,
        nulls_first: false,
    }
}

#[test]
fn a_projection_sort_and_limit_equal_the_engines() {
    // GROUP BY URL, REGION: keys at 0 and 1, COUNT(*) at 2, MAX(PRICE) at 5.
    let inputs = scans(GROUPS, 3, 5000);
    let limits = [(3, Some(10)), (0, None), (0, Some(0)), (1 << 40, Some(5))];
    for (skip, fetch) in limits {
        let steps = vec![
            CoordinatorStep::Project(vec![1, 0, 2, 5]),
            CoordinatorStep::Sort(vec![sort(2, true), sort(0, false)]),
            CoordinatorStep::Limit { skip, fetch },
        ];
        assert_same_tail(GROUPS, steps, &inputs);
    }
}

/// GROUP BY REGION, COUNT(*) and SUM(PRICE), and the Parquet step writing all three.
fn parquet_query() -> (Query, CoordinatorStep) {
    let q = query(&[REGION], || {
        vec![
            agg(AggKind::CountStar, None),
            agg(AggKind::Sum, Some(PRICE)),
        ]
    });
    let column = |name: &str, physical| ExportColumn {
        name: name.into(),
        optional: true,
        physical,
        type_length: 0,
    };
    let parquet = CoordinatorStep::Parquet {
        target_row_group_rows: 2,
        columns: vec![column("RegionID", 2), column("c", 2), column("s", 5)],
    };
    (q, parquet)
}

#[test]
fn parquet_bytes_equal_the_engines_with_rows_and_without() {
    let (q, parquet) = parquet_query();
    let steps = vec![
        CoordinatorStep::Sort(vec![sort(1, true)]),
        CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(5),
        },
        parquet,
    ];
    let bytes = assert_same_tail(q, steps.clone(), &scans(q, 2, 5000));
    assert_eq!(&bytes[..4], b"PAR1");
    let mut empty = OwnedWcolBatch::empty();
    empty.set_row_count(0).unwrap();
    let passed_none = vec![stream_of(q, std::iter::once(empty)); INPUTS];
    assert_same_tail(q, steps, &passed_none);
}

#[test]
fn a_streamed_shard_export_equals_the_engines() {
    // One reducer's final groups: each USER once, a batch of 300 per frame.
    let q = query(&[USER], || {
        vec![
            agg(AggKind::CountStar, None),
            agg(AggKind::Sum, Some(REGION)),
        ]
    });
    let column = |name: &str| ExportColumn {
        name: name.into(),
        optional: true,
        physical: 2,
        type_length: 0,
    };
    let parquet = CoordinatorStep::Parquet {
        target_row_group_rows: 64,
        columns: vec![column("UserID"), column("c"), column("s")],
    };
    let batches = (0..3).map(|b| batch(300, move |r| Some((b * 300 + r) as i64)));
    let input = vec![stream_of(q, batches)];
    let steps = vec![CoordinatorStep::Project(vec![0, 1, 2]), parquet];
    let (expected, _) = run_pool(&encode_shard_export_program(&steps), &input, no_spill).unwrap();
    let p = FinaliseProgram {
        steps,
        ..stream_program(q)
    };
    assert_eq!(v2_rows_of(&p, &input, no_spill).unwrap(), expected);
}

#[test]
fn a_streamed_finaliser_that_sorts_or_limits_is_refused() {
    let steps = [
        CoordinatorStep::Sort(vec![sort(0, false)]),
        CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(1),
        },
    ];
    for step in steps {
        let p = FinaliseProgram {
            steps: vec![step],
            ..stream_program(GROUPS)
        };
        let error = v2_rows_of(&p, &[Vec::new()], no_spill).unwrap_err();
        assert!(error.contains("StreamSortsOrLimits"), "{error}");
    }
}

/// GROUP BY (USER, REGION) over scans far apart, near-unique groups, and a merging finaliser
/// whose target is a small part of them.
fn past_the_table() -> (FinaliseProgram, Vec<Vec<u8>>) {
    let q = query(&[USER, REGION], || vec![agg(AggKind::CountStar, None)]);
    let p = FinaliseProgram {
        input: FinaliseInput::Merge {
            spill_target: 1 << 20,
            partition: INPUTS as u32,
        },
        ..program(q)
    };
    (
        p,
        (0..INPUTS).map(|i| scan(q, 100 * i, 20, 1 << 30)).collect(),
    )
}

#[test]
fn a_merge_past_its_table_spills_natively_and_matches_the_engine() {
    let (p, inputs) = past_the_table();
    let mut host = SpillHost::default();
    let rows = v2_rows_of(&p, &inputs, |s| host.serve(s)).unwrap();
    assert!(!host.puts.is_empty() && host.reads > 0, "it spilled");
    let session = format!("wcol-spill/{:016x}/", INPUTS + 1);
    assert!(
        host.runs.keys().all(|k| k.starts_with(&session)),
        "its partition's runs"
    );
    assert_eq!(rows, engine_rows(&inputs));
}

#[test]
fn a_host_that_refuses_spill_fails_the_merge() {
    let (p, inputs) = past_the_table();
    let error = v2_rows_of(&p, &inputs, |s| s.complete_spill(false).unwrap());
    let error = error.unwrap_err();
    // The reducer's typed I/O error: the spill's first operation, refused.
    assert!(error.contains("Io(Op("), "{error}");
}

/// A streaming finaliser: one producer, a reducer's final groups.
fn stream_program(query: Query) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream,
        ..program(query)
    }
}

/// Each row of `bytes`, row frames of integer columns, their dictionaries expanded, in order.
fn rows_in_order(bytes: &[u8]) -> Vec<Vec<Option<i64>>> {
    let mut ingress = RowBatchWcsIngress::new();
    assert_eq!(ingress.feed(bytes).unwrap(), bytes.len());
    ingress.finish_feed().unwrap();
    let mut rows = Vec::new();
    for mut batch in ingress.take_batches() {
        batch.expand_dicts(&[REGION, USER]).unwrap();
        let columns = batch.export_i64_columns().unwrap();
        for r in 0..batch.row_count() {
            let cell = |(_, values, nulls): &(u32, Vec<i64>, Vec<u8>)| {
                (nulls.get(r) != Some(&0)).then_some(values[r])
            };
            rows.push(columns.iter().map(cell).collect());
        }
    }
    rows
}

/// [`rows_in_order`], sorted: rows as a multiset.
fn sorted_rows(bytes: &[u8]) -> Vec<Vec<Option<i64>>> {
    let mut rows = rows_in_order(bytes);
    rows.sort_unstable();
    rows
}

#[test]
fn a_stream_far_larger_than_any_table_matches_the_engine() {
    let q = query(&[USER], || {
        vec![
            agg(AggKind::CountStar, None),
            agg(AggKind::Min, Some(USER)),
            agg(AggKind::Sum, Some(REGION)),
        ]
    });
    // Every group once, as a reducer's output holds it.
    let batches = (0..STREAM_BATCHES).map(|b| {
        batch(BATCH_ROWS, move |r| {
            Some(((b * BATCH_ROWS + r) * 7) as i64 - 1_000_000)
        })
    });
    let input = vec![stream_of(q, batches)];
    let p = stream_program(q);
    let schema = schema(&p.group_by, &p.aggregates, &p.catalog).unwrap();
    // More frames than the planned target, the most a merge's table holds.
    let bytes = reframe(&schema, &input)[0].len();
    assert!(bytes > TARGET as usize, "{bytes} bytes");
    let rows = v2_rows_of(&p, &input, no_spill).unwrap();
    let expected = engine_rows(&input);
    assert_eq!(sorted_rows(&rows).len(), STREAM_BATCHES * BATCH_ROWS);
    assert_eq!(sorted_rows(&rows), sorted_rows(&expected));
}

const STREAM_BATCHES: usize = 400;

#[test]
fn a_stream_of_no_groups_is_the_end_alone() {
    let mut empty = OwnedWcolBatch::empty();
    empty.set_row_count(0).unwrap();
    let passed_none = vec![stream_of(GROUPS, std::iter::once(empty))];
    let p = stream_program(GROUPS);
    let rows = v2_rows_of(&p, &passed_none, no_spill).unwrap();
    assert_eq!(rows, engine_rows(&passed_none));
    assert_eq!(v2_rows_of(&p, &[Vec::new()], no_spill).unwrap(), rows);
}

#[test]
fn a_stream_of_count_distinct_pairs_is_refused() {
    let q = query(&[REGION], || vec![agg(AggKind::CountDistinct, Some(USER))]);
    let error = v2_rows_of(&stream_program(q), &[Vec::new()], no_spill).unwrap_err();
    assert!(error.contains("StreamOfPairs"), "{error}");
}

#[test]
fn a_finalisers_floor_is_its_input_and_its_slots() {
    for q in [
        GROUPS,
        query(&[REGION], || vec![agg(AggKind::ApproxDistinct, Some(USER))]),
    ] {
        let slots = Slots::for_ports(INPUTS, 1);
        let p = program(q);
        let c = config(&p, TARGET, 1).unwrap();
        let reducer = Reducer::bytes_for(&c).unwrap();
        let floor = task_bytes(&p, 1, slots).unwrap();
        let pool = INPUTS * slots.input + slots.output;
        assert_eq!(floor, reducer + RUN_PART_BYTES + pool);
        assert!(Reducer::new(c).is_ok());
        let slots = Slots::for_ports(1, 1);
        let floor = task_bytes(&stream_program(q), 1, slots).unwrap();
        assert_eq!(floor, MAX_FRAME + slots.input + slots.output);
    }
}

/// `batches` as a scan's row output sends them.
fn row_stream(batches: impl IntoIterator<Item = OwnedWcolBatch>) -> Vec<u8> {
    let mut egress = RowBatchWcsEgress::new();
    for batch in batches {
        egress.push_batch(batch).unwrap();
    }
    egress.push_end().unwrap();
    egress.drain_to_vec().unwrap()
}

/// Three batches of 300 rows, USER `user(batch, row)`.
fn row_batches(user: fn(usize, usize) -> i64) -> Vec<u8> {
    row_stream((0..3).map(move |b| batch(300, move |r| Some(user(b, r)))))
}

/// A row finaliser of `producers` streams.
fn rows_program(producers: usize, steps: Vec<CoordinatorStep>) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: producers as u32,
        input: FinaliseInput::Rows,
        catalog: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        steps,
    }
}

/// The v2 row finaliser's output over `inputs`, then `steps`, and the engine coordinator's.
fn row_tails(steps: Vec<CoordinatorStep>, inputs: &[Vec<u8>]) -> (Vec<u8>, Vec<u8>) {
    let engine = encode_coordinator_program(inputs.len() as u32, &steps);
    let (expected, _) = run_pool(&engine, inputs, no_spill).unwrap();
    let v2 = encode_finalise_program(&rows_program(inputs.len(), steps));
    let (rows, _) = run_pool(&v2, inputs, no_spill).unwrap();
    (rows, expected)
}

#[test]
fn rows_sort_limit_and_project_across_producers_as_the_engines() {
    // Each producer's USERs are its own, so the sort is total.
    let inputs: Vec<_> = (0..INPUTS as i64)
        .map(|p| {
            row_stream((0..3).map(move |b| batch(300, move |r| Some((b * 300 + r) as i64 * 4 + p))))
        })
        .collect();
    let limits = [(3, Some(10)), (0, None), (0, Some(0)), (1 << 40, Some(5))];
    for (skip, fetch) in limits {
        let steps = vec![
            CoordinatorStep::Sort(vec![sort(USER, true)]),
            CoordinatorStep::Limit { skip, fetch },
            CoordinatorStep::Project(vec![REGION, USER]),
        ];
        let (rows, expected) = row_tails(steps, &inputs);
        assert_eq!(rows_in_order(&rows), rows_in_order(&expected));
    }
    let steps = vec![CoordinatorStep::Sort(vec![sort(USER, true)])];
    let steps = [steps, vec![CoordinatorStep::Project(vec![REGION, USER])]].concat();
    let (rows, _) = row_tails(steps, &inputs);
    let users: Vec<_> = rows_in_order(&rows).iter().map(|row| row[1]).collect();
    let all = 3 * 300 * INPUTS as i64;
    assert_eq!(users, (0..all).rev().map(Some).collect::<Vec<_>>());
}

#[test]
fn a_limit_counts_its_rows_across_batches_as_the_engines() {
    let input = vec![row_batches(|b, r| (b * 300 + r) as i64)];
    for (skip, fetch) in [
        (250, Some(400)),
        (0, Some(0)),
        (299, None),
        (1 << 40, Some(5)),
    ] {
        let steps = vec![
            CoordinatorStep::Limit { skip, fetch },
            CoordinatorStep::Project(vec![REGION, USER]),
        ];
        let (rows, expected) = row_tails(steps, &input);
        assert_eq!(rows_in_order(&rows), rows_in_order(&expected));
        if (skip, fetch) == (250, Some(400)) {
            let users: Vec<_> = rows_in_order(&rows).iter().map(|row| row[1]).collect();
            assert_eq!(users, (250..650).map(Some).collect::<Vec<_>>());
        }
    }
}

/// A batch of `rows` whose USER is an integer dictionary column of `entries` in scope 0.
fn dictionary_batch(rows: usize, entries: Vec<i64>) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    let n = entries.len() as u32;
    let dictionary = DictionaryValues {
        scope: 0,
        column: USER,
        entries: DictEntries::Int(Arc::new(entries)),
    };
    let ids = (0..rows as u32).map(|r| r % n).collect();
    batch.push_dict_id_column(USER, ids, vec![1; rows], dictionary);
    batch.set_row_count(rows).unwrap();
    batch
}

#[test]
fn each_producers_dictionaries_stay_its_own() {
    // Both producers send scope 0's dictionary, with different entries.
    let inputs = vec![
        row_stream([dictionary_batch(300, vec![1, 2, 3])]),
        row_stream([dictionary_batch(300, vec![10, 20, 30])]),
    ];
    let mut want: Vec<_> = (0..300)
        .flat_map(|r| [[1, 2, 3][r % 3], [10, 20, 30][r % 3]])
        .map(|user| vec![Some(user)])
        .collect();
    want.sort_unstable();
    let (rows, expected) = row_tails(Vec::new(), &inputs);
    assert_eq!(sorted_rows(&rows), want);
    assert_eq!(sorted_rows(&expected), want);
}

#[test]
fn row_parquet_bytes_equal_the_engines() {
    let input = vec![row_batches(|b, r| (b * 300 + r) as i64)];
    let column = |name: &str| ExportColumn {
        name: name.into(),
        optional: true,
        physical: 2,
        type_length: 0,
    };
    let parquet = CoordinatorStep::Parquet {
        target_row_group_rows: 128,
        columns: vec![column("RegionID"), column("UserID")],
    };
    let steps = vec![CoordinatorStep::Project(vec![REGION, USER]), parquet];
    let (rows, expected) = row_tails(steps, &input);
    assert_eq!(&rows[..4], b"PAR1");
    assert_eq!(rows, expected);
}

#[test]
fn a_producer_that_sends_nothing_has_ended_and_one_cut_off_fails() {
    let whole = row_batches(|b, r| (b * 300 + r) as i64);
    let project = vec![CoordinatorStep::Project(vec![REGION, USER])];
    let (rows, expected) = row_tails(project, &[whole.clone(), Vec::new()]);
    assert_eq!(sorted_rows(&rows).len(), 900);
    assert_eq!(sorted_rows(&rows), sorted_rows(&expected));
    // Without its end frame, a header alone.
    let cut = whole[..whole.len() - 32].to_vec();
    let v2 = encode_finalise_program(&rows_program(1, Vec::new()));
    let error = run_pool(&v2, &[cut], no_spill).unwrap_err();
    assert!(error.contains("without their end"), "{error}");
}

#[test]
fn a_row_finalisers_floor_is_a_frame_and_a_slot_a_producer() {
    let slots = Slots::for_ports(INPUTS, 1);
    let floor = task_bytes(&rows_program(INPUTS, Vec::new()), 1, slots).unwrap();
    assert_eq!(floor, INPUTS * (MAX_FRAME + slots.input) + slots.output);
}
