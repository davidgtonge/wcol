//! The finaliser in the stream pool, driven as the TypeScript host drives it. A merge's row
//! frames and every Parquet file are checked byte for byte against outputs recorded from the
//! old engine's finaliser (`testutil::assert_golden`); row inputs against rows worked out here.

use super::Scopes;
use wcol_aggregate::frame::Origin;
use wcol_aggregate::Reducer;

use super::{config, task_bytes, Merge};
use crate::stream_pool::{StreamPoolSession, STEP_PROGRESS, STEP_SPILL_EXEC};
use crate::tasks::finalise::tail::Tail;
use crate::tasks::finalise::values::{self, FinalValues, GroupOrder};
use crate::tasks::finalise::{
    encode_finalise_program, FinaliseInput, FinaliseProgram, Groups, MergeInput, RowsInput,
    SortRoom,
};
use crate::tasks::reduce::program::SpillTarget;
use crate::tasks::reduce::{frames, schema};
use crate::tasks::row_sink::SINK_BYTES;
use crate::testutil::wcs_frames;
use crate::testutil::{
    assert_golden, catalog, drive_pool_growing, drive_pool_watched, open_pool, run_pool, scan,
    scans, stream_of, Query, SpillHost, BATCH_ROWS, GROUPS, INPUTS, OUTPUT_SLOT_BYTES, PRICE,
    REGION, SLOT_BYTES, URL, USER,
};
use crate::transport::port_budget::Slots;
use wcol_aggregate::stream::{FrameKind, HEADER_BYTES};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError};

use crate::kernels::sort::SORT_ROW_BYTES;
use crate::program::types::{
    AggExpr, AggKind, Apply, Frame, GroupValue, KeyOrder, Operand, Pick, Rank, SortKey, SortTarget,
    ValueOp, Window, WindowAggregate, WindowFunction,
};
use crate::tasks::finalise::coordinator::{
    CoordinatorStep, ExportColumn, ExportFormat, FinaliseSink, TailProgram,
};
use crate::transport::spill::{
    Grant, GrowPlan, HostAnswer, HostOp, Room, RunParts, RUN_PART_BYTES,
};
use wcol_data::wcs::{encode_frame, FRAME_END};
use wcol_data::{utf8_span, DictEntries, IntValues, OwnedColumn, OwnedWcolBatch, WcolColumn};
use wcol_data::{RowBatchWcsEgress, RowBatchWcsIngress, DECODED_PER_FRAME_BYTE};
use wcol_predicate::CmpOp;

/// Workers' runs, in R2's equal parts.
const R2: RunParts = RunParts::Equal(RUN_PART_BYTES);
/// The planner's group target, a reducer's and a merging finaliser's.
const TARGET: u64 = 16 << 20;

/// The tail of `steps` over rows, into row frames.
fn open_tail(steps: &[&CoordinatorStep]) -> Result<Tail, super::FinaliseError> {
    open_rows_tail(steps, SLOT_BYTES as usize)
}

/// [`open_tail`], its frames each at most `slot_bytes`.
fn open_rows_tail(
    steps: &[&CoordinatorStep],
    slot_bytes: usize,
) -> Result<Tail, super::FinaliseError> {
    let rows = FinaliseInput::Rows(RowsInput::PLAIN);
    Tail::open(&rows, steps, &FinaliseSink::Rows, slot_bytes)
}

/// Write what `tail`'s sink holds to `out`.
fn drain(tail: &mut Tail, out: &mut Vec<u8>) {
    while tail.sink.pending_port().is_some() {
        let mut slot = vec![0; SLOT_BYTES as usize];
        let n = tail.sink.write(0, &mut slot).unwrap();
        assert!(n > 0, "a frame fits a slot");
        out.extend_from_slice(&slot[..n]);
    }
}

/// A merging finaliser of `INPUTS` producers.
fn program(query: Query) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: INPUTS as u32,
        input: FinaliseInput::Merge(MergeInput {
            groups: groups(query),
            spill_target: SpillTarget::Bytes(TARGET),
            partition: INPUTS as u32,
            having: None,
            sort_room: SortRoom::Whole,
        }),
        tail: TailProgram::default(),
    }
}

fn groups(query: Query) -> Groups {
    Groups {
        catalog: catalog(),
        group_by: query.group_by.to_vec(),
        aggregates: (query.aggregates)(),
        computed: Vec::new(),
        keep: None,
    }
}

fn no_spill(_: &mut StreamPoolSession) {
    panic!("this finaliser's table holds its groups");
}

/// The rows of `p` over `inputs`, the scans' streams, `serve` serving its spill; or its error.
fn v2_rows_of(
    p: &FinaliseProgram,
    inputs: &[Vec<u8>],
    serve: impl FnMut(&mut StreamPoolSession),
) -> Result<Vec<u8>, WcolError> {
    run_pool(&encode_finalise_program(p), inputs, serve).map(|(rows, _)| rows)
}

/// A merging finaliser's rows for `query` over `inputs`, or its error.
fn v2_rows(query: Query, inputs: &[Vec<u8>]) -> Result<Vec<u8>, WcolError> {
    v2_rows_of(&program(query), inputs, no_spill)
}

/// A merging finaliser of `query` whose rows are in group-key order: sorted by the keys,
/// ascending with NULL first, as the recorded rows are. With no sort and no limit it streams.
fn in_key_order(query: Query) -> FinaliseProgram {
    let keys = (0..query.group_by.len() as u32).map(|column| SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder {
            descending: false,
            nulls_first: true,
        },
    });
    let keys: Vec<_> = keys.collect();
    let steps = match keys.is_empty() {
        true => Vec::new(),
        false => vec![CoordinatorStep::Sort(keys)],
    };
    FinaliseProgram {
        tail: TailProgram::rows(steps),
        ..program(query)
    }
}

/// A merging finaliser's rows for `query` over `inputs`, in group-key order, are those recorded
/// as `name`; streamed, with no steps, they are the same rows in the frames' order.
fn assert_rows(name: &str, query: Query, inputs: &[Vec<u8>]) {
    let rows = v2_rows_of(&in_key_order(query), inputs, no_spill).unwrap();
    assert!(!rows.is_empty());
    assert_golden(name, &rows);
    let streamed = v2_rows(query, inputs).unwrap();
    assert_eq!(sorted_cells(&streamed), sorted_cells(&rows), "{name}");
}

fn query(group_by: &'static [u32], aggregates: fn() -> Vec<AggExpr>) -> Query {
    Query {
        group_by,
        aggregates,
    }
}

#[test]
fn grouped_rows_equal_their_golden() {
    assert_rows("finalise_grouped", GROUPS, &scans(GROUPS, 3, 5000));
}

#[test]
fn rows_without_group_by_equal_their_golden() {
    let q = query(&[], crate::testutil::aggregates);
    assert_rows("finalise_ungrouped", q, &scans(q, 2, 5000));
}

#[test]
fn a_float_key_orders_as_its_golden() {
    let q = query(&[PRICE], || vec![AggExpr::CountStar]);
    assert_rows("finalise_float_key", q, &scans(q, 2, 5000));
}

#[test]
fn count_distinct_pairs_fold_as_their_goldens() {
    let grouped = query(&[REGION], || {
        vec![
            AggExpr::of(AggKind::CountDistinct, USER),
            AggExpr::CountStar,
        ]
    });
    let ungrouped = query(&[], || vec![AggExpr::of(AggKind::CountDistinct, USER)]);
    for (name, q) in [("grouped", grouped), ("ungrouped", ungrouped)] {
        assert_rows(&format!("finalise_distinct_{name}"), q, &scans(q, 2, 5000));
    }
}

#[test]
fn approx_distinct_estimates_as_its_golden() {
    let q = query(&[REGION], || {
        vec![
            AggExpr::of(AggKind::ApproxDistinct, USER),
            AggExpr::of(AggKind::Count, PRICE),
        ]
    });
    assert_rows("finalise_approx_distinct", q, &scans(q, 3, 5000));
}

#[test]
fn no_rows_are_one_row_without_group_by_and_none_with_it() {
    let ungrouped = query(&[], crate::testutil::aggregates);
    for (name, q) in [("ungrouped", ungrouped), ("grouped", GROUPS)] {
        let columns = Vec::new();
        let empty = OwnedWcolBatch::of_columns(columns).unwrap();
        let passed_none = vec![stream_of(q, std::iter::once(empty)); INPUTS];
        assert_rows(&format!("finalise_no_rows_{name}"), q, &passed_none);
        // A producer that sent no partial at all gives the same rows.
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
    let mut columns = Vec::new();
    let present = vec![0; rows];
    columns.push(OwnedColumn::utf8(
        URL,
        vec![0; rows + 1],
        Vec::new(),
        present.clone(),
    ));
    columns.push(OwnedColumn::i64(
        REGION,
        (0..rows).map(|r| (r % 3) as i64).collect(),
        vec![1; rows],
    ));
    let user = (0..rows).map(users);
    columns.push(OwnedColumn::i64(
        USER,
        user.clone().map(|u| u.unwrap_or(0)).collect(),
        user.map(|u| u8::from(u.is_some())).collect(),
    ));
    columns.push(OwnedColumn::f64(PRICE, vec![0.0; rows], present));
    OwnedWcolBatch::of_columns(columns).unwrap()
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
            AggExpr::of(AggKind::Sum, USER),
            AggExpr::of(AggKind::Min, PRICE),
            AggExpr::of(AggKind::Sum, PRICE),
            AggExpr::of(AggKind::Avg, PRICE),
            AggExpr::of(AggKind::Max, USER),
        ]
    })
}

#[test]
fn a_sum_past_i64_is_text_and_an_all_null_float_column_an_integer_one() {
    // About 100 rows of 1e17 a group in each input: sums past i64 in every group.
    let q = edge_query(&[REGION]);
    let past_i64 = batches_of(q, |_| Some(100_000_000_000_000_000));
    assert_rows("finalise_sum_past_i64", q, &past_i64);
    // Some groups' USER all NULL: those groups' SUM and MAX are NULL.
    let null_users = batches_of(q, |r| (r % 3 != 1).then_some(r as i64));
    assert_rows("finalise_null_users", q, &null_users);
}

#[test]
fn a_key_column_of_only_nulls_is_an_integer_one() {
    // URL, a text key, is NULL in every row.
    let q = edge_query(&[URL, REGION]);
    assert_rows("finalise_null_key", q, &batches_of(q, |r| Some(r as i64)));
}

#[test]
fn a_streamed_export_keeps_the_schema_types_of_columns_of_nulls() {
    // URL and PRICE are NULL in every row. A streamed take sees one frame's groups, so its
    // columns of NULLs keep the schema's types, which the Parquet columns take.
    let q = edge_query(&[URL, REGION]);
    let column = |name: &str, physical| ExportColumn {
        name: name.into(),
        optional: true,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    let parquet = FinaliseSink::Parquet {
        format: ExportFormat::plain(64),
        columns: vec![
            column("URL", PhysicalType::ByteArray),
            column("RegionID", PhysicalType::Int64),
            column("m", PhysicalType::Double),
        ],
    };
    let p = FinaliseProgram {
        tail: TailProgram {
            steps: vec![CoordinatorStep::Project(vec![0, 1, 3])],
            sink: parquet,
        },
        ..program(q)
    };
    let bytes = v2_rows_of(&p, &batches_of(q, |r| Some(r as i64)), no_spill).unwrap();
    assert_eq!(&bytes[..4], b"PAR1");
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
    assert!(error.unwrap_err().as_str().contains("input ports"));
}

/// A merging finaliser's output for `query` over `inputs`, then `tail`: the bytes recorded as
/// `name`.
fn assert_tail(name: &str, query: Query, tail: TailProgram, inputs: &[Vec<u8>]) -> Vec<u8> {
    let p = FinaliseProgram {
        tail,
        ..program(query)
    };
    let bytes = v2_rows_of(&p, inputs, no_spill).unwrap();
    assert_golden(name, &bytes);
    bytes
}

fn sort(column: u32, descending: bool) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder {
            descending,
            nulls_first: false,
        },
    }
}

#[test]
fn a_projection_sort_and_limit_equal_their_golden() {
    // GROUP BY URL, REGION: keys at 0 and 1, COUNT(*) at 2, MAX(PRICE) at 5.
    let inputs = scans(GROUPS, 3, 5000);
    let limits = [(3, Some(10)), (0, None), (0, Some(0)), (1 << 40, Some(5))];
    for (i, (skip, fetch)) in limits.into_iter().enumerate() {
        let steps = vec![
            CoordinatorStep::Project(vec![1, 0, 2, 5]),
            CoordinatorStep::Sort(vec![sort(2, true), sort(0, false)]),
            CoordinatorStep::Limit { skip, fetch },
        ];
        let tail = TailProgram::rows(steps);
        assert_tail(&format!("finalise_tail_{i}"), GROUPS, tail, &inputs);
    }
}

/// Each row of `bytes`, row frames without dictionaries, as its cells: each one's
/// column, type and value or NULL.
fn cells(bytes: &[u8]) -> Vec<Vec<String>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(bytes).unwrap();
    ingress.finish_feed().unwrap();
    let mut rows = Vec::new();
    for batch in ingress.take_batches() {
        let mut view = Vec::new();
        let view = batch.view_with(&mut view);
        for r in 0..view.row_count {
            rows.push(view.columns.iter().map(|column| cell(column, r)).collect());
        }
    }
    rows
}

/// [`cells`], sorted, with a NULL's type dropped: rows as a multiset, as a streamed take, which
/// keeps the schema's type for a column of NULLs, and a take of every group both print them.
fn sorted_cells(bytes: &[u8]) -> Vec<Vec<String>> {
    let mut rows = cells(bytes);
    for cell in rows.iter_mut().flatten() {
        if let Some(column) = cell.strip_suffix(" NULL") {
            let id = column.split(' ').next().unwrap_or_default();
            *cell = format!("{id} NULL");
        }
    }
    rows.sort_unstable();
    rows
}

fn cell(column: &WcolColumn<'_>, r: usize) -> String {
    let (id, kind, value) = match *column {
        WcolColumn::I64 {
            column,
            values,
            present,
        } => (
            column,
            "i64",
            (present[r] != 0).then(|| values.get(r).to_string()),
        ),
        WcolColumn::F64 {
            column,
            values,
            present,
        } => (
            column,
            "f64",
            (present[r] != 0).then(|| values.get(r).to_string()),
        ),
        WcolColumn::Utf8 {
            column,
            offsets,
            lengths,
            bytes,
            present,
        } => {
            let text = utf8_span(offsets, lengths, bytes, r);
            let value = (present[r] != 0).then(|| String::from_utf8_lossy(text).into_owned());
            (column, "text", value)
        }
        WcolColumn::DictId { .. } => panic!("final values have no dictionaries"),
    };
    format!("{id} {kind} {}", value.as_deref().unwrap_or("NULL"))
}

/// A merge's rows for `query` over `inputs`, then `steps`, are those every group in group-key
/// order then the same steps give: what a merge gave when its tail sorted and limited them.
/// `sums` are its columns of integer sums, which a tail over rows takes its plan's word for.
fn assert_steps_as_over_every_group(
    query: Query,
    inputs: &[Vec<u8>],
    steps: Vec<CoordinatorStep>,
    sums: &[u32],
) {
    let every = v2_rows_of(&in_key_order(query), inputs, no_spill).unwrap();
    let rows = RowsInput::Sent {
        sums: sums.to_vec(),
    };
    let expected = cells(&row_output(
        rows,
        TailProgram::rows(steps.clone()),
        &[every],
    ));
    let p = FinaliseProgram {
        tail: TailProgram::rows(steps.clone()),
        ..program(query)
    };
    let rows = cells(&v2_rows_of(&p, inputs, no_spill).unwrap());
    assert_eq!(rows, expected, "{steps:?}");
}

#[test]
fn a_limit_over_many_groups_keeps_the_rows_a_sort_of_every_group_would() {
    // About 17,000 groups, so the final values drop groups several times. COUNT(*) at 2 ties
    // across most groups; SUM(PRICE) at 3 and the keys hold NULLs.
    let inputs = scans(GROUPS, 3, 20_000);
    let key = |column, descending, nulls_first| SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder {
            descending,
            nulls_first,
        },
    };
    let sorts = [
        vec![key(2, true, false)],
        vec![key(3, false, true), key(1, true, false)],
        vec![key(0, true, false)],
        vec![key(5, false, false), key(2, true, true)],
    ];
    let limits = [
        (0, Some(10)),
        (5, Some(5000)),
        (9000, Some(3)),
        (0, Some(0)),
    ];
    for sort in sorts {
        for (skip, fetch) in limits {
            let limit = CoordinatorStep::Limit { skip, fetch };
            let steps = vec![CoordinatorStep::Sort(sort.clone()), limit];
            assert_steps_as_over_every_group(GROUPS, &inputs, steps, &[]);
        }
    }
    let project = CoordinatorStep::Project(vec![4, 0, 2]);
    let (sort, limit) = (
        CoordinatorStep::Sort(vec![key(2, true, false)]),
        CoordinatorStep::Limit {
            skip: 2,
            fetch: Some(12),
        },
    );
    let steps = vec![project.clone(), sort.clone(), limit.clone()];
    assert_steps_as_over_every_group(GROUPS, &inputs, steps, &[]);
    // A sort the merge does not take would reach the tail, which reads a sum past i64 as text.
    for steps in [
        vec![sort.clone(), sort.clone(), limit.clone()],
        vec![limit, sort],
    ] {
        let p = FinaliseProgram {
            tail: TailProgram::rows(steps),
            ..program(GROUPS)
        };
        let error = v2_rows_of(&p, &inputs, no_spill).err().unwrap();
        let said = "finaliser: a merge sorts once, before any limit";
        assert_eq!((error.class(), error.as_str()), (ErrorClass::Bug, said));
    }
    for (skip, fetch) in [
        (2, Some(12)),
        (9000, Some(3)),
        (5, Some(5000)),
        (0, Some(0)),
        (3, None),
    ] {
        assert_limit_keeps_any_groups(GROUPS, &inputs, skip, fetch, Vec::new());
    }
    assert_limit_keeps_any_groups(GROUPS, &inputs, 2, Some(12), vec![project]);
}

/// A limit with no sort before it streams: its rows are `fetch` of the groups past `skip`,
/// whichever land first (a LIMIT without ORDER BY may return any rows), each as every group's
/// rows have it, then `rest`.
fn assert_limit_keeps_any_groups(
    query: Query,
    inputs: &[Vec<u8>],
    skip: u64,
    fetch: Option<u64>,
    rest: Vec<CoordinatorStep>,
) {
    let every = v2_rows_of(&in_key_order(query), inputs, no_spill).unwrap();
    let groups = cells(&every).len();
    let all = cells(&row_tail(rest.clone(), &[every]));
    let mut steps = vec![CoordinatorStep::Limit { skip, fetch }];
    steps.extend(rest.iter().cloned());
    let p = FinaliseProgram {
        tail: TailProgram::rows(steps.clone()),
        ..program(query)
    };
    let rows = cells(&v2_rows_of(&p, inputs, no_spill).unwrap());
    let past_skip = groups.saturating_sub(skip as usize);
    let want = fetch.map_or(past_skip, |fetch| past_skip.min(fetch as usize));
    assert_eq!(rows.len(), want, "{steps:?}");
    assert!(rows.iter().all(|row| all.contains(row)), "{steps:?}");
    if rest.is_empty() {
        let mut distinct = rows.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), rows.len(), "each group once: {steps:?}");
    }
}

#[test]
fn a_dropped_group_still_types_the_columns() {
    // GROUP BY REGION: region 0's SUM(USER) outgrows i64 and only its PRICE is not NULL. The
    // limit keeps the smallest sum, so SUM(USER) is still text and the PRICE aggregates
    // floats, as when every group was kept.
    let q = edge_query(&[REGION]);
    let lopsided = |rows: usize| {
        let mut columns = Vec::new();
        let first = |r: usize| r.is_multiple_of(3);
        columns.push(OwnedColumn::utf8(
            URL,
            vec![0; rows + 1],
            Vec::new(),
            vec![0; rows],
        ));
        let regions = (0..rows).map(|r| (r % 3) as i64).collect();
        columns.push(OwnedColumn::i64(REGION, regions, vec![1; rows]));
        let users = (0..rows).map(|r| if first(r) { 1 << 60 } else { r as i64 });
        columns.push(OwnedColumn::i64(USER, users.collect(), vec![1; rows]));
        let present = (0..rows).map(|r| u8::from(first(r))).collect();
        columns.push(OwnedColumn::f64(PRICE, vec![1.5; rows], present));
        OwnedWcolBatch::of_columns(columns).unwrap()
    };
    let inputs: Vec<_> = (0..INPUTS)
        .map(|_| stream_of(q, std::iter::once(lopsided(300))))
        .collect();
    let steps = vec![
        CoordinatorStep::Sort(vec![sort(1, false)]),
        CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(1),
        },
    ];
    let p = FinaliseProgram {
        tail: TailProgram::rows(steps.clone()),
        ..program(q)
    };
    let rows = cells(&v2_rows_of(&p, &inputs, no_spill).unwrap());
    assert_eq!(rows.len(), 1);
    assert!(rows[0][1].starts_with("1 text"), "{rows:?}");
    assert!(rows[0][2].starts_with("2 f64 NULL"), "{rows:?}");
    assert_steps_as_over_every_group(q, &inputs, steps, &[1]);
}

#[test]
fn a_group_dropped_as_it_lands_still_types_the_columns() {
    // GROUP BY REGION, the smallest SUM(USER) kept. 600 groups land first, so the limit drops
    // all but the best; the last group lands behind it and is dropped as it lands. Only that
    // group's SUM(USER) outgrows i64 and only its PRICE is not NULL: SUM(USER) is still text
    // and the PRICE aggregates floats.
    let q = edge_query(&[REGION]);
    let batch = |regions: Vec<i64>, user: i64, price: u8| {
        let rows = regions.len();
        OwnedWcolBatch::of_columns(vec![
            OwnedColumn::utf8(URL, vec![0; rows + 1], Vec::new(), vec![0; rows]),
            OwnedColumn::i64(REGION, regions, vec![1; rows]),
            OwnedColumn::i64(USER, vec![user; rows], vec![1; rows]),
            OwnedColumn::f64(PRICE, vec![1.5; rows], vec![price; rows]),
        ])
        .unwrap()
    };
    let streams = [
        stream_of(q, std::iter::once(batch((1..=600).collect(), 1, 0))),
        stream_of(q, std::iter::once(batch(vec![0; 10], 1 << 60, 1))),
    ];
    let steps = [
        CoordinatorStep::Sort(vec![sort(1, false)]),
        CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(1),
        },
    ];
    let schema = schema(q.group_by, &(q.aggregates)(), &catalog()).unwrap();
    let (order, _) = GroupOrder::split(&steps).unwrap();
    let mut values = FinalValues::new(schema, Vec::new(), order).unwrap();
    for stream in &streams {
        for (kind, payload) in wcs_frames(stream) {
            if kind == FrameKind::Partial {
                values.push(payload, Origin::Outside).unwrap();
            }
        }
    }
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(values.take().unwrap()).unwrap();
    egress.push_end().unwrap();
    let rows = cells(&egress.drain_to_vec().unwrap());
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].ends_with(" 1"), "{rows:?}");
    assert!(rows[0][1].starts_with("1 text"), "{rows:?}");
    assert!(rows[0][2].starts_with("2 f64 NULL"), "{rows:?}");
}

#[test]
fn a_frame_refused_while_the_tail_waits_is_taken_once_when_offered_again() {
    let schema = schema(GROUPS.group_by, &(GROUPS.aggregates)(), &catalog()).unwrap();
    let stream = scan(GROUPS, 0, 2, 2000);
    let partials: Vec<&[u8]> = wcs_frames(&stream)
        .filter(|(kind, _)| *kind == FrameKind::Partial)
        .map(|(_, payload)| payload)
        .collect();
    let frames: Vec<_> = partials
        .iter()
        .map(|payload| frames::decode(&schema, payload, Origin::Outside).unwrap())
        .collect();
    let groups: usize = frames.iter().map(|frame| frame.groups().len()).sum();
    assert!(frames.len() > 2, "several frames");
    let mut values = FinalValues::new(schema.clone(), Vec::new(), GroupOrder::KEYS).unwrap();
    let mut room = Room::new(0);
    let mut tail = open_rows_tail(&[], 4096).unwrap();
    let mut out = Vec::new();
    for frame in &frames {
        assert!(Merge::offer(&mut values, &mut room, &mut tail, frame.groups()).unwrap());
        assert!(tail.sink.pending_port().is_some(), "the frame's rows wait");
        let again = Merge::offer(&mut values, &mut room, &mut tail, frame.groups());
        assert!(!again.unwrap());
        assert!(room.asking().is_none(), "rows that stream hold no room");
        drain(&mut tail, &mut out);
    }
    assert_eq!(
        values.take().unwrap().row_count(),
        0,
        "a refusal took nothing"
    );
    tail.end().unwrap();
    drain(&mut tail, &mut out);
    assert_eq!(cells(&out).len(), groups, "each group once");
}

/// A merge that sorts every group holds them across its reducer's frames, past the one frame
/// its floor counts: before it takes the next frame, it asks its host for room for those it
/// holds, and it fails if the host refuses, where its table's own growths, refused, spill
/// instead. Granted, its rows are a sort of every group's.
#[test]
fn a_merge_that_sorts_asks_room_for_the_groups_it_holds_and_fails_if_refused() {
    // About 17,000 groups of GROUP BY URL, REGION, over several of its reducer's frames.
    let inputs = scans(GROUPS, 3, 20_000);
    let steps = vec![CoordinatorStep::Sort(vec![sort(2, true), sort(0, false)])];
    let every = v2_rows_of(&in_key_order(GROUPS), &inputs, no_spill).unwrap();
    let expected = cells(&row_tail(steps.clone(), &[every]));
    let p = FinaliseProgram {
        tail: TailProgram::rows(steps),
        ..program(GROUPS)
    };
    let p = encode_finalise_program(&p);
    let run = |granted: bool| {
        let mut host = SpillHost::default();
        let session = open_pool(R2, &p, inputs.len()).unwrap();
        drive_pool_growing(session, &inputs, |s| host.serve(s), |_| granted)
    };
    assert_eq!(cells(&run(true).unwrap().0), expected);
    let error = run(false).map(|_| "rows").unwrap_err();
    assert!(error.as_str().contains("refused"), "{error}");
}

#[test]
fn a_streamed_merge_waits_for_room_and_sends_each_group_once() {
    // About 17,000 groups through 40,000-byte output slots: the tail fills port 0 again and
    // again, and the reducer's frames wait for it.
    let inputs = scans(GROUPS, 3, 20_000);
    let ordered = v2_rows_of(&in_key_order(GROUPS), &inputs, no_spill).unwrap();
    let (streamed, slots) = run_pool(
        &encode_finalise_program(&program(GROUPS)),
        &inputs,
        no_spill,
    )
    .unwrap();
    assert!(slots.len() > 10, "{} slots", slots.len());
    assert_ne!(streamed, ordered, "rows in the frames' order");
    let rows = sorted_cells(&streamed);
    assert!(rows.len() > 15_000);
    assert_eq!(rows, sorted_cells(&ordered));
}

/// A root on the coordinator's slot writes the client JSON itself: the body the coordinator
/// prints from the same steps' row frames, across several output slots, capped or not.
#[cfg(feature = "coordinator")]
#[test]
fn a_json_sink_writes_what_the_coordinator_prints_from_row_frames() {
    use crate::program::result_columns::ResultColumn;
    use crate::tasks::finalise::json::rows_json;
    let inputs = scans(GROUPS, 3, 5000);
    let columns: Vec<ResultColumn> = [("region", 1), ("url", 0), ("n", 2), ("max", 5)]
        .into_iter()
        .map(|(name, column)| ResultColumn {
            name: name.into(),
            column,
            print: crate::program::result_columns::Print::Plain,
        })
        .collect();
    for row_cap in [0, 7, 100_000] {
        let mut steps = vec![CoordinatorStep::Sort(vec![sort(2, true), sort(0, false)])];
        if row_cap > 0 {
            steps.push(CoordinatorStep::Limit {
                skip: 0,
                fetch: Some(u64::from(row_cap) + 1),
            });
        }
        let mut tail = TailProgram::rows(steps);
        let frames = assert_tail_rows(tail.clone(), &inputs);
        let printed = rows_json(&columns, &frames, row_cap).unwrap();
        assert!(
            row_cap == 7 || printed.len() > 20_000,
            "the body spans output slots"
        );
        tail.sink = FinaliseSink::Json {
            columns: columns.clone(),
            row_cap,
        };
        assert_eq!(
            String::from_utf8(assert_tail_rows(tail, &inputs)).unwrap(),
            printed
        );
        assert_eq!(printed.ends_with(",\"truncated\":true}"), row_cap == 7);
    }
}

/// A merging finaliser's output for GROUPS over `inputs`, then `tail`.
#[cfg(feature = "coordinator")]
fn assert_tail_rows(tail: TailProgram, inputs: &[Vec<u8>]) -> Vec<u8> {
    let p = FinaliseProgram {
        tail,
        ..program(GROUPS)
    };
    v2_rows_of(&p, inputs, no_spill).unwrap()
}

/// GROUP BY REGION, COUNT(*) and SUM(PRICE), and the Parquet file of all three.
fn parquet_query() -> (Query, FinaliseSink) {
    let q = query(&[REGION], || {
        vec![AggExpr::CountStar, AggExpr::of(AggKind::Sum, PRICE)]
    });
    let column = |name: &str, physical| ExportColumn {
        name: name.into(),
        optional: true,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    let parquet = FinaliseSink::Parquet {
        format: ExportFormat::plain(2),
        columns: vec![
            column("RegionID", PhysicalType::Int64),
            column("c", PhysicalType::Int64),
            column("s", PhysicalType::Double),
        ],
    };
    (q, parquet)
}

#[test]
fn parquet_bytes_equal_their_goldens_with_rows_and_without() {
    let (q, parquet) = parquet_query();
    let tail = TailProgram {
        steps: vec![
            CoordinatorStep::Sort(vec![sort(1, true)]),
            CoordinatorStep::Limit {
                skip: 0,
                fetch: Some(5),
            },
        ],
        sink: parquet,
    };
    let bytes = assert_tail("finalise_parquet", q, tail.clone(), &scans(q, 2, 5000));
    assert_eq!(&bytes[..4], b"PAR1");
    let columns = Vec::new();
    let empty = OwnedWcolBatch::of_columns(columns).unwrap();
    let passed_none = vec![stream_of(q, std::iter::once(empty)); INPUTS];
    assert_tail("finalise_parquet_no_rows", q, tail, &passed_none);
}

#[test]
fn a_streamed_shard_export_equals_its_golden() {
    // One reducer's final groups: each USER once, a batch of 300 per frame.
    let q = query(&[USER], || {
        vec![AggExpr::CountStar, AggExpr::of(AggKind::Sum, REGION)]
    });
    let column = |name: &str| ExportColumn {
        name: name.into(),
        optional: true,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    let parquet = FinaliseSink::Parquet {
        format: ExportFormat::plain(64),
        columns: vec![column("UserID"), column("c"), column("s")],
    };
    let batches = (0..3).map(|b| batch(300, move |r| Some((b * 300 + r) as i64)));
    let input = vec![stream_of(q, batches)];
    let p = FinaliseProgram {
        tail: TailProgram {
            steps: vec![CoordinatorStep::Project(vec![0, 1, 2])],
            sink: parquet,
        },
        ..stream_program(q)
    };
    let bytes = v2_rows_of(&p, &input, no_spill).unwrap();
    assert_eq!(&bytes[..4], b"PAR1");
    assert_golden("finalise_shard_export", &bytes);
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
            tail: TailProgram::rows(vec![step]),
            ..stream_program(GROUPS)
        };
        let error = v2_rows_of(&p, &[Vec::new()], no_spill).unwrap_err();
        assert!(error.as_str().contains("StreamSortsOrLimits"), "{error}");
    }
}

/// GROUP BY (USER, REGION) over scans far apart, near-unique groups, and a merging finaliser
/// whose target is a small part of them.
fn past_the_table() -> (FinaliseProgram, Vec<Vec<u8>>) {
    let q = query(&[USER, REGION], || vec![AggExpr::CountStar]);
    let p = FinaliseProgram {
        input: FinaliseInput::Merge(MergeInput {
            groups: groups(q),
            spill_target: SpillTarget::Bytes(1 << 20),
            partition: INPUTS as u32,
            having: None,
            sort_room: SortRoom::Whole,
        }),
        ..program(q)
    };
    (
        p,
        (0..INPUTS).map(|i| scan(q, 100 * i, 20, 1 << 30)).collect(),
    )
}

/// What both hosts rely on: a merging finaliser's step tells its host of an operation exactly
/// when one waits, also when the step ends on its work limit as the reducer asks for it. And
/// its reducer asks for a run read while the rows it sent still wait for port 0, so the read
/// is under way as they go.
#[test]
fn a_merging_finaliser_tells_its_host_of_a_spill_op_in_the_step_that_asks() {
    let (p, inputs) = past_the_table();
    let session = open_pool(
        RunParts::Equal(RUN_PART_BYTES),
        &encode_finalise_program(&p),
        inputs.len(),
    )
    .unwrap();
    let mut host = SpillHost::default();
    // The steps that did work and asked: each ended on its limit.
    let (mut limits, mut ahead) = (0, 0);
    let watch = |status: u32, s: &StreamPoolSession| {
        let (told, op) = (status & STEP_SPILL_EXEC != 0, s.host_op());
        assert_eq!(told, op.is_some(), "a step tells its host of {op:?}");
        limits += usize::from(told && status & STEP_PROGRESS != 0);
        ahead += usize::from(matches!(op, Some(HostOp::Read(_))) && s.rows_wait());
    };
    // One unit of work a step, so every operation is asked for on a step's limit.
    let (rows, _) =
        drive_pool_watched(session, &inputs, |s| host.serve(s), |_| true, 1, watch).unwrap();
    assert!(limits > 0 && host.reads > 0, "it spilled on a step's limit");
    assert!(ahead > 0, "a run read was asked for ahead of the rows");
    let mut host = SpillHost::default();
    let whole = v2_rows_of(&p, &inputs, |s| host.serve(s)).unwrap();
    assert_eq!(sorted_cells(&rows), sorted_cells(&whole));
}

#[test]
fn a_merge_past_its_table_spills_natively_and_matches_its_golden() {
    let (p, inputs) = past_the_table();
    let mut host = SpillHost::default();
    let streamed = v2_rows_of(&p, &inputs, |s| host.serve(s)).unwrap();
    assert!(!host.puts.is_empty() && host.reads > 0, "it spilled");
    let session = INPUTS as u64 + 1;
    assert!(
        host.runs.keys().all(|run| run.0 == session),
        "its partition's runs"
    );
    // The recorded rows, as one table merges them, in group-key order.
    let ordered = FinaliseProgram {
        tail: in_key_order(query(&[USER, REGION], Vec::new)).tail,
        ..p
    };
    let mut host = SpillHost::default();
    let rows = v2_rows_of(&ordered, &inputs, |s| host.serve(s)).unwrap();
    assert_golden("finalise_past_table", &rows);
    assert_eq!(sorted_cells(&streamed), sorted_cells(&rows));
}

#[test]
fn a_host_that_refuses_spill_fails_the_merge() {
    let (p, inputs) = past_the_table();
    let error = v2_rows_of(&p, &inputs, |s| {
        s.complete_spill(HostAnswer::run(false)).unwrap()
    });
    let error = error.unwrap_err();
    // The reducer's own I/O error: the spill's first operation, refused.
    assert!(error.as_str().contains("a spill file"), "{error}");
}

/// A streaming finaliser: one producer, a reducer's final groups.
fn stream_program(query: Query) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream(groups(query)),
        ..program(query)
    }
}

/// Each row of `bytes`, row frames of integer columns, their dictionaries expanded, in order.
fn rows_in_order(bytes: &[u8]) -> Vec<Vec<Option<i64>>> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(bytes).unwrap();
    ingress.finish_feed().unwrap();
    let mut rows = Vec::new();
    for mut batch in ingress.take_batches() {
        batch.expand_dicts(&[REGION, USER]).unwrap();
        let mut view = Vec::new();
        let mut columns: Vec<_> = (batch.view_with(&mut view).columns.iter())
            .map(|column| match *column {
                WcolColumn::I64 {
                    column,
                    values,
                    present,
                } => (column, values, present),
                _ => panic!("an integer column"),
            })
            .collect();
        columns.sort_by_key(|&(id, _, _)| id);
        for r in 0..batch.row_count() {
            let cell = |&(_, values, present): &(u32, IntValues, &[u8])| {
                (present.get(r) != Some(&0)).then(|| values.get(r))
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
fn a_stream_far_larger_than_any_table_keeps_every_group() {
    let q = query(&[USER], || {
        vec![
            AggExpr::CountStar,
            AggExpr::of(AggKind::Min, USER),
            AggExpr::of(AggKind::Sum, REGION),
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
    // More frames than the planned target, the most a merge's table holds.
    let bytes = input[0].len();
    assert!(bytes > TARGET as usize, "{bytes} bytes");
    let rows = v2_rows_of(&p, &input, no_spill).unwrap();
    // USER, COUNT(*), MIN(USER) and SUM(REGION) of each group.
    let mut expected: Vec<_> = (0..STREAM_BATCHES * BATCH_ROWS)
        .map(|i| {
            let user = (i * 7) as i64 - 1_000_000;
            let region = (i % BATCH_ROWS % 3) as i64;
            vec![Some(user), Some(1), Some(user), Some(region)]
        })
        .collect();
    expected.sort_unstable();
    assert_eq!(sorted_rows(&rows), expected);
}

/// A stream keeps the groups a merge does, by a truth after the key and the aggregates: all of
/// them, some with the NULL key among them, or none.
#[test]
fn a_stream_keeps_the_groups_a_merge_does() {
    let q = query(&[USER], || vec![AggExpr::of(AggKind::Sum, REGION)]);
    // Each USER once, and its REGION: 0, 1, 2, 0, ... by row.
    let user = |r: usize| (r != 2).then_some(r as i64);
    let input = vec![stream_of(q, std::iter::once(batch(BATCH_ROWS, user)))];
    let merge = FinaliseProgram {
        producer_count: 1,
        ..program(q)
    };
    for least in 0..4 {
        let mut expected: Vec<_> = (0..BATCH_ROWS)
            .map(|r| vec![user(r), Some((r % 3) as i64)])
            .filter(|row| row[1] >= Some(least))
            .collect();
        expected.sort_unstable();
        for mut p in [stream_program(q), merge.clone()] {
            let (FinaliseInput::Merge(MergeInput { groups, .. }) | FinaliseInput::Stream(groups)) =
                &mut p.input
            else {
                panic!("a finaliser of groups");
            };
            groups.computed = vec![GroupValue::Apply(Apply {
                op: ValueOp::Compare(CmpOp::GtEq),
                left: Operand::Aggregate(0),
                right: Operand::Int(least),
            })];
            groups.keep = Some(0);
            p.tail = TailProgram::rows(vec![CoordinatorStep::Project(vec![0, 1])]);
            let rows = v2_rows_of(&p, &input, no_spill).unwrap();
            assert_eq!(sorted_rows(&rows), expected, "{:?}, {least}", p.input);
        }
    }
}

const STREAM_BATCHES: usize = 400;

#[test]
fn a_stream_of_no_groups_is_the_end_alone() {
    let columns = Vec::new();
    let empty = OwnedWcolBatch::of_columns(columns).unwrap();
    let passed_none = vec![stream_of(GROUPS, std::iter::once(empty))];
    let p = stream_program(GROUPS);
    let rows = v2_rows_of(&p, &passed_none, no_spill).unwrap();
    assert_golden("finalise_stream_no_groups", &rows);
    assert_eq!(v2_rows_of(&p, &[Vec::new()], no_spill).unwrap(), rows);
}

#[test]
fn a_stream_of_count_distinct_pairs_is_refused() {
    let q = query(&[REGION], || {
        vec![AggExpr::of(AggKind::CountDistinct, USER)]
    });
    let error = v2_rows_of(&stream_program(q), &[Vec::new()], no_spill).unwrap_err();
    assert!(error.as_str().contains("StreamOfPairs"), "{error}");
}

#[test]
fn a_finalisers_floor_is_its_input_and_its_slots() {
    for q in [
        GROUPS,
        query(&[REGION], || {
            vec![AggExpr::of(AggKind::ApproxDistinct, USER)]
        }),
    ] {
        let slots = Slots::for_ports(INPUTS, 1);
        let p = program(q);
        let FinaliseInput::Merge(merge) = &p.input else {
            panic!("a merging finaliser");
        };
        let c = config(p.producer_count, merge, 1).unwrap();
        let reducer = Reducer::floor_bytes(&c).unwrap();
        let floor = task_bytes(&p, 1, slots, R2).unwrap();
        let pool = INPUTS * slots.input + slots.output;
        let frame = values::frame_bytes(c.schema.output(), 0);
        assert_eq!(floor, reducer + RUN_PART_BYTES + frame + pool);
        let floor = task_bytes(&p, 1, slots, RunParts::Any).unwrap();
        assert_eq!(floor, reducer + frame + pool);
        assert!(Reducer::new(c).is_ok());
        let slots = Slots::for_ports(1, 1);
        let floor = task_bytes(&stream_program(q), 1, slots, R2).unwrap();
        assert_eq!(floor, slots.input + slots.output);
    }
}

/// `batches` as a scan's row output sends them, each frame within an
/// output slot.
fn row_stream(batches: impl IntoIterator<Item = OwnedWcolBatch>) -> Vec<u8> {
    let mut egress = RowBatchWcsEgress::with_frame_bytes(OUTPUT_SLOT_BYTES as usize);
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
fn rows_program(producers: usize, tail: TailProgram) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: producers as u32,
        input: FinaliseInput::Rows(RowsInput::PLAIN),
        tail,
    }
}

/// The row finaliser's output over `inputs`, then `steps`.
fn row_tail(steps: Vec<CoordinatorStep>, inputs: &[Vec<u8>]) -> Vec<u8> {
    row_output(RowsInput::PLAIN, TailProgram::rows(steps), inputs)
}

/// The row finaliser's output over `inputs`, whose rows are `rows`, then `tail`.
fn row_output(rows: RowsInput, tail: TailProgram, inputs: &[Vec<u8>]) -> Vec<u8> {
    try_row_output(rows, tail, inputs).unwrap()
}

/// [`row_output`], or its error.
fn try_row_output(
    rows: RowsInput,
    tail: TailProgram,
    inputs: &[Vec<u8>],
) -> Result<Vec<u8>, WcolError> {
    let program = FinaliseProgram {
        input: FinaliseInput::Rows(rows),
        ..rows_program(inputs.len(), tail)
    };
    run_pool(&encode_finalise_program(&program), inputs, no_spill).map(|(rows, _)| rows)
}

/// `users` in order, after `skip` and `fetch`, each as the row (REGION, USER) with its REGION
/// `region(user)`.
fn limited(
    users: impl Iterator<Item = i64>,
    (skip, fetch): (u64, Option<u64>),
    region: fn(i64) -> i64,
) -> Vec<Vec<Option<i64>>> {
    let users = users.skip(usize::try_from(skip).unwrap_or(usize::MAX));
    let users = users.take(fetch.map_or(usize::MAX, |f| f as usize));
    users
        .map(|user| vec![Some(region(user)), Some(user)])
        .collect()
}

#[test]
fn rows_sort_limit_and_project_across_producers() {
    // Each producer's USERs are its own, so the sort is total: user (b * 300 + r) * 4 + p, of
    // REGION r % 3.
    let inputs: Vec<_> = (0..INPUTS as i64)
        .map(|p| {
            row_stream((0..3).map(move |b| batch(300, move |r| Some((b * 300 + r) as i64 * 4 + p))))
        })
        .collect();
    let all = 3 * 300 * INPUTS as i64;
    let limits = [(3, Some(10)), (0, None), (0, Some(0)), (1 << 40, Some(5))];
    for limit in limits {
        let (skip, fetch) = limit;
        let steps = vec![
            CoordinatorStep::Sort(vec![sort(USER, true)]),
            CoordinatorStep::Limit { skip, fetch },
            CoordinatorStep::Project(vec![REGION, USER]),
        ];
        let rows = rows_in_order(&row_tail(steps, &inputs));
        assert_eq!(rows, limited((0..all).rev(), limit, |user| user / 4 % 3));
    }
}

#[test]
fn a_limit_counts_its_rows_across_batches() {
    // One producer: user b * 300 + r, of REGION r % 3, in order.
    let input = vec![row_batches(|b, r| (b * 300 + r) as i64)];
    for limit in [
        (250, Some(400)),
        (0, Some(0)),
        (299, None),
        (1 << 40, Some(5)),
    ] {
        let (skip, fetch) = limit;
        let steps = vec![
            CoordinatorStep::Limit { skip, fetch },
            CoordinatorStep::Project(vec![REGION, USER]),
        ];
        let rows = rows_in_order(&row_tail(steps, &input));
        assert_eq!(rows, limited(0..900, limit, |user| user % 3));
    }
}

/// A batch of `rows` whose USER is an integer dictionary column of `entries` in `scope`.
fn dictionary_batch(scope: u32, rows: usize, entries: Vec<i64>) -> OwnedWcolBatch {
    let n = entries.len() as u32;
    let dictionary = DictEntries::int64(&entries);
    let ids = (0..rows as u32).map(|r| r % n).collect();
    let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        USER,
        ids,
        vec![1; rows],
        dictionary,
    )])
    .unwrap();
    batch.set_scope(scope);
    batch
}

#[test]
fn each_producers_dictionaries_stay_its_own() {
    // Both producers send scope 0's dictionary, with different entries.
    let inputs = vec![
        row_stream([dictionary_batch(0, 300, vec![1, 2, 3])]),
        row_stream([dictionary_batch(0, 300, vec![10, 20, 30])]),
    ];
    let mut want: Vec<_> = (0..300)
        .flat_map(|r| [[1, 2, 3][r % 3], [10, 20, 30][r % 3]])
        .map(|user| vec![Some(user)])
        .collect();
    want.sort_unstable();
    assert_eq!(sorted_rows(&row_tail(Vec::new(), &inputs)), want);
}

#[test]
fn rows_whose_scopes_interleave_and_return_keep_their_dictionaries() {
    // Each producer sends scopes 0, 1, 0, 1, over several slots, so the producers' rows
    // interleave: a (port, scope) returns after other rows, each scope's dictionary its own.
    const ROWS: usize = 40_000;
    let entries = |p: i64, s: u32| (0..3).map(move |k| p * 100 + i64::from(s) * 10 + k);
    let scopes = [0, 1, 0, 1];
    let inputs: Vec<_> = (0..2)
        .map(|p| row_stream(scopes.map(|s| dictionary_batch(s, ROWS, entries(p, s).collect()))))
        .collect();
    let shortest = inputs.iter().map(Vec::len).min().unwrap();
    assert!(shortest > 2 * SLOT_BYTES as usize, "{shortest}");
    let mut want: Vec<_> = (0..2)
        .flat_map(|p| scopes.map(|s| entries(p, s).cycle().take(ROWS)))
        .flatten()
        .map(|user| vec![Some(user)])
        .collect();
    want.sort_unstable();
    assert_eq!(sorted_rows(&row_tail(Vec::new(), &inputs)), want);
}

#[test]
fn row_parquet_bytes_equal_their_golden() {
    let input = vec![row_batches(|b, r| (b * 300 + r) as i64)];
    let column = |name: &str| ExportColumn {
        name: name.into(),
        optional: true,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    let parquet = FinaliseSink::Parquet {
        format: ExportFormat::plain(128),
        columns: vec![column("RegionID"), column("UserID")],
    };
    let tail = TailProgram {
        steps: vec![CoordinatorStep::Project(vec![REGION, USER])],
        sink: parquet,
    };
    let bytes = row_output(RowsInput::PLAIN, tail, &input);
    assert_eq!(&bytes[..4], b"PAR1");
    assert_golden("finalise_row_parquet", &bytes);
}

#[test]
fn a_producer_that_sends_nothing_has_ended_and_one_cut_off_fails() {
    let whole = row_batches(|b, r| (b * 300 + r) as i64);
    let project = vec![CoordinatorStep::Project(vec![REGION, USER])];
    let rows = row_tail(project, &[whole.clone(), Vec::new()]);
    let mut want = limited(0..900, (0, None), |user| user % 3);
    want.sort_unstable();
    assert_eq!(sorted_rows(&rows), want);
    // Without its end frame, a header alone.
    let cut = whole[..whole.len() - 32].to_vec();
    let program = encode_finalise_program(&rows_program(1, TailProgram::default()));
    let error = run_pool(&program, &[cut], no_spill).unwrap_err();
    assert!(error.as_str().contains("without END frame"), "{error}");
    // What a lost producer looks like: another attempt may get all of it.
    assert_eq!(error.class(), ErrorClass::Retryable);
    let cut = whole[..whole.len() - 1].to_vec();
    let error = run_pool(&program, &[cut], no_spill).unwrap_err();
    assert_eq!(error.class(), ErrorClass::Retryable, "{error}");
}

#[test]
fn a_streamed_finaliser_whose_producer_is_cut_off_may_be_retried() {
    let q = query(&[USER], || vec![AggExpr::CountStar]);
    let whole = stream_of(q, std::iter::once(batch(300, |r| Some(r as i64))));
    for cut in [whole.len() - 1, whole.len() - HEADER_BYTES] {
        let error = v2_rows_of(&stream_program(q), &[whole[..cut].to_vec()], no_spill).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Retryable, "{error}");
    }
}

/// Frames of the other kind of finaliser's input, which only a wiring mistake sends, fail the
/// task: skipped, their rows would be missing from an answer that looks whole.
#[test]
fn a_finaliser_refuses_frames_it_does_not_read() {
    let q = query(&[USER], || vec![AggExpr::CountStar]);
    let partials = stream_of(q, std::iter::once(batch(300, |r| Some(r as i64))));
    let rows = row_batches(|b, r| (b * 300 + r) as i64);
    for (reads, sent) in [
        (rows_program(1, TailProgram::default()), partials),
        (stream_program(q), rows),
    ] {
        let error = v2_rows_of(&reads, &[sent], no_spill).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug, "{error}");
    }
}

/// A row finaliser reads a slot at a time, whatever its inputs, and sends its rows on before
/// the next: its floor holds its slots, one slot's rows decoded and copied once, and its
/// sink's state, client JSON's text among it.
#[test]
fn a_row_finalisers_floor_is_its_slots_and_one_slot_s_rows_decoded() {
    let slots = Slots::for_ports(INPUTS, 1);
    let floor = task_bytes(&rows_program(INPUTS, TailProgram::default()), 1, slots, R2).unwrap();
    let decoded = 2 * DECODED_PER_FRAME_BYTE * slots.input;
    let slots_bytes = INPUTS * slots.input + slots.output;
    assert_eq!(floor, slots_bytes + decoded + SINK_BYTES);
    #[cfg(feature = "coordinator")]
    {
        let json = TailProgram {
            steps: Vec::new(),
            sink: FinaliseSink::Json {
                columns: Vec::new(),
                row_cap: 0,
            },
        };
        let printing = task_bytes(&rows_program(INPUTS, json), 1, slots, R2).unwrap();
        assert_eq!(printing, floor + 2 * slots.output);
    }
}

/// A sort holds its rows until the end, past a row finaliser's floor: it asks its host for
/// room for them before it reads on, room for the two copies the sort makes included, and the
/// task fails if the host refuses.
#[test]
fn a_row_finaliser_asks_room_for_the_rows_its_sort_holds_and_fails_if_refused() {
    use super::{FinaliseError, RowPort, Rows};
    let bytes = row_batches(|b, r| (b * 300 + r) as i64);
    let sort_users = CoordinatorStep::Sort(vec![sort(USER, true)]);
    for granted in [true, false] {
        let mut tail = open_tail(&[&sort_users]).unwrap();
        let mut rows = Rows {
            ports: vec![RowPort::Waiting],
            room: Room::new(0),
            spill: None,
            scopes: Scopes::default(),
            copied: 0,
        };
        let (first, rest) = bytes.split_at(bytes.len() / 2);
        rows.feed(0, first, &mut tail).unwrap();
        let held = tail.held();
        let plan = rows.growth().expect("held rows ask for room");
        assert!(plan.extra_bytes >= held as u64, "{plan:?} for {held}");
        let mut ingress = RowBatchWcsIngress::new();
        ingress.feed(first).unwrap();
        let batches = ingress.take_batches();
        let hold = |batch: &OwnedWcolBatch| {
            2 * size_of::<OwnedWcolBatch>()
                + batch.gather_bytes(|_| true)
                + batch.row_count() * SORT_ROW_BYTES
        };
        assert_eq!(held, batches.iter().map(hold).sum::<usize>());
        // A run operation done is no growth granted.
        let error = rows.complete(HostAnswer::run(true), &mut tail).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug, "{error}");
        assert!(rows.growth().is_some());
        match granted {
            true => {
                rows.grown(Grant::Granted, &mut tail).unwrap();
                assert_eq!(rows.growth(), None);
                rows.feed(0, rest, &mut tail).unwrap();
                rows.end(0).unwrap();
                assert!(rows.ports_ended());
            }
            false => {
                let error = rows.grown(Grant::Refused, &mut tail).unwrap_err();
                assert!(
                    matches!(&error, FinaliseError::Tail(why) if why.as_str().contains("refused"))
                );
                assert_eq!(WcolError::from(error).class(), ErrorClass::Refused);
            }
        }
    }
}

/// Batches that share a dictionary, as a slot's batches of one row group do, hold it once.
#[test]
fn a_sort_holds_a_dictionary_its_batches_share_once() {
    let sort_users = CoordinatorStep::Sort(vec![sort(USER, true)]);
    let mut tail = open_tail(&[&sort_users]).unwrap();
    let first = dictionary_batch(0, 300, (0..1000).collect());
    let shared = first.clone();
    let own = dictionary_batch(0, 300, (0..1000).collect());
    let hold = |batch: &OwnedWcolBatch, new: bool| {
        2 * size_of::<OwnedWcolBatch>()
            + batch.gather_bytes(|_| new)
            + batch.row_count() * SORT_ROW_BYTES
    };
    let unshared = hold(&shared, false);
    assert!(
        unshared + 6000 < hold(&shared, true),
        "the entries are most of it"
    );
    let want = hold(&first, true) + unshared + hold(&own, true);
    for batch in [first, shared, own] {
        tail.push(batch).unwrap();
    }
    assert_eq!(tail.held(), want);
}

/// A rank with a limit drops the rows past it before it reads on, so it asks for room for those
/// it keeps, whatever comes, where one without asks for every row's; both rank those alike. Each
/// batch's rows here come before those of all the last, so every cut keeps new ones.
#[test]
fn a_limited_rank_asks_room_for_the_rows_it_keeps() {
    let inputs: Vec<_> = [0, 1]
        .map(|stream| {
            let batches = (0..400)
                .map(move |b| batch(300, move |r| Some((2 * (b * 300 + r) + stream) as i64)));
            row_stream(batches)
        })
        .into();
    let run = |at_most| {
        let window = Window {
            column: 9,
            function: WindowFunction::Rank {
                rank: Rank::RowNumber,
                at_most,
            },
            partition: vec![REGION],
            order: vec![sort(USER, true)],
        };
        let steps = vec![CoordinatorStep::Window(vec![window])];
        let program =
            encode_finalise_program(&rows_program(inputs.len(), TailProgram::rows(steps)));
        let session = open_pool(R2, &program, inputs.len()).unwrap();
        let mut asked = 0;
        let grant = |plan: GrowPlan| {
            asked += plan.extra_bytes;
            true
        };
        let (out, _) = drive_pool_growing(session, &inputs, no_spill, grant).unwrap();
        (sorted_cells(&out), asked)
    };
    let ((every, whole), (kept, cut)) = (run(None), run(Some(5)));
    let first = |row: &Vec<String>| (1..=5).any(|rank| row.contains(&format!("9 i64 {rank}")));
    assert_eq!(every.len(), 240_000);
    assert_eq!(kept.len(), 3 * 5);
    assert_eq!(kept, every.into_iter().filter(first).collect::<Vec<_>>());
    assert!(8 * cut < whole, "{cut} of {whole}");
}

/// `windows` over `rows` rows of three streams, each USER in `users` of them, on a host whose runs
/// take `parts` and which grants the task `room` bytes past its floor: its rows in any order, or
/// its error, and the host.
fn windowed(
    windows: &[Window],
    (rows, users): (usize, i64),
    parts: RunParts,
    room: u64,
) -> (Result<Vec<Vec<String>>, WcolError>, SpillHost) {
    // Every row's PRICE is its own, so a window ordered by it has no ties.
    let stream = |stream: usize| {
        let rows = (stream..rows).step_by(3).collect::<Vec<_>>();
        row_stream(rows.chunks(1000).map(|rows| {
            let mut columns = Vec::new();
            let present = vec![1; rows.len()];
            let user = |row: usize| (row as i64 * 7919) % users;
            let text: Vec<String> = rows
                .iter()
                .map(|&row| format!("/{:040}", row % 97))
                .collect();
            let ends = text.iter().scan(0, |end, text| {
                *end += text.len() as u32;
                Some(*end)
            });
            let offsets = std::iter::once(0).chain(ends).collect();
            columns.push(OwnedColumn::utf8(
                URL,
                offsets,
                text.concat().into_bytes(),
                present.clone(),
            ));
            let some = rows.iter().map(|&row| u8::from(user(row) != 5)).collect();
            columns.push(OwnedColumn::i64(
                USER,
                rows.iter().map(|&row| user(row)).collect(),
                some,
            ));
            let price = rows.iter().map(|&row| row as f64 / 8.0).collect();
            columns.push(OwnedColumn::f64(PRICE, price, present));
            OwnedWcolBatch::of_columns(columns).unwrap()
        }))
    };
    let inputs = [0, 1, 2].map(stream);
    let steps = vec![CoordinatorStep::Window(windows.to_vec())];
    let program = encode_finalise_program(&rows_program(inputs.len(), TailProgram::rows(steps)));
    let session = open_pool(parts, &program, inputs.len()).unwrap();
    let (mut host, mut granted) = (SpillHost::default(), 0);
    let grant = |plan: GrowPlan| {
        let fits = granted + plan.extra_bytes <= room;
        granted += if fits { plan.extra_bytes } else { 0 };
        fits
    };
    let ran = drive_pool_growing(session, &inputs, |s| host.serve(s), grant);
    (ran.map(|(out, _)| sorted_cells(&out)), host)
}

/// A window of `function` over each value of `partition`'s rows, from the greatest PRICE.
fn window_over(column: u32, function: WindowFunction, partition: &[u32]) -> Window {
    Window {
        column,
        function,
        partition: partition.to_vec(),
        order: vec![sort(PRICE, true)],
    }
}

/// Refused room for its rows, a window's task spills them by partition and answers as it does
/// with room for all: whether each part then fits or is split again, whatever the partition's
/// columns, and with a rank's limit cutting each part; on a host of R2's equal parts and on one
/// of any.
#[test]
fn a_window_refused_room_spills_its_rows_by_partition() {
    let rank = |rank, at_most| WindowFunction::Rank { rank, at_most };
    let sum = WindowFunction::Aggregate {
        of: WindowAggregate::Sum(USER),
        frame: Frame::Peers,
    };
    let before = WindowFunction::Shift {
        column: URL,
        by: -1,
        default: Some(URL),
    };
    let greatest = WindowFunction::Pick {
        column: URL,
        row: Pick::Greatest,
        frame: Frame::Peers,
    };
    let cases = [
        vec![window_over(20, rank(Rank::RowNumber, None), &[USER])],
        vec![window_over(20, rank(Rank::RowNumber, Some(2)), &[USER])],
        // They share USER alone.
        vec![
            window_over(20, sum, &[URL, USER]),
            window_over(21, rank(Rank::Rank, None), &[USER]),
        ],
        vec![window_over(20, rank(Rank::DenseRank, None), &[URL])],
        // Each holds which row's text a row has: one of its part, once it is read back.
        vec![
            window_over(20, before, &[USER]),
            window_over(21, greatest, &[USER]),
        ],
    ];
    let input = (60_000, 7000);
    for windows in cases {
        let (whole, host) = windowed(&windows, input, RunParts::Any, u64::MAX);
        let whole = whole.unwrap();
        assert_eq!(host.commits, 0, "rows with room do not spill");
        let spill = |room, parts| {
            let (spilled, host) = windowed(&windows, input, parts, room);
            assert!(host.commits > 0, "{windows:?} did not spill in {room}");
            assert!(spilled.unwrap() == whole, "{windows:?} in {room}");
            host.puts.iter().map(|put| put.3).sum::<usize>()
        };
        let once = spill(2 << 20, RunParts::Any);
        spill(2 << 20, R2);
        // A part of its rows is more than this has room for, so most are written twice, unless
        // a rank's limit cuts them first.
        let twice = spill(192 << 10, RunParts::Any);
        let cut = windows[0].at_most().is_some();
        assert!(cut || 2 * twice > 3 * once, "{twice} and {once} bytes");
    }
}

/// Rows of one partition do not part, so a task that has no room for them fails as refused, as
/// one whose windows share no partition does.
#[test]
fn a_window_whose_partition_does_not_fit_is_refused() {
    let rank = WindowFunction::Rank {
        rank: Rank::RowNumber,
        at_most: None,
    };
    let ranked = |partition: &[u32]| [window_over(20, rank, partition)];
    let refused = |windows: &[Window], users, room| {
        let (ran, host) = windowed(windows, (60_000, users), RunParts::Any, room);
        let error = ran.unwrap_err();
        assert_eq!(error.class(), ErrorClass::Refused, "{error}");
        host.commits
    };
    assert!(refused(&ranked(&[USER]), 1, 2 << 20) > 0);
    assert_eq!(refused(&ranked(&[]), 7000, 2 << 20), 0);
    let [by_user, by_url] = [&[USER], &[URL]].map(|key| ranked(key)[0].clone());
    assert_eq!(refused(&[by_user, by_url], 7000, 2 << 20), 0);
}

/// Gathering a window's rows may hold them all twice, so those that part spill where there is no
/// room for their copy. Rows that do not part, of one partition or in one order, would fail
/// instead, so they ask for no more than the task allocates.
#[test]
fn a_window_with_no_room_for_its_rows_copy_spills_them_if_they_part() {
    let rank = WindowFunction::Rank {
        rank: Rank::RowNumber,
        at_most: None,
    };
    let ran = |partition: &[u32], users, room| {
        let windows = [window_over(20, rank, partition)];
        let (ran, host) = windowed(&windows, (60_000, users), RunParts::Any, room);
        ran.map(|_| host.commits)
    };
    // The least room for the rows of a window that no spill parts.
    let room = (1..)
        .map(|step| step * (512 << 10))
        .find(|&room| ran(&[], 7000, room).is_ok())
        .unwrap();
    assert_eq!(ran(&[], 7000, room).unwrap(), 0);
    assert!(ran(&[USER], 7000, room).unwrap() > 0);
    assert!(ran(&[USER], 1, room).is_ok());
}

/// Sorted rows go to the sink a slot's worth at a time, each written before the next, and only
/// as many as a limit takes.
#[test]
fn sorted_rows_leave_a_slot_at_a_time() {
    let input = row_batches(|b, r| (b * 300 + r) as i64);
    let steps = |fetch| {
        [
            CoordinatorStep::Sort(vec![sort(USER, true)]),
            CoordinatorStep::Limit { skip: 0, fetch },
        ]
    };
    let sends = |fetch| {
        let steps = steps(fetch);
        let mut tail = open_rows_tail(&steps.iter().collect::<Vec<_>>(), 4096).unwrap();
        let mut ingress = RowBatchWcsIngress::new();
        ingress.feed(&input).unwrap();
        for batch in ingress.take_batches() {
            tail.push(batch).unwrap();
        }
        let (mut sends, mut out) = (0, Vec::new());
        while !tail.end().unwrap() {
            assert!(tail.sink.pending_port().is_some());
            drain(&mut tail, &mut out);
            sends += 1;
        }
        sends
    };
    let (all, ten) = (sends(None), sends(Some(10)));
    assert!(all > 1, "{all}");
    assert_eq!(ten, 1);
}

/// A limit's rows go on in batches, which a sort or window after it would have to gather
/// again: no plan has one.
#[test]
fn a_sort_after_a_limit_is_refused() {
    let steps = [
        CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(1),
        },
        CoordinatorStep::Sort(vec![sort(USER, true)]),
    ];
    assert!(open_tail(&steps.iter().collect::<Vec<_>>()).is_err());
}

/// A late read's row-id column in these tests.
const ROW_ID: u32 = 9;

/// One column group's batch, as a late read's scan sends it: integer column `column`, its
/// value `value(id)` for each row id of `ids`, and the row ids.
fn group_batch(column: u32, ids: &[i64], value: fn(i64) -> i64) -> OwnedWcolBatch {
    let rows = ids.len();
    let mut columns = Vec::new();
    let values = ids.iter().map(|&id| value(id)).collect();
    columns.push(OwnedColumn::i64(column, values, vec![1; rows]));
    columns.push(OwnedColumn::i64(ROW_ID, ids.to_vec(), vec![1; rows]));
    OwnedWcolBatch::of_columns(columns).unwrap()
}

#[test]
fn a_late_reads_column_groups_join_in_the_picks_order() {
    // Two scans read REGION's group, a row group each, and one reads USER's. Neither group's
    // row 8 was picked.
    let inputs = vec![
        row_stream([group_batch(REGION, &[1, 3, 5, 8], |id| id * 10)]),
        row_stream([group_batch(REGION, &[2, 4, 6], |id| id * 10)]),
        row_stream([
            group_batch(USER, &[6, 5, 4, 8], |id| -id),
            group_batch(USER, &[3, 2, 1], |id| -id),
        ]),
    ];
    let join = |ids: Vec<i64>| RowsInput::ReadBack {
        row_id: ROW_ID,
        ids,
        beside: Vec::new(),
    };
    let picked = vec![4, 1, 6, 2, 5, 3];
    let project = TailProgram::rows(vec![CoordinatorStep::Project(vec![REGION, USER])]);
    let want: Vec<_> = picked
        .iter()
        .map(|&id| vec![Some(id * 10), Some(-id)])
        .collect();
    let rows = row_output(join(picked), project, &inputs);
    assert_eq!(rows_in_order(&rows), want);
    // A picked row a group did not read back fails the task.
    let error = try_row_output(join(vec![4, 9]), TailProgram::default(), &inputs).unwrap_err();
    assert!(
        error.as_str().contains("row 9 was not read back"),
        "{error}"
    );
}

/// The join takes one more column group from its plan: values the planner holds of the picked
/// rows, which no scan reads back.
#[test]
fn a_late_reads_join_takes_the_column_group_its_plan_holds() {
    let inputs = vec![row_stream([group_batch(REGION, &[1, 2, 3], |id| id * 10)])];
    let picked = vec![3, 1, 2];
    let join = RowsInput::ReadBack {
        row_id: ROW_ID,
        ids: picked.clone(),
        beside: row_stream([group_batch(USER, &[2, 3, 1], |id| -id)]),
    };
    let project = TailProgram::rows(vec![CoordinatorStep::Project(vec![REGION, USER])]);
    let want: Vec<_> = picked
        .iter()
        .map(|&id| vec![Some(id * 10), Some(-id)])
        .collect();
    let rows = row_output(join, project, &inputs);
    assert_eq!(rows_in_order(&rows), want);
}

#[test]
fn a_row_finaliser_of_no_producers_writes_its_empty_answer() {
    // A late read that picked no rows: its join names none.
    let join = || RowsInput::ReadBack {
        row_id: ROW_ID,
        ids: Vec::new(),
        beside: Vec::new(),
    };
    let empty = row_output(join(), TailProgram::default(), &[]);
    assert_eq!(empty, row_stream([]));
    let parquet = FinaliseSink::Parquet {
        format: ExportFormat::plain(128),
        columns: vec![ExportColumn {
            name: "UserID".into(),
            optional: true,
            physical: PhysicalType::Int64,
            type_length: 0,
            logical: Logical::None,
            field_id: None,
        }],
    };
    let tail = TailProgram {
        steps: vec![CoordinatorStep::Project(vec![USER])],
        sink: parquet,
    };
    let bytes = row_output(join(), tail, &[]);
    assert_eq!(&bytes[..4], b"PAR1");
    assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
}

/// Rows a batch cannot hold fail the finaliser in their own class: text past 4 GiB is
/// refused, a column of another type than its schema's a bug.
#[test]
fn a_batch_failure_keeps_its_class() {
    let class = |why: WcolError| {
        let failed = super::FinaliseError::Values(values::ValuesError::Batch(why));
        WcolError::from(failed).class()
    };
    let too_long = WcolError::new(ErrorClass::Refused, "aggregate text exceeds 4 GiB");
    assert_eq!(class(too_long), ErrorClass::Refused);
    let mistyped = WcolError::from("a key part is not its schema's type");
    assert_eq!(class(mistyped), ErrorClass::Bug);
}
