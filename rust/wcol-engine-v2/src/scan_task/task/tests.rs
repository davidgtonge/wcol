use super::*;
use crate::reducer_v2::Unsupported;
use crate::scan_task::program::{scan_program, Combine, RowSend, ScanProgram};
use crate::scan_task::split_combine::{end_stream, group_rows, reduce};
use wcol_engine::for_v2::fixtures::{catalog, two_row_groups};
use wcol_engine::for_v2::ir::{CatalogColumn, ColumnKind, Scalar};
use wcol_engine::for_v2::program::{
    AggExpr, AggKind, CmpOp, Compare, FragmentStep, Literal, NodeFragment, PartitionInput,
    Predicate, SortKey, SortTarget,
};
use wcol_engine::for_v2::query::SelectionMask;
use wcol_engine::for_v2::scan::{Scan, ScanV2};
use wcol_engine::for_v2::stream::{WcolBatch, WcolColumn};
use wcol_reducer_v2::stream::HEADER_BYTES;

fn program(steps: Vec<FragmentStep>) -> ScanProgram {
    let fragment = NodeFragment {
        steps,
        scan: Scan::V2(ScanV2 {
            page_bytes: 1 << 20,
            dictionary_bytes: 1 << 20,
            string_bytes: 1 << 20,
            window: 4,
            read_bytes: 1 << 20,
            gap_bytes: 1 << 10,
        }),
        ..two_row_groups()
    };
    scan_program(512, &catalog(), &fragment, 1 << 20).unwrap()
}

fn opened(steps: Vec<FragmentStep>) -> Result<ScanTask, ScanTaskError> {
    ScanTask::open(&program(steps), 32 << 10)
}

/// A combine writes a port per partition, its frames at most a slot: a slot too small for
/// one group is refused at open, and by the planner's check for the slots it plans.
#[test]
fn a_combine_writes_a_port_per_partition_and_needs_a_slot_a_group_fits() {
    let count = vec![
        FragmentStep::PartialAggregate {
            group_by: vec![0],
            aggregates: vec![AggExpr {
                kind: AggKind::CountStar,
                column: None,
                offset: 0,
            }],
        },
        FragmentStep::HashPartition {
            input: PartitionInput::Partials { keys: vec![(0, 0)] },
            partitions: 3,
            hash_version: 1,
        },
    ];
    let task = opened(count.clone()).unwrap();
    assert_eq!(task.ports(), 3);
    assert!(matches!(
        ScanTask::open(&program(count.clone()), 16).err(),
        Some(ScanTaskError::Combine(Unsupported::Config(_)))
    ));
    assert_eq!(check(&program(count)), Ok(()));
}

/// Each row output writes its ports: one, or one per range.
#[test]
fn row_outputs_write_their_ports() {
    let parquet = |partition_columns| FragmentStep::Parquet {
        target_row_group_rows: 100,
        partition_columns,
    };
    let ranges = FragmentStep::RangePartition {
        keys: vec![SortKey {
            target: SortTarget::Column(0),
            descending: false,
            nulls_first: false,
        }],
        partitions: 3,
        splits: vec![vec![Scalar::Int(10)], vec![Scalar::Int(20)]],
    };
    for (steps, ports) in [
        (Vec::new(), 1),
        (vec![parquet(Vec::new())], 1),
        (vec![parquet(vec![0])], 1),
        (vec![ranges], 3),
    ] {
        let task = opened(steps.clone()).unwrap_or_else(|err| panic!("{steps:?}: {err}"));
        assert_eq!(task.ports(), ports, "{steps:?}");
    }
}

#[test]
fn a_compare_filter_opens_with_scanner_fusion() {
    let steps = vec![FragmentStep::Filter(vec![Predicate::Compare(Compare {
        column: 0,
        op: CmpOp::Gt,
        value: Literal::Int(0),
    })])];
    opened(steps).unwrap();
}

#[test]
fn fused_scan_starts_with_zero_counters() {
    let steps = vec![FragmentStep::Filter(vec![Predicate::Compare(Compare {
        column: 0,
        op: CmpOp::Gt,
        value: Literal::Int(0),
    })])];
    let task = opened(steps).unwrap();
    assert_eq!(task.counters(), wcol_scanner_v2::Counters::default());
}

#[test]
fn fused_plus_residual_without_output_is_both() {
    let steps = vec![
        FragmentStep::Filter(vec![
            Predicate::Compare(Compare {
                column: 0,
                op: CmpOp::Gt,
                value: Literal::Int(0),
            }),
            Predicate::In {
                column: 0,
                values: vec![Literal::Int(1)],
                negated: false,
            },
        ]),
        FragmentStep::PartialAggregate {
            group_by: vec![],
            aggregates: vec![AggExpr {
                kind: AggKind::CountStar,
                column: None,
                offset: 0,
            }],
        },
    ];
    let program = program(steps);
    let split = split_fusion(&program, &[0, 1, 2]).unwrap();
    assert_eq!(split.fused.roles[0], wcol_scanner_v2::ColumnRole::Both);
    assert_eq!(split.fused.specs.len(), 1);
    assert_eq!(split.remaining.len(), 1);
}

#[test]
fn fused_only_without_output_is_filter_mask() {
    let steps = vec![
        FragmentStep::Filter(vec![Predicate::Compare(Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(0),
        })]),
        FragmentStep::PartialAggregate {
            group_by: vec![],
            aggregates: vec![AggExpr {
                kind: AggKind::CountStar,
                column: None,
                offset: 0,
            }],
        },
    ];
    let program = program(steps);
    let split = split_fusion(&program, &[0, 1, 2]).unwrap();
    assert_eq!(
        split.fused.roles[0],
        wcol_scanner_v2::ColumnRole::FilterMask
    );
    assert!(split.remaining.is_empty());
}

#[test]
fn a_filter_on_a_column_the_scanner_does_not_plan_stays_on_the_batch_filter() {
    let steps = vec![FragmentStep::Filter(vec![
        Predicate::Compare(Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(0),
        }),
        Predicate::In {
            column: 0,
            values: vec![Literal::Int(1)],
            negated: false,
        },
    ])];
    let program = program(steps);
    let split = split_fusion(&program, &[1, 2]).unwrap();
    assert!(
        split.fused.specs.is_empty(),
        "a synthetic column is not a Parquet page"
    );
    assert_eq!(split.remaining.len(), 2);
}

#[test]
fn remaining_predicates_stay_on_the_batch_filter() {
    let steps = vec![FragmentStep::Filter(vec![
        Predicate::Compare(Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(0),
        }),
        Predicate::Like {
            column: 2,
            pattern: "%x%".into(),
            negated: false,
        },
    ])];
    opened(steps).unwrap();
}

#[test]
fn rows_to_the_coordinator_open_and_first_ask_for_a_read() {
    let mut task = opened(Vec::new()).unwrap();
    let action = (0..8)
        .map(|_| task.step().unwrap())
        .find(|action| *action != Action::Progress);
    assert!(
        matches!(action, Some(Action::Read { source: 0, .. })),
        "{action:?}"
    );
    let mut out = [0; 16];
    assert!(matches!(
        task.write(1, &mut out),
        Err(ScanTaskError::Scan(_))
    ));
}

/// A Parquet sink hands each batch's bytes to its port as rows arrive, so the task holds a
/// batch's bytes, not the file's: one file and partitioned files alike.
#[test]
fn parquet_bytes_wait_on_the_port_as_rows_arrive() {
    use wcol_engine::for_v2::stream::OwnedWcolBatch;
    let rows = |values: Vec<i64>| {
        let mut batch = OwnedWcolBatch::empty();
        let n = values.len();
        batch.push_i64_column(0, values, vec![1; n]);
        batch.set_row_count(n).unwrap();
        batch
    };
    for partition_columns in [Vec::new(), vec![0]] {
        let send = RowSend::Parquet {
            row_group_rows: 2,
            partition_columns: partition_columns.clone(),
        };
        let columns = if partition_columns.is_empty() {
            vec![0]
        } else {
            vec![0, 1]
        };
        let mut sink = RowSink::open(&send, &columns, &catalog()).unwrap();
        let mut batch = rows(vec![1, 2, 3, 4]);
        if !partition_columns.is_empty() {
            batch.push_f64_column(1, vec![0.5; 4], vec![1; 4]);
        }
        sink.push(batch).unwrap();
        assert_eq!(sink.pending_port(), Some(0), "{send:?}");
        let mut out = [0; 1 << 16];
        let n = sink.write(0, &mut out).unwrap();
        assert!(n > 4, "{send:?}: {n} bytes");
        assert_eq!(sink.pending_port(), None, "{send:?}");
    }
}

const SLOT: usize = 32 << 10;
const INT64: i32 = 2;

fn numbers(names: &[&str]) -> Vec<CatalogColumn> {
    names
        .iter()
        .map(|name| CatalogColumn {
            name: (*name).into(),
            kind: ColumnKind::Number,
            physical: INT64,
            type_length: 0,
            max_def: 1,
            max_rep: 0,
        })
        .collect()
}

fn agg(kind: AggKind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

fn computation(
    group_by: Vec<u32>,
    aggregates: Vec<AggExpr>,
    partitions: u32,
    table_bytes: u64,
) -> Combine {
    Combine {
        group_by,
        aggregates,
        partitions,
        table_bytes,
    }
}

fn tiny_write(
    combines: &mut Combines,
    lent: Option<&WcolBatch<'_>>,
    frames: &mut [Vec<u8>],
    slot: &mut [u8],
) {
    while let Some(port) = combines.pending_port() {
        assert_eq!(
            combines
                .write(port, &mut slot[..HEADER_BYTES - 1], lent)
                .unwrap(),
            0,
            "a frame does not fit a buffer smaller than a header"
        );
        let n = combines.write(port, slot, lent).unwrap();
        assert!(n >= HEADER_BYTES);
        if n > HEADER_BYTES {
            frames[port as usize].extend_from_slice(&slot[..n]);
        }
    }
}

/// Two sequential computations, a tiny combiner table, and a write buffer smaller than a
/// frame: the first fills mid-batch, drains, resumes; the second then takes the same rows.
/// COUNT(*) and COUNT(DISTINCT) match a large-table reference — no missed or duplicated rows.
#[test]
fn two_computations_resume_without_missing_or_duplicating_rows() {
    let n = 800;
    let catalog = numbers(&["g", "v"]);
    let g: Vec<i64> = (0..n as i64).map(|r| r % 40).collect();
    let v: Vec<i64> = (0..n as i64).map(|r| r % 17).collect();
    let present = vec![1u8; n];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: &g,
            nulls: &present,
        },
        WcolColumn::I64 {
            column: 1,
            values: &v,
            nulls: &present,
        },
    ];
    let batch = WcolBatch {
        row_count: n,
        dict_scope: 0,
        columns: &columns,
    };
    let selection = SelectionMask::all(n);
    let ordinary = |bytes| computation(vec![0], vec![agg(AggKind::CountStar, None)], 2, bytes);
    let distinct = |bytes| {
        computation(
            vec![0],
            vec![agg(AggKind::CountDistinct, Some(1))],
            2,
            bytes,
        )
    };
    let least = |job: Combine| {
        let err = Combines::open(&[job], &catalog, SLOT, n).err();
        let Some(Unsupported::Budget(least)) = err else {
            panic!("{err:?}");
        };
        least as u64 + 4096
    };
    let small_ord = least(ordinary(0));
    let small_dist = least(distinct(0));

    let run = |ord_bytes, dist_bytes| {
        let mut combines = Combines::open(
            &[ordinary(ord_bytes), distinct(dist_bytes)],
            &catalog,
            SLOT,
            n,
        )
        .unwrap();
        assert_eq!(combines.ports(), 4);
        let mut frames = vec![Vec::new(); 4];
        let mut slot = vec![0; SLOT];
        let mut takes = 0u32;
        combines.begin(&batch, selection.words(), None).unwrap();
        takes += 1;
        tiny_write(&mut combines, Some(&batch), &mut frames, &mut slot);
        while combines.holding {
            combines.feed(&batch, selection.words()).unwrap();
            takes += 1;
            tiny_write(&mut combines, Some(&batch), &mut frames, &mut slot);
        }
        combines.end();
        tiny_write(&mut combines, None, &mut frames, &mut slot);
        (frames, takes)
    };

    let (large_frames, large_takes) = run(4 << 20, 4 << 20);
    assert_eq!(large_takes, 1, "a large table consumes the batch once");
    let (small_frames, small_takes) = run(small_ord, small_dist);
    assert!(
        small_takes > 1,
        "a small table flushes mid-batch and resumes: {small_takes} takes"
    );

    let ord_schema =
        crate::reducer_v2::schema(&[0], &[agg(AggKind::CountStar, None)], &catalog).unwrap();
    let dist_schema =
        crate::reducer_v2::schema(&[0], &[agg(AggKind::CountDistinct, Some(1))], &catalog).unwrap();
    let counts = |frames: &[Vec<u8>],
                  schema: &wcol_reducer_v2::schema::Schema,
                  ports: std::ops::Range<usize>| {
        let mut streams: Vec<Vec<u8>> = frames[ports].to_vec();
        for stream in &mut streams {
            end_stream(stream);
        }
        let refs: Vec<&[u8]> = streams.iter().map(|s| s.as_slice()).collect();
        let reduced = reduce(schema.clone(), &refs, 4 << 20, 0, None, None).unwrap();
        let mut map = std::collections::BTreeMap::new();
        for (key, row) in group_rows(schema, &reduced.bytes).unwrap() {
            map.insert(key, row);
        }
        map
    };
    assert_eq!(
        counts(&small_frames, &ord_schema, 0..2),
        counts(&large_frames, &ord_schema, 0..2),
        "COUNT(*) after resume"
    );
    assert_eq!(
        counts(&small_frames, &dist_schema, 2..4),
        counts(&large_frames, &dist_schema, 2..4),
        "COUNT(DISTINCT) after resume"
    );
}
