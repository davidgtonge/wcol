use super::*;
use crate::scan_task::program::{scan_program, RowSend, ScanProgram};
use wcol_engine::for_v2::fixtures::{catalog, two_row_groups};
use wcol_engine::for_v2::ir::Scalar;
use wcol_engine::for_v2::program::{
    AggExpr, AggKind, FragmentStep, NodeFragment, PartitionInput, SortKey, SortTarget,
};
use wcol_engine::for_v2::scan::{Scan, ScanV2};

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
