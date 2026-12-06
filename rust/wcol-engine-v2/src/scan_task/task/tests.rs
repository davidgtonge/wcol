use super::*;
use crate::scan_task::program::{scan_program, ScanProgram};
use wcol_engine::for_v2::fixtures::{catalog, two_row_groups};
use wcol_engine::for_v2::program::{AggExpr, AggKind, FragmentStep, NodeFragment};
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
    ScanTask::open(&program(steps))
}

#[test]
fn outputs_of_later_steps_are_refused_at_open() {
    let count = FragmentStep::PartialAggregate {
        group_by: vec![0],
        aggregates: vec![AggExpr {
            kind: AggKind::CountStar,
            column: None,
            offset: 0,
        }],
    };
    let parquet = FragmentStep::Parquet {
        target_row_group_rows: 100,
        partition_columns: Vec::new(),
    };
    for (steps, output) in [
        (vec![count], "partial states to reducers"),
        (vec![parquet], "rows to Parquet"),
    ] {
        assert_eq!(opened(steps).err(), Some(ScanTaskError::NotBuilt(output)));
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
