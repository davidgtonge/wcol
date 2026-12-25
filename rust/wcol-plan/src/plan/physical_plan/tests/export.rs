use super::*;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;

#[test]
fn aggregate_parquet_sink_follows_final_reduction() {
    let plan = placed(
        lower_to_physical(
            &example(),
            &catalog(nearby_groups()),
            &nodes(2),
            &export_config(false),
        )
        .unwrap(),
    );
    let (Shape::Gather(merge) | Shape::Hash { merge, .. }) = &plan.shape else {
        panic!("{plan:?}");
    };
    assert_eq!(merge.sink, Sink::Parquet(ExportFormat::plain(1024)));
}

#[test]
fn partition_by_rejects_a_grouped_export() {
    let err = lower_to_physical(
        &example(),
        &catalog(nearby_groups()),
        &nodes(2),
        &export_config(true),
    );
    assert!(matches!(err, Err(PlaceError::Unsupported(_))));
}

#[test]
fn partition_by_sinks_on_each_scan_node() {
    let logical = WcolLogicalPlan {
        filter: vec![compare(0, CmpOp::Gt, 1)],
        ..scan(vec![0])
    };
    let plan = placed(
        lower_to_physical(
            &logical,
            &catalog(vec![chunk(0, 0, 0, 64), chunk(0, 1, 10_000, 64)]),
            &nodes(2),
            &export_config(true),
        )
        .unwrap(),
    );
    assert!(!plan.scans.is_empty());
    assert_eq!(
        plan.shape,
        Shape::Parts {
            project: None,
            format: ExportFormat::plain(1024),
            partition_columns: vec![0],
        }
    );
}
