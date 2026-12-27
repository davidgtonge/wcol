use super::*;
use wcol_exec::program::types::{KeyOrder, WindowFunction};

#[test]
fn sort_and_limit_run_after_the_final_aggregate() {
    let sort = vec![SortKey {
        target: SortTarget::Column(0),
        order: KeyOrder::DESCENDING,
    }];
    let limit = Some(Limit {
        skip: 5,
        fetch: Some(10),
    });
    let logical = WcolLogicalPlan {
        sort: sort.clone(),
        limit,
        ..example()
    };
    let plan = placed(
        lower_to_physical(
            &logical,
            &catalog(nearby_groups()),
            2,
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    let Shape::Gather(merge) = &plan.shape else {
        panic!("{plan:?}");
    };
    assert_eq!((&merge.sort, merge.limit), (&sort, limit));
    assert_eq!(merge.sink, Sink::ROWS);
}

#[test]
fn a_sorted_limited_row_scan_runs_on_every_node_then_one_root() {
    let logical = WcolLogicalPlan {
        sort: vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::DESCENDING,
        }],
        limit: Some(Limit {
            skip: 2,
            fetch: Some(3),
        }),
        ..scan(vec![0])
    };
    let meta = catalog(
        (0..4)
            .map(|row_group| chunk(0, row_group, u64::from(row_group) * 8_000, 100))
            .collect(),
    );
    let plan =
        placed(lower_to_physical(&logical, &meta, 2, &PhysicalPlannerConfig::default()).unwrap());
    assert_eq!(
        plan.shape,
        Shape::Rows {
            windows: Vec::new(),
            sort: logical.sort.clone(),
            limit: logical.limit,
            project: None,
            sink: Sink::ROWS,
        }
    );
    assert_eq!(
        plan.scans.keys().copied().collect::<Vec<_>>(),
        vec![NodeId(0), NodeId(1)]
    );
}

#[test]
fn missing_dependencies_are_rejected() {
    let meta = catalog(vec![chunk(0, 0, 0, 10)]);
    let missing = scan(vec![3]);
    assert!(matches!(
        lower_to_physical(&missing, &meta, 1, &PhysicalPlannerConfig::default()),
        Err(PlaceError::MissingColumn { column: 3, .. })
    ));
    let sorted_on = |plan: WcolLogicalPlan, target| WcolLogicalPlan {
        sort: vec![SortKey {
            target,
            order: KeyOrder::ASCENDING,
        }],
        ..plan
    };
    for unsortable in [
        sorted_on(scan(vec![0]), SortTarget::Column(1)),
        sorted_on(scan(vec![0]), SortTarget::Aggregate(0)),
        sorted_on(example(), SortTarget::Column(1)),
        sorted_on(example(), SortTarget::Aggregate(1)),
    ] {
        let lowered = lower_to_physical(&unsortable, &meta, 1, &PhysicalPlannerConfig::default());
        assert!(
            matches!(lowered, Err(PlaceError::Invariant(msg)) if msg.contains("sort key")),
            "{unsortable:?}"
        );
    }
    assert!(matches!(
        lower_to_physical(&example(), &meta, 0, &PhysicalPlannerConfig::default()),
        Err(PlaceError::EmptyNodes)
    ));
}

/// Only the SQL planner builds a logical plan, so one that does not hold together is its bug,
/// not a query WCOL refuses.
#[test]
fn a_logical_plan_that_does_not_hold_together_is_the_planners_bug() {
    use wcol_data::error::{ErrorClass, WcolError};
    use wcol_exec::program::compute::ColumnExpr;
    let count = |column| AggExpr {
        kind: AggKind::CountStar,
        column,
        offset: 0,
    };
    let kept = |truth| match grouped(vec![0], vec![0], vec![count(None)]) {
        WcolLogicalPlan {
            body: Body::Aggregate(aggregate),
            ..
        } => Body::Aggregate(Aggregate {
            having: Having::Truth(truth),
            ..aggregate
        }),
        plan => plan.body,
    };
    let rows = |project, windows| Body::Rows { project, windows };
    let sorted = vec![SortKey {
        target: SortTarget::Column(1),
        order: KeyOrder::ASCENDING,
    }];
    let computed = vec![Computed {
        id: 1,
        expr: ColumnExpr::ByteLength { text: 2 },
    }];
    let filter = vec![compare(1, CmpOp::Eq, 1)];
    let wrong = [
        (scan(vec![1, 0]), "scan columns are not ascending"),
        (
            WcolLogicalPlan {
                computed,
                ..scan(vec![0])
            },
            "a computed column reads a column not before it",
        ),
        (
            WcolLogicalPlan {
                filter,
                ..scan(vec![0])
            },
            "a filter on a column the scan does not read",
        ),
        (
            WcolLogicalPlan {
                body: rows(None, vec![row_number(0, vec![0])]),
                ..scan(vec![0])
            },
            "a window reads a column the scan does not read, or adds one it has",
        ),
        (grouped(vec![0], vec![], vec![]), "empty aggregate"),
        (
            grouped(vec![0], vec![0], vec![count(Some(0))]),
            "COUNT(*) takes no column",
        ),
        (
            WcolLogicalPlan {
                body: kept(0),
                ..scan(vec![0])
            },
            "a computed value reads no aggregate or key",
        ),
        (
            WcolLogicalPlan {
                body: rows(Some(vec![1]), Vec::new()),
                ..scan(vec![0])
            },
            "a key, aggregate or projected column is not scanned",
        ),
        (
            WcolLogicalPlan {
                sort: sorted,
                ..scan(vec![0])
            },
            "sort key is neither a column nor an aggregate of the rows",
        ),
    ];
    let meta = catalog(vec![chunk(0, 0, 0, 10)]);
    for (plan, text) in wrong {
        let config = PhysicalPlannerConfig::default();
        let error = lower_to_physical(&plan, &meta, 1, &config).unwrap_err();
        let error = WcolError::from(error);
        assert_eq!(
            (error.class(), error.as_str()),
            (ErrorClass::Bug, text),
            "{plan:?}"
        );
    }
}

/// The shape of an export of columns 0, a number of type `physical`, and 1, a text of
/// `text_bytes` in all, sorted by 0: 1,000 rows on two nodes, whose footer bounds neither.
fn sorted_export(
    physical: PhysicalType,
    text_bytes: u64,
    cross_slot: CrossSlot,
) -> Result<Shape, PlaceError> {
    let logical = WcolLogicalPlan {
        sort: vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }],
        ..scan(vec![0, 1])
    };
    let chunks = (0..2).flat_map(|row_group| {
        [0, 1].map(|column| ChunkMeta {
            rows: 500,
            uncompressed: if column == 1 { text_bytes / 2 } else { 4_000 },
            ..chunk(
                column,
                row_group,
                u64::from(row_group * 2 + column) * 8_000,
                100,
            )
        })
    });
    let meta = ParquetMetadataCatalog {
        leaves: vec![
            LeafStats::of(physical),
            LeafStats::of(PhysicalType::ByteArray),
        ],
        ..catalog(chunks.collect())
    };
    let config = PhysicalPlannerConfig {
        cross_slot,
        ..export_config(false)
    };
    lower_to_physical(&logical, &meta, 2, &config).map(|plan| placed(plan).shape)
}

/// A number without footer bounds has no split points, so one root sorts by it, but not on
/// Workers where the rows are more than it holds.
#[test]
fn a_sort_by_a_number_without_bounds_runs_at_one_root() {
    let one_root = |bytes, cross_slot| {
        let shape = sorted_export(PhysicalType::Double, bytes, cross_slot);
        matches!(shape, Ok(Shape::Rows { .. }))
    };
    assert!(one_root(1 << 20, CrossSlot::DoRpcWcs));
    assert!(one_root(1 << 20, CrossSlot::Thread));
    assert!(one_root(1 << 30, CrossSlot::Thread));
    let refused = sorted_export(PhysicalType::Double, 1 << 30, CrossSlot::DoRpcWcs);
    let Err(PlaceError::Unsupported(why)) = refused else {
        panic!("{refused:?}");
    };
    assert!(why.ends_with("sort by another column, or add a LIMIT"));
}

/// A ROW_NUMBER over `partition`, ordered by column 2, as column `column`.
fn row_number(column: u32, partition: Vec<u32>) -> Window {
    Window {
        column,
        function: WindowFunction::RowNumber,
        partition,
        order: vec![SortKey {
            target: SortTarget::Column(2),
            order: KeyOrder::ASCENDING,
        }],
        at_most: None,
    }
}

/// The shape `windows` over columns 0 to 2 of `rows` rows take, planned with `config`.
fn windowed(windows: Vec<Window>, config: &PhysicalPlannerConfig) -> Shape {
    let logical = WcolLogicalPlan {
        body: Body::Rows {
            project: None,
            windows,
        },
        ..scan(vec![0, 1, 2])
    };
    let mut meta = catalog(nearby_groups());
    meta.leaves = vec![LeafStats::of(PhysicalType::Int64); 3];
    placed(lower_to_physical(&logical, &meta, 2, config).unwrap()).shape
}

/// The native host's config with its window tasks fixed at four.
fn native_fixed() -> PhysicalPlannerConfig {
    let mut config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        ..PhysicalPlannerConfig::default()
    };
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    config
}

/// Windows that share partition columns go through the exchange on those they share; one
/// without a PARTITION BY, windows with none in common, or Workers keep them at one root.
#[test]
fn windows_with_partition_keys_in_common_exchange_on_them() {
    let shared = vec![row_number(8, vec![1, 0]), row_number(9, vec![0])];
    let Shape::HashWindows { partitioning, .. } = windowed(shared.clone(), &native_fixed()) else {
        panic!("not exchanged");
    };
    assert_eq!(partitioning, Partitioning::by(vec![0], 4));
    let gathered = |windows, config: &PhysicalPlannerConfig| {
        matches!(windowed(windows, config), Shape::Rows { .. })
    };
    assert!(gathered(
        vec![row_number(8, vec![0]), row_number(9, vec![])],
        &native_fixed()
    ));
    assert!(gathered(
        vec![row_number(8, vec![0]), row_number(9, vec![1])],
        &native_fixed()
    ));
    let mut workers = native_fixed();
    workers.cross_slot = CrossSlot::DoRpcWcs;
    assert!(gathered(shared.clone(), &workers));
    let mut one = native_fixed();
    one.hash_aggregate.reducers = Some(FixedReducers::new(1).unwrap());
    assert!(gathered(shared, &one));
}

/// A window exchange's tasks: none while the rows fit a gather, then by rows, and by bytes
/// where the plan sizes each task, a power of two within the reducers the plan may have.
#[test]
fn window_tasks_scale_with_rows_and_bytes() {
    let planned = HashAggregateConfig::default();
    assert_eq!(window_task_count(500_000, 100, &planned), 1);
    // 16M rows of 100 bytes: 1.6 GB over 16 MiB targets.
    assert_eq!(window_task_count(16_000_000, 100, &planned), 128);
    // 100M rows of 1 byte: by rows alone, 8 Mi rows a task.
    assert_eq!(window_task_count(100_000_000, 1, &planned), 16);
    let capped = HashAggregateConfig {
        max_reducers: 32,
        ..planned.clone()
    };
    assert_eq!(window_task_count(16_000_000, 100, &capped), 32);
    // Sharing the host's memory, by rows alone.
    let shared = HashAggregateConfig {
        tables: Tables::HostShare,
        ..planned
    };
    assert_eq!(window_task_count(16_000_000, 100, &shared), 2);
    assert_eq!(window_task_count(100_000_000, 100, &shared), 16);
}
