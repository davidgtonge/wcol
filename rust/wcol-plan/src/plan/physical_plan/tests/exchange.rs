use super::*;
use wcol_exec::program::types::WindowFunction;
use wcol_exec::tasks::scan::program::RowSend;

#[test]
fn sort_and_limit_run_after_the_final_aggregate() {
    let sort = vec![SortKey {
        target: SortTarget::Column(0),
        descending: true,
        nulls_first: false,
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
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    let Shape::Gather(merge) = &plan.shape else {
        panic!("{plan:?}");
    };
    assert_eq!((&merge.sort, merge.limit), (&sort, limit));
    assert_eq!(merge.sink, Sink::Rows);
}

#[test]
fn a_sorted_limited_row_scan_runs_on_every_node_then_one_root() {
    let logical = WcolLogicalPlan {
        sort: vec![SortKey {
            target: SortTarget::Column(0),
            descending: true,
            nulls_first: false,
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
    let plan = placed(
        lower_to_physical(
            &logical,
            &meta,
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(
        plan.shape,
        Shape::Rows {
            windows: Vec::new(),
            sort: logical.sort.clone(),
            limit: logical.limit,
            project: None,
            sink: Sink::Rows,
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
        lower_to_physical(
            &missing,
            &meta,
            &nodes(1),
            &PhysicalPlannerConfig::default()
        ),
        Err(PlanError::MissingColumn { column: 3, .. })
    ));
    let dropped = WcolLogicalPlan {
        filter: vec![compare(1, CmpOp::Eq, 1)],
        ..scan(vec![0])
    };
    assert!(matches!(
        lower_to_physical(
            &dropped,
            &meta,
            &nodes(1),
            &PhysicalPlannerConfig::default()
        ),
        Err(PlanError::Unsupported(_))
    ));
    let sorted_on = |plan: WcolLogicalPlan, target| WcolLogicalPlan {
        sort: vec![SortKey {
            target,
            descending: false,
            nulls_first: false,
        }],
        ..plan
    };
    for unsortable in [
        sorted_on(scan(vec![0]), SortTarget::Column(1)),
        sorted_on(scan(vec![0]), SortTarget::Aggregate(0)),
        sorted_on(example(), SortTarget::Column(1)),
        sorted_on(example(), SortTarget::Aggregate(1)),
    ] {
        let lowered = lower_to_physical(
            &unsortable,
            &meta,
            &nodes(1),
            &PhysicalPlannerConfig::default(),
        );
        assert!(
            matches!(lowered, Err(PlanError::Unsupported(msg)) if msg.contains("sort key")),
            "{unsortable:?}"
        );
    }
    assert!(matches!(
        lower_to_physical(&example(), &meta, &[], &PhysicalPlannerConfig::default()),
        Err(PlanError::EmptyNodes)
    ));
}

/// A ROW_NUMBER over `partition`, ordered by column 2, as column `column`.
fn row_number(column: u32, partition: Vec<u32>) -> Window {
    Window {
        column,
        function: WindowFunction::RowNumber,
        partition,
        order: vec![SortKey {
            target: SortTarget::Column(2),
            descending: false,
            nulls_first: false,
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
    meta.leaf_physical = vec![2, 2, 2];
    placed(lower_to_physical(&logical, &meta, &nodes(2), config).unwrap()).shape
}

/// The native host's config with its window tasks fixed at four.
fn native_fixed() -> PhysicalPlannerConfig {
    let mut config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        ..PhysicalPlannerConfig::default()
    };
    config.hash_aggregate.reducers = Some(4);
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
    one.hash_aggregate.reducers = Some(1);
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

/// An exchange is skipped after a producer laid out as it would lay out its output, and only
/// then: the same keys in the same order, the same hash, and the same partitions.
#[test]
fn an_exchange_is_skipped_only_after_its_own_partitioning() {
    let exchange = Exchange {
        partitioning: Partitioning::by(vec![3, 1], 8),
        payload: Payload::Rows,
    };
    assert!(exchange.skipped_after(Some(&Partitioning::by(vec![3, 1], 8))));
    assert!(!exchange.skipped_after(None));
    assert!(!exchange.skipped_after(Some(&Partitioning::by(vec![1, 3], 8))));
    assert!(!exchange.skipped_after(Some(&Partitioning::by(vec![3], 8))));
    assert!(!exchange.skipped_after(Some(&Partitioning::by(vec![3, 1], 4))));
    // A partials exchange on the same keys lays its groups out as rows would be laid out.
    let partials = Exchange {
        partitioning: Partitioning::of_partials(&[3, 1], HashKeys::Groups, 8),
        payload: Payload::Partials,
    };
    assert!(partials.skipped_after(Some(&exchange.partitioning)));
}

/// An aggregate's partitioning keys its partials as `hash_exchange_for` said, and sends rows
/// by those same columns: its group's, then a COUNT(DISTINCT)'s value.
#[test]
fn an_aggregate_s_partitioning_keeps_how_it_routes() {
    for keys in [HashKeys::Groups, HashKeys::GroupsAndValue(5)] {
        let partitioning = Partitioning::of_partials(&[2, 0], keys, 4);
        assert_eq!(partitioning.partial_keys(&[2, 0]), keys);
        let columns = match keys {
            HashKeys::Groups => vec![2, 0],
            HashKeys::GroupsAndValue(value) => vec![2, 0, value],
        };
        assert_eq!(
            partitioning.row_send(),
            RowSend::Hash {
                keys: columns,
                partitions: 4
            }
        );
    }
    // An ungrouped COUNT(DISTINCT) partitions by its value alone.
    let value = Partitioning::of_partials(&[], HashKeys::GroupsAndValue(5), 4);
    assert_eq!(value.keys, vec![5]);
    assert_eq!(value.partial_keys(&[]), HashKeys::GroupsAndValue(5));
}

/// A shape's exchange: partials to an aggregate's reducers, rows to window tasks, none for a
/// gather.
#[test]
fn a_shape_names_the_exchange_after_its_scans() {
    let shared = vec![row_number(8, vec![1, 0]), row_number(9, vec![0])];
    let windows = windowed(shared, &native_fixed());
    assert_eq!(
        windows.exchange(),
        Some(Exchange {
            partitioning: Partitioning::by(vec![0], 4),
            payload: Payload::Rows,
        })
    );
    let gathered = windowed(vec![row_number(8, vec![])], &native_fixed());
    assert_eq!(gathered.exchange(), None);
    let plan = placed(
        lower_to_physical(
            &grouped_distinct(vec![0], false),
            &million_row_keys(),
            &nodes(1),
            &native_fixed(),
        )
        .unwrap(),
    );
    let exchange = plan.shape.exchange().expect("a hash aggregate");
    assert_eq!(exchange.payload, Payload::Partials);
    assert_eq!(exchange.partitioning, Partitioning::by(vec![0], 4));
}
