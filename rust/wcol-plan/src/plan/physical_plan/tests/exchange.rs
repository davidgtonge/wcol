use super::*;
use wcol_exec::program::types::{KeyOrder, Rank, WindowFunction};
use wcol_exec::tasks::reduce::program::SpillTarget;
use wcol_parquet::Encoding;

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
        lower_on(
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
    let plan = placed(lower_on(&logical, &meta, 2, &PhysicalPlannerConfig::default()).unwrap());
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
        lower_on(&missing, &meta, 1, &PhysicalPlannerConfig::default()),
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
        let lowered = lower_on(&unsortable, &meta, 1, &PhysicalPlannerConfig::default());
        assert!(
            matches!(lowered, Err(PlaceError::Invariant(msg)) if msg.contains("sort key")),
            "{unsortable:?}"
        );
    }
}

/// Only the SQL planner builds a logical plan, so one that does not hold together is its bug,
/// not a query WCOL refuses.
#[test]
fn a_logical_plan_that_does_not_hold_together_is_the_planners_bug() {
    use wcol_data::error::{ErrorClass, WcolError};
    use wcol_exec::program::compute::ColumnExpr;
    let kept = |truth| match grouped(vec![0], vec![0], vec![AggExpr::CountStar]) {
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
        let error = lower_on(&plan, &meta, 1, &config).unwrap_err();
        let error = WcolError::from(error);
        assert_eq!(
            (error.class(), error.as_str()),
            (ErrorClass::Bug, text),
            "{plan:?}"
        );
    }
}

/// The config of an export on a host whose edges move by `cross_slot`.
fn exporting(cross_slot: CrossSlot) -> PhysicalPlannerConfig {
    PhysicalPlannerConfig {
        cross_slot,
        ..export_config(false)
    }
}

/// The shape of an export of columns 0, a number of type `physical` that `bounds` bound, and 1, a
/// text of `text_bytes` in all, sorted by 0: `rows` rows on two nodes that pass `filter`.
fn sorted_export(
    (physical, bounds): (PhysicalType, Option<(i64, i64)>),
    rows: u64,
    text_bytes: u64,
    filter: Vec<Predicate>,
    config: &PhysicalPlannerConfig,
) -> Result<Shape, PlaceError> {
    let key = LeafStats {
        int_range: bounds,
        ..LeafStats::of(physical)
    };
    export_sorted_by(vec![key], rows, &text_of(text_bytes), filter, config)
}

/// One of two chunks of plain texts, of `bytes` in both.
fn text_of(bytes: u64) -> ChunkMeta {
    ChunkMeta {
        uncompressed: NonZeroU64::new(bytes / 2),
        encodings: Some(Encoding::Plain.codes()),
        ..chunk(0, 0, 0, 100)
    }
}

/// The shape of an export of the columns `keys` tells of, sorted by each in turn, and of one of
/// text after them, in chunks like `texts`: `rows` rows on two nodes that pass `filter`.
fn export_sorted_by(
    keys: Vec<LeafStats>,
    rows: u64,
    texts: &ChunkMeta,
    filter: Vec<Predicate>,
    config: &PhysicalPlannerConfig,
) -> Result<Shape, PlaceError> {
    let text = keys.len() as u32;
    let key = |column| SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder::ASCENDING,
    };
    let logical = WcolLogicalPlan {
        sort: (0..text).map(key).collect(),
        filter,
        ..scan((0..=text).collect())
    };
    let columns = text + 1;
    let chunks = (0..2).flat_map(|row_group| {
        (0..columns).map(move |column| {
            let numbers = chunk(column, row_group, 0, 4_000);
            let of = if column == text { texts } else { &numbers };
            ChunkMeta {
                column,
                row_group,
                offset: u64::from(row_group * columns + column) * 8_000,
                rows: rows / 2,
                ..of.clone()
            }
        })
    });
    let text = LeafStats::of(PhysicalType::ByteArray);
    let meta = ParquetMetadataCatalog {
        leaves: keys.into_iter().chain([text]).collect(),
        ..catalog(chunks.collect())
    };
    lower_to_physical(&logical, &meta, config).map(|plan| placed(plan).shape)
}

/// A number without footer bounds has no split points, so one root sorts by it, but not on
/// Workers where the rows are more than it holds.
#[test]
fn a_sort_by_a_number_without_bounds_runs_at_one_root() {
    let double = (PhysicalType::Double, None);
    let one_root = |bytes, cross_slot| {
        let shape = sorted_export(double, 1_000, bytes, Vec::new(), &exporting(cross_slot));
        matches!(shape, Ok(Shape::Rows { .. }))
    };
    assert!(one_root(1 << 20, CrossSlot::DoRpcWcs));
    assert!(one_root(1 << 20, CrossSlot::Thread));
    assert!(one_root(1 << 30, CrossSlot::Thread));
    let isolates = exporting(CrossSlot::DoRpcWcs);
    let refused = sorted_export(double, 1_000, 1 << 30, Vec::new(), &isolates);
    let Err(PlaceError::Unsupported(why)) = refused else {
        panic!("{refused:?}");
    };
    assert!(why.ends_with("sort by another column, or add a LIMIT"));
}

/// On Workers there are as many range workers as the rows' width asks, at most 128, and more than
/// those cannot hold is refused; under a filter only as many as could hold every row, and nothing
/// is refused. Natively, with no budget known, their count alone says.
#[test]
fn range_workers_scale_with_the_rows_width_on_workers() {
    let workers = |rows, text_bytes, filter, cross_slot| {
        let integer = (PhysicalType::Int64, Some((0, 1 << 40)));
        match sorted_export(integer, rows, text_bytes, filter, &exporting(cross_slot)) {
            Ok(Shape::RangeSort { splits, .. }) => Ok(splits.len() + 1),
            Ok(shape) => panic!("{shape:?}"),
            Err(error) => Err(error.to_string()),
        }
    };
    let isolated = |rows, text| workers(rows, text, Vec::new(), CrossSlot::DoRpcWcs);
    let filtered = |rows, text| {
        let kept = vec![compare(0, CmpOp::Gt, 1)];
        workers(rows, text, kept, CrossSlot::DoRpcWcs)
    };
    let native = |rows, text| workers(rows, text, Vec::new(), CrossSlot::Thread);
    // 43 bytes a row, and the text's.
    assert_eq!(isolated(1_000, 1 << 20), Ok(2));
    assert_eq!(isolated(1_000_000, 200 << 20), Ok(5));
    assert_eq!(filtered(1_000_000, 200 << 20), Ok(2));
    assert_eq!(isolated(1_000_000, 1 << 30), Ok(19));
    assert_eq!(filtered(1_000_000, 1 << 30), Ok(19));
    assert_eq!(isolated(1_000_000, 10 << 30), Ok(128));
    assert_eq!(filtered(1_000_000, 100 << 30), Ok(128));
    let refused = isolated(1_000_000, 100 << 30).unwrap_err();
    assert!(refused.contains("select fewer columns"), "{refused}");
    // Neither the text's bytes nor many rows are refused natively.
    assert_eq!(native(1_000_000, 100 << 30), Ok(2));
    assert_eq!(native(100_000_000, 0), Ok(27));
    assert_eq!(native(1_000_000_000, 0), Ok(128));
}

/// A key of few values has a range worker for each of them, on each host, and one of one value
/// has no ranges.
#[test]
fn a_key_of_few_values_has_fewer_range_workers() {
    for cross_slot in [CrossSlot::DoRpcWcs, CrossSlot::Thread] {
        let splits = |max| {
            let key = (PhysicalType::Int64, Some((1, max)));
            let exporting = exporting(cross_slot);
            match sorted_export(key, 100_000_000, 0, Vec::new(), &exporting) {
                Ok(Shape::RangeSort { splits, .. }) => Some(splits.concat()),
                Ok(_) => None,
                Err(error) => panic!("{error:?}"),
            }
        };
        assert_eq!(splits(1), None);
        assert_eq!(splits(2), Some(vec![Literal::Int(2)]));
        assert_eq!(splits(3), Some(vec![Literal::Int(2), Literal::Int(3)]));
    }
}

/// The native host has a range worker for each of its threads while its budget has room for them
/// and the rows, and never fewer than the rows' count asks.
#[test]
fn native_range_workers_are_one_a_thread_where_the_budget_has_room() {
    let worker = shard_bytes();
    let workers = |threads, rows, text_bytes, memory| {
        let mut config = PhysicalPlannerConfig {
            max_nodes: threads,
            ..exporting(CrossSlot::Thread)
        };
        config.within(memory);
        let integer = (PhysicalType::Int64, Some((0, 1 << 40)));
        match sorted_export(integer, rows, text_bytes, Vec::new(), &config) {
            Ok(Shape::RangeSort { splits, .. }) => splits.len() + 1,
            shape => panic!("{shape:?}"),
        }
    };
    assert_eq!(workers(5, 1_000, 0, 32 * worker), 5);
    assert_eq!(workers(16, 1_000, 0, 32 * worker), 8);
    assert_eq!(workers(16, 1_000, 0, 32 * worker - 8), 7);
    assert_eq!(workers(16, 1_000, 11 * worker, 32 * worker), 8);
    assert_eq!(workers(16, 1_000, 12 * worker, 32 * worker), 7);
    assert_eq!(workers(16, 1_000, 16 * worker, 32 * worker), 2);
    assert_eq!(workers(2, 100_000_000, 0, 32 * worker), 27);
}

/// An integer and then a number without bounds splits by the integer, but only where there is room
/// for the workers beside all the rows, whose bytes the footer must tell: else one root sorts, as
/// it has always had the memory for. Where one worker does not hold the rows, there is no root.
#[test]
fn a_key_without_bounds_splits_by_those_before_it_where_the_host_has_room() {
    let worker = shard_bytes();
    let keys = || {
        let integer = LeafStats {
            int_range: Some((0, 1 << 40)),
            ..LeafStats::of(PhysicalType::Int64)
        };
        vec![integer, LeafStats::of(PhysicalType::Double)]
    };
    let workers = |rows, texts: &ChunkMeta, config: &PhysicalPlannerConfig| match export_sorted_by(
        keys(),
        rows,
        texts,
        Vec::new(),
        config,
    ) {
        Ok(Shape::RangeSort { splits, .. }) => {
            assert!(splits.iter().all(|split| split.len() == 1), "{splits:?}");
            splits.len() + 1
        }
        Ok(Shape::Rows { .. }) => 1,
        shape => panic!("{shape:?}"),
    };
    let native = |rows, texts: &ChunkMeta| {
        let mut config = PhysicalPlannerConfig {
            max_nodes: 5,
            ..exporting(CrossSlot::Thread)
        };
        config.within(32 * worker);
        workers(rows, texts, &config)
    };
    let few = text_of(worker);
    assert_eq!(native(1_000, &few), 5);
    // Twice the rows leave room for one, and the most rows split by their count alone have none.
    assert_eq!(native(1_000, &text_of(16 * worker - 64_000)), 1);
    assert_eq!(native(100_000_000, &few), 1);
    // Texts that share bytes may take many times their pages', and the last has no size.
    let encoded = |encodings| ChunkMeta {
        encodings,
        ..few.clone()
    };
    let shared = [
        encoded(Some(Encoding::Dictionary.codes())),
        encoded(Some(Encoding::DeltaByteArray.codes())),
        encoded(None),
        ChunkMeta {
            dictionary_bytes: Some(100),
            ..few.clone()
        },
        text_of(0),
    ];
    for texts in shared {
        assert_eq!(native(1_000, &texts), 1, "{texts:?}");
    }
    // With no budget, no room is known.
    assert_eq!(workers(1_000, &few, &exporting(CrossSlot::Thread)), 1);
    let isolates = exporting(CrossSlot::DoRpcWcs);
    assert_eq!(workers(1_000, &text_of(1 << 20), &isolates), 1);
    assert_eq!(workers(1_000, &text_of(1 << 30), &isolates), 18);
}

/// A host with no room for so many asks for fewer, down to a sort at the root.
#[test]
fn native_range_workers_are_at_most_as_many_as_the_host_asks_for() {
    let shape = |tasks| {
        let mut config = exporting(CrossSlot::Thread);
        config.at_most(tasks);
        let integer = (PhysicalType::Int64, Some((0, 1 << 40)));
        sorted_export(integer, 100_000_000, 0, Vec::new(), &config)
    };
    for tasks in [13, 2] {
        let Ok(Shape::RangeSort { splits, .. }) = shape(tasks) else {
            panic!("{tasks}: {:?}", shape(tasks));
        };
        assert_eq!(splits.len() + 1, tasks as usize);
    }
    for tasks in [1, 0] {
        assert!(
            matches!(shape(tasks), Ok(Shape::Rows { .. })),
            "{:?}",
            shape(tasks)
        );
    }
}

/// A ROW_NUMBER over `partition`, ordered by column 2, as column `column`.
fn row_number(column: u32, partition: Vec<u32>) -> Window {
    Window {
        column,
        function: WindowFunction::Rank {
            rank: Rank::RowNumber,
            at_most: None,
        },
        partition,
        order: vec![SortKey {
            target: SortTarget::Column(2),
            order: KeyOrder::ASCENDING,
        }],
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
    placed(lower_on(&logical, &meta, 2, config).unwrap()).shape
}

/// The native host's config with its window tasks fixed at four.
fn native_fixed() -> PhysicalPlannerConfig {
    let mut config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        ..PhysicalPlannerConfig::default()
    };
    config.hash_aggregate.reducers = Reducers::fixed(4).unwrap();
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
    one.hash_aggregate.reducers = Reducers::fixed(1).unwrap();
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
    // 100M rows of 1 byte: by rows alone, 2 Mi rows a task.
    assert_eq!(window_task_count(100_000_000, 1, &planned), 64);
    let capped = HashAggregateConfig {
        max_reducers: 32,
        ..planned.clone()
    };
    assert_eq!(window_task_count(16_000_000, 100, &capped), 32);
    // Sharing the host's memory, by rows alone.
    let shared = HashAggregateConfig {
        spill_target: SpillTarget::HostShare,
        ..planned
    };
    assert_eq!(window_task_count(16_000_000, 100, &shared), 8);
    assert_eq!(window_task_count(100_000_000, 100, &shared), 64);
}
