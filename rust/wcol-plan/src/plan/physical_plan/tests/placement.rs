use super::*;
use wcol_exec::program::types::KeyOrder;

#[test]
fn q1_sized_scan_is_one_node_and_a_full_file_uses_several() {
    let config = PhysicalPlannerConfig::for_coordinator(32);
    assert_eq!(planned_node_slots(25_000, &config), 1);
    assert!(planned_node_slots(256 * 1024, &config) > 1);
    let allowed: Vec<NodeId> = (0..32).map(NodeId).collect();
    let q1 = placed(
        lower_to_physical(
            &sum_column(),
            &catalog(vec![chunk(0, 0, 0, 25_000)]),
            &allowed,
            &config,
        )
        .unwrap(),
    );
    assert_eq!(q1.scans.len(), 1, "Q1 is about 25 KB and stays on one node");
    assert_eq!(read_bytes(&q1), 25_000);
    let full = placed(
        lower_to_physical(
            &sum_column(),
            &catalog(
                (0..8)
                    .map(|row_group| chunk(0, row_group, u64::from(row_group) * 200_000, 64 * 1024))
                    .collect(),
            ),
            &allowed,
            &config,
        )
        .unwrap(),
    );
    assert!(
        full.scans.len() > 1,
        "full file planned {} nodes",
        full.scans.len()
    );
}

/// The row groups `logical` reads of four of ten rows each.
fn read_groups(logical: WcolLogicalPlan) -> Vec<u32> {
    let chunks = (0..4)
        .map(|row_group| chunk(0, row_group, u64::from(row_group) * 200_000, 64 * 1024))
        .collect();
    let config = PhysicalPlannerConfig::for_coordinator(4);
    let plan = lower_to_physical(&logical, &catalog(chunks), &nodes(4), &config);
    let scans = placed(plan.unwrap()).scans;
    let mut groups: Vec<u32> = scans
        .values()
        .flat_map(|scan| scan.groups.iter().map(|group| group.row_group))
        .collect();
    groups.sort_unstable();
    groups
}

#[test]
fn an_unordered_limit_reads_the_first_row_groups_that_hold_its_rows() {
    let limited = |skip, fetch| WcolLogicalPlan {
        limit: Some(Limit { skip, fetch }),
        ..scan(vec![0])
    };
    assert_eq!(read_groups(limited(0, Some(0))), [0]);
    assert_eq!(read_groups(limited(0, Some(10))), [0]);
    assert_eq!(read_groups(limited(0, Some(11))), [0, 1]);
    assert_eq!(read_groups(limited(15, Some(10))), [0, 1, 2]);
    assert_eq!(read_groups(limited(15, Some(100))), [0, 1, 2, 3]);
    assert_eq!(read_groups(limited(15, None)), [0, 1, 2, 3]);
    // The rows a filter keeps, or an order puts first, may be in any of them.
    let filtered = WcolLogicalPlan {
        filter: vec![compare(0, CmpOp::Gt, 5)],
        ..limited(0, Some(1))
    };
    assert_eq!(read_groups(filtered), [0, 1, 2, 3]);
    let ordered = WcolLogicalPlan {
        sort: vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }],
        ..limited(0, Some(1))
    };
    assert_eq!(read_groups(ordered), [0, 1, 2, 3]);
}

#[test]
fn distributed_aggregate_coalesces_inside_each_node() {
    let logical = example();
    let meta = catalog(nearby_groups());
    let plan = placed(
        lower_to_physical(
            &logical,
            &meta,
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(read_bytes(&plan), 64 * 6);
    assert_eq!(plan.scans.len(), 2);
    for scan in plan.scans.values() {
        // Each node's one row group: its three chunks, and the gaps between them, in one
        // fetch.
        let [fetch] = &scan.fetches[..] else {
            panic!("{scan:?}");
        };
        assert_eq!(fetch.length, 264);
        let [group] = &scan.groups[..] else {
            panic!("{scan:?}");
        };
        assert_eq!(fetch.row_groups, [group.row_group]);
    }

    let Shape::Gather(merge) = &plan.shape else {
        panic!("{plan:?}");
    };
    assert_eq!(merge.aggregate.group_by, vec![0]);
    assert_eq!(merge.aggregate.aggregates[0].kind, AggKind::Avg);
    assert_eq!(plan.filter, logical.filter);
    assert_eq!(plan.scans.len(), 2);
    assert!(plan
        .scans
        .values()
        .flat_map(|scan| &scan.groups)
        .all(|group| columns(group) == [0, 1, 2]));

    let again = placed(
        lower_to_physical(
            &logical,
            &meta,
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(plan, again);
    let mut reversed = nearby_groups();
    reversed.reverse();
    let shuffled = placed(
        lower_to_physical(
            &logical,
            &catalog(reversed),
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(plan, shuffled);
}

#[test]
fn node_shares_give_every_object_a_node_and_the_rest_by_weight() {
    assert_eq!(node_shares(&[10, 10, 10], 3), vec![1, 1, 1]);
    assert_eq!(node_shares(&[30, 10], 6), vec![4, 2]);
    assert_eq!(node_shares(&[1, 1, 100], 5), vec![1, 1, 3]);
    assert_eq!(node_shares(&[7], 4), vec![4]);
    assert_eq!(node_shares(&[0, 0], 3).iter().sum::<usize>(), 3);
}

/// Tables of objects of these row groups, each row group of about 1.5 MB but an object's of one,
/// which has a twentieth, as a file of 5,000 rows beside row groups of 100,000.
#[test]
fn a_large_object_beside_a_few_small_ones_is_split_across_their_nodes() {
    let shares = |row_groups: &[usize], nodes: usize| {
        let weight = |&count: &usize| if count == 1 { 74_500 } else { 1_490_000 };
        let weights: Vec<u64> = (row_groups.iter())
            .flat_map(|count| vec![weight(count); *count])
            .collect();
        let ends = row_groups.iter().scan(0, |end, count| {
            *end += count;
            Some(*end - count..*end)
        });
        object_shares(&weights, &ends.collect::<Vec<_>>(), nodes)
    };
    // One node of four would read all but 0.1% of the table, and nine of 48 would.
    assert_eq!(shares(&[1, 500, 1, 1], 4), None);
    assert_eq!(shares(&[&[1; 19][..], &[500], &[1; 20]].concat(), 48), None);
    // Objects not far from one size keep their nodes.
    assert_eq!(shares(&[100, 200, 400], 4), Some(vec![1, 1, 2]));
    assert_eq!(shares(&[10; 100], 100), Some(vec![1; 100]));
    assert!(shares(&[10; 100], 128).is_some());
    // So does a table of one object, however few its units.
    assert_eq!(shares(&[500], 4), Some(vec![4]));
    assert_eq!(shares(&[3], 48), Some(vec![48]));
    // More objects than nodes share them.
    assert_eq!(shares(&[10; 100], 4), None);
}

#[test]
fn a_scan_node_reads_one_object_of_a_split_table_while_there_are_enough() {
    let logical = scan(vec![0]);
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        ..PhysicalPlannerConfig::for_coordinator(16)
    };
    // More nodes than objects: objects split across nodes, never shared by one.
    let plan =
        placed(lower_to_physical(&logical, &split_catalog(3, 4), &nodes(6), &config).unwrap());
    let by_node = groups_per_node(&plan);
    assert_eq!(by_node.len(), 6);
    let one_object = |groups: &Vec<(u16, u32)>| groups.iter().all(|group| group.0 == groups[0].0);
    assert!(by_node.iter().all(one_object), "{by_node:?}");
    assert_eq!(by_node.concat().len(), 12);
    // As many nodes as objects: one each.
    let plan =
        placed(lower_to_physical(&logical, &split_catalog(4, 2), &nodes(4), &config).unwrap());
    let by_node = groups_per_node(&plan);
    let each: Vec<_> = (0..4)
        .map(|object| vec![(object, 0), (object, 1)])
        .collect();
    assert_eq!(by_node, each);
    // A tiny table still gets a node per object.
    let plan = placed(
        lower_to_physical(
            &logical,
            &split_catalog(3, 1),
            &nodes(8),
            &PhysicalPlannerConfig::for_coordinator(16),
        )
        .unwrap(),
    );
    assert_eq!(groups_per_node(&plan).len(), 3);
}

#[test]
fn a_chunk_longer_than_a_scan_reads_is_refused() {
    let err = lower_to_physical(
        &scan(vec![0]),
        &catalog(vec![chunk(0, 0, 0, 1 << 32)]),
        &nodes(1),
        &PhysicalPlannerConfig::default(),
    );
    assert_eq!(err, Err(PlaceError::Overflow));
}

/// Row groups of one weight are dealt evenly, in the table's order, whichever file they are in,
/// and no fetch joins two files.
#[test]
fn more_objects_than_scan_nodes_share_nodes() {
    let logical = scan(vec![0]);
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        ..PhysicalPlannerConfig::for_coordinator(16)
    };
    let plan =
        placed(lower_to_physical(&logical, &split_catalog(12, 1), &nodes(4), &config).unwrap());
    let by_node = groups_per_node(&plan);
    assert_eq!(by_node.iter().map(Vec::len).collect::<Vec<_>>(), [3; 4]);
    let every: Vec<_> = (0..12).map(|object| (object, 0)).collect();
    assert_eq!(by_node.concat(), every);
    assert_eq!(fetches(&plan).len(), 12);
    let plan = split_catalog(1000, 1);
    let plan = placed(lower_to_physical(&logical, &plan, &nodes(16), &config).unwrap());
    let by_node = groups_per_node(&plan);
    assert_eq!((by_node.len(), by_node.concat().len()), (16, 1000));
    assert_eq!(by_node.iter().map(Vec::len).max(), Some(63));
    // One node reads a file and a half.
    let plan =
        placed(lower_to_physical(&logical, &split_catalog(3, 2), &nodes(2), &config).unwrap());
    assert_eq!(
        groups_per_node(&plan),
        [[(0, 0), (0, 1), (1, 0)], [(1, 1), (2, 0), (2, 1)]]
    );
}

#[test]
fn gap_and_request_cap_bound_fetches() {
    let logical = scan(vec![0]);
    let wide = catalog(vec![
        chunk(0, 0, 0, 64),
        chunk(0, 1, 64 + 128 * 1024 + 1, 64),
    ]);
    let split = placed(
        lower_to_physical(
            &logical,
            &wide,
            &nodes(1),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(fetches(&split).len(), 2);
    assert_eq!(
        fetches(&split)
            .iter()
            .map(|fetch| fetch.length)
            .sum::<u64>(),
        128
    );

    let touching = catalog(vec![chunk(0, 0, 0, 64), chunk(0, 1, 64 + 128 * 1024, 64)]);
    let merged = placed(
        lower_to_physical(
            &logical,
            &touching,
            &nodes(1),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    let merged = fetches(&merged);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].length, 128 * 1024 + 128);
    assert_eq!(merged[0].row_groups, [0, 1]);

    let fat = catalog(vec![
        chunk(0, 0, 0, 1_500_000),
        chunk(0, 1, 1_500_000 + 100, 1_500_000),
    ]);
    let capped = placed(
        lower_to_physical(&logical, &fat, &nodes(1), &PhysicalPlannerConfig::default()).unwrap(),
    );
    let capped = fetches(&capped);
    assert_eq!(capped.len(), 2);
    assert!(capped.iter().all(|fetch| fetch.length <= 2 * 1024 * 1024));

    let huge = catalog(vec![chunk(0, 0, 0, 3 * 1024 * 1024)]);
    let one = placed(
        lower_to_physical(
            &logical,
            &huge,
            &nodes(1),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    let one = fetches(&one);
    assert_eq!(one.len(), 2);
    assert!(one.iter().all(|fetch| fetch.length <= 2 * 1024 * 1024));
    assert_eq!(
        one.iter().map(|fetch| fetch.length).sum::<u64>(),
        3 * 1024 * 1024
    );
    assert!(one.iter().all(|fetch| fetch.row_groups == [0]));
}

#[test]
fn metadata_count_star_without_columns_is_footer_only() {
    let count = AggExpr {
        kind: AggKind::CountStar,
        column: None,
        offset: 0,
    };
    let meta = catalog(vec![chunk(0, 0, 0, 64), chunk(0, 1, 10_000, 64)]);
    // The one row a limit keeps or drops is still the footer's: a scan of no column has no
    // rows to count.
    for limit in [
        None,
        Some(Limit {
            skip: 0,
            fetch: Some(0),
        }),
    ] {
        let logical = WcolLogicalPlan {
            limit,
            ..grouped(Vec::new(), Vec::new(), vec![count])
        };
        let plan = lower_to_physical(
            &logical,
            &meta,
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap();
        let (values, computed) = (vec![20], Vec::new());
        let footer = WcolPhysicalPlan::Footer {
            values,
            computed,
            limit,
        };
        assert_eq!(plan, footer);
    }
}

#[test]
fn min_max_need_bounds_on_every_chunk() {
    let aggregates = [AggKind::Min, AggKind::Max]
        .into_iter()
        .map(|kind| AggExpr {
            kind,
            column: Some(0),
            offset: 0,
        })
        .collect();
    let min_max = grouped(vec![0], Vec::new(), aggregates);
    let plan_with = |ranges: [Option<(i64, i64)>; 2]| {
        let mut meta = catalog(
            ranges
                .iter()
                .enumerate()
                .map(|(group, range)| ChunkMeta {
                    int_range: *range,
                    ..chunk(0, group as u32, group as u64 * 10_000, 64)
                })
                .collect(),
        );
        meta.leaves = vec![LeafStats::of(PhysicalType::Int32)];
        lower_to_physical(
            &min_max,
            &meta,
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap()
    };
    let both = plan_with([Some((5, 9)), Some((-3, 7))]);
    assert_eq!(
        both,
        WcolPhysicalPlan::Footer {
            values: vec![-3, 9],
            computed: Vec::new(),
            limit: None,
        }
    );
    // One chunk without bounds may hold anything: read the column.
    let partial = placed(plan_with([Some((5, 9)), None]));
    assert!(matches!(partial.shape, Shape::Gather(_)), "{partial:?}");
    assert!(!fetches(&partial).is_empty());
}

#[test]
fn balanced_assign_minimises_max_load() {
    let weights = [6u64, 12, 12, 6];
    for node_count in 1..=4 {
        let slots = assign(&weights, node_count);
        let mut loads = vec![0u64; node_count];
        for (&weight, &slot) in weights.iter().zip(slots.iter()) {
            loads[slot] += weight;
        }
        let max_load = *loads.iter().max().unwrap_or(&0);
        let brute = brute_min_max_load(&weights, node_count);
        assert_eq!(max_load, brute, "node_count={node_count}");
    }
}

#[test]
fn dependent_columns_stay_on_the_same_node() {
    let mut chunks = Vec::new();
    for row_group in 0..2 {
        let base = u64::from(row_group) * 10_000_000;
        chunks.push(chunk(0, row_group, base, 32));
        chunks.push(chunk(1, row_group, base + 5_000_000, 32));
    }
    let plan = placed(
        lower_to_physical(
            &example_two_columns(),
            &catalog(chunks),
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert_eq!(fetches(&plan).len(), 4);
    let mut seen = [0u32, 0];
    for scan in plan.scans.values() {
        let [group] = &scan.groups[..] else {
            panic!("{scan:?}");
        };
        assert_eq!(columns(group), [0, 1]);
        seen[group.row_group as usize] += 1;
    }
    assert_eq!(seen, [1, 1]);
}

#[test]
fn placement_keeps_adjacent_row_groups_and_balances_bytes() {
    let chunks = (0..4)
        .map(|row_group| chunk(0, row_group, u64::from(row_group) * 10_000, 100))
        .collect();
    let logical = scan(vec![0]);
    let plan = placed(
        lower_to_physical(
            &logical,
            &catalog(chunks),
            &nodes(2),
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    let groups = decode_row_groups(&plan);
    assert_eq!(groups, vec![vec![0, 1], vec![2, 3]]);
    let bytes: Vec<u64> = plan.scans.values().map(scan_bytes).collect();
    assert_eq!(bytes[0], bytes[1]);
}
