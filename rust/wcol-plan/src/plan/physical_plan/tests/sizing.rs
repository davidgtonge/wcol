use super::*;
use wcol_exec::tasks::reduce::program::SpillTarget;

#[test]
fn estimated_requests_follow_coalescing() {
    // Within the 128 KiB gap: one request.
    assert_eq!(
        estimated_requests(&[read_at(0, 1000), read_at(64 * 1024, 1000)]),
        1
    );
    // Far apart: two.
    assert_eq!(
        estimated_requests(&[read_at(0, 1000), read_at(10 << 20, 1000)]),
        2
    );
    // 5 MiB chunk: split at the 2 MiB request cap.
    assert_eq!(estimated_requests(&[read_at(0, 5 << 20)]), 3);
    // The last of its pieces, 1 MiB, and a chunk just after it: one request, as they are read.
    assert_eq!(
        estimated_requests(&[read_at(0, 5 << 20), read_at(5 << 20, 1000)]),
        3
    );
    assert_eq!(estimated_requests(&[]), 0);
}

#[test]
fn tiny_chunks_cost_their_requests_not_just_their_bytes() {
    let tiny = unit_cost(&[read_at(0, 100)]);
    let big = unit_cost(&[read_at(0, 2 << 20)]);
    // A 100-byte read still costs a request: within 2x of a full 2 MiB fetch.
    assert!(
        tiny >= REQUEST_COST_BYTES && big < 4 * tiny,
        "tiny {tiny} big {big}"
    );
    // Placement, shaped like full-hits Q1: 40 row groups whose column compressed to
    // almost nothing, then 4 full ones. Each unit is one request.
    let sizes: Vec<u64> = std::iter::repeat_n(100u64, 40)
        .chain([2 << 20; 4])
        .collect();
    let requests_per_node = |weights: &[u64]| {
        let mut per_node = [0usize; 4];
        for slot in assign(weights, 4) {
            per_node[slot] += 1;
        }
        per_node
    };
    let by_bytes = requests_per_node(&sizes);
    let by_cost = requests_per_node(
        &sizes
            .iter()
            .map(|&n| unit_cost(&[read_at(0, u32::try_from(n).unwrap())]))
            .collect::<Vec<_>>(),
    );
    assert!(
        by_bytes.iter().max().unwrap() >= &40,
        "bytes-only should pile tiny units: {by_bytes:?}"
    );
    assert!(
        by_cost.iter().max().unwrap() <= &14,
        "cost weights should spread requests: {by_cost:?}"
    );
}

/// The reducers of `groups` groups of `bytes` each, among `rows` rows.
fn reducers(groups: u64, rows: u64, bytes: u64) -> u32 {
    let groups = GroupBytes::of(groups, rows, bytes);
    auto_reducer_count(groups, rows, &HashAggregateConfig::default())
}

#[test]
fn few_groups_stay_on_gather_whatever_the_input_size() {
    // 9k groups fit one reducer: scans pre-aggregate on the gather plan.
    assert_eq!(reducers(9_000, 100_000_000, 128), 1);
    // Full-hits RegionID: a 131K-group footer bound is over one reducer's 16 MiB, but its
    // partials still merge in one place for less than shuffling 100M rows.
    assert_eq!(reducers(131_070, 100_000_000, 384), 1);
    // Past the gather budget, partition.
    assert!(reducers(200_000, 100_000_000, 384) > 1);
}

/// The reducers of `kib` KiB of groups, at 1 KiB each: as an estimate over 1, 10 and 100 million
/// rows, and as an upper bound, of a group for every row.
fn reducers_by_rows(kib: u64, hash: &HashAggregateConfig) -> [u32; 4] {
    [1_000_000, 10_000_000, 100_000_000, kib]
        .map(|rows| auto_reducer_count(GroupBytes::of(kib, rows, 1024), rows, hash))
}

#[test]
fn workers_gather_up_to_64_mib_and_any_bound_that_one_table_holds() {
    let config = HashAggregateConfig::default();
    for (kib, reducers) in [
        (8 << 10, [1, 1, 1, 1]),
        (16 << 10, [1, 1, 1, 1]),
        ((16 << 10) + 1, [1, 1, 1, 2]),
        (64 << 10, [1, 1, 1, 4]),
        ((64 << 10) + 1, [8, 8, 16, 8]),
        (256 << 10, [16, 16, 16, 16]),
    ] {
        assert_eq!(reducers_by_rows(kib, &config), reducers, "{kib} KiB");
    }
}

#[test]
fn past_what_it_gathers_a_native_plan_has_two_reducers_or_more() {
    let config = HashAggregateConfig {
        gather_bytes: NATIVE_GATHER_GROUP_BYTES,
        spill_target: SpillTarget::HostShare,
        ..Default::default()
    };
    for (kib, reducers) in [
        (8 << 10, [1, 1, 1, 1]),
        ((8 << 10) + 1, [2, 2, 16, 1]),
        (16 << 10, [2, 2, 16, 1]),
        ((16 << 10) + 1, [2, 2, 16, 2]),
        (64 << 10, [4, 4, 16, 4]),
        ((64 << 10) + 1, [8, 8, 16, 8]),
    ] {
        assert_eq!(reducers_by_rows(kib, &config), reducers, "{kib} KiB");
    }
    // A plan that may have one reducer gathers them all.
    let one = HashAggregateConfig {
        max_reducers: 1,
        ..config
    };
    assert_eq!(reducers_by_rows(16 << 10, &one), [1; 4]);
}

#[test]
fn partitioned_aggregates_scale_with_input_rows() {
    // Memory alone asks for 8; 100M rows at 8M per reducer asks for 16.
    let groups = 8 * 16 * 1024 * 1024 / 128;
    assert_eq!(reducers(groups, 100_000_000, 128), 16);
    // Small input keeps the memory count.
    assert_eq!(reducers(groups, 2_000_000, 128), 8);
}

#[test]
fn groups_past_what_the_most_reducers_hold_take_that_many() {
    // Keys without a footer bound fall back to the row count: 100M groups exceed every
    // reducer count, but the bound says nothing about the real (filtered) group count.
    assert_eq!(reducers(100_000_000, 100_000_000, 128), 128);
    // Footer bounds put 50M groups in 100M rows: more state than 128 reducers hold, who spill.
    assert_eq!(reducers(50_000_000, 100_000_000, 128), 128);
}

#[test]
fn a_memory_budget_bounds_the_reducers_and_shares_the_scans_part() {
    let within = |memory: u64| {
        let mut config = PhysicalPlannerConfig::for_coordinator(4);
        config.within(memory);
        config
    };
    // 256 MiB holds sixteen 16 MiB tables; the scans' floors may take 160 MiB of it.
    let small = within(256 << 20);
    assert_eq!(small.hash_aggregate.max_reducers, 16);
    let held = |graph, scans| Some(GraphMemory { graph, scans });
    assert_eq!(small.memory, held(256 << 20, 160 << 20));
    // A few GiB leave the reducers as the stream limit has them.
    let large = within(12 << 30);
    assert_eq!(large.hash_aggregate.max_reducers, 128);
    assert_eq!(large.memory, held(12 << 30, (12 << 30) / 8 * 5));
    // Less than one table's memory still plans one reducer.
    assert_eq!(within(1 << 20).hash_aggregate.max_reducers, 1);
    // A shard's sink holds a row group, about 85 MiB: the 3/8 the scans leave of 1 GiB hold
    // four, of 12 GiB thirty-two, and of 256 MiB one.
    assert_eq!(within(1 << 30).hash_aggregate.max_shards, 4);
    assert_eq!(large.hash_aggregate.max_shards, 32);
    assert_eq!(small.hash_aggregate.max_shards, 1);
    assert_eq!(
        PhysicalPlannerConfig::default().hash_aggregate.max_shards,
        128
    );
}

/// A host with no room for a stage's tasks asks for fewer: it never gets more than it had.
#[test]
fn a_host_asks_for_at_most_so_many_tasks() {
    let mut config = PhysicalPlannerConfig::for_coordinator(4);
    config.within(1 << 30);
    config.at_most(8);
    let hash = &config.hash_aggregate;
    assert_eq!((hash.max_reducers, hash.max_shards), (8, 4));
    assert_eq!(join_task_count(u64::MAX, 1, hash), 8);
    config.at_most(1);
    let hash = &config.hash_aggregate;
    assert_eq!((hash.max_reducers, hash.max_shards), (1, 1));
    assert_eq!(join_task_count(u64::MAX, 1, hash), 1);
}

#[test]
fn the_cap_is_the_largest_power_of_two_within_the_stream_limit() {
    assert_eq!(largest_reducer_count(128), 128);
    assert_eq!(largest_reducer_count(100), 64);
    assert_eq!(largest_reducer_count(64), 64);
    assert_eq!(largest_reducer_count(5), 4);
    assert_eq!(largest_reducer_count(0), 1);
}

/// As a step's table is, where the step writes no rows.
#[test]
fn a_table_without_a_row_group_is_scanned_as_one_of_no_rows() {
    let config = PhysicalPlannerConfig::default();
    let table = catalog(Vec::new());
    let plan = placed(lower_on(&scan(vec![0, 1]), &table, 4, &config).unwrap());
    let scans: Vec<_> = plan.scans.values().collect();
    let [scan] = scans.as_slice() else {
        panic!("{} scans", scans.len());
    };
    let [group] = scan.groups.as_slice() else {
        panic!("{} row groups", scan.groups.len());
    };
    let columns: Vec<_> = group.chunks.iter().map(|chunk| chunk.column).collect();
    assert_eq!((group.rows, columns), (0, vec![0, 1]));
    assert!(scan.fetches.is_empty(), "none of its bytes are read");
}

#[test]
fn row_groups_whose_bounds_exclude_the_filter_are_not_read() {
    // Column 0 is sorted: row group N holds 10N..=10N+9. Column 1 has no bounds.
    let chunks = (0..4)
        .flat_map(|group| {
            [
                bounded(0, group, i64::from(group) * 10, i64::from(group) * 10 + 9),
                chunk(1, group, u64::from(group) * 100 + 50, 10),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(
        pruned_scan(vec![compare(0, CmpOp::Eq, 25)], chunks.clone()),
        vec![2]
    );
    assert_eq!(
        pruned_scan(vec![compare(0, CmpOp::GtEq, 19)], chunks.clone()),
        vec![1, 2, 3]
    );
    assert_eq!(
        pruned_scan(vec![compare(0, CmpOp::Lt, 10)], chunks.clone()),
        vec![0]
    );
    let in_list = Predicate::In {
        column: 0,
        values: vec![Literal::Int(5), Literal::Int(35)],
        negated: false,
    };
    assert_eq!(pruned_scan(vec![in_list], chunks.clone()), vec![0, 3]);
    assert_eq!(
        pruned_scan(vec![compare(1, CmpOp::Eq, 25)], chunks.clone()),
        vec![0, 1, 2, 3],
        "a column without bounds prunes nothing"
    );
    // An OR passes over a row group only where none of its branches passes.
    let either = Predicate::Or(vec![
        vec![compare(0, CmpOp::Lt, 10)],
        vec![compare(0, CmpOp::Gt, 25), compare(0, CmpOp::Lt, 30)],
    ]);
    assert_eq!(pruned_scan(vec![either], chunks.clone()), vec![0, 2]);
    let unbounded = Predicate::Or(vec![
        vec![compare(0, CmpOp::Eq, 5)],
        vec![compare(1, CmpOp::Eq, 35)],
    ]);
    assert_eq!(
        pruned_scan(vec![unbounded.clone()], chunks.clone()),
        vec![0, 1, 2, 3]
    );
    let both = vec![compare(0, CmpOp::GtEq, 10), unbounded];
    assert_eq!(pruned_scan(both, chunks.clone()), vec![1, 2, 3]);
    assert_eq!(
        pruned_scan(vec![compare(0, CmpOp::Eq, 99)], chunks),
        vec![0],
        "with every row group pruned one stays, and it filters to nothing"
    );
}

/// A file that lacks a column has one value of it in all its rows, or NULL: it is read only for a
/// filter that passes them.
#[test]
fn an_object_whose_constant_fails_a_filter_is_not_read() {
    let object = |value: Option<&[u8]>, int_range| {
        let absent = ChunkMeta {
            length: 0,
            int_range,
            ..chunk(0, 0, 0, 10)
        };
        let constants = value.map(|value| (0, Some(value.into())));
        ParquetObject {
            constants: constants.into_iter().collect(),
            ..ParquetObject::of_chunks("object", vec![absent, chunk(1, 0, 50, 10)])
        }
    };
    let named = |(at, object): (u32, ParquetObject)| ParquetObject {
        object_id: at.to_string(),
        ..object
    };
    let read = |physical, objects: [ParquetObject; 3], test: Predicate| -> Vec<usize> {
        let metadata = ParquetMetadataCatalog {
            row_id: None,
            objects: (0..).zip(objects).map(named).collect(),
            leaves: vec![LeafStats::of(physical), LeafStats::of(PhysicalType::Int64)],
        };
        let plan = WcolLogicalPlan {
            filter: vec![test],
            ..scan(vec![0, 1])
        };
        let units = resolve(&plan, &metadata).unwrap();
        units.iter().map(|unit| unit.source.into()).collect()
    };
    let is_null = |negated| Predicate::IsNull { column: 0, negated };

    let int = |value: i64| object(Some(&value.to_le_bytes()), Some((value, value)));
    let ints = |test| {
        read(
            PhysicalType::Int64,
            [int(5), object(None, None), int(7)],
            test,
        )
    };
    assert_eq!(ints(compare(0, CmpOp::Eq, 7)), [2]);
    assert_eq!(ints(compare(0, CmpOp::NotEq, 7)), [0]);
    assert_eq!(ints(compare(0, CmpOp::Lt, 9)), [0, 2]);
    assert_eq!(ints(is_null(false)), [1]);
    assert_eq!(ints(is_null(true)), [0, 2]);
    let either = Predicate::Or(vec![vec![is_null(false)], vec![compare(0, CmpOp::Eq, 5)]]);
    assert_eq!(ints(either), [0, 1]);

    let text = |value: &str| object(Some(value.as_bytes()), None);
    let objects = || [text("Oslo"), object(None, None), text("")];
    let texts = |test| read(PhysicalType::ByteArray, objects(), test);
    let is = |value: &str, op| Predicate::Compare {
        column: 0,
        op,
        value: Literal::Text(value.into()),
    };
    assert_eq!(texts(is("Oslo", CmpOp::Eq)), [0]);
    assert_eq!(texts(is("", CmpOp::Eq)), [2]);
    assert_eq!(texts(is("M", CmpOp::Gt)), [0]);
    assert_eq!(texts(is_null(true)), [0, 2]);

    // A float's constant rules out none, but is still not NULL.
    let float = |value: f64| object(Some(&value.to_le_bytes()), None);
    let objects = || [float(1.0), object(None, None), float(2.0)];
    let floats = |test| read(PhysicalType::Double, objects(), test);
    assert_eq!(floats(compare(0, CmpOp::Eq, 2)), [0, 2]);
    assert_eq!(floats(is_null(false)), [1]);
}

/// The plans that write one table in turn write no more files than a JOIN's graph that reads two
/// such tables scans.
#[test]
fn plans_of_one_table_share_its_files() {
    use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
    for plans in [1, 3, 32] {
        let mut config = PhysicalPlannerConfig::default();
        config.share_files(plans);
        let files = config.max_nodes.max(config.hash_aggregate.max_shards) as usize;
        assert!(
            files > 0 && 2 * files * plans <= MAX_STREAM_INPUT_PORTS,
            "{files}"
        );
    }
}

/// A setting its host left at 0, or reducers past a task's streams, is the host's bug, and the
/// refusal names the setting.
#[test]
fn a_bad_setting_is_a_bug_that_names_it() {
    use wcol_data::error::{ErrorClass, WcolError};
    use wcol_exec::tasks::finalise::coordinator::ExportFormat;
    use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
    type Set = fn(&mut PhysicalPlannerConfig);
    let zero_rows = ExportFormat::plain(0);
    let positive: [(Set, &str); 7] = [
        (|c| c.read_window.reads = 0, "read_window.reads"),
        (|c| c.min_bytes_per_node = 0, "min_bytes_per_node"),
        (|c| c.max_nodes = 0, "max_nodes"),
        (
            |c| c.hash_aggregate.max_reducers = 0,
            "hash_aggregate.max_reducers",
        ),
        (
            |c| c.hash_aggregate.max_shards = 0,
            "hash_aggregate.max_shards",
        ),
        (
            |c| c.hash_aggregate.spill_target = SpillTarget::Bytes(0),
            "hash_aggregate.spill_target",
        ),
        (|_| (), "parquet.row_group_rows"),
    ];
    let said = |config: &PhysicalPlannerConfig| {
        let error = WcolError::from(config.validate().unwrap_err());
        assert_eq!(error.class(), ErrorClass::Bug);
        error.as_str().to_string()
    };
    for (set, setting) in positive {
        let mut config = PhysicalPlannerConfig::default();
        set(&mut config);
        if setting == "parquet.row_group_rows" {
            config.sink = Sink::Parquet(zero_rows);
        }
        let expected = format!("planner config: {setting} must be positive");
        assert_eq!(said(&config), expected);
    }
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.max_reducers = MAX_STREAM_INPUT_PORTS as u32 + 1;
    let past =
        "planner config: hash_aggregate.max_reducers exceeds the per-node input stream limit";
    assert_eq!(said(&config), past);
    let config = PhysicalPlannerConfig {
        max_nodes: MAX_STREAM_INPUT_PORTS as u32 + 1,
        ..PhysicalPlannerConfig::default()
    };
    let past = "planner config: max_nodes exceeds per-node input stream limit";
    assert_eq!(said(&config), past);
    assert_eq!(PhysicalPlannerConfig::default().validate(), Ok(()));
}

/// A scan's 128 output streams are shared by an aggregate's families: a count for containers, 64
/// of them, stands for one family and for two, which it was measured with.
#[test]
fn what_a_host_prefers_is_cut_to_the_streams_of_each_family() {
    let Reducers::Preferred(count) = Reducers::preferred(64).unwrap() else {
        panic!("not preferred");
    };
    let within = [1, 2, 3, 4, 5, 128].map(|families| preferred_reducers(count, 128 / families));
    assert_eq!(within, [64, 64, 32, 32, 16, 1]);
}
