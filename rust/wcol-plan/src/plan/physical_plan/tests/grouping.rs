use super::*;
use wcol_exec::program::compute::{ArithOp, ColumnExpr, Computed, TextMap, Type, Value};
use wcol_exec::tasks::finalise::coordinator::ExportFormat;

#[test]
fn unknown_cardinality_uses_source_rows() {
    let meta = million_row_keys();
    assert_eq!(
        estimated_distinct_groups(&[0, 1], &meta, 1_000_000),
        1_000_000
    );
    let plan = placed(
        lower_on(
            &grouped_count(vec![0, 1]),
            &meta,
            1,
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    // 1M groups at ESTIMATED_GROUP_BYTES (384) over the 16 MiB default target need 23
    // reducers, rounded up to a power of two.
    assert_eq!(hash(&plan).map(|(_, partitions)| partitions), Some(32));
    let need = GroupBytes::UpperBound(1_000_000 * ESTIMATED_GROUP_BYTES);
    assert_eq!(plan.estimated_group_bytes, need);
}

#[test]
fn small_domain_product_stays_on_gather() {
    let mut meta = million_row_keys();
    meta.leaves[0].distinct_upper = Some(20);
    meta.leaves[1].distinct_upper = Some(50);
    assert_eq!(estimated_distinct_groups(&[0, 1], &meta, 1_000_000), 1_000);
    let plan = placed(
        lower_on(
            &grouped_count(vec![0, 1]),
            &meta,
            1,
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert!(matches!(plan.shape, Shape::Gather(_)), "{plan:?}");
    let need = GroupBytes::Estimate(1_000 * ESTIMATED_GROUP_BYTES);
    assert_eq!(plan.estimated_group_bytes, need);
}

#[test]
fn boolean_key_is_a_known_small_domain() {
    let mut meta = million_row_keys();
    meta.leaves[0].physical = Some(PhysicalType::Boolean);
    meta.leaves[1].distinct_upper = Some(4);
    assert_eq!(estimated_distinct_groups(&[0, 1], &meta, 1_000_000), 8);
    let plan = placed(
        lower_on(
            &grouped_count(vec![0, 1]),
            &meta,
            1,
            &PhysicalPlannerConfig::default(),
        )
        .unwrap(),
    );
    assert!(matches!(plan.shape, Shape::Gather(_)), "{plan:?}");
}

#[test]
fn grouped_count_distinct_hashes_on_group_keys() {
    let config = four_reducers();
    let plan =
        placed(lower_on(&grouped_distinct(vec![0], false), &few_groups(), 1, &config).unwrap());
    assert_eq!(
        hash(&plan),
        Some((HashKeys::GroupsAndValue(1), 4)),
        "{plan:?}"
    );
}

#[test]
fn global_count_distinct_hashes_on_the_value() {
    let config = four_reducers();
    let plan = placed(
        lower_on(
            &grouped_distinct(vec![], false),
            &million_row_keys(),
            1,
            &config,
        )
        .unwrap(),
    );
    assert_eq!(
        hash(&plan),
        Some((HashKeys::GroupsAndValue(1), 4)),
        "{plan:?}"
    );
}

#[test]
fn mixed_distinct_and_count_hash_on_the_group_and_the_value() {
    let config = four_reducers();
    let plan =
        placed(lower_on(&grouped_distinct(vec![0], true), &few_groups(), 1, &config).unwrap());
    assert_eq!(
        hash(&plan),
        Some((HashKeys::GroupsAndValue(1), 4)),
        "{plan:?}"
    );
}

#[test]
fn a_small_dictionary_keeps_the_value_in_the_keys() {
    // Q10: MobilePhoneModel has no bound, but its dictionary pages are tiny.
    let config = four_reducers();
    let keys_for = |dictionary: u64| {
        let mut meta = million_row_keys();
        for leaf in &mut meta.leaves {
            leaf.dictionary_bytes = Some(dictionary);
        }
        let plan = placed(lower_on(&grouped_distinct(vec![0], false), &meta, 1, &config).unwrap());
        hash(&plan).unwrap().0
    };
    assert_eq!(keys_for(829), HashKeys::GroupsAndValue(1));
    assert_eq!(keys_for(600_000), HashKeys::Groups);
}

/// A key computed from a text has no bound either. Its lengths are few whatever the text, as is
/// what is computed from them; its mapped values are as few as the text's own.
#[test]
fn a_computed_key_keeps_the_value_in_the_keys_where_its_values_are_few() {
    let config = four_reducers();
    let lengths = ColumnExpr::CharLength { text: 0 };
    let lower = ColumnExpr::MapText {
        text: 0,
        map: TextMap::Lower,
    };
    let bucket = |of: u32, by: u32| ColumnExpr::Arith {
        op: ArithOp::Div,
        left: of,
        right: by,
        of: Type::Int,
    };
    let twenty = ColumnExpr::Constant(Value::Int(20));
    let keys_for = |dictionary: u64, exprs: Vec<ColumnExpr>| {
        let mut meta = million_row_keys();
        meta.leaves[0].physical = Some(PhysicalType::ByteArray);
        meta.leaves[0].dictionary_bytes = Some(dictionary);
        let computed: Vec<_> = (10..)
            .zip(exprs)
            .map(|(id, expr)| Computed { id, expr })
            .collect();
        let key = computed.last().unwrap().id;
        let plan = WcolLogicalPlan {
            computed,
            ..grouped_distinct(vec![key], false)
        };
        hash(&placed(lower_on(&plan, &meta, 1, &config).unwrap()))
            .unwrap()
            .0
    };
    let (few, many) = (829, 600_000);
    let spread = HashKeys::GroupsAndValue(1);
    assert_eq!(keys_for(many, vec![lengths.clone()]), spread);
    let buckets = vec![lengths, twenty, bucket(10, 11)];
    assert_eq!(keys_for(many, buckets), spread);
    assert_eq!(keys_for(few, vec![lower.clone()]), spread);
    assert_eq!(keys_for(many, vec![lower]), HashKeys::Groups);
}

/// Without ORDER BY or LIMIT, each partition of many groups writes its own Parquet shard. Few are
/// spread by value too, as an answer's are, however much of the rows one of them has, and one
/// finaliser writes them.
#[test]
fn a_distinct_is_written_as_shards_only_of_many_groups() {
    let config = PhysicalPlannerConfig {
        sink: Sink::Parquet(ExportFormat::plain(4096)),
        ..four_reducers()
    };
    let written = |meta: &ParquetMetadataCatalog| {
        let distinct = grouped_distinct(vec![0], true);
        let plan = placed(lower_on(&distinct, meta, 1, &config).unwrap());
        let Shape::Hash { merge, .. } = &plan.shape else {
            panic!("{plan:?}");
        };
        (hash(&plan).unwrap(), merge.writers)
    };
    let few = (HashKeys::GroupsAndValue(1), 4);
    assert_eq!(written(&few_groups()), (few, Writers::One));
    assert_eq!(
        written(&million_row_keys()),
        ((HashKeys::Groups, 4), Writers::EachPartition)
    );
}

/// Memory that holds one writer has no room for reducers beside it, however few the groups: the
/// scans pre-aggregate for one finaliser.
#[test]
fn a_distinct_written_where_memory_holds_one_writer_is_gathered() {
    let gathered = |max_shards: u32| {
        let mut config = PhysicalPlannerConfig {
            sink: Sink::Parquet(ExportFormat::plain(4096)),
            ..PhysicalPlannerConfig::for_coordinator(4)
        };
        config.hash_aggregate.max_shards = max_shards;
        let distinct = grouped_distinct(vec![0], true);
        let plan = lower_on(&distinct, &few_groups(), 1, &config).unwrap();
        matches!(placed(plan).shape, Shape::Gather(_))
    };
    assert!(gathered(1));
    assert!(!gathered(4));
}

#[test]
fn many_groups_partition_a_distinct_on_the_group_alone() {
    // Q13: an unbounded SearchPhrase has far more groups than reducers. Each group then
    // sits whole on one reducer, so its distinct count is final there.
    let config = four_reducers();
    for extra_count in [false, true] {
        let plan = placed(
            lower_on(
                &grouped_distinct(vec![0], extra_count),
                &million_row_keys(),
                1,
                &config,
            )
            .unwrap(),
        );
        assert_eq!(hash(&plan), Some((HashKeys::Groups, 4)), "{plan:?}");
    }
}

#[test]
fn mixed_distinct_partitions_when_the_value_has_no_bound() {
    // A footer bound on the GROUP BY column alone used to keep Q9 on the gather plan.
    // The distinct value is part of the state, so a missing bound partitions.
    let meta = few_groups();
    let config = PhysicalPlannerConfig::default();
    let plan = placed(lower_on(&grouped_distinct(vec![0], true), &meta, 1, &config).unwrap());
    let (keys, partitions) = hash(&plan).unwrap();
    assert!(partitions > 1);
    assert_eq!(keys, HashKeys::GroupsAndValue(1));
}

#[test]
fn small_mixed_distinct_stays_on_gather() {
    let mut meta = million_row_keys();
    meta.leaves[0].distinct_upper = Some(100);
    meta.leaves[1].distinct_upper = Some(100);
    let config = PhysicalPlannerConfig::default();
    let plan = placed(lower_on(&grouped_distinct(vec![0], true), &meta, 1, &config).unwrap());
    assert!(matches!(plan.shape, Shape::Gather(_)), "{plan:?}");
}

#[test]
fn string_group_key_uses_hash_exchange() {
    let mut meta = million_row_keys();
    meta.leaves[0].physical = Some(PhysicalType::ByteArray);
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Reducers::fixed(2).unwrap();
    let plan = placed(lower_on(&grouped_count(vec![0]), &meta, 1, &config).unwrap());
    assert_eq!(hash(&plan).map(|(_, partitions)| partitions), Some(2));
}

fn four_reducers() -> PhysicalPlannerConfig {
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Reducers::fixed(4).unwrap();
    config
}

fn distinct(column: u32) -> AggExpr {
    AggExpr::of(AggKind::CountDistinct, column)
}

#[test]
fn distincts_of_two_columns_hash_however_few_their_groups() {
    // Few groups would gather, whose scans keep one computation; two distinct columns are two.
    let mut meta = million_row_keys();
    meta.leaves[0].distinct_upper = Some(20);
    meta.leaves[1].distinct_upper = Some(50);
    let plan = grouped(vec![0, 1], vec![], vec![distinct(0), distinct(1)]);
    let lower = |config| lower_on(&plan, &meta, 1, &config);
    // A host of one reducer, as a browser's one thread is, gets the two they need.
    let mut one = PhysicalPlannerConfig::default();
    one.hash_aggregate.reducers = Reducers::fixed(1).unwrap();
    for config in [PhysicalPlannerConfig::default(), one] {
        let hashed = placed(lower(config).unwrap());
        assert_eq!(hash(&hashed).map(|(_, partitions)| partitions), Some(2));
    }
}

#[test]
fn distincts_of_two_columns_are_sized_by_the_one_with_most_values() {
    let mut meta = million_row_keys();
    meta.leaves[0].distinct_upper = Some(20);
    let sized = |aggregates| {
        let plan = grouped(vec![0, 1], vec![], aggregates);
        let config = PhysicalPlannerConfig::default();
        placed(lower_on(&plan, &meta, 1, &config).unwrap()).estimated_group_bytes
    };
    let most = sized(vec![distinct(1)]);
    assert_ne!(sized(vec![distinct(0)]), most);
    assert_eq!(sized(vec![distinct(0), distinct(1)]), most);
    // A sketch of the whole table is in none of their pairs.
    let sketch = AggExpr::of(AggKind::ApproxDistinct, 1);
    assert_eq!(sized(vec![distinct(0), distinct(1), sketch]), most);
}

/// Two distinct columns beside a count are three families: 42 of a scan's streams each.
#[test]
fn preferred_reducers_are_cut_where_a_fixed_count_is_refused() {
    let partitions = |aggregates, reducers| {
        let plan = grouped(vec![0, 1], vec![], aggregates);
        let mut config = PhysicalPlannerConfig::default();
        config.hash_aggregate.reducers = reducers;
        let plan = lower_on(&plan, &million_row_keys(), 1, &config)?;
        Ok(hash(&placed(plan)).map(|(_, partitions)| partitions))
    };
    let preferred = Reducers::preferred(64).unwrap();
    let three = || vec![distinct(0), distinct(1), AggExpr::CountStar];
    assert_eq!(partitions(three(), preferred), Ok(Some(32)));
    for families in [vec![distinct(0)], vec![distinct(0), distinct(1)]] {
        assert_eq!(partitions(families, preferred), Ok(Some(64)));
    }
    let refused = partitions(three(), Reducers::fixed(64).unwrap());
    assert!(matches!(refused, Err(PlaceError::Unsupported(_))));
}

/// What a host runs in all is shared between the families, whoever counts their reducers.
#[test]
fn no_more_reducers_are_planned_than_the_host_runs() {
    let one = || vec![distinct(0)];
    let two = || vec![distinct(0), distinct(1)];
    let three = || vec![distinct(0), distinct(1), AggExpr::CountStar];
    // Rows that want more reducers than there may be.
    let mut meta = million_row_keys();
    meta.objects[0].rows = 2_000_000_000;
    for chunk in &mut meta.objects[0].chunks {
        chunk.rows = 2_000_000_000;
    }
    let reducers = |aggregates: Vec<AggExpr>, most, reducers| {
        let plan = grouped(vec![0, 1], vec![], aggregates);
        let mut config = PhysicalPlannerConfig::default();
        config.hash_aggregate.reducers = reducers;
        config.hash_aggregate.host_reducers = most;
        let plan = lower_on(&plan, &meta, 1, &config)?;
        Ok(hash(&placed(plan)).map_or(1, |(_, partitions)| partitions))
    };
    let (planned, preferred) = (Reducers::Planned, Reducers::preferred(64).unwrap());
    // Workers' 128 is what a scan has streams for: it changes nothing.
    for families in [one, two, three] {
        for count in [planned, preferred] {
            let unbound = reducers(families(), u32::MAX, count);
            assert_eq!(reducers(families(), 128, count), unbound);
        }
    }
    for (families, each) in [(one(), 32), (two(), 16), (three(), 8)] {
        for count in [planned, preferred] {
            assert_eq!(reducers(families.clone(), 32, count), Ok(each));
        }
    }
    let fixed = |count| Reducers::fixed(count).unwrap();
    let past = |reducers, families, most| {
        Err(PlaceError::ReducersPastHost {
            reducers,
            families,
            most,
        })
    };
    assert_eq!(reducers(three(), 32, fixed(8)), Ok(8));
    assert_eq!(reducers(three(), 32, fixed(16)), past(16, 3, 32));
    // Distincts of two columns need two reducers each. Those of one are gathered.
    assert_eq!(reducers(three(), 6, planned), Ok(2));
    assert_eq!(reducers(three(), 2, planned), past(2, 3, 2));
    assert_eq!(reducers(one(), 1, planned), Ok(1));
    assert_eq!(
        reducers(three(), 4, planned).unwrap_err().to_string(),
        "a query that groups in 3 tables with 2 hash reducers each needs 6, where at most 4 may run"
    );
}

#[test]
fn a_distinct_of_a_group_key_adds_no_exchange_key() {
    assert_eq!(exchange_keys(&[0], &[distinct(0)]), [0]);
    assert_eq!(exchange_keys(&[0], &[distinct(0), distinct(1)]), [0, 1]);
    assert_eq!(exchange_keys(&[], &[distinct(1), distinct(0)]), [1]);
}
