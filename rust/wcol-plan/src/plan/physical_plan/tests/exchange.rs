use super::*;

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
