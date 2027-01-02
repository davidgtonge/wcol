use super::*;
use crate::plan::logical::{Aggregate, Body, Having, Limit, WcolLogicalPlan};
use crate::plan::physical_plan::{
    lower_to_physical, ChunkMeta, Fetch, Merge, ParquetMetadataCatalog, ParquetObject,
    Partitioning, PhysicalPlannerConfig, ScanPlan, Sink, WcolPhysicalPlan, Writers,
};
use std::num::NonZeroU64;
use wcol_data::catalog::Logical;
use wcol_data::error::ErrorClass;
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::{AggExpr, AggKind, Rank, SortTarget, WindowFunction};
use wcol_exec::tasks::finalise::coordinator::{ExportColumn, ExportFormat};
use wcol_exec::tasks::scan::program::ingest::IngestGroupChunk;
use wcol_exec::tasks::scan::program::scanner::ScannerSettings;
use wcol_exec::tasks::scan::program::{lent_columns, RowGroups, ScanInput, ScanSource, TopK};
use wcol_parquet::footer::PageRanges;
use wcol_predicate::{CmpOp, Literal, Predicate};

fn sample_meta() -> ParquetMetadataCatalog {
    let chunk = |column, row_group, offset| ChunkMeta {
        column,
        row_group,
        offset,
        length: 64,
        rows: 10,
        codec: 1,
        uncompressed: NonZeroU64::new(64),
        encodings: None,
        page_ranges: PageRanges::Believed,
        dictionary_bytes: None,
        int_range: None,
    };
    ParquetMetadataCatalog {
        row_id: None,
        leaves: Vec::new(),
        objects: vec![ParquetObject::of_chunks(
            "hits.parquet",
            vec![
                chunk(0, 0, 0),
                chunk(1, 0, 64),
                chunk(0, 1, 128),
                chunk(1, 1, 192),
            ],
        )],
    }
}

fn gt(column: u32, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op: CmpOp::Gt,
        value: Literal::Int(value),
    }
}

/// `COUNT(*)` of the rows with column 0 above 3, by column 1, over `nodes`.
fn grouped_plan(nodes: u32) -> ScanPlan {
    let logical = WcolLogicalPlan {
        table: "hits".into(),
        computed: Vec::new(),
        columns: vec![0, 1],
        filter: vec![gt(0, 3)],
        body: Body::Aggregate(Aggregate {
            group_by: vec![1],
            aggregates: vec![AggExpr::CountStar],
            computed: Vec::new(),
            having: Having::Every,
        }),
        sort: vec![SortKey {
            target: SortTarget::Aggregate(0),
            order: KeyOrder::DESCENDING,
        }],
        limit: Some(Limit {
            skip: 1,
            fetch: Some(5),
        }),
    };
    let config = PhysicalPlannerConfig {
        max_nodes: nodes,
        ..Default::default()
    };
    let WcolPhysicalPlan::Scans(plan) =
        lower_to_physical(&logical, &sample_meta(), &config).unwrap()
    else {
        panic!("a footer answer");
    };
    plan
}

fn row_groups(groups: &[IngestGroup]) -> Vec<u32> {
    groups.iter().map(|group| group.row_group).collect()
}

#[test]
fn each_scan_lists_all_the_row_groups_it_may_claim() {
    let plan = grouped_plan(2);
    let own: Vec<&[IngestGroup]> = plan.scans.values().map(|scan| &scan.groups[..]).collect();
    assert_eq!(own.len(), 2, "one scan per node");
    for groups in &own {
        assert_eq!(groups.len(), 1);
        for chunk in &groups[0].chunks {
            assert_eq!((chunk.codec, chunk.length), (1, 64));
        }
    }
    let scans = node_scans(&plan.scans, Deal::ByCost(&|_, _, _| 0), Sharing::Object).unwrap();
    assert_eq!(scans.len(), 2);
    let units = vec![
        ClaimUnit {
            id: 0,
            members: vec![0],
        },
        ClaimUnit {
            id: 1,
            members: vec![1],
        },
    ];
    for scan in &scans {
        assert_eq!(scan.claim_units, units);
        assert_eq!(scan.groups, own.concat());
    }
}

/// A scan of object `source`'s row groups `groups`, one chunk each, fetched as `fetches` join them.
fn scan_of(source: u16, groups: std::ops::Range<u32>, fetches: &[&[u32]]) -> Scan {
    let chunk = IngestGroupChunk {
        column: 0,
        offset: 0,
        codec: 1,
        length: 10,
        uncompressed: NonZeroU64::new(10),
        encodings: None,
        page_ranges: PageRanges::Believed,
        dictionary_bytes: None,
        int_range: None,
    };
    Scan {
        groups: groups
            .map(|row_group| IngestGroup {
                source,
                row_group,
                rows: 50,
                chunks: vec![chunk.clone()],
                deleted: Default::default(),
                constants: Default::default(),
            })
            .collect(),
        fetches: fetches
            .iter()
            .map(|row_groups| Fetch {
                source,
                length: 10,
                row_groups: row_groups.to_vec(),
            })
            .collect(),
    }
}

/// Three scans of two files, the last of which reads the end of one and the start of the next.
fn of_two_files() -> BTreeMap<NodeId, Scan> {
    let mut across = scan_of(0, 4..5, &[&[4]]);
    let next = scan_of(1, 0..2, &[&[0, 1]]);
    across.groups.extend(next.groups);
    across.fetches.extend(next.fetches);
    BTreeMap::from([
        (NodeId(0), scan_of(0, 0..2, &[])),
        (NodeId(1), scan_of(0, 2..4, &[])),
        (NodeId(2), across),
    ])
}

/// Where only the scans of one object alone share its units, one that reads a file's end and the
/// next's start scans its own row groups.
#[test]
fn a_scan_of_several_objects_claims_nothing_unless_its_tables_scans_share() {
    let planned = of_two_files();
    let scans = node_scans(&planned, Deal::ByCost(&|_, _, _| 1), Sharing::Object).unwrap();
    assert_eq!(scans[2].groups, planned[&NodeId(2)].groups);
    assert!(scans[2].claim_units.is_empty() && scans[2].own_units.is_empty());
    for scan in &scans[..2] {
        let ids: Vec<u32> = scan.claim_units.iter().map(|unit| unit.id).collect();
        assert_eq!((ids, scan.own_units.len()), (vec![0, 1, 2, 3], 2));
    }
}

/// Row groups of one number in two files are two members, and the fetch of one file's joins none
/// of the other's.
#[test]
fn a_tables_scans_share_the_units_of_all_its_files() {
    let scans = node_scans(&of_two_files(), Deal::ByCost(&|_, _, _| 1), Sharing::Table).unwrap();
    let at = |scan: &NodeScan| -> Vec<(u16, u32)> {
        let groups = scan.groups.iter();
        groups
            .map(|group| (group.source, group.row_group))
            .collect()
    };
    let listed = [(0, 0), (0, 1), (0, 2), (0, 3), (0, 4), (1, 0), (1, 1)];
    let units: [(u32, &[u32]); 6] = [
        (0, &[0]),
        (1, &[1]),
        (2, &[2]),
        (3, &[3]),
        (4, &[4]),
        (5, &[5, 6]),
    ];
    for scan in &scans {
        assert_eq!(at(scan), listed);
        let claimed: Vec<(u32, &[u32])> = (scan.claim_units.iter())
            .map(|unit| (unit.id, &unit.members[..]))
            .collect();
        assert_eq!(claimed, units);
    }
    // The dearest unit first, two row groups; then by id, back and forth.
    let queues: Vec<&[u32]> = scans.iter().map(|scan| &scan.own_units[..]).collect();
    assert_eq!(queues, [&[5, 4][..], &[0, 3], &[1, 2]]);
    // What a scan is planned to read itself stays what its node's fetches are.
    let fetches: Vec<u32> = scans.iter().map(|scan| scan.request_count).collect();
    assert_eq!(fetches, [0, 0, 2]);
}

/// One scan has none to share with.
#[test]
fn a_scan_alone_claims_nothing() {
    let planned = BTreeMap::from([(NodeId(0), scan_of(0, 0..2, &[]))]);
    for sharing in [Sharing::Table, Sharing::Object] {
        let scans = node_scans(&planned, Deal::ByCost(&|_, _, _| 1), sharing).unwrap();
        assert!(scans[0].claim_units.is_empty() && scans[0].own_units.is_empty());
    }
}

#[test]
fn a_tables_scans_share_its_units_while_their_lists_are_small() {
    let mut native = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        ..PhysicalPlannerConfig::default()
    };
    assert_eq!(sharing(&native, 192, SHARED_LIST_BYTES), Sharing::Table);
    assert_eq!(sharing(&native, 2, SHARED_LIST_BYTES + 1), Sharing::Object);
    // Within a budget, only where each scan has far more than it must, however small its list.
    native.within(1 << 30);
    let scans = native.memory.unwrap().scans / SHARING_SCAN_BYTES;
    assert_eq!(sharing(&native, scans, SHARED_LIST_BYTES), Sharing::Table);
    assert_eq!(sharing(&native, scans + 1, 1), Sharing::Object);
    // A claim on Workers is a request.
    let workers = PhysicalPlannerConfig::default();
    assert_eq!(sharing(&workers, 2, 1), Sharing::Object);
}

/// The lengths are a footer's, so a sum past `u64` is the job's data, not the planner's bug.
#[test]
fn fetches_whose_bytes_overflow_are_bad_input() {
    let mut scan = scan_of(0, 0..2, &[&[0], &[1]]);
    for fetch in &mut scan.fetches {
        fetch.length = u64::MAX;
    }
    let err = node_scans(
        &BTreeMap::from([(NodeId(3), scan)]),
        Deal::ByCost(&|_, _, _| 1),
        Sharing::Object,
    )
    .unwrap_err();
    assert_eq!(err.class(), ErrorClass::BadInput);
    assert_eq!(err.as_str(), "node 3: fetched bytes overflow");
}

#[test]
fn a_table_of_no_row_groups_scans_nothing_on_the_first_slot() {
    let scans = node_scans(&BTreeMap::new(), Deal::ByCost(&|_, _, _| 0), Sharing::Table).unwrap();
    let [scan] = &scans[..] else {
        panic!("{scans:?}");
    };
    assert_eq!(scan.node, NodeId(0));
    assert!(scan.groups.is_empty() && scan.claim_units.is_empty());
    assert_eq!((scan.request_count, scan.fetched_bytes), (0, 0));
}

#[test]
fn scans_of_one_object_share_a_unit_catalog_and_are_dealt_their_own_by_cost() {
    // Scan 0 holds row groups 0..4; one fetch serves 1 and 2, so they form one unit.
    // Scan 1 holds 4..6.
    let planned = BTreeMap::from([
        (NodeId(0), scan_of(0, 0..4, &[&[0], &[1, 2], &[3]])),
        (NodeId(1), scan_of(0, 4..6, &[&[4], &[5]])),
    ]);
    // By cost: 3 (9), 0 (5), {1, 2} (4), 4 (1), 5 (1). Dealt 0, 1, 1, 0, 0: each scan
    // starts on a heavy unit, though scan 0 planned all three.
    let cost = |_: u16, row_group: u32, _: u32| [5, 2, 2, 9, 1, 1][row_group as usize];
    let scans = node_scans(&planned, Deal::ByCost(&cost), Sharing::Object).unwrap();
    let units = |scan: &NodeScan| -> Vec<Vec<u32>> {
        scan.claim_units
            .iter()
            .map(|unit| unit.members.clone())
            .collect()
    };
    let catalog = vec![vec![0], vec![1, 2], vec![3], vec![4], vec![5]];
    assert_eq!(
        (units(&scans[0]), units(&scans[1])),
        (catalog.clone(), catalog)
    );
    assert_eq!(scans[0].own_units, vec![3, 4, 5]);
    assert_eq!(scans[1].own_units, vec![0, 1]);
    // Each scan can decode every unit it may claim, by the same places.
    for scan in &scans {
        assert_eq!(row_groups(&scan.groups), [0, 1, 2, 3, 4, 5]);
    }
}

/// Units whose neighbours share bytes stay where they were planned, in order, whatever they cost.
#[cfg(feature = "vortex")]
#[test]
fn scans_dealt_what_was_planned_for_them_keep_neighbouring_units() {
    let planned = BTreeMap::from([
        (NodeId(0), scan_of(0, 0..3, &[])),
        (NodeId(1), scan_of(0, 3..5, &[])),
    ]);
    let scans = node_scans(&planned, Deal::AsPlanned, Sharing::Table).unwrap();
    let queues: Vec<&[u32]> = scans.iter().map(|scan| &scan.own_units[..]).collect();
    assert_eq!(queues, [&[0, 1, 2][..], &[3, 4]]);
    for scan in &scans {
        assert_eq!(scan.claim_units.len(), 5);
    }
}

const SIZED: ScannerSettings = ScannerSettings {
    page_bytes: 1,
    dictionary_bytes: 1,
    string_bytes: 1,
    window: 1,
    reads: 1,
    read_bytes: 1,
    gap_bytes: 1,
};

/// A scan of row group 0's columns 0 and 1, with a row id in column 2.
fn source() -> ScanSource {
    let plan = grouped_plan(1);
    ScanSource {
        input: ScanInput::Parquet(RowGroups {
            groups: plan.scans[&NodeId(0)].groups[..1].to_vec(),
            scan: SIZED,
        }),
        claim_units: Vec::new(),
    }
}

fn output(shape: &Shape) -> ScanOutput {
    let catalog = [0, 1].map(|column| CatalogColumn {
        name: format!("c{column}"),
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        max_def: 0,
        max_rep: 0,
        null_free: true,
    });
    let lent = lent_columns(source().input.columns(), &row_id());
    // The plan's one result column: what a scan that writes its rows as Parquet writes.
    let results = [ResultColumn {
        name: "written".into(),
        column: 1,
        print: Print::Plain,
    }];
    scan_output(shape, &lent, &row_id(), &catalog, 4096, &results).unwrap()
}

fn row_id() -> [Computed; 1] {
    [Computed {
        id: 2,
        expr: ColumnExpr::RowId,
    }]
}

fn key(column: u32) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder::ASCENDING,
    }
}

/// `aggregates` by `group_by`, partitioned by `keys` over four reducers.
fn hashed(keys: HashKeys, group_by: Vec<u32>, aggregates: Vec<AggExpr>) -> Shape {
    Shape::Hash {
        keys,
        partitions: 4,
        merge: Merge {
            aggregate: Aggregate {
                group_by,
                aggregates,
                computed: Vec::new(),
                having: Having::Every,
            },
            sort: Vec::new(),
            limit: None,
            sink: Sink::ROWS,
            writers: Writers::One,
        },
    }
}

#[test]
fn a_gather_scan_keeps_one_combine() {
    let plan = grouped_plan(1);
    assert_eq!(plan.filter, vec![gt(0, 3)]);
    assert_eq!(
        output(&plan.shape),
        ScanOutput::Combine(vec![Combine {
            group_by: vec![1],
            aggregates: vec![AggExpr::CountStar],
            partitions: 1,
            route: Route::Key,
            table_bytes: 4096,
            smallest: None,
        }])
    );
}

#[test]
fn a_hashed_aggregate_splits_its_computations_and_their_table() {
    // Partitioned on (group, value), Q9's shape: the ordinary states go by their group and the
    // pairs by the whole pair, so one large group's values spread over the reducers. Partitioned
    // on the group alone, Q13's: a pair goes with its group, which is then whole on one reducer.
    let aggregates = vec![AggExpr::CountStar, AggExpr::of(AggKind::CountDistinct, 0)];
    for (keys, route) in [
        (HashKeys::GroupsAndValue(0), Route::Key),
        (HashKeys::Groups, Route::Group),
    ] {
        let output = output(&hashed(keys, vec![1], aggregates.clone()));
        let combines = scan_computations(&[1], &aggregates)
            .into_iter()
            .map(|(group_by, aggregates)| Combine {
                group_by,
                aggregates,
                partitions: 4,
                route,
                table_bytes: 2048,
                smallest: None,
            })
            .collect::<Vec<_>>();
        assert_eq!(combines.len(), 2);
        assert_eq!(output, ScanOutput::Combine(combines));
    }
}

#[test]
fn an_ungrouped_distinct_routes_by_its_value() {
    let aggregates = vec![AggExpr::of(AggKind::CountDistinct, 0)];
    let ScanOutput::Combine(combines) =
        output(&hashed(HashKeys::GroupsAndValue(0), vec![], aggregates))
    else {
        panic!("an aggregate that does not combine");
    };
    assert_eq!(combines[0].route, Route::Key);
}

#[test]
fn rows_go_where_the_plan_sends_them() {
    let rows = |shape: Shape| match output(&shape) {
        ScanOutput::Rows(rows) => rows,
        other => panic!("{other:?}"),
    };
    let at_root = |sort: Vec<SortKey>, limit| Shape::Rows {
        windows: Vec::new(),
        sort,
        limit,
        project: Some(vec![1]),
        sink: Sink::ROWS,
    };
    // The columns the root reads: what it projects, and sorts by first. Not the scan's others.
    let read = rows(at_root(Vec::new(), None));
    assert_eq!(
        (read.columns, read.keep, read.send),
        (vec![1], Keep::All, RowSend::Coordinator)
    );
    assert_eq!(rows(at_root(vec![key(0)], None)).columns, [0, 1]);
    // Each scan keeps the first `skip + fetch` rows a sorted LIMIT takes.
    let limit = |skip, fetch| Some(Limit { skip, fetch });
    let top = rows(at_root(vec![key(1)], limit(1, Some(2))));
    assert_eq!(
        top.keep,
        Keep::Top(TopK {
            keys: vec![key(1)],
            n: 3
        })
    );
    // With no order, any of its rows do.
    let any = rows(at_root(Vec::new(), limit(1, Some(2))));
    assert_eq!(any.keep, Keep::Any(3));
    assert_eq!(rows(at_root(vec![key(1)], limit(1, None))).keep, Keep::All);
    let written = rows(Shape::Parts {
        format: ExportFormat::plain(100),
        partition_columns: vec![1],
    });
    assert_eq!(written.columns, [1]);
    assert_eq!(
        written.send,
        RowSend::Parquet {
            format: ExportFormat::plain(100),
            columns: vec![ExportColumn {
                name: "written".into(),
                optional: false,
                physical: PhysicalType::Int64,
                type_length: 0,
                logical: Logical::None,
                field_id: None,
            }],
            partition_columns: vec![1],
        }
    );
    let split = vec![vec![Literal::Int(10)]];
    let ranged = rows(Shape::RangeSort {
        sort: vec![key(0)],
        splits: split.clone(),
        project: Some(vec![1]),
        format: ExportFormat::plain(100),
    });
    assert_eq!(ranged.columns, [0, 1]);
    assert_eq!(
        ranged.send,
        RowSend::Ranges {
            keys: vec![key(0)],
            splits: split.clone(),
        }
    );
    // A key the splits have no value of is for the sort alone.
    let ranged = rows(Shape::RangeSort {
        sort: vec![key(0), key(2)],
        splits: split.clone(),
        project: Some(vec![1]),
        format: ExportFormat::plain(100),
    });
    assert_eq!(ranged.columns, [0, 1, 2]);
    assert_eq!(
        ranged.send,
        RowSend::Ranges {
            keys: vec![key(0)],
            splits: split,
        }
    );
}

/// A window's rows come with what it reads and what is projected, not what only the scan's
/// filter does; and whole where nothing is read of them, as rows of no column cannot be sent.
#[test]
fn a_window_is_sent_the_columns_it_reads() {
    let window = |partition: Vec<u32>, order: Vec<SortKey>| Window {
        column: 9,
        function: WindowFunction::Rank {
            rank: Rank::RowNumber,
            at_most: None,
        },
        partition,
        order,
    };
    let sent = |windows, project| {
        let shape = Shape::Rows {
            windows,
            sort: Vec::new(),
            limit: None,
            project: Some(project),
            sink: Sink::ROWS,
        };
        match output(&shape) {
            ScanOutput::Rows(rows) => rows.columns,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(sent(vec![window(vec![2], vec![])], vec![9]), [2]);
    assert_eq!(sent(vec![window(vec![2], vec![key(0)])], vec![9]), [0, 2]);
    assert_eq!(sent(vec![window(vec![2], vec![])], vec![1, 9]), [1, 2]);
    assert_eq!(sent(vec![window(vec![], vec![])], vec![9]), [0, 1, 2]);
}

/// The rows a scan sends to a window's tasks, or to its one root, are every row; or, under a
/// rank's limit, the first of each partition, whatever ranks are beside it. The query's own
/// LIMIT, which counts rows after its windows, cuts none.
#[test]
fn a_rank_s_limit_goes_to_the_scans() {
    let ranked = |rank, at_most| Window {
        column: 9,
        function: WindowFunction::Rank { rank, at_most },
        partition: vec![2],
        order: vec![key(0)],
    };
    let kept = |windows: &[Window]| {
        let limit = Some(Limit {
            skip: 0,
            fetch: Some(5),
        });
        let (windows, project) = (windows.to_vec(), Some(vec![1, 9]));
        let shapes = [
            Shape::Rows {
                windows: windows.clone(),
                sort: Vec::new(),
                limit,
                project: project.clone(),
                sink: Sink::ROWS,
            },
            Shape::HashWindows {
                partitioning: Partitioning::by(vec![2], 4),
                windows,
                sort: Vec::new(),
                limit,
                project,
                sink: Sink::ROWS,
                writers: 1,
            },
        ];
        shapes.map(|shape| match output(&shape) {
            ScanOutput::Rows(rows) => rows.keep,
            other => panic!("{other:?}"),
        })
    };
    let every = ranked(Rank::Rank, None);
    let first = ranked(Rank::RowNumber, Some(3));
    assert_eq!(kept(std::slice::from_ref(&every)), [Keep::All, Keep::All]);
    let limited = Keep::First(first.clone());
    assert_eq!(kept(&[every, first]), [limited.clone(), limited]);
}

/// A scan of four row groups, units {0}, {1, 2} and {3}, whose rows go to a top-k on `keys`.
fn top_k_scan(keys: Vec<SortKey>) -> ScanProgram {
    let chunk = |column| IngestGroupChunk {
        column,
        offset: 0,
        codec: 1,
        length: 64,
        uncompressed: NonZeroU64::new(64),
        encodings: None,
        page_ranges: PageRanges::Believed,
        dictionary_bytes: None,
        int_range: None,
    };
    let groups = (0..4)
        .map(|row_group| IngestGroup {
            source: 1,
            row_group,
            rows: 10,
            chunks: vec![chunk(0), chunk(1)],
            deleted: Default::default(),
            constants: Default::default(),
        })
        .collect();
    let unit = |id, members: &[u32]| ClaimUnit {
        id,
        members: members.to_vec(),
    };
    ScanProgram {
        batch_rows: 1024,
        catalog: Vec::new(),
        source: ScanSource {
            input: ScanInput::Parquet(RowGroups {
                groups,
                scan: SIZED,
            }),
            claim_units: vec![unit(0, &[0]), unit(1, &[1, 2]), unit(3, &[3])],
        },
        computed: Vec::new(),
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0, 1],
            keep: Keep::Top(TopK { keys, n: 5 }),
            send: RowSend::Coordinator,
        }),
    }
}

/// Two objects of four row groups. Column 1's footer bounds in the second, which the scan reads:
/// 50..=59, 10..=19, none, and 30..=39; in the first, all 0..=1.
fn bounded_objects() -> Vec<ParquetObject> {
    let chunk = |column, row_group, int_range| ChunkMeta {
        column,
        row_group,
        offset: 0,
        length: 64,
        rows: 10,
        codec: 1,
        uncompressed: NonZeroU64::new(64),
        encodings: None,
        page_ranges: PageRanges::Believed,
        dictionary_bytes: None,
        int_range,
    };
    let ranges = [Some((50, 59)), Some((10, 19)), None, Some((30, 39))];
    [[Some((0, 1)); 4], ranges]
        .into_iter()
        .enumerate()
        .map(|(at, ranges)| {
            let chunks =
                (0..4).flat_map(|g| [chunk(0, g, Some((0, 9))), chunk(1, g, ranges[g as usize])]);
            ParquetObject::of_chunks(format!("t#{at}"), chunks.collect())
        })
        .collect()
}

#[test]
fn a_top_k_scan_carries_its_first_keys_bounds_and_claims_its_best_units_first() {
    let ranges_of = |program: &ScanProgram, column| -> Vec<Option<(i64, i64)>> {
        program
            .source
            .input
            .row_groups()
            .iter()
            .flat_map(|group| group.chunks.iter().filter(|c| c.column == column))
            .map(|chunk| chunk.int_range)
            .collect()
    };
    let mut ascending = top_k_scan(vec![key(1), key(0)]);
    top_k_ranges(&mut ascending, &bounded_objects());
    assert_eq!(
        ranges_of(&ascending, 1),
        [Some((50, 59)), Some((10, 19)), None, Some((30, 39))]
    );
    assert_eq!(ranges_of(&ascending, 0), [None; 4], "only the first key's");
    // Unit 1 holds a row group of no bounds, so it may hold anything: it goes last.
    let mut units = vec![0, 1, 3];
    best_first(&mut units, &mut ascending);
    assert_eq!(units, [3, 0, 1]);
    let mut descending = top_k_scan(vec![SortKey {
        order: KeyOrder::DESCENDING,
        ..key(1)
    }]);
    top_k_ranges(&mut descending, &bounded_objects());
    let mut units = vec![3, 1, 0];
    best_first(&mut units, &mut descending);
    assert_eq!(units, [0, 3, 1]);
    // NULLs first leave no bound to test them by.
    let mut nulls_first = top_k_scan(vec![SortKey {
        order: KeyOrder {
            descending: false,
            nulls_first: true,
        },
        ..key(1)
    }]);
    top_k_ranges(&mut nulls_first, &bounded_objects());
    assert_eq!(ranges_of(&nulls_first, 1), [None; 4]);
    // A scan with no top-k keeps its units in order, and carries no bounds.
    let mut rows = top_k_scan(vec![key(1)]);
    if let ScanOutput::Rows(rows) = &mut rows.output {
        rows.keep = Keep::All;
    }
    top_k_ranges(&mut rows, &bounded_objects());
    assert_eq!(ranges_of(&rows, 1), [None; 4]);
    let mut units = vec![0, 1, 3];
    best_first(&mut units, &mut rows);
    assert_eq!(units, [0, 1, 3]);
}

/// A scan that claims nothing, as one alone, reads its row groups themselves in that
/// order.
#[test]
fn a_top_k_scan_without_claims_reads_its_best_row_groups_first() {
    let read = |key: SortKey, keep_all: bool| {
        let mut program = top_k_scan(vec![key]);
        program.source.claim_units.clear();
        if let (true, ScanOutput::Rows(rows)) = (keep_all, &mut program.output) {
            rows.keep = Keep::All;
        }
        top_k_ranges(&mut program, &bounded_objects());
        best_first(&mut [], &mut program);
        let groups = program.source.input.row_groups().iter();
        groups.map(|group| group.row_group).collect::<Vec<_>>()
    };
    let ordered = |descending, nulls_first| SortKey {
        order: KeyOrder {
            descending,
            nulls_first,
        },
        ..key(1)
    };
    // That of no bounds, as one of NULLs alone has, last.
    assert_eq!(read(ordered(false, false), false), [1, 3, 0, 2]);
    assert_eq!(read(ordered(true, false), false), [0, 3, 1, 2]);
    // NULLs first leave no bound, and rows that are all kept have none.
    assert_eq!(read(ordered(false, true), false), [0, 1, 2, 3]);
    assert_eq!(read(ordered(false, false), true), [0, 1, 2, 3]);
}
