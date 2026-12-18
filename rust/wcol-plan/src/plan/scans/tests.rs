use super::*;
use crate::plan::logical::{Aggregate, Body, Limit, WcolLogicalPlan};
use crate::plan::physical_plan::{
    lower_to_physical, ChunkMeta, ParquetMetadataCatalog, ParquetObject, PhysicalPlannerConfig,
    TableMeta,
};
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::types::{AggExpr, AggKind, SortTarget};
use wcol_exec::tasks::scan::program::scanner::ScannerSettings;
use wcol_predicate::CmpOp;

fn sample_meta() -> ParquetMetadataCatalog {
    let chunk = |column, row_group, offset| ChunkMeta {
        column,
        row_group,
        offset,
        length: 64,
        rows: 10,
        dictionary_in_span: column == 1,
        dictionary_page: None,
        codec: 1,
        uncompressed: 64,
        encodings: None,
        dictionary_bytes: None,
        int_range: None,
    };
    ParquetMetadataCatalog {
        row_id: None,
        leaf_physical: Vec::new(),
        leaf_distinct_upper: Vec::new(),
        leaf_dictionary_bytes: Vec::new(),
        leaf_min_i64: Vec::new(),
        leaf_max_i64: Vec::new(),
        leaf_min_bytes: Vec::new(),
        leaf_max_bytes: Vec::new(),
        tables: vec![TableMeta {
            table: "hits".into(),
            objects: vec![ParquetObject {
                object_id: "hits.parquet".into(),
                chunks: vec![
                    chunk(0, 0, 0),
                    chunk(1, 0, 64),
                    chunk(0, 1, 128),
                    chunk(1, 1, 192),
                ],
            }],
        }],
    }
}

fn gt(column: u32, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op: CmpOp::Gt,
        value: Literal::Int(value),
    }
}

fn agg(kind: AggKind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

/// `COUNT(*)` of the rows with column 0 above 3, by column 1, over `nodes`.
fn grouped_plan(nodes: &[NodeId]) -> WcolPhysicalPlan {
    let logical = WcolLogicalPlan {
        table: "hits".into(),
        computed: Vec::new(),
        columns: vec![0, 1],
        filter: vec![gt(0, 3)],
        body: Body::Aggregate(Aggregate {
            group_by: vec![1],
            aggregates: vec![agg(AggKind::CountStar, None)],
            computed: Vec::new(),
            having: None,
        }),
        sort: vec![SortKey {
            target: SortTarget::Aggregate(0),
            descending: true,
            nulls_first: false,
        }],
        limit: Some(Limit {
            skip: 1,
            fetch: Some(5),
        }),
    };
    let config = PhysicalPlannerConfig::default();
    lower_to_physical(&logical, &sample_meta(), nodes, &config).unwrap()
}

fn row_groups(groups: &[IngestGroup]) -> Vec<u32> {
    groups.iter().map(|group| group.row_group).collect()
}

#[test]
fn each_scan_reads_its_own_row_groups_then_those_it_may_claim() {
    let plan = grouped_plan(&[NodeId(0), NodeId(1)]);
    let own = node_groups(&plan).unwrap();
    assert_eq!(own.len(), 2, "one scan per node");
    for groups in &own {
        assert_eq!(groups.len(), 1);
        for chunk in &groups[0].chunks {
            assert_eq!((chunk.codec, chunk.length), (1, 64));
            assert_eq!(chunk.dict_encoded, chunk.column == 1);
        }
    }
    let scans = node_scans(&plan, &["other", "hits.parquet"], &|_, _, _| 0).unwrap();
    assert_eq!(scans.len(), 2);
    let units = vec![
        ClaimUnit {
            id: 0,
            row_groups: vec![0],
        },
        ClaimUnit {
            id: 1,
            row_groups: vec![1],
        },
    ];
    for (scan, others) in scans.iter().zip(own.iter().rev()) {
        assert_eq!(scan.source, 1);
        assert_eq!(scan.claim_units, units);
        assert_eq!(scan.groups[1..], others[..]);
    }
    assert_eq!(
        (row_groups(&scans[0].groups), row_groups(&scans[1].groups)),
        (vec![0, 1], vec![1, 0])
    );
    assert!(node_scans(&plan, &["other"], &|_, _, _| 0).is_err());
}

fn read(id: u32, row_group: u32, column: u32, offset: u64, length: u64) -> LogicalRead {
    LogicalRead {
        id,
        scan: 0,
        node: NodeId(0),
        object_id: "t".into(),
        row_group,
        column,
        offset,
        length,
        dictionary: false,
        codec: 1,
        uncompressed: 5000,
        encodings: Some(1),
        dictionary_bytes: Some(100),
        fetch_id: id,
        pieces: Vec::new(),
    }
}

fn decode(object: &str, row_group: u32, reads: Vec<u32>) -> DecodeGroup {
    DecodeGroup {
        object_id: object.into(),
        row_group,
        rows: 50,
        columns: vec![2],
        reads,
    }
}

#[test]
fn a_dictionary_read_folds_into_its_chunk_and_a_disagreeing_one_is_refused() {
    let group = decode("t", 5, vec![0, 1]);
    let dictionary = LogicalRead {
        dictionary: true,
        ..read(0, 5, 2, 4900, 100)
    };
    let pages = read(1, 5, 2, 5000, 1000);
    let groups = ingest_groups(&[&group], &[&dictionary, &pages]).unwrap();
    assert_eq!(
        ingest_groups(&[&group], &[&pages, &dictionary]).unwrap(),
        groups,
        "reads are found by id, in whatever order the scan carries them"
    );
    assert_eq!(
        groups,
        vec![IngestGroup {
            row_group: 5,
            rows: 50,
            chunks: vec![IngestGroupChunk {
                column: 2,
                offset: 4900,
                codec: 1,
                length: 1100,
                dict_encoded: true,
                uncompressed: 5000,
                encodings: Some(1),
                dictionary_bytes: Some(100),
                int_range: None,
            }],
        }]
    );
    // A chunk's reads disagreeing on any of its footer fields.
    let splits: [fn(&mut LogicalRead); 4] = [
        |read| read.codec = 6,
        |read| read.uncompressed += 1,
        |read| read.encodings = None,
        |read| read.dictionary_bytes = Some(99),
    ];
    for split in splits {
        let mut pages = pages.clone();
        split(&mut pages);
        assert!(ingest_groups(&[&group], &[&dictionary, &pages]).is_err());
    }
    assert!(
        ingest_groups(&[&group], &[&dictionary]).is_err(),
        "a read missing"
    );
}

fn part<'p>(node: u32, decode: Vec<&'p DecodeGroup>) -> Part<'p> {
    Part {
        node: NodeId(node),
        decode,
        reads: Vec::new(),
        fetches: Vec::new(),
    }
}

#[test]
fn a_scan_reads_one_object_at_its_index_in_the_jobs_objects() {
    let objects = ["t#0", "t#1", "t#2"];
    let (zero, one, two) = (
        decode("t#0", 0, vec![]),
        decode("t#1", 0, vec![]),
        decode("t#2", 0, vec![]),
    );
    assert_eq!(source_of(&part(0, vec![&two]), &objects), Ok(Some(2)));
    assert_eq!(
        source_of(&part(1, vec![&zero, &zero]), &objects),
        Ok(Some(0))
    );
    assert_eq!(source_of(&part(2, Vec::new()), &objects), Ok(None));
    assert!(source_of(&part(3, vec![&zero, &one]), &objects).is_err());
    assert!(source_of(&part(4, vec![&one]), &objects[..1]).is_err());
}

#[test]
fn scans_of_one_object_share_a_unit_catalog_and_are_dealt_their_own_by_cost() {
    let fetch = |id: u32, logical_reads: Vec<u32>| FetchRequest {
        id,
        node: NodeId(0),
        object_id: "t".into(),
        offset: 0,
        length: 10,
        logical_reads,
    };
    let reads: Vec<LogicalRead> = (0..6)
        .map(|group| read(group, group, 0, u64::from(group) * 100, 10))
        .collect();
    let decode: Vec<DecodeGroup> = (0..6)
        .map(|group| decode("t", group, vec![group]))
        .collect();
    // Scan 0 holds row groups 0..4; one fetch serves 1 and 2, so they form one unit.
    // Scan 1 holds 4..6.
    let fetches = [
        fetch(10, vec![0]),
        fetch(11, vec![1, 2]),
        fetch(12, vec![3]),
        fetch(13, vec![4]),
        fetch(14, vec![5]),
    ];
    let scan = |node: u32, groups: std::ops::Range<usize>, fetches| Part {
        node: NodeId(node),
        decode: decode[groups.clone()].iter().collect(),
        reads: reads[groups].iter().collect(),
        fetches,
    };
    let (first, second) = fetches.split_at(3);
    let parts = [
        scan(0, 0..4, first.iter().collect()),
        scan(1, 4..6, second.iter().collect()),
    ];
    // By cost: 3 (9), 0 (5), {1, 2} (4), 4 (1), 5 (1). Dealt 0, 1, 1, 0, 0: each scan
    // starts on a heavy unit, though scan 0 planned all three.
    let cost = |_: &str, row_group: u32, _: u32| [5, 2, 2, 9, 1, 1][row_group as usize];
    let scans = scans_of(&parts, &["t"], &cost).unwrap();
    let units = |scan: &NodeScan| -> Vec<Vec<u32>> {
        scan.claim_units
            .iter()
            .map(|unit| unit.row_groups.clone())
            .collect()
    };
    let catalog = vec![vec![0], vec![1, 2], vec![3], vec![4], vec![5]];
    assert_eq!(
        (units(&scans[0]), units(&scans[1])),
        (catalog.clone(), catalog)
    );
    assert_eq!(scans[0].own_units, vec![3, 4, 5]);
    assert_eq!(scans[1].own_units, vec![0, 1]);
    // Each scan can decode every unit it may claim, its own first.
    assert_eq!(row_groups(&scans[0].groups), [0, 1, 2, 3, 4, 5]);
    assert_eq!(row_groups(&scans[1].groups), [4, 5, 0, 1, 2, 3]);
}

const SIZED: ScannerSettings = ScannerSettings {
    page_bytes: 1,
    dictionary_bytes: 1,
    string_bytes: 1,
    window: 1,
    read_bytes: 1,
    gap_bytes: 1,
};

/// A scan of row group 0's columns 0 and 1, with a row id in column 2.
fn source() -> ScanSource {
    let plan = grouped_plan(&[NodeId(0)]);
    ScanSource {
        source: 0,
        groups: node_groups(&plan).unwrap().remove(0)[..1].to_vec(),
        scan: SIZED,
        claim_units: Vec::new(),
    }
}

fn op(node: Option<u32>, kind: OpKind) -> Operator {
    Operator {
        id: 0,
        node: node.map(NodeId),
        kind,
        inputs: Vec::new(),
    }
}

fn on_node(kinds: Vec<OpKind>) -> Vec<Operator> {
    kinds.into_iter().map(|kind| op(Some(0), kind)).collect()
}

fn output(operators: &[Operator]) -> Result<(Vec<Predicate>, ScanOutput), Refusal> {
    scan_output(operators, NodeId(0), &source(), &row_id(), 4096)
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
        descending: false,
        nulls_first: false,
    }
}

fn partial(group_by: Vec<u32>, aggregates: Vec<AggExpr>) -> OpKind {
    OpKind::PartialAggregate {
        group_by,
        aggregates,
    }
}

fn hash(partitions: u32) -> Operator {
    hash_on(vec![1], partitions)
}

fn hash_on(keys: Vec<u32>, partitions: u32) -> Operator {
    op(None, OpKind::HashExchange { keys, partitions })
}

fn ranges(partitions: u32, splits: Vec<Vec<Literal>>) -> Operator {
    op(
        None,
        OpKind::RangeExchange {
            keys: vec![key(0)],
            partitions,
            splits,
        },
    )
}

fn parquet() -> OpKind {
    OpKind::Sink {
        kind: SinkKind::Parquet {
            target_row_group_rows: 100,
            partition_columns: vec![1],
        },
    }
}

#[test]
fn a_gather_scan_keeps_its_filter_and_one_combine() {
    let plan = grouped_plan(&[NodeId(0)]);
    let (filter, output) =
        scan_output(&plan.operators, NodeId(0), &source(), &row_id(), 4096).unwrap();
    assert_eq!(filter, vec![gt(0, 3)]);
    assert_eq!(
        output,
        ScanOutput::Combine(vec![Combine {
            group_by: vec![1],
            aggregates: vec![agg(AggKind::CountStar, None)],
            partitions: 1,
            route: Route::Key,
            table_bytes: 4096,
        }])
    );
}

#[test]
fn a_hashed_aggregate_splits_its_computations_and_their_table() {
    // Partitioned on (group, value), Q9's shape: the ordinary states go by their group and the
    // pairs by the whole pair, so one large group's values spread over the reducers. Partitioned
    // on the group alone, Q13's: a pair goes with its group, which is then whole on one reducer.
    let aggregates = vec![
        agg(AggKind::CountStar, None),
        agg(AggKind::CountDistinct, Some(0)),
    ];
    for (keys, route) in [(vec![1, 0], Route::Key), (vec![1], Route::Group)] {
        let mut operators = on_node(vec![partial(vec![1], aggregates.clone())]);
        operators.push(hash_on(keys, 4));
        let (_, output) = output(&operators).unwrap();
        let combines = scan_computations(&[1], &aggregates)
            .into_iter()
            .map(|(group_by, aggregates)| Combine {
                group_by,
                aggregates,
                partitions: 4,
                route,
                table_bytes: 2048,
            })
            .collect::<Vec<_>>();
        assert_eq!(combines.len(), 2);
        assert_eq!(output, ScanOutput::Combine(combines));
    }
}

#[test]
fn an_ungrouped_distinct_routes_by_its_value() {
    let aggregates = vec![agg(AggKind::CountDistinct, Some(0))];
    let mut operators = on_node(vec![partial(vec![], aggregates)]);
    operators.push(hash_on(vec![0], 4));
    let (_, ScanOutput::Combine(combines)) = output(&operators).unwrap() else {
        panic!("an aggregate that does not combine");
    };
    assert_eq!(combines[0].route, Route::Key);
}

#[test]
fn rows_go_where_the_plan_sends_them() {
    let rows = |operators: &[Operator]| match output(operators).unwrap().1 {
        ScanOutput::Rows(rows) => rows,
        other => panic!("{other:?}"),
    };
    // Without a projection, every column the scan lends.
    let all = rows(&[]);
    assert_eq!(
        (all.columns, all.top_k, all.send),
        (vec![0, 1, 2], None, RowSend::Coordinator)
    );
    let top = rows(&on_node(vec![
        OpKind::Project { columns: vec![1] },
        OpKind::TopK {
            keys: vec![key(1)],
            n: 3,
        },
    ]));
    assert_eq!(top.columns, [1]);
    assert_eq!(
        top.top_k,
        Some(TopK {
            keys: vec![key(1)],
            n: 3
        })
    );
    let written = rows(&on_node(vec![parquet()]));
    assert_eq!(
        written.send,
        RowSend::Parquet {
            row_group_rows: 100,
            partition_columns: vec![1],
        }
    );
    let split = vec![vec![Literal::Int(10)]];
    assert_eq!(
        rows(&[ranges(2, split.clone())]).send,
        RowSend::Ranges {
            keys: vec![key(0)],
            splits: split,
        }
    );
}

#[test]
fn a_scan_the_v2_task_cannot_express_is_refused() {
    let count = || partial(vec![1], vec![agg(AggKind::CountStar, None)]);
    let project = || OpKind::Project { columns: vec![1] };
    let refused = [
        on_node(vec![count(), project()]),
        vec![op(Some(0), count()), ranges(2, vec![vec![Literal::Int(1)]])],
        vec![hash(4)],
        vec![
            op(Some(0), parquet()),
            ranges(2, vec![vec![Literal::Int(1)]]),
        ],
        vec![ranges(3, vec![vec![Literal::Int(1)]])],
        on_node(vec![project(), project()]),
    ];
    for operators in refused {
        assert!(
            matches!(output(&operators), Err(Refusal::ScanShape(_))),
            "{operators:?}"
        );
    }
    // Another node's steps are not this scan's.
    let elsewhere = [op(Some(1), count()), op(Some(1), project())];
    assert!(output(&elsewhere).is_ok());
}

/// A scan of four row groups, units {0}, {1, 2} and {3}, whose rows go to a top-k on `keys`.
fn top_k_scan(keys: Vec<SortKey>) -> ScanProgram {
    let chunk = |column| IngestGroupChunk {
        column,
        offset: 0,
        codec: 1,
        length: 64,
        dict_encoded: false,
        uncompressed: 64,
        encodings: None,
        dictionary_bytes: None,
        int_range: None,
    };
    let groups = (0..4)
        .map(|row_group| IngestGroup {
            row_group,
            rows: 10,
            chunks: vec![chunk(0), chunk(1)],
        })
        .collect();
    let unit = |id, row_groups: &[u32]| ClaimUnit {
        id,
        row_groups: row_groups.to_vec(),
    };
    ScanProgram {
        batch_rows: 1024,
        catalog: Vec::new(),
        source: ScanSource {
            source: 0,
            groups,
            scan: SIZED,
            claim_units: vec![unit(0, &[0]), unit(1, &[1, 2]), unit(3, &[3])],
        },
        computed: Vec::new(),
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0, 1],
            top_k: Some(TopK { keys, n: 5 }),
            send: RowSend::Coordinator,
        }),
    }
}

/// Column 1's footer bounds by row group: 50..=59, 10..=19, none, and 30..=39.
fn bounded_chunks() -> Vec<ChunkMeta> {
    let chunk = |column, row_group, int_range| ChunkMeta {
        column,
        row_group,
        offset: 0,
        length: 64,
        rows: 10,
        dictionary_in_span: false,
        dictionary_page: None,
        codec: 1,
        uncompressed: 64,
        encodings: None,
        dictionary_bytes: None,
        int_range,
    };
    let ranges = [Some((50, 59)), Some((10, 19)), None, Some((30, 39))];
    (0..4)
        .flat_map(|g| [chunk(0, g, Some((0, 9))), chunk(1, g, ranges[g as usize])])
        .collect()
}

#[test]
fn a_top_k_scan_carries_its_first_keys_bounds_and_claims_its_best_units_first() {
    let ranges_of = |program: &ScanProgram, column| -> Vec<Option<(i64, i64)>> {
        program
            .source
            .groups
            .iter()
            .flat_map(|group| group.chunks.iter().filter(|c| c.column == column))
            .map(|chunk| chunk.int_range)
            .collect()
    };
    let mut ascending = top_k_scan(vec![key(1), key(0)]);
    top_k_ranges(&mut ascending, &bounded_chunks());
    assert_eq!(
        ranges_of(&ascending, 1),
        [Some((50, 59)), Some((10, 19)), None, Some((30, 39))]
    );
    assert_eq!(ranges_of(&ascending, 0), [None; 4], "only the first key's");
    // Unit 1 holds a row group of no bounds, so it may hold anything: it goes last.
    let mut units = vec![0, 1, 3];
    best_units_first(&mut units, &ascending);
    assert_eq!(units, [3, 0, 1]);
    let mut descending = top_k_scan(vec![SortKey {
        descending: true,
        ..key(1)
    }]);
    top_k_ranges(&mut descending, &bounded_chunks());
    let mut units = vec![3, 1, 0];
    best_units_first(&mut units, &descending);
    assert_eq!(units, [0, 3, 1]);
    // NULLs first leave no bound to test them by.
    let mut nulls_first = top_k_scan(vec![SortKey {
        nulls_first: true,
        ..key(1)
    }]);
    top_k_ranges(&mut nulls_first, &bounded_chunks());
    assert_eq!(ranges_of(&nulls_first, 1), [None; 4]);
    // A scan with no top-k keeps its units in order, and carries no bounds.
    let mut rows = top_k_scan(vec![key(1)]);
    if let ScanOutput::Rows(rows) = &mut rows.output {
        rows.top_k = None;
    }
    top_k_ranges(&mut rows, &bounded_chunks());
    assert_eq!(ranges_of(&rows, 1), [None; 4]);
    let mut units = vec![0, 1, 3];
    best_units_first(&mut units, &rows);
    assert_eq!(units, [0, 1, 3]);
}
