use super::*;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_predicate::CmpOp;

mod exchange;
mod export;
mod grouping;
mod placement;
mod sizing;

pub(super) fn spill(enabled: bool) -> HashAggregateConfig {
    HashAggregateConfig {
        group_spill_enabled: enabled,
        ..HashAggregateConfig::default()
    }
}

/// A read of column 0's `length` bytes at `offset`.
pub(super) fn read_at(offset: u64, length: u32) -> IngestGroupChunk {
    IngestGroupChunk {
        column: 0,
        offset,
        codec: 0,
        length,
        dict_encoded: false,
        uncompressed: u64::from(length),
        encodings: None,
        dictionary_bytes: None,
        int_range: None,
    }
}

pub(super) fn nodes(count: u32) -> Vec<NodeId> {
    (0..count).map(NodeId).collect()
}

pub(super) fn chunk(column: u32, row_group: u32, offset: u64, length: u64) -> ChunkMeta {
    ChunkMeta {
        column,
        row_group,
        offset,
        length,
        rows: 10,
        dictionary_in_span: false,
        codec: 0,
        uncompressed: length,
        encodings: None,
        dictionary_bytes: None,
        int_range: None,
    }
}

pub(super) fn catalog(chunks: Vec<ChunkMeta>) -> ParquetMetadataCatalog {
    ParquetMetadataCatalog {
        row_id: None,
        tables: vec![TableMeta {
            table: "respondents".into(),
            objects: vec![ParquetObject {
                object_id: "respondents.parquet".into(),
                chunks,
                deleted: Vec::new(),
            }],
        }],
        leaf_physical: Vec::new(),
        leaf_distinct_upper: Vec::new(),
        leaf_dictionary_bytes: Vec::new(),
        leaf_min_i64: Vec::new(),
        leaf_max_i64: Vec::new(),
        leaf_min_bytes: Vec::new(),
        leaf_max_bytes: Vec::new(),
    }
}

pub(super) fn bounded(column: u32, row_group: u32, min: i64, max: i64) -> ChunkMeta {
    ChunkMeta {
        int_range: Some((min, max)),
        ..chunk(
            column,
            row_group,
            u64::from(row_group) * 100 + u64::from(column) * 10,
            10,
        )
    }
}

pub(super) fn pruned_scan(predicates: Vec<Predicate>, chunks: Vec<ChunkMeta>) -> Vec<u32> {
    let plan = WcolLogicalPlan {
        filter: predicates,
        ..scan(vec![0, 1])
    };
    resolve(&plan, &catalog(chunks))
        .unwrap()
        .iter()
        .map(|unit| unit.row_group)
        .collect()
}

/// `columns` of every row of `respondents`.
pub(super) fn scan(columns: Vec<u32>) -> WcolLogicalPlan {
    WcolLogicalPlan {
        computed: Vec::new(),
        table: "respondents".into(),
        columns,
        filter: Vec::new(),
        body: Body::Rows {
            project: None,
            windows: Vec::new(),
        },
        sort: Vec::new(),
        limit: None,
    }
}

/// [`scan`] of `columns`, grouped by `group_by` into `aggregates`.
pub(super) fn grouped(
    columns: Vec<u32>,
    group_by: Vec<u32>,
    aggregates: Vec<AggExpr>,
) -> WcolLogicalPlan {
    WcolLogicalPlan {
        body: Body::Aggregate(Aggregate {
            group_by,
            aggregates,
            computed: Vec::new(),
            having: None,
            keep: None,
        }),
        ..scan(columns)
    }
}

pub(super) fn compare(column: u32, op: CmpOp, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    }
}

pub(super) fn example() -> WcolLogicalPlan {
    let avg = AggExpr {
        kind: AggKind::Avg,
        column: Some(1),
        offset: 0,
    };
    WcolLogicalPlan {
        filter: vec![compare(2, CmpOp::Gt, 30)],
        ..grouped(vec![0, 1, 2], vec![0], vec![avg])
    }
}

pub(super) fn sum_column() -> WcolLogicalPlan {
    let sum = AggExpr {
        kind: AggKind::Sum,
        column: Some(0),
        offset: 0,
    };
    grouped(vec![0], Vec::new(), vec![sum])
}

pub(super) fn nearby_groups() -> Vec<ChunkMeta> {
    let mut chunks = Vec::new();
    for row_group in 0..2 {
        let base = u64::from(row_group) * 5_000_000;
        for column in 0..3 {
            chunks.push(chunk(column, row_group, base + u64::from(column) * 100, 64));
        }
    }
    chunks
}

/// `respondents` as `parts` objects of `groups` row groups each (column 0 only).
pub(super) fn split_catalog(parts: u32, groups: u32) -> ParquetMetadataCatalog {
    let mut meta = catalog(Vec::new());
    meta.tables[0].objects = (0..parts)
        .map(|part| ParquetObject {
            object_id: format!("respondents#{part}"),
            chunks: (0..groups)
                .map(|group| chunk(0, group, 4 + u64::from(group) * 1000, 900))
                .collect(),
            deleted: Vec::new(),
        })
        .collect();
    meta
}

/// The row groups each scan node reads, by their objects' places in the table.
pub(super) fn groups_per_node(plan: &ScanPlan) -> Vec<Vec<(u16, u32)>> {
    let groups = |scan: &Scan| {
        let at = |group: &IngestGroup| (group.source, group.row_group);
        scan.groups.iter().map(at).collect()
    };
    plan.scans.values().map(groups).collect()
}

/// Every fetch of `plan`'s scans, in node order.
pub(super) fn fetches(plan: &ScanPlan) -> Vec<&Fetch> {
    plan.scans.values().flat_map(|scan| &scan.fetches).collect()
}

/// The bytes of the chunks `scan` reads.
pub(super) fn scan_bytes(scan: &Scan) -> u64 {
    scan.groups
        .iter()
        .flat_map(|group| &group.chunks)
        .map(|chunk| u64::from(chunk.length))
        .sum()
}

/// The bytes of the chunks `plan`'s scans read.
pub(super) fn read_bytes(plan: &ScanPlan) -> u64 {
    plan.scans.values().map(scan_bytes).sum()
}

/// The columns of `group`'s chunks.
pub(super) fn columns(group: &IngestGroup) -> Vec<u32> {
    group.chunks.iter().map(|chunk| chunk.column).collect()
}

pub(super) fn brute_min_max_load(weights: &[u64], node_count: usize) -> u64 {
    if weights.is_empty() || node_count == 0 {
        return 0;
    }
    let nodes = node_count.min(weights.len());
    fn rec(weights: &[u64], nodes_left: usize, start: usize, cur_max: u64, best: &mut u64) {
        if nodes_left == 1 {
            let load: u64 = weights[start..].iter().sum();
            *best = (*best).min(cur_max.max(load));
            return;
        }
        for end in (start + 1)..=(weights.len() - (nodes_left - 1)) {
            let load: u64 = weights[start..end].iter().sum();
            rec(weights, nodes_left - 1, end, cur_max.max(load), best);
        }
    }
    let mut best = u64::MAX;
    rec(weights, nodes, 0, 0, &mut best);
    best
}

pub(super) fn example_two_columns() -> WcolLogicalPlan {
    WcolLogicalPlan {
        filter: vec![compare(1, CmpOp::Gt, 0)],
        ..scan(vec![0, 1])
    }
}

/// Each scan node's row groups.
pub(super) fn decode_row_groups(plan: &ScanPlan) -> Vec<Vec<u32>> {
    plan.scans
        .values()
        .map(|scan| scan.groups.iter().map(|group| group.row_group).collect())
        .collect()
}

/// `plan`'s scans and shape; a footer answer fails the test.
pub(super) fn placed(plan: WcolPhysicalPlan) -> ScanPlan {
    match plan {
        WcolPhysicalPlan::Scans(plan) => plan,
        WcolPhysicalPlan::Footer { values, .. } => panic!("a footer answer: {values:?}"),
    }
}

/// The keys and partitions of `plan`'s hash exchange.
pub(super) fn hash(plan: &ScanPlan) -> Option<(HashKeys, u32)> {
    match &plan.shape {
        Shape::Hash {
            partitioning,
            merge,
        } => Some((
            partitioning.partial_keys(&merge.aggregate.group_by),
            partitioning.partitions,
        )),
        _ => None,
    }
}

pub(super) fn export_config(partitioned: bool) -> PhysicalPlannerConfig {
    PhysicalPlannerConfig {
        sink: Sink::Parquet(ExportFormat::plain(1024)),
        partition_columns: if partitioned { vec![0] } else { Vec::new() },
        ..PhysicalPlannerConfig::default()
    }
}

pub(super) fn grouped_count(keys: Vec<u32>) -> WcolLogicalPlan {
    let count = AggExpr {
        kind: AggKind::CountStar,
        column: None,
        offset: 0,
    };
    grouped(vec![0, 1], keys, vec![count])
}

pub(super) fn million_row_keys() -> ParquetMetadataCatalog {
    let mut left = chunk(0, 0, 0, 64);
    left.rows = 1_000_000;
    let mut right = chunk(1, 0, 64, 64);
    right.rows = 1_000_000;
    let mut meta = catalog(vec![left, right]);
    meta.leaf_physical = vec![Some(PhysicalType::Int32), Some(PhysicalType::Int32)];
    meta
}

pub(super) fn grouped_distinct(keys: Vec<u32>, extra_count: bool) -> WcolLogicalPlan {
    let mut aggregates = vec![AggExpr {
        kind: AggKind::CountDistinct,
        column: Some(1),
        offset: 0,
    }];
    if extra_count {
        aggregates.push(AggExpr {
            kind: AggKind::CountStar,
            column: None,
            offset: 0,
        });
    }
    grouped(vec![0, 1], keys, aggregates)
}

/// A RegionID-like group column: too few groups to keep each one on a single reducer.
pub(super) fn few_groups() -> ParquetMetadataCatalog {
    let mut meta = million_row_keys();
    meta.leaf_distinct_upper = vec![Some(1_000), None];
    meta
}
