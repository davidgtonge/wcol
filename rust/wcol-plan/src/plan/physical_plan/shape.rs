//! Checks of a logical plan, its answer from the footer alone when it has one, and otherwise
//! the shape that runs after its scans.

use super::*;
use wcol_exec::program::types::{check_aggregates, check_values};
use wcol_exec::tasks::scan::program::{Keep, TopK};

/// What runs after a plan's scans, decided once by [`lower_to_physical`]. Each graph is built by
/// matching on it, so no plan has a shape that no graph runs.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    /// An export with no aggregate, order or limit: each scan writes its own Parquet part of the
    /// rows it keeps, projected to `project`. Each part's files split by `partition_columns`
    /// (output ordinals); the host keeps one object open per distinct value of them.
    Parts {
        project: Option<Vec<u32>>,
        row_group_rows: u32,
        partition_columns: Vec<u32>,
    },
    /// The scans send their rows to one root, which computes their `windows`, sorts them,
    /// limits them, projects them and sends them to `sink`. Under a LIMIT and no window each
    /// scan sends only the rows the root needs of it ([`rows_kept`]).
    Rows {
        windows: Vec<Window>,
        sort: Vec<SortKey>,
        limit: Option<Limit>,
        project: Option<Vec<u32>>,
        sink: Sink,
    },
    /// Rows whose windows all partition by the exchange's keys, at least one column: the scans
    /// send each row by its keys' hash ([`RowSend::Hash`](wcol_exec::tasks::scan::program::RowSend),
    /// a rows [`Exchange`]) to the window task of its partition, each computing the windows
    /// over the whole partitions it holds and, under a LIMIT, keeping its first `skip + fetch`
    /// rows; one root then sorts, limits, projects and sends them to `sink`, as
    /// [`Shape::Rows`]'s does. Native only.
    HashWindows {
        partitioning: Partitioning,
        windows: Vec<Window>,
        sort: Vec<SortKey>,
        limit: Option<Limit>,
        project: Option<Vec<u32>>,
        sink: Sink,
    },
    /// A sorted export without LIMIT or OFFSET on two or more nodes: the scans split their rows
    /// by `sort` at `splits`, and each of `splits.len() + 1` range workers sorts its range,
    /// projects it and writes it.
    RangeSort {
        sort: Vec<SortKey>,
        splits: Vec<Vec<Literal>>,
        project: Option<Vec<u32>>,
        row_group_rows: u32,
    },
    /// The scans combine, and send their partials to one finaliser.
    Gather(Merge),
    /// The scans combine, and partition their partials through a partials [`Exchange`] over
    /// at least two reducers (one reducer's aggregate is a gather), which a finaliser, or one
    /// for each partition's shard of an export, merges.
    Hash {
        partitioning: Partitioning,
        merge: Merge,
    },
}

impl Shape {
    /// The hash exchange after the scans, if the shape has one: a partials exchange to an
    /// aggregate's reducers, or a rows exchange to window tasks.
    pub fn exchange(&self) -> Option<Exchange> {
        let (partitioning, payload) = match self {
            Self::Hash { partitioning, .. } => (partitioning, Payload::Partials),
            Self::HashWindows { partitioning, .. } => (partitioning, Payload::Rows),
            Self::Parts { .. } | Self::Rows { .. } | Self::RangeSort { .. } | Self::Gather(_) => {
                return None
            }
        };
        Some(Exchange {
            partitioning: partitioning.clone(),
            payload,
        })
    }
}

/// What a hash exchange partitions an aggregate's partials by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HashKeys {
    /// Its GROUP BY keys, of which it has at least one: each reducer holds whole groups.
    Groups,
    /// Its GROUP BY keys, if any, and the one column its COUNT(DISTINCT)s count: each (group,
    /// value) pair is on one reducer, so one large group's values spread over the reducers.
    GroupsAndValue(u32),
}

/// What an aggregate's finaliser makes of its partials: `aggregate`'s groups, in `sort`'s order,
/// those `limit` keeps, sent to `sink`.
#[derive(Clone, Debug, PartialEq)]
pub struct Merge {
    pub aggregate: Aggregate,
    pub sort: Vec<SortKey>,
    pub limit: Option<Limit>,
    pub sink: Sink,
    /// Whether the groups go out as a Parquet shard per hash partition, where each is whole on
    /// one, rather than through one writer.
    pub shards: bool,
}

/// Where a graph's root sends the rows it finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sink {
    /// Row frames, for a JSON answer.
    Rows,
    /// One Parquet object, its row groups at most `row_group_rows` rows.
    Parquet { row_group_rows: u32 },
}

/// Check `plan` before it is placed: an aggregate has keys or aggregates, each aggregate's
/// column suits it, each computed value reads aggregates or a key, the scan's columns are
/// ascending, every column the filter, keys, aggregates or projection read is scanned, and each
/// sort key names a column, aggregate or computed value of the body's rows.
pub(super) fn check(plan: &WcolLogicalPlan) -> Result<(), PlanError> {
    if plan.columns.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(PlanError::Unsupported("scan columns are not ascending"));
    }
    // A computed column reads a scanned column or one computed before it.
    let mut available = plan.columns.clone();
    for column in &plan.computed {
        let mut inputs = column.expr.inputs();
        if available.contains(&column.id) || inputs.any(|id| !available.contains(&id)) {
            return Err(PlanError::Unsupported(
                "a computed column reads a column not before it",
            ));
        }
        available.push(column.id);
    }
    let scanned = |column: &u32| available.contains(column);
    let mut tested = plan.filter.iter().flat_map(Predicate::columns);
    if !tested.all(|column| scanned(&column)) {
        return Err(PlanError::Unsupported(
            "a filter on a column the scan does not read",
        ));
    }
    // A window adds a column of its own after the scan, from columns it scanned.
    let windows = match &plan.body {
        Body::Rows { windows, .. } => windows.as_slice(),
        Body::Aggregate(_) => &[],
    };
    let made = |column: &u32| windows.iter().any(|window| window.column == *column);
    let mut added = Vec::with_capacity(windows.len());
    for window in windows {
        let fresh = !scanned(&window.column) && !added.contains(&window.column);
        if !fresh || !window.inputs().all(|column| scanned(&column)) {
            return Err(PlanError::Unsupported(
                "a window reads a column the scan does not read, or adds one it has",
            ));
        }
        added.push(window.column);
    }
    let read: Vec<u32> = match &plan.body {
        Body::Rows { project, .. } => (project.iter().flatten().copied())
            .filter(|column| !made(column))
            .collect(),
        Body::Aggregate(agg) => {
            if agg.group_by.is_empty() && agg.aggregates.is_empty() {
                return Err(PlanError::Unsupported("empty aggregate"));
            }
            check_aggregates(&agg.aggregates).map_err(PlanError::Aggregates)?;
            let (keys, aggregates) = (agg.group_by.len(), agg.aggregates.len());
            let kept = agg.keep.is_none_or(|at| (at as usize) < agg.computed.len());
            if !check_values(&agg.computed, keys, aggregates) || !kept {
                return Err(PlanError::Unsupported(
                    "a computed value reads no aggregate or key",
                ));
            }
            agg.group_by
                .iter()
                .copied()
                .chain(agg.aggregates.iter().filter_map(|agg| agg.column))
                .collect()
        }
    };
    if !read.iter().all(scanned) {
        return Err(PlanError::Unsupported(
            "a key, aggregate or projected column is not scanned",
        ));
    }
    let sortable = |key: &SortKey| match (&plan.body, key.target) {
        (Body::Rows { .. }, SortTarget::Column(column)) => scanned(&column) || made(&column),
        (Body::Rows { .. }, SortTarget::Aggregate(_)) => false,
        (Body::Aggregate(agg), SortTarget::Column(column)) => agg.group_by.contains(&column),
        (Body::Aggregate(agg), SortTarget::Aggregate(index)) => {
            (index as usize) < agg.aggregates.len() + agg.computed.len()
        }
    };
    if !plan.sort.iter().all(sortable) {
        return Err(PlanError::Unsupported(
            "sort key is neither a column nor an aggregate of the rows",
        ));
    }
    Ok(())
}

/// Each aggregate's value, when the footer answers an ungrouped, unfiltered aggregate alone:
/// `COUNT(*)` from row counts, `MIN`/`MAX` of an integer column from every chunk's statistics.
/// A column with any chunk lacking trustworthy bounds (see [`int_range`]) is read instead. Its
/// one row needs no sort, and a limit keeps it or not ([`WcolPhysicalPlan::Footer`]).
pub(super) fn metadata_answer(
    plan: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
) -> Result<Option<Vec<i64>>, PlanError> {
    let Some(agg) = plan.aggregate() else {
        return Ok(None);
    };
    let kept = !plan.filter.is_empty() || agg.having.is_some();
    if !agg.group_by.is_empty() || agg.aggregates.is_empty() || kept {
        return Ok(None);
    }
    // Only the aggregated columns may be read; anything else needs the rows.
    if plan.columns.iter().any(|column| {
        !agg.aggregates
            .iter()
            .any(|aggregate| aggregate.column == Some(*column))
    }) {
        return Ok(None);
    }
    let table = find_table(metadata, &plan.table)?;
    let mut rows = 0u64;
    for object in &table.objects {
        let mut seen = BTreeMap::<u32, u64>::new();
        for chunk in &object.chunks {
            seen.entry(chunk.row_group).or_insert(chunk.rows);
        }
        for (&row_group, count) in &seen {
            let live = count - object.deleted(row_group).len() as u64;
            rows = rows.checked_add(live).ok_or(PlanError::Overflow)?;
        }
    }
    // A footer's bounds may be a deleted row's.
    let deletes = table
        .objects
        .iter()
        .any(|object| !object.deleted.is_empty());
    let rows = i64::try_from(rows).map_err(|_| PlanError::Overflow)?;
    let mut values = Vec::with_capacity(agg.aggregates.len());
    for aggregate in &agg.aggregates {
        let value = match (aggregate.kind, aggregate.column, aggregate.offset) {
            (AggKind::CountStar, None, _) => rows,
            (kind @ (AggKind::Min | AggKind::Max), Some(column), 0)
                if !deletes
                    && matches!(metadata.leaf_physical.get(column as usize), Some(1 | 2)) =>
            {
                match (kind, table_int_range(table, column)) {
                    (_, None) => return Ok(None),
                    (AggKind::Min, Some((min, _))) => min,
                    (_, Some((_, max))) => max,
                }
            }
            _ => return Ok(None),
        };
        values.push(value);
    }
    Ok(Some(values))
}

/// `column`'s integer `(min, max)` over the whole table, when every chunk of it has bounds.
fn table_int_range(table: &TableMeta, column: u32) -> Option<(i64, i64)> {
    let mut chunks = table
        .objects
        .iter()
        .flat_map(|object| &object.chunks)
        .filter(|chunk| chunk.column == column)
        .peekable();
    chunks.peek()?;
    chunks.try_fold((i64::MAX, i64::MIN), |(lo, hi), chunk| {
        chunk.int_range.map(|(min, max)| (lo.min(min), hi.max(max)))
    })
}

/// The most groups a scan keeps only the smallest of, by key: it keeps their least first key
/// parts in order, inserting each lower one (ClickHouse's GROUP BY top-k stops at 1000 too).
pub(crate) const SMALLEST_GROUPS: u64 = 1024;

/// The groups a LIMIT wants, `skip + fetch`, when few enough for the scans to keep only the
/// smallest by key ([`SMALLEST_GROUPS`]).
pub(crate) fn smallest_groups(limit: Limit) -> Option<u64> {
    let n = limit.skip.saturating_add(limit.fetch?);
    (n <= SMALLEST_GROUPS).then_some(n)
}

/// The rows of a scan that the root of a row query needs, to compute `windows`, sort and limit
/// them: `skip + fetch` of them, the first by `sort` or, with no order, any. A window reads
/// every row.
pub(crate) fn rows_kept(windows: &[Window], sort: &[SortKey], limit: Option<Limit>) -> Keep {
    let Some(Limit {
        skip,
        fetch: Some(fetch),
    }) = limit.filter(|_| windows.is_empty())
    else {
        return Keep::All;
    };
    let n = skip.saturating_add(fetch);
    match sort {
        [] => Keep::Any(n),
        keys => Keep::Top(TopK {
            keys: keys.to_vec(),
            n,
        }),
    }
}

/// The order a grouped LIMIT with no ORDER BY gives its groups. Any groups are a right answer,
/// and the smallest by key can be found without the rest: when the first group key is an
/// integer column, each scan keeps only the rows of groups that can be among the smallest
/// (`Combine::smallest`), and passes over row groups whose statistics hold none. So such a
/// LIMIT orders by the group keys, ascending; any other keeps no order.
fn smallest_groups_first(
    aggregate: &Aggregate,
    limit: Option<Limit>,
    metadata: &ParquetMetadataCatalog,
) -> Vec<SortKey> {
    let fetched = limit.and_then(smallest_groups).is_some();
    let distinct = aggregate
        .aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let first_int = aggregate
        .group_by
        .first()
        .is_some_and(|&key| matches!(metadata.leaf_physical.get(key as usize), Some(1 | 2)));
    let having = aggregate.having.is_some() || aggregate.keep.is_some();
    if !fetched || distinct || having || !first_int {
        return Vec::new();
    }
    let ascending = |&key| SortKey {
        target: SortTarget::Column(key),
        descending: false,
        nulls_first: false,
    };
    aggregate.group_by.iter().map(ascending).collect()
}

/// The shape `plan` runs as on `node_count` nodes, reading `source_rows` rows.
///
/// A Parquet export of scanned, filtered or projected rows is written by every scan; one with an
/// aggregate, `ORDER BY` or `LIMIT` by one root, after that last step. `partitionBy` splits the
/// scans' parts. A sorted export without a LIMIT on two or more nodes sorts by ranges.
pub(super) fn plan_shape(
    plan: &WcolLogicalPlan,
    node_count: usize,
    source_rows: u64,
    estimated_groups: u64,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<Shape, PlanError> {
    let ordered = !plan.sort.is_empty() || plan.limit.is_some();
    let written = config.parquet_row_group_rows;
    if !config.partition_columns.is_empty() {
        if written.is_none() {
            return Err(PlanError::Unsupported(
                "partitionBy requires a parquet sink",
            ));
        }
        let windowed = matches!(&plan.body, Body::Rows { windows, .. } if !windows.is_empty());
        if plan.aggregate().is_some() || ordered || windowed {
            return Err(PlanError::Unsupported(
                "partitionBy is only supported on scan, filter, and projection",
            ));
        }
    }
    let sink = match written {
        Some(row_group_rows) => Sink::Parquet { row_group_rows },
        None => Sink::Rows,
    };
    let (sort, limit) = (plan.sort.clone(), plan.limit);
    let (project, windows) = match &plan.body {
        Body::Aggregate(aggregate) => {
            let sort = match sort.is_empty() {
                true => smallest_groups_first(aggregate, limit, metadata),
                false => sort,
            };
            let hash = &config.hash_aggregate;
            let exchange = |shards| {
                aggregate_exchange(plan, hash, estimated_groups, source_rows, metadata, shards)
            };
            // An export without ORDER BY or LIMIT needs no one writer to see every group: each
            // partition writes its own as a shard. Not where partitions hold parts of groups: a
            // COUNT(DISTINCT) of few is spread by value too, and one finaliser merges it. Where
            // the finaliser applies its HAVING, shards may cost partitions, as memory may hold
            // fewer sinks than reducers: it takes them only for many groups, and only more than
            // one.
            let group_by = &aggregate.group_by;
            let whole = |by: Partitioning| by.partial_keys(group_by) == HashKeys::Groups;
            let many =
                |by: Partitioning| many_groups(group_by, by.partitions, metadata, source_rows);
            let shards = written.is_some()
                && !ordered
                && match aggregate.keep {
                    None => exchange(true)?.is_none_or(whole),
                    Some(_) => hash.max_shards > 1 && exchange(false)?.is_some_and(many),
                };
            let merge = Merge {
                aggregate: aggregate.clone(),
                sort,
                limit,
                sink,
                shards,
            };
            let hash = exchange(shards)?;
            return Ok(match hash {
                Some(partitioning) => Shape::Hash {
                    partitioning,
                    merge,
                },
                None => Shape::Gather(merge),
            });
        }
        Body::Rows { project, windows } => (project.clone(), windows.clone()),
    };
    let row_bytes = window_row_bytes(plan.columns.len(), &windows);
    if let Some(partitioning) =
        window_exchange_for(&windows, source_rows, row_bytes, config, metadata)?
    {
        return Ok(Shape::HashWindows {
            partitioning,
            windows,
            sort,
            limit,
            project,
            sink,
        });
    }
    // One root computes a window over every row: no scan or range holds them all.
    let (Sink::Parquet { row_group_rows }, true) = (sink, windows.is_empty()) else {
        return Ok(Shape::Rows {
            windows,
            sort,
            limit,
            project,
            sink,
        });
    };
    if !ordered {
        return Ok(Shape::Parts {
            project,
            row_group_rows,
            partition_columns: config.partition_columns.clone(),
        });
    }
    let bytes = source_rows.saturating_mul(16);
    Ok(
        match range_exchange_for(plan, node_count, bytes, metadata)? {
            Some(splits) => Shape::RangeSort {
                sort,
                splits,
                project,
                row_group_rows,
            },
            None => Shape::Rows {
                windows: Vec::new(),
                sort,
                limit,
                project,
                sink,
            },
        },
    )
}
