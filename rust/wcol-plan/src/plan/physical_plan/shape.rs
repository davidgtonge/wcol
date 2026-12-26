//! Checks of a logical plan, its answer from the footer alone when it has one, and otherwise
//! the shape that runs after its scans.

use super::*;
use core::num::NonZeroU32;
use wcol_exec::program::types::{check_aggregates, check_values, KeyOrder};
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_exec::tasks::scan::program::{Keep, TopK};

/// What runs after a plan's scans, decided once by [`lower_to_physical`]. Each graph is built by
/// matching on it, so no plan has a shape that no graph runs.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    /// An export with no aggregate, order or limit: each scan writes its own Parquet part of the
    /// rows it keeps, of the plan's result columns. Each part's files split by
    /// `partition_columns` (output ordinals); the host keeps one object open per distinct value
    /// of them.
    Parts {
        format: ExportFormat,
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
    /// a hash exchange) to the window task of its partition, each computing the windows
    /// over the whole partitions it holds and, under a LIMIT, keeping its first `skip + fetch`
    /// rows; one root then sorts, limits, projects and sends them to `sink`, as
    /// [`Shape::Rows`]'s does. Rows written as Parquet in no order go to `writers` such roots,
    /// a file each. Native only.
    HashWindows {
        partitioning: Partitioning,
        windows: Vec<Window>,
        sort: Vec<SortKey>,
        limit: Option<Limit>,
        project: Option<Vec<u32>>,
        sink: Sink,
        writers: u32,
    },
    /// A sorted export without LIMIT or OFFSET on two or more nodes: the scans split their rows
    /// by `sort` at `splits`, and each of `splits.len() + 1` range workers sorts its range,
    /// projects it and writes it.
    RangeSort {
        sort: Vec<SortKey>,
        splits: Vec<Vec<Literal>>,
        project: Option<Vec<u32>>,
        format: ExportFormat,
    },
    /// The scans combine, and send their partials to one finaliser.
    Gather(Merge),
    /// The scans combine, and partition their partials by `keys` through a hash exchange over
    /// `partitions` reducers, at least two (one reducer's aggregate is a gather), which a
    /// finaliser, or one for each partition's shard of an export, merges.
    Hash {
        keys: HashKeys,
        partitions: u32,
        merge: Merge,
    },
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
    pub writers: Writers,
}

/// Which tasks send an aggregate's groups to its sink.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Writers {
    /// One finaliser, which merges every partition's.
    One,
    /// One for each hash partition, where each group is whole on one: a Parquet shard each.
    EachPartition,
}

/// Where a graph's root sends the rows it finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sink {
    /// Row frames, for a JSON answer: of at most `cap` rows, where it has a cap. Its root then
    /// fetches one row more, by which the answer shows that the cap hid some.
    Rows { cap: Option<NonZeroU32> },
    /// One Parquet object.
    Parquet(ExportFormat),
}

impl Sink {
    /// Row frames, however many.
    pub const ROWS: Self = Self::Rows { cap: None };

    /// The format of the Parquet it writes, if it writes any.
    pub fn format(self) -> Option<ExportFormat> {
        match self {
            Self::Rows { .. } => None,
            Self::Parquet(format) => Some(format),
        }
    }
}

/// Check `plan` before it is placed, as only the SQL planner builds one and a wrong one is its
/// mistake ([`PlaceError::Invariant`]): an aggregate has keys or aggregates, each aggregate's
/// column suits it, each computed value reads aggregates or a key, the scan's columns are
/// ascending, every column the filter, keys, aggregates or projection read is scanned, and each
/// sort key names a column, aggregate or computed value of the body's rows.
pub(super) fn check(plan: &WcolLogicalPlan) -> Result<(), PlaceError> {
    if plan.columns.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(PlaceError::Invariant("scan columns are not ascending"));
    }
    // A computed column reads a scanned column or one computed before it.
    let mut available = plan.columns.clone();
    for column in &plan.computed {
        let mut inputs = column.expr.inputs();
        if available.contains(&column.id) || inputs.any(|id| !available.contains(&id)) {
            return Err(PlaceError::Invariant(
                "a computed column reads a column not before it",
            ));
        }
        available.push(column.id);
    }
    let scanned = |column: &u32| available.contains(column);
    let mut tested = plan.filter.iter().flat_map(Predicate::columns);
    if !tested.all(|column| scanned(&column)) {
        return Err(PlaceError::Invariant(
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
            return Err(PlaceError::Invariant(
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
                return Err(PlaceError::Invariant("empty aggregate"));
            }
            check_aggregates(&agg.aggregates).map_err(PlaceError::Aggregates)?;
            let (keys, aggregates) = (agg.group_by.len(), agg.aggregates.len());
            let kept = agg.keep.is_none_or(|at| (at as usize) < agg.computed.len());
            if !check_values(&agg.computed, keys, aggregates) || !kept {
                return Err(PlaceError::Invariant(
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
        return Err(PlaceError::Invariant(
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
        return Err(PlaceError::Invariant(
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
) -> Result<Option<Vec<i64>>, PlaceError> {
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
            rows = rows.checked_add(live).ok_or(PlaceError::Overflow)?;
        }
    }
    // A footer's bounds may be a deleted row's.
    let deletes = table
        .objects
        .iter()
        .any(|object| !object.deleted.is_empty());
    let rows = i64::try_from(rows).map_err(|_| PlaceError::Overflow)?;
    let mut values = Vec::with_capacity(agg.aggregates.len());
    for aggregate in &agg.aggregates {
        let value = match (aggregate.kind, aggregate.column, aggregate.offset) {
            (AggKind::CountStar, None, _) => rows,
            (kind @ (AggKind::Min | AggKind::Max), Some(column), 0)
                if !deletes
                    && metadata
                        .leaf(column)
                        .is_some_and(|leaf| integer(&leaf.physical)) =>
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
        .is_some_and(|&key| (metadata.leaf(key)).is_some_and(|leaf| integer(&leaf.physical)));
    let having = aggregate.having.is_some() || aggregate.keep.is_some();
    if !fetched || distinct || having || !first_int {
        return Vec::new();
    }
    let ascending = |&key| SortKey {
        target: SortTarget::Column(key),
        order: KeyOrder::ASCENDING,
    };
    aggregate.group_by.iter().map(ascending).collect()
}

/// Whether `plan`'s rows come in an order or to a count, which one task must see them all for.
fn ordered(plan: &WcolLogicalPlan) -> bool {
    !plan.sort.is_empty() || plan.limit.is_some()
}

/// Refuses a `partitionBy` of what is not a Parquet export of scanned, filtered or projected
/// rows.
fn check_partitioned(
    plan: &WcolLogicalPlan,
    config: &PhysicalPlannerConfig,
) -> Result<(), PlaceError> {
    if config.partition_columns.is_empty() {
        return Ok(());
    }
    if config.sink.format().is_none() {
        return Err(PlaceError::Unsupported(
            "partitionBy requires a parquet sink",
        ));
    }
    let windowed = matches!(&plan.body, Body::Rows { windows, .. } if !windows.is_empty());
    if plan.aggregate().is_some() || ordered(plan) || windowed {
        return Err(PlaceError::Unsupported(
            "partitionBy is only supported on scan, filter, and projection",
        ));
    }
    Ok(())
}

/// The rows a plan's scans read, and the bound on the groups its aggregate makes of them.
#[derive(Clone, Copy)]
pub(super) struct Rows {
    pub source: u64,
    pub groups: u64,
}

/// The shape of `plan`, which groups by `aggregate`: a hash exchange where one is worth its
/// partitions, else a gather.
fn aggregate_shape(
    plan: &WcolLogicalPlan,
    aggregate: &Aggregate,
    rows: Rows,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<Shape, PlaceError> {
    let limit = plan.limit;
    let sort = match plan.sort.is_empty() {
        true => smallest_groups_first(aggregate, limit, metadata),
        false => plan.sort.clone(),
    };
    let hash = &config.hash_aggregate;
    let exchange = |writers| hash_exchange_for(plan, hash, rows, metadata, writers);
    // An export without ORDER BY or LIMIT needs no one writer to see every group: each
    // partition writes its own as a shard. Not where partitions hold parts of groups: a
    // COUNT(DISTINCT) of few is spread by value too, and one finaliser merges it. Where
    // the finaliser applies its HAVING, shards may cost partitions, as memory may hold
    // fewer sinks than reducers: it takes them only for many groups, and only more than
    // one.
    let group_by = &aggregate.group_by;
    let whole = |(keys, _): (HashKeys, u32)| keys == HashKeys::Groups;
    let many =
        |(_, partitions): (HashKeys, u32)| many_groups(group_by, partitions, metadata, rows.source);
    let writers = match aggregate.keep {
        _ if config.sink.format().is_none() || ordered(plan) => Writers::One,
        None if exchange(Writers::EachPartition)?.is_none_or(whole) => Writers::EachPartition,
        Some(_) if hash.max_shards > 1 && exchange(Writers::One)?.is_some_and(many) => {
            Writers::EachPartition
        }
        _ => Writers::One,
    };
    let merge = Merge {
        aggregate: aggregate.clone(),
        sort,
        limit,
        sink: config.sink,
        writers,
    };
    Ok(match exchange(writers)? {
        Some((keys, partitions)) => Shape::Hash {
            keys,
            partitions,
            merge,
        },
        None => Shape::Gather(merge),
    })
}

/// The shape `plan` runs as on `node_count` nodes, reading `rows`.
///
/// A Parquet export of scanned, filtered or projected rows is written by every scan; one with an
/// aggregate, `ORDER BY` or `LIMIT` by one root, after that last step. `partitionBy` splits the
/// scans' parts. A sorted export without a LIMIT on two or more nodes sorts by ranges.
pub(super) fn plan_shape(
    plan: &WcolLogicalPlan,
    node_count: usize,
    rows: Rows,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<Shape, PlaceError> {
    check_partitioned(plan, config)?;
    let (project, windows) = match &plan.body {
        Body::Aggregate(aggregate) => {
            return aggregate_shape(plan, aggregate, rows, config, metadata);
        }
        Body::Rows { project, windows } => (project.clone(), windows.clone()),
    };
    let sink = config.sink;
    let (sort, limit) = (plan.sort.clone(), plan.limit);
    let row_bytes = window_row_bytes(plan.columns.len(), &windows);
    if let Some(partitioning) =
        window_exchange_for(&windows, rows.source, row_bytes, config, metadata)?
    {
        let writers = match sink.format().is_some() && !ordered(plan) {
            true => largest_reducer_count(config.hash_aggregate.max_shards),
            false => 1,
        };
        return Ok(Shape::HashWindows {
            writers: writers.min(partitioning.partitions),
            partitioning,
            windows,
            sort,
            limit,
            project,
            sink,
        });
    }
    // One root computes a window over every row: no scan or range holds them all.
    let (Sink::Parquet(format), true) = (sink, windows.is_empty()) else {
        return Ok(Shape::Rows {
            windows,
            sort,
            limit,
            project,
            sink,
        });
    };
    if !ordered(plan) {
        return Ok(Shape::Parts {
            format,
            partition_columns: config.partition_columns.clone(),
        });
    }
    let bytes = rows.source.saturating_mul(16);
    Ok(
        match range_exchange_for(plan, node_count, bytes, metadata)? {
            Some(splits) => Shape::RangeSort {
                sort,
                splits,
                project,
                format,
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

/// Whether a leaf's physical type is known and an integer's.
fn integer(physical: &Option<PhysicalType>) -> bool {
    physical.is_some_and(PhysicalType::is_integer)
}
