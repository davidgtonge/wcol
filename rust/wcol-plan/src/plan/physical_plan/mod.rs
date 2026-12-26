//! Physical plan for locality-aware R2 reads.
//!
//! [`lower_to_physical`] is a pure function of the logical plan, cached Parquet
//! metadata, the node list, and [`PhysicalPlannerConfig`]. It does not read
//! files, open the network, or inspect coordinator state.
//!
//! A row group is the placement unit: columns that a filter or aggregate must
//! see together stay on one node. Range coalescing only runs inside that
//! assignment, and only up to the configured gap and request size.

use std::collections::BTreeMap;
use std::fmt;

use wcol_exec::program::types::{
    AggExpr, AggKind, GroupValue, NodeId, SortKey, SortTarget, Window,
};
use wcol_exec::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use wcol_predicate::{Literal, Predicate};

/// Failure while building a [`WcolPhysicalPlan`].
#[derive(Debug, PartialEq, Eq)]
pub enum PlaceError {
    EmptyNodes,
    DuplicateNode,
    BadConfig(BadConfig),
    UnknownTable(String),
    DuplicateTable(String),
    DuplicateObject(String),
    MissingColumn {
        table: String,
        object: String,
        row_group: u32,
        column: u32,
    },
    DuplicateColumn {
        object: String,
        row_group: u32,
        column: u32,
    },
    InconsistentRows {
        object: String,
        row_group: u32,
    },
    Overflow,
    Unsupported(&'static str),
    /// A logical plan that does not hold together (`check`): only the SQL planner
    /// builds one, so the planner's own mistake.
    Invariant(&'static str),
    /// An aggregate with a column it does not take, or without the one it needs: the SQL
    /// planner's mistake too.
    Aggregates(String),
    RangeSort(String),
    /// A range sort planned for what it does not take: the planner's own mistake.
    RangeSortInvariant(&'static str),
    OverlappingChunks,
}

impl fmt::Display for PlaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyNodes => f.write_str("physical planning needs at least one node"),
            Self::DuplicateNode => f.write_str("node ids must be unique"),
            Self::BadConfig(what) => write!(f, "planner config: {what}"),
            Self::UnknownTable(what) => write!(f, "unknown table {what}"),
            Self::DuplicateTable(what) => write!(f, "duplicate table {what}"),
            Self::DuplicateObject(what) => write!(f, "duplicate object id {what}"),
            Self::MissingColumn {
                table,
                object,
                row_group,
                column,
            } => write!(
                f,
                "table {table} is missing column {column} of row group {row_group} in {object}"
            ),
            Self::DuplicateColumn {
                object,
                row_group,
                column,
            } => write!(
                f,
                "duplicate column {column} in row group {row_group} of {object}"
            ),
            Self::InconsistentRows { object, row_group } => write!(
                f,
                "row group {row_group} in {object} has conflicting row counts"
            ),
            Self::Overflow => f.write_str("byte range overflows"),
            Self::Unsupported(what) => write!(f, "{what}"),
            Self::Invariant(what) => write!(f, "{what}"),
            Self::Aggregates(what) => write!(f, "{what}"),
            Self::RangeSort(what) => write!(f, "range sort boundary planning failed: {what}"),
            Self::RangeSortInvariant(what) => {
                write!(f, "range sort boundary planning failed: {what}")
            }
            Self::OverlappingChunks => {
                f.write_str("overlapping column chunks need a fetch over max_request_bytes")
            }
        }
    }
}

impl std::error::Error for PlaceError {}

/// What a [`PhysicalPlannerConfig`] its host made may not hold.
#[derive(Debug, PartialEq, Eq)]
pub enum BadConfig {
    /// The setting named is 0.
    Zero(&'static str),
    NodesPastStreams,
    ReducersPastStreams,
}

impl fmt::Display for BadConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero(what) => write!(f, "{what} must be positive"),
            Self::NodesPastStreams => f.write_str("max_nodes exceeds per-node input stream limit"),
            Self::ReducersPastStreams => {
                f.write_str("hash_aggregate.max_reducers exceeds the per-node input stream limit")
            }
        }
    }
}

impl std::error::Error for BadConfig {}

mod catalog;
mod config;
mod exchange;
mod fetch;
mod shape;
#[cfg(test)]
mod tests;
mod units;

use crate::plan::logical::*;
pub use catalog::*;
pub use config::*;
pub use exchange::*;
use fetch::*;
use shape::*;
pub(crate) use shape::{rows_kept, smallest_groups};
pub use shape::{HashKeys, Merge, Shape, Sink, Writers};
#[cfg(feature = "iceberg")]
pub(crate) use units::no_row_can_pass;
pub(crate) use units::rows_read;
use units::*;
use wcol_data::catalog::PhysicalType;
use wcol_exec::program::compute::Computed;

/// A placed plan: the footer's answer, or scans and the [`Shape`] that runs after them.
// One per job, built once and moved a few times: boxing the scans would save nothing and
// put a box in every pattern that looks inside them.
#[cfg_attr(
    target_pointer_width = "64",
    expect(
        clippy::large_enum_variant,
        reason = "boxing the scans would save nothing"
    )
)]
#[derive(Clone, Debug, PartialEq)]
pub enum WcolPhysicalPlan {
    /// The footer answers alone: each aggregate's value, in order, and the values `computed`
    /// from them, as the one row of an ungrouped aggregate, which `limit` keeps or drops. No
    /// scan runs.
    Footer {
        values: Vec<i64>,
        computed: Vec<GroupValue>,
        limit: Option<Limit>,
    },
    /// Scans, and what runs after them.
    Scans(ScanPlan),
}

impl WcolPhysicalPlan {
    /// [`ScanPlan::estimated_group_bytes`]; a footer answer holds no groups.
    pub fn estimated_group_bytes(&self) -> GroupBytes {
        match self {
            Self::Footer { .. } => GroupBytes::NONE,
            Self::Scans(plan) => plan.estimated_group_bytes,
        }
    }
}

/// What each scan node reads and keeps, and the [`Shape`] that runs after the scans.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanPlan {
    pub shape: Shape,
    /// Each scan node's reads.
    pub scans: BTreeMap<NodeId, Scan>,
    /// The columns every scan reads, ascending.
    pub columns: Vec<u32>,
    /// The rows every scan keeps: those that pass each predicate.
    pub filter: Vec<Predicate>,
    /// The columns its scans compute from those they decode ([`Computed`]).
    pub computed: Vec<Computed>,
    /// The aggregate's memory need: its distinct-group bound, which sizes a hash exchange's
    /// reducers, times the bytes a group's state is charged.
    pub estimated_group_bytes: GroupBytes,
}

/// What one node's scan reads: row groups, of one object or several, and the planner's model of
/// fetching them.
#[derive(Clone, Debug, PartialEq)]
pub struct Scan {
    /// Its row groups in placement order, each with a read of every column chunk it decodes.
    pub groups: Vec<IngestGroup>,
    /// Its reads coalesced into ranged GETs, in object and offset order, as the scanner
    /// coalesces its own with the same settings. They join row groups into claim units, and give
    /// the node's request count and fetched bytes.
    pub fetches: Vec<Fetch>,
}

/// One modelled ranged GET of an object: its bytes, and the row groups whose chunks it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fetch {
    pub length: u64,
    pub row_groups: Vec<u32>,
}

pub fn lower_to_physical(
    logical: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<WcolPhysicalPlan, PlaceError> {
    check_placed(logical, nodes, config)?;
    // A computed column is sized from its inputs' statistics, as its expression maps them.
    let metadata = &*metadata.with_computed(&logical.computed);
    // An export writes files, which only tasks do.
    let answer = match config.sink {
        Sink::Rows { .. } => metadata_answer(logical, metadata)?,
        Sink::Parquet(_) => None,
    };
    if let Some(values) = answer {
        let computed = logical.aggregate().map(|agg| agg.computed.clone());
        return Ok(WcolPhysicalPlan::Footer {
            values,
            computed: computed.unwrap_or_default(),
            limit: logical.limit,
        });
    }

    let mut units = resolve(logical, metadata)?;
    units.truncate(units_read(logical, &units));
    for unit in units.iter_mut() {
        unit.weight = unit_cost(&unit.chunks);
    }
    let plan = place_units(logical, units, metadata, nodes, config)?;
    Ok(WcolPhysicalPlan::Scans(plan))
}

/// `logical` over a CSV file or a table in memory of `splits`, each one's bytes and about its rows: a split is placed
/// as a row group is, and none is left out, as nothing says what it holds.
#[cfg(any(feature = "csv", feature = "native"))]
pub fn lower_splits(
    logical: &WcolLogicalPlan,
    splits: impl Iterator<Item = (u64, u64)>,
    metadata: &ParquetMetadataCatalog,
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<ScanPlan, PlaceError> {
    check_placed(logical, nodes, config)?;
    let unit = |(split, (bytes, rows))| Unit {
        node: NodeId(0),
        source: 0,
        row_group: split,
        rows,
        deleted: Default::default(),
        chunks: Vec::new(),
        origin: u64::from(split),
        weight: bytes,
    };
    let units = (0..).zip(splits).map(unit).collect();
    let metadata = metadata.with_computed(&logical.computed);
    place_units(logical, units, &metadata, nodes, config)
}

/// The nodes of `nodes` that may read a CSV file's splits for `logical`: one if it [`ends_early`].
#[cfg(feature = "csv")]
pub fn split_nodes<'a>(logical: &WcolLogicalPlan, nodes: &'a [NodeId]) -> &'a [NodeId] {
    match (ends_early(logical), nodes) {
        (true, [first, ..]) => std::slice::from_ref(first),
        _ => nodes,
    }
}

/// Whether a scan of `logical` ends once it has the rows of a LIMIT, whatever it has not read.
/// Of a CSV file it must be the only one, which reads the splits in order: a split is only known
/// to start at a row, and not inside a quoted field, once the one before it has ended at one. A
/// join reads both its sides to the end, whatever its LIMIT, so their scans need no such rule.
#[cfg(feature = "csv")]
fn ends_early(logical: &WcolLogicalPlan) -> bool {
    let Body::Rows { windows, .. } = &logical.body else {
        return false;
    };
    let kept = rows_kept(windows, &logical.sort, logical.limit);
    matches!(kept, wcol_exec::tasks::scan::program::Keep::Any(_))
}

/// Whether `logical` can be placed on `nodes` at all.
fn check_placed(
    logical: &WcolLogicalPlan,
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<(), PlaceError> {
    if nodes.is_empty() {
        return Err(PlaceError::EmptyNodes);
    }
    config.validate()?;
    let mut seen = nodes.to_vec();
    seen.sort();
    if seen.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(PlaceError::DuplicateNode);
    }
    check(logical)
}

/// `units` placed on as many of `nodes` as their weight asks for, and what runs after their
/// scans.
fn place_units(
    logical: &WcolLogicalPlan,
    mut units: Vec<Unit>,
    metadata: &ParquetMetadataCatalog,
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<ScanPlan, PlaceError> {
    let planned_bytes = units
        .iter()
        .fold(0u64, |sum, unit| sum.saturating_add(unit.weight));
    let cap = (nodes.len() as u32).min(config.max_nodes).max(1);
    let mut capped = config.clone();
    capped.max_nodes = cap;
    // An object gets a node of its own while there are enough: the scans of one object balance
    // at run time, which those of several do not.
    let objects = object_count(&units).min(cap as usize);
    let count = (planned_node_slots(planned_bytes, &capped) as usize).max(objects);
    let placed: Vec<NodeId> = nodes.iter().copied().take(count).collect();
    let nodes = placed.as_slice();
    place(&mut units, nodes);

    let source_rows = rows_of(&units);
    let (shape, estimated_group_bytes) =
        shape_after(logical, nodes.len(), source_rows, config, metadata)?;
    Ok(ScanPlan {
        shape,
        scans: scans_by_node(units)?,
        columns: logical.columns.clone(),
        filter: logical.filter.clone(),
        computed: logical.computed.clone(),
        estimated_group_bytes,
    })
}

/// What runs after a join's `tasks`, which join `source_rows` rows or so into `logical`'s,
/// read from `metadata`'s columns ([`shape_after`]).
pub(crate) fn join_shape(
    logical: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
    tasks: usize,
    source_rows: u64,
    config: &PhysicalPlannerConfig,
) -> Result<(Shape, GroupBytes), PlaceError> {
    config.validate()?;
    check(logical)?;
    let metadata = metadata.with_computed(&logical.computed);
    shape_after(logical, tasks, source_rows, config, &metadata)
}

/// What runs after `producers` tasks that give `logical`'s `source_rows` rows, of `metadata`'s
/// columns, its computed columns' included: its [`Shape`], and its aggregate's memory need,
/// its distinct-group bound times the bytes a group's state is charged.
fn shape_after(
    logical: &WcolLogicalPlan,
    producers: usize,
    source_rows: u64,
    config: &PhysicalPlannerConfig,
    metadata: &ParquetMetadataCatalog,
) -> Result<(Shape, GroupBytes), PlaceError> {
    let estimated_groups = logical
        .aggregate()
        .map_or(0, |agg| estimated_keys(agg, metadata, source_rows));
    let rows = Rows {
        source: source_rows,
        groups: estimated_groups,
    };
    let shape = plan_shape(logical, producers, rows, config, metadata)?;
    let bytes = match logical.aggregate() {
        Some(agg) => {
            let bytes_per_group = group_state_bytes(&agg.aggregates);
            GroupBytes::of(estimated_groups, source_rows, bytes_per_group)
        }
        None => GroupBytes::NONE,
    };
    Ok((shape, bytes))
}
