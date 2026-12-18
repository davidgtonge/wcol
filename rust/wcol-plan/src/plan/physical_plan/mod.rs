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

use thiserror::Error;

use wcol_exec::program::types::{
    AggExpr, AggKind, DecodeGroup, FetchRequest, LogicalRead, NodeId, SortKey, SortTarget,
};
use wcol_predicate::{Literal, Predicate};

/// Failure while building a [`WcolPhysicalPlan`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlanError {
    #[error("physical planning needs at least one node")]
    EmptyNodes,
    #[error("node ids must be unique")]
    DuplicateNode,
    #[error("max_request_bytes must be positive")]
    BadConfig,
    #[error("unknown table {0}")]
    UnknownTable(String),
    #[error("duplicate table {0}")]
    DuplicateTable(String),
    #[error("duplicate object id {0}")]
    DuplicateObject(String),
    #[error("table {0} has no row groups")]
    NoRowGroups(String),
    #[error("table {table} is missing column {column} of row group {row_group} in {object}")]
    MissingColumn {
        table: String,
        object: String,
        row_group: u32,
        column: u32,
    },
    #[error("duplicate column {column} in row group {row_group} of {object}")]
    DuplicateColumn {
        object: String,
        row_group: u32,
        column: u32,
    },
    #[error("row group {row_group} in {object} has conflicting row counts")]
    InconsistentRows { object: String, row_group: u32 },
    #[error("byte range overflows")]
    Overflow,
    #[error("column chunk length must be non-zero")]
    EmptyRange,
    #[error("{0}")]
    Unsupported(&'static str),
    #[error("{0}")]
    Aggregates(String),
    #[error("range sort boundary planning failed: {0}")]
    RangeSort(String),
    #[error("physical plan failed its own consistency check")]
    Inconsistent,
}

mod audit;
mod catalog;
mod config;
mod exchange;
mod fetch;
mod shape;
#[cfg(test)]
mod tests;
mod units;

use crate::plan::logical::*;
use audit::*;
pub use catalog::*;
pub use config::*;
pub use exchange::*;
use fetch::*;
use shape::*;
pub use shape::{Merge, Shape, Sink};
use units::*;
use wcol_exec::program::compute::Computed;

/// A placed plan: what each scan node decodes and keeps, and the [`Shape`] that runs after
/// the scans.
#[derive(Clone, Debug, PartialEq)]
pub struct WcolPhysicalPlan {
    pub shape: Shape,
    /// Each scan node's row groups. A footer answer has no scans.
    pub scans: BTreeMap<NodeId, Vec<DecodeGroup>>,
    /// The columns every scan reads, ascending.
    pub columns: Vec<u32>,
    /// The rows every scan keeps: those that pass each predicate.
    pub filter: Vec<Predicate>,
    /// The columns its scans compute from those they decode ([`Computed`]).
    pub computed: Vec<Computed>,
    pub fetches: Vec<FetchRequest>,
    pub logical_reads: Vec<LogicalRead>,
    pub metrics: PlannerMetrics,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeMetrics {
    pub node: NodeId,
    pub fetched_bytes: u64,
    pub request_count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannerMetrics {
    pub nodes: Vec<NodeMetrics>,
    /// Distinct-group upper bound used to size a hash exchange's reducers.
    pub estimated_distinct_groups: u64,
    /// That bound times the bytes a group's state is charged: the aggregate's memory need.
    pub estimated_group_bytes: u64,
}

pub fn lower_to_physical(
    logical: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<WcolPhysicalPlan, PlanError> {
    if nodes.is_empty() {
        return Err(PlanError::EmptyNodes);
    }
    if config.max_request_bytes == 0 {
        return Err(PlanError::BadConfig);
    }
    config.validate()?;
    // A computed column is sized from its inputs' statistics, as its expression maps them.
    let with_computed;
    let metadata = if logical.computed.is_empty() {
        metadata
    } else {
        with_computed = metadata.with_computed(&logical.computed);
        &with_computed
    };
    let mut seen = nodes.to_vec();
    seen.sort();
    if seen.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(PlanError::DuplicateNode);
    }

    check(logical)?;
    if let Some(values) = metadata_answer(logical, metadata)? {
        return Ok(WcolPhysicalPlan {
            shape: Shape::Footer { values },
            scans: BTreeMap::new(),
            columns: Vec::new(),
            filter: Vec::new(),
            computed: Vec::new(),
            fetches: Vec::new(),
            logical_reads: Vec::new(),
            metrics: PlannerMetrics {
                nodes: Vec::new(),
                estimated_distinct_groups: 0,
                estimated_group_bytes: 0,
            },
        });
    }

    let mut units = resolve(0, logical, metadata)?;
    for unit in units.iter_mut() {
        unit.weight = unit_cost(&unit.drafts, config);
    }
    let planned_bytes = units
        .iter()
        .fold(0u64, |sum, unit| sum.saturating_add(unit.weight));
    let cap = (nodes.len() as u32).min(config.max_nodes).max(1);
    let mut capped = config.clone();
    capped.max_nodes = cap;
    // A scan node reads one object (its fetch and decode state is keyed by offset in that
    // object), so a table of several objects needs at least one node per object.
    let objects = object_count(&units);
    if objects > cap as usize {
        return Err(PlanError::Unsupported(
            "the table has more objects than scan nodes",
        ));
    }
    let count = (planned_node_slots(planned_bytes, &capped) as usize).max(objects);
    let placed: Vec<NodeId> = nodes.iter().copied().take(count).collect();
    let nodes = placed.as_slice();
    place(&mut units, nodes);

    let logical_reads = number_reads(&mut units, nodes)?;
    let fetches = coalesce(&logical_reads, nodes, config)?;
    let node_metrics = metrics_of(&fetches, nodes)?;
    let source_rows = units
        .iter()
        .fold(0u64, |sum, unit| sum.saturating_add(unit.rows));
    let estimated_groups = logical
        .aggregate()
        .map(|agg| exchange_keys(&agg.group_by, &agg.aggregates))
        .filter(|keys| !keys.is_empty())
        .map(|keys| estimated_distinct_groups(&keys, metadata, source_rows))
        .unwrap_or(0);
    let shape = plan_shape(
        logical,
        nodes.len(),
        source_rows,
        estimated_groups,
        config,
        metadata,
    )?;
    let scans = scans_by_node(logical, &units, nodes)?;
    let plan = WcolPhysicalPlan {
        shape,
        scans,
        columns: logical.columns.clone(),
        filter: logical.filter.clone(),
        computed: logical.computed.clone(),
        fetches,
        logical_reads,
        metrics: PlannerMetrics {
            nodes: node_metrics,
            estimated_distinct_groups: estimated_groups,
            estimated_group_bytes: logical.aggregate().map_or(0, |agg| {
                estimated_groups.saturating_mul(group_state_bytes(&agg.aggregates))
            }),
        },
    };
    audit(&plan, config)?;
    Ok(plan)
}
