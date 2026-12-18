//! Physical operators and the finished plan.

use super::*;
use wcol_aggregate::CountBound;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::types::GroupValue;

#[derive(Clone, Debug, PartialEq)]
pub enum OpKind {
    R2Fetch {
        fetch_ids: Vec<u32>,
    },
    Decode {
        groups: Vec<DecodeGroup>,
    },
    Filter {
        predicates: Vec<Predicate>,
    },
    Project {
        columns: Vec<u32>,
    },
    PartialAggregate {
        group_by: Vec<u32>,
        aggregates: Vec<AggExpr>,
    },
    /// Merges [`OpKind::PartialAggregate`] states, keeping the groups `having` does, and
    /// computes `computed` from their final values.
    FinalAggregate {
        group_by: Vec<u32>,
        aggregates: Vec<AggExpr>,
        computed: Vec<GroupValue>,
        having: Option<CountBound>,
    },
    Exchange,
    /// Rows are hash-partitioned onto `partitions` reducers. Gather is [`OpKind::Exchange`].
    HashExchange {
        keys: Vec<u32>,
        partitions: u32,
    },
    /// Rows are range-partitioned for distributed global sort.
    RangeExchange {
        keys: Vec<SortKey>,
        partitions: u32,
        splits: Vec<Vec<Literal>>,
    },
    Sort {
        keys: Vec<SortKey>,
    },
    Limit {
        skip: u64,
        fetch: Option<u64>,
    },
    /// An aggregate answered from footer metadata alone (no column reads): each aggregate's
    /// value, in order.
    MetadataAggregate {
        aggregates: Vec<AggExpr>,
        values: Vec<i64>,
    },
    /// Per-node bounded sort before exchange (row queries only).
    TopK {
        keys: Vec<SortKey>,
        n: u64,
    },
    /// Result format. Row queries end here so the dispatcher does not choose it.
    Sink {
        kind: SinkKind,
    },
}

/// What a finished plan writes. Parquet policy is the export path; rows are interactive results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SinkKind {
    Rows,
    Parquet {
        target_row_group_rows: u32,
        /// Output ordinals. Empty writes one object. The host demux keeps one
        /// object open per distinct value of these columns.
        partition_columns: Vec<u32>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Operator {
    pub id: u32,
    pub node: Option<NodeId>,
    pub kind: OpKind,
    pub inputs: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeMetrics {
    pub node: NodeId,
    pub logical_bytes: u64,
    pub fetched_bytes: u64,
    pub request_count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannerMetrics {
    pub nodes: Vec<NodeMetrics>,
    pub request_count: u32,
    pub logical_bytes: u64,
    pub fetched_bytes: u64,
    pub over_read_bytes: u64,
    /// `over_read_bytes * 1_000_000 / fetched_bytes`, or 0 when nothing is fetched.
    pub over_read_ppm: u64,
    /// `1` when the plan gathers partials. A power of two when it hash-partitions.
    pub hash_reducers: u32,
    /// Distinct-group upper bound used to size `hash_reducers`.
    pub estimated_distinct_groups: u64,
    /// That bound times the bytes a group's state is charged: the aggregate's memory need.
    pub estimated_group_bytes: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WcolPhysicalPlan {
    pub root: u32,
    pub operators: Vec<Operator>,
    /// The columns its scans compute from those they decode ([`Computed`]).
    pub computed: Vec<Computed>,
    pub fetches: Vec<FetchRequest>,
    pub logical_reads: Vec<LogicalRead>,
    pub metrics: PlannerMetrics,
}

impl WcolPhysicalPlan {
    /// The values its final aggregate computes for each group, numbered after its aggregates.
    pub fn final_computed(&self) -> &[GroupValue] {
        self.operators
            .iter()
            .find_map(|op| match &op.kind {
                OpKind::FinalAggregate { computed, .. } => Some(computed.as_slice()),
                _ => None,
            })
            .unwrap_or_default()
    }
}
