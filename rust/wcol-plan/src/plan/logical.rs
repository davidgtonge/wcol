//! The logical plan: what a query asks of one table, without storage.

use wcol_aggregate::CountBound;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::types::{AggExpr, GroupValue, SortKey, Window};
use wcol_predicate::Predicate;

/// What a query asks of one table: a scan, its filter, its rows' windows and projection or an
/// aggregate, then a sort and a limit, each at most once and in that order. Byte offsets and node ids are
/// not representable here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WcolLogicalPlan {
    pub table: String,
    /// The columns the scan reads, ascending and without repeats.
    pub columns: Vec<u32>,
    /// The columns the scan computes from those it reads, each from columns before it.
    pub computed: Vec<Computed>,
    /// A conjunction: the rows that pass every predicate. Empty keeps every row.
    pub filter: Vec<Predicate>,
    pub body: Body,
    /// The order of the body's rows. Empty leaves it unspecified.
    pub sort: Vec<SortKey>,
    pub limit: Option<Limit>,
}

/// What a query makes of its filtered rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// The rows themselves, each with a column for each of `windows`, computed over them all
    /// before the sort: projected to `project`'s columns, or as the scan reads them.
    Rows {
        project: Option<Vec<u32>>,
        windows: Vec<Window>,
    },
    /// A row for each group of `group_by`'s values; one row when there are no keys.
    Aggregate(Aggregate),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aggregate {
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    /// Values computed for each group from its final values, numbered after the aggregates.
    pub computed: Vec<GroupValue>,
    /// The groups HAVING keeps, before any order or limit, when it bounds one count.
    pub having: Option<CountBound>,
    /// The computed value, a truth, by which HAVING keeps a group once its values are final: when
    /// it bounds no count, or beside a COUNT(DISTINCT), whose partials are pairs no bound is for.
    pub keep: Option<u32>,
}

impl Aggregate {
    /// The bound HAVING puts on the groups of partials.
    pub fn bound(&self) -> Option<CountBound> {
        self.having.filter(|_| self.keep.is_none())
    }

    /// The aggregate of its reducers' output: each COUNT(DISTINCT) folded to a COUNT, so that a
    /// HAVING that bounds a count needs no truth.
    pub fn folded(&self) -> Self {
        Self {
            aggregates: wcol_exec::tasks::reduce::folded(&self.aggregates),
            keep: self.keep.filter(|_| self.having.is_none()),
            ..self.clone()
        }
    }
}

/// Rows `skip..skip + fetch` of the body's, in its order; to the end without `fetch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limit {
    pub skip: u64,
    pub fetch: Option<u64>,
}

impl Limit {
    /// How many of a body's `rows` rows it keeps.
    pub fn kept(self, rows: u64) -> u64 {
        let left = rows.saturating_sub(self.skip);
        self.fetch.map_or(left, |fetch| left.min(fetch))
    }
}

impl WcolLogicalPlan {
    pub fn aggregate(&self) -> Option<&Aggregate> {
        match &self.body {
            Body::Aggregate(aggregate) => Some(aggregate),
            Body::Rows { .. } => None,
        }
    }

    pub fn project(&self) -> Option<&[u32]> {
        match &self.body {
            Body::Rows { project, .. } => project.as_deref(),
            Body::Aggregate(_) => None,
        }
    }
}
