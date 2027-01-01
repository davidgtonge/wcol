//! DataFusion's queries over Parquet files with the parts of them done by WCOL that it does faster.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::display::{PlanType, StringifiedPlan};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{internal_err, DataFusionError, Result};
use datafusion_common_runtime::SpawnedTask;
use datafusion_execution::memory_pool::MemoryLimit;
use datafusion_expr::{Explain, Expr, LogicalPlan, TableType};
use datafusion_physical_plan::execution_plan::EmissionType;
use datafusion_physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use wcol::package::part_of_memory;
use wcol::query::{Limits, Planned};

use crate::exec::{For, WcolExec, LEAST_MEMORY};
use crate::files::{self, Files, Listed};
use crate::select::{self, Aggregates, Kind, Left, Part};
use crate::Asked;

/// `context` with an [`Accelerator`] around its planner: the same catalogs, configuration and
/// functions.
pub fn accelerated(context: SessionContext) -> SessionContext {
    let state = context.state();
    let planner = Accelerator::around(Arc::clone(state.query_planner()));
    let state = SessionStateBuilder::new_from_existing(state).with_query_planner(Arc::new(planner));
    SessionContext::new_with_state(state.build())
}

/// A planner that gives WCOL the part of a query over a table of Parquet files that WCOL does
/// faster, where its answer is DataFusion's, and another planner the rest: a query with no such
/// part goes to that one as it is. `EXPLAIN` shows the part, and `EXPLAIN VERBOSE` why there is
/// none.
pub struct Accelerator {
    rest: Arc<dyn QueryPlanner + Send + Sync>,
    files: Arc<Files>,
    /// Which queries WCOL is given: [`least_rows`], but where a test asks for more.
    least_rows: fn(Kind) -> Option<usize>,
}

impl fmt::Debug for Accelerator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accelerator")
            .field("rest", &self.rest)
            .finish()
    }
}

/// The rows of the smallest table over which WCOL is faster at queries of `kind`, as measured
/// (`docs/datafusion.md`): over a smaller one, opening its scans takes longer than it wins. `None`
/// where it is not faster at one of them, or no one has looked: DataFusion does them all.
fn least_rows(kind: Kind) -> Option<usize> {
    match kind {
        Kind::First { filtered: true }
        | Kind::FirstGroups(Aggregates::None | Aggregates::Counts | Aggregates::Lengths)
        | Kind::Whole {
            works_out: Aggregates::None | Aggregates::Counts,
            filtered: true,
        } => Some(3_000_000),
        Kind::Whole {
            works_out: Aggregates::Distinct,
            ..
        } => Some(10_000_000),
        Kind::FirstGroups(Aggregates::Distinct)
        | Kind::FirstBySmallKey(Aggregates::Counts)
        | Kind::Whole {
            works_out: Aggregates::Sums,
            filtered: false,
        } => Some(30_000_000),
        // Of every row, DataFusion has counts, MIN and MAX in the files' metadata.
        Kind::Whole {
            works_out: Aggregates::None | Aggregates::Counts,
            filtered: false,
        }
        | Kind::Whole {
            works_out: Aggregates::Lengths,
            ..
        }
        | Kind::Whole {
            works_out: Aggregates::Sums,
            filtered: true,
        }
        | Kind::First { filtered: false }
        | Kind::FirstGroups(Aggregates::Sums)
        | Kind::FirstUncut(_)
        | Kind::FirstBySmallKey(_)
        | Kind::Groups(_) => None,
    }
}

/// The parts of `plan` that WCOL can do, of the kinds that have `least_rows`, each with its place among
/// the plan's nodes from the top, and why it does no other.
fn parts(
    plan: &LogicalPlan,
    least_rows: fn(Kind) -> Option<usize>,
) -> Result<(Vec<(usize, Part)>, Left)> {
    let (mut at, mut parts, mut left) = (0, Vec::new(), None);
    plan.apply(|node| {
        match select::part(node) {
            Some(Ok(part)) if least_rows(part.select.kind()).is_some() => parts.push((at, part)),
            Some(Ok(part)) => left = left.take().or(Some(Left::Kind(part.select.kind()))),
            Some(Err(why)) => left = left.take().or(Some(why)),
            None => {}
        }
        at += 1;
        Ok(TreeNodeRecursion::Continue)
    })?;
    let left = left.unwrap_or(Left::Over("no groups, and no first rows by an order"));
    Ok((parts, left))
}

/// A query that WCOL has planned, and the columns of its answer.
type Planning = (Asked, Arc<Planned>, SchemaRef);

impl Accelerator {
    /// One that leaves to `rest` what WCOL does not do.
    pub fn around(rest: Arc<dyn QueryPlanner + Send + Sync>) -> Self {
        Self {
            rest,
            files: Arc::default(),
            least_rows,
        }
    }

    /// `plan` with a part of it done by WCOL, the first from the top that it takes, or why it takes
    /// none.
    async fn divided(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<std::result::Result<LogicalPlan, Left>> {
        let (parts, no_other) = parts(plan, self.least_rows)?;
        let mut left = None;
        for (place, part) in parts {
            let answer = match self.answered(part, session).await? {
                Ok(answer) => Arc::new(answer),
                Err(why) => {
                    left = left.or(Some(why));
                    continue;
                }
            };
            let mut at = 0;
            let divided = plan.clone().transform_down(|node| {
                at += 1;
                if at <= place {
                    return Ok(Transformed::no(node));
                }
                let answer = Arc::clone(&answer);
                let node = select::replaced(node, answer)?;
                Ok(Transformed::new(node, true, TreeNodeRecursion::Stop))
            })?;
            return Ok(Ok(divided.data));
        }
        Ok(Err(left.unwrap_or(no_other)))
    }

    /// `part` planned by WCOL and by DataFusion, at the same time: a short query would feel one after
    /// the other.
    async fn answered(
        &self,
        part: Part,
        session: &dyn Session,
    ) -> Result<std::result::Result<Answer, Left>> {
        let own = part.plan.clone();
        let planning = match self.planning(part, session).await {
            Ok(planning) => planning,
            Err(why) => return Ok(Err(why)),
        };
        let instead = self.rest.create_physical_plan(&own, session).await?;
        // Of a table that is in the order asked for, whose last rows it need not read.
        if instead.pipeline_behavior() == EmissionType::Incremental {
            return Ok(Err(Left::Early));
        }
        let planned = planning.join_unwind().await;
        let planned = planned.map_err(|why| DataFusionError::ExecutionJoin(Box::new(why)))?;
        Ok(planned.map(|(asked, planned, schema)| Answer {
            asked,
            planned,
            instead,
            schema,
        }))
    }

    /// The planning of `part` by WCOL, which has begun on a thread of its own.
    async fn planning(
        &self,
        part: Part,
        session: &dyn Session,
    ) -> Result<SpawnedTask<Result<Planning, Left>>, Left> {
        let runtime = session.runtime_env();
        if !runtime.disk_manager.tmp_files_enabled() {
            return Err(Left::Session("the session allows no temporary files"));
        }
        let memory = match runtime.memory_pool.memory_limit() {
            MemoryLimit::Finite(bytes) => bytes as u64 / 2,
            MemoryLimit::Infinite | MemoryLimit::Unknown => {
                part_of_memory(2).map_err(Left::Unplanned)?
            }
        };
        if memory < LEAST_MEMORY {
            return Err(Left::Session("the session's memory pool is too small"));
        }
        let Listed { paths, rows } = files::listed(&part.scan, session).await?;
        let kind = part.select.kind();
        let is_small = |rows: &usize| (self.least_rows)(kind).is_some_and(|least| *rows < least);
        if let Some(rows) = rows.filter(is_small) {
            return Err(Left::Small { kind, rows });
        }
        let workers = session.config().target_partitions();
        let files = Arc::clone(&self.files);
        // It reads files that are not open yet.
        Ok(SpawnedTask::spawn_blocking(move || {
            let open = files.open(paths).map_err(Left::Unplanned)?;
            let tables = Arc::clone(&open.tables);
            files::decoded(&tables)?;
            let limits = Limits::new(tables.scans(workers, memory), memory);
            files::same_columns(&part.scan, &open, limits)?;
            let schema = part.select.fields(&part.scan.source.schema());
            let names = schema.fields().iter().map(|field| field.name().as_str());
            let asked = Asked {
                sql: part.select.sql(files::NAME, names.enumerate()),
                limits,
                threads: tables.threads(workers),
                tables,
            };
            let planned = asked
                .query()
                .planned(asked.threads)
                .map_err(Left::Unplanned)?;
            Ok((asked, Arc::new(planned), Arc::new(schema)))
        }))
    }
}

#[async_trait]
impl QueryPlanner for Accelerator {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let divided = match self.divided(plan, session).await? {
            Ok(divided) => divided,
            Err(why) => match plan {
                LogicalPlan::Explain(explain) => explained(explain, &why),
                plan => return self.rest.create_physical_plan(plan, session).await,
            },
        };
        self.rest.create_physical_plan(&divided, session).await
    }
}

/// `explain`, which tells `why` WCOL does no part of its query to who asks for all it knows.
fn explained(explain: &Explain, why: &Left) -> LogicalPlan {
    let mut explain = explain.clone();
    let optimizer_name = "wcol".into();
    let told = StringifiedPlan::new(
        PlanType::OptimizedLogicalPlan { optimizer_name },
        format!("Left to DataFusion: {why}"),
    );
    explain.stringified_plans.push(told);
    LogicalPlan::Explain(explain)
}

/// A part of a query, planned, as the table that a plan has in its place.
struct Answer {
    asked: Asked,
    planned: Arc<Planned>,
    /// DataFusion's own plan of it.
    instead: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
}

impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.asked.fmt(f)
    }
}

#[async_trait]
impl TableProvider for Answer {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    /// All of it: what reads it is planned already, and asks for no less.
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let asked_for = For::Part {
            planned: Arc::clone(&self.planned),
            instead: Arc::clone(&self.instead),
        };
        let schema = Arc::clone(&self.schema);
        let whole = WcolExec::new(self.asked.clone(), asked_for, schema);
        match projection {
            None => Ok(Arc::new(whole)),
            Some(_) => internal_err!("a part of WCOL's is read whole"),
        }
    }
}

#[cfg(test)]
mod tests;
