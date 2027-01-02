//! A query of WCOL's as a leaf of a DataFusion plan that runs.

use std::any::Any;
use std::error::Error;
use std::fmt;
use std::iter::successors;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::SchemaRef;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{internal_err, DataFusionError, Result, Statistics};
use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion_physical_plan::execution_plan::{
    execute_stream, reset_plan_states, Boundedness, EmissionType,
};
use datafusion_physical_plan::metrics::{
    CustomMetricValue, ExecutionPlanMetricsSet, MetricBuilder, MetricValue, MetricsSet,
};
use datafusion_physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion_physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::{stream, StreamExt, TryStreamExt};
use wcol::query::Planned;
use wcol_data::error::{ErrorClass, WcolError};

use crate::{failed, Asked};

/// The least memory a query is run in.
pub const LEAST_MEMORY: u64 = 64 << 20;

/// What a query is run for, which says whose memory it takes and what follows if WCOL refuses it.
pub enum For {
    /// Itself, in memory that who asked it gave it. Its refusal is an error.
    Itself,
    /// A part of a query of DataFusion's, `planned`, in the memory of its session's pool. WCOL may
    /// refuse it only as it runs, for a text too long or too little memory: then this plan,
    /// DataFusion's own for the same rows, runs `instead`.
    Part {
        planned: Arc<Planned>,
        instead: Arc<dyn ExecutionPlan>,
    },
}

/// A query whose answer has the columns of `schema`, or, if that has none, only as many rows. They
/// come in one partition and in no order.
pub struct WcolExec {
    asked: Asked,
    asked_for: For,
    metrics: ExecutionPlanMetricsSet,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl WcolExec {
    pub fn new(asked: Asked, asked_for: For, schema: SchemaRef) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            asked,
            asked_for,
            metrics: ExecutionPlanMetricsSet::new(),
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for WcolExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (f.debug_struct("WcolExec"))
            .field("asked", &self.asked)
            .field("schema", &self.schema)
            .finish()
    }
}

impl DisplayAs for WcolExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WcolExec: {}", self.asked.sql.replace('\n', " "))?;
        match self.asked_for {
            For::Itself => Ok(()),
            For::Part { .. } => f.write_str("; if WCOL refuses it, DataFusion's own plan"),
        }
    }
}

impl ExecutionPlan for WcolExec {
    fn name(&self) -> &str {
        "WcolExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match children.is_empty() {
            true => Ok(self),
            false => internal_err!("a query of WCOL's has no plans beneath it"),
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let asked_for = match &self.asked_for {
            For::Itself => For::Itself,
            For::Part { planned, instead } => For::Part {
                planned: Arc::clone(planned),
                instead: reset_plan_states(Arc::clone(instead))?,
            },
        };
        let schema = Arc::clone(&self.schema);
        Ok(Arc::new(Self::new(self.asked.clone(), asked_for, schema)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// Of a part, those of DataFusion's own plan for the same rows: it orders a join of them as it
    /// would without WCOL.
    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match &self.asked_for {
            For::Itself => Ok(Arc::new(Statistics::new_unknown(&self.schema))),
            // All of its partitions, which are one here.
            For::Part { instead, .. } => {
                StatisticsContext::new().compute_arc(instead, &StatisticsArgs::new())
            }
        }
    }

    fn execute(&self, _: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let asked = self.asked.clone();
        let schema = Arc::clone(&self.schema);
        let (planned, instead) = match &self.asked_for {
            For::Itself => return Ok(answered(asked, None, None, schema)),
            For::Part { planned, instead } => (Arc::clone(planned), Arc::clone(instead)),
        };
        let (metrics, columns) = (self.metrics.clone(), Arc::clone(&schema));
        let batches = async move {
            let refused = match answered_in_pool(asked, planned, &context, &columns) {
                Err(why) => why,
                Ok(mut wcols) => match wcols.next().await {
                    Some(Err(why)) => why,
                    // From here on an error is an error: there are rows of its that were read.
                    first => return Ok(stream::iter(first).chain(wcols).boxed()),
                },
            };
            // WCOL's memory is the pool's again.
            let Some(why) = refusal(&refused) else {
                return Err(refused);
            };
            told(why, &metrics);
            let own = execute_stream(instead, context)?;
            Ok(own.map(move |batch| as_table(batch?, &columns)).boxed())
        };
        let batches = stream::once(batches).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}

/// WCOL's answer to `asked`, which is `planned` if it is, holding `held` until its end.
fn answered(
    asked: Asked,
    planned: Option<Arc<Planned>>,
    held: Option<MemoryReservation>,
    schema: SchemaRef,
) -> SendableRecordBatchStream {
    let stop = StopOnDrop::default();
    let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&schema), 1);
    let (to, stopped, columns) = (stream.tx(), Arc::clone(&stop.0), Arc::clone(&schema));
    // WCOL has threads of its own, and this one waits for them.
    stream.spawn_blocking(move || {
        let _held = held;
        let batches = match planned {
            Some(planned) => wcol_arrow::planned_batches(planned, asked.threads, stopped),
            None => wcol_arrow::record_batches(asked.query(), asked.threads, stopped),
        };
        for batch in batches.map_err(failed)? {
            if to.blocking_send(as_table(batch?, &columns)).is_err() {
                break; // Nothing reads the stream any more.
            }
        }
        Ok(())
    });
    let batches = stream.build().inspect(move |_| {
        let _held = &stop;
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

/// [`answered`] in as much of its memory as the pool of `context` gives.
fn answered_in_pool(
    mut asked: Asked,
    planned: Arc<Planned>,
    context: &TaskContext,
    schema: &SchemaRef,
) -> Result<SendableRecordBatchStream> {
    let (held, memory) = reserved(asked.limits.memory, context)?;
    let planned = (memory == asked.limits.memory).then_some(planned);
    // With less than it was planned for, it is planned again.
    asked.limits.memory = memory;
    Ok(answered(asked, planned, Some(held), Arc::clone(schema)))
}

/// WCOL's refusal, if `why` is one: it has a limit that this query is past. Its other errors are of
/// the data, the machine or itself, which another plan would hide.
fn refusal(why: &DataFusionError) -> Option<&WcolError> {
    let mut why: &(dyn Error + 'static) = why;
    let of_wcol = loop {
        match why.downcast_ref::<WcolError>() {
            Some(of_wcol) => break of_wcol,
            None => why = why.source()?,
        }
    };
    (of_wcol.class() == ErrorClass::Refused).then_some(of_wcol)
}

/// Has `metrics` say that WCOL refused the query, and `why`.
fn told(why: &WcolError, metrics: &ExecutionPlanMetricsSet) {
    MetricBuilder::new(metrics).build(MetricValue::Custom {
        name: "wcol_refused".into(),
        value: Arc::new(Why(OnceLock::from(why.to_string()))),
    });
}

/// The first reason of those that are summed up as one.
#[derive(Debug, Default)]
struct Why(OnceLock<String>);

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.get().map_or("", String::as_str))
    }
}

impl CustomMetricValue for Why {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self::default())
    }

    fn aggregate(&self, other: Arc<dyn CustomMetricValue>) {
        if let Some(why) = other
            .as_any()
            .downcast_ref::<Self>()
            .and_then(|why| why.0.get())
        {
            self.0.get_or_init(|| why.clone());
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        (other.as_any().downcast_ref::<Self>()).is_some_and(|other| self.0 == other.0)
    }
}

/// Held to look at a pool and take of it: two queries that looked at once would take all of it.
static TAKING: Mutex<()> = Mutex::new(());

/// As much of `most` bytes as the pool of `context` gives, by halves, and how much that is. At least
/// as much stays free: what is above WCOL's part, and other queries, fail where nothing is left.
fn reserved(most: u64, context: &TaskContext) -> Result<(MemoryReservation, u64)> {
    let pool = context.memory_pool();
    // Not as one that can spill: it does, but to stay within this, and never to give some back.
    let held = MemoryConsumer::new("WcolExec").register(pool);
    let _taking = TAKING.lock().unwrap_or_else(PoisonError::into_inner);
    let most = half_free(pool.as_ref()).map_or(most, |half| half.min(most));
    let mut halves = successors(Some(most), |bytes| Some(bytes / 2));
    let given = halves
        .by_ref()
        .take_while(|bytes| *bytes >= LEAST_MEMORY)
        .find(|bytes| held.try_grow(*bytes as usize).is_ok());
    match given {
        Some(bytes) => Ok((held, bytes)),
        None => Err(failed(WcolError::new(
            ErrorClass::Refused,
            format!("half of what the memory pool has left is under {LEAST_MEMORY} bytes"),
        ))),
    }
}

/// Half of what `pool` has left, if it has a limit.
fn half_free(pool: &dyn MemoryPool) -> Option<u64> {
    match pool.memory_limit() {
        MemoryLimit::Finite(bytes) => Some(bytes.saturating_sub(pool.reserved()) as u64 / 2),
        MemoryLimit::Infinite | MemoryLimit::Unknown => None,
    }
}

/// Ends the query of a stream that is dropped before its end.
#[derive(Default)]
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// `batch` with the columns of `schema`. A `SUM` of integers that WCOL took from a query within
/// another is a `BIGINT`, and otherwise a wider decimal.
fn as_table(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if schema.fields().is_empty() {
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let none = RecordBatch::try_new_with_options(Arc::clone(schema), Vec::new(), &rows);
        return Ok(none?);
    }
    let columns = batch.columns().iter().zip(schema.fields());
    // A sum past `BIGINT` is an error, not NULL.
    let exact = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let columns =
        columns.map(|(column, field)| cast_with_options(column, field.data_type(), &exact));
    let columns = columns.collect::<Result<_, _>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::ArrowError;
    use datafusion_execution::memory_pool::GreedyMemoryPool;
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;

    #[test]
    fn only_a_refusal_has_another_plan_run() {
        let of = |class| WcolError::new(class, "why");
        for (class, is_one) in [
            (ErrorClass::Refused, true),
            (ErrorClass::BadInput, false),
            (ErrorClass::Retryable, false),
            (ErrorClass::Bug, false),
        ] {
            assert_eq!(refusal(&failed(of(class))).is_some(), is_one, "{class:?}");
            let within = ArrowError::ExternalError(Box::new(of(class)));
            let within = DataFusionError::from(within);
            assert_eq!(refusal(&within).is_some(), is_one, "{class:?}");
        }
        assert!(refusal(&DataFusionError::Internal("why".into())).is_none());
    }

    #[test]
    fn what_a_query_takes_leaves_as_much_for_others() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool));
        let context = TaskContext::default().with_runtime(Arc::new(runtime.build().unwrap()));
        let taken = |most: u64| reserved(most, &context).map(|(held, bytes)| (bytes >> 20, held));

        let (few, held) = taken(100 << 20).unwrap();
        assert_eq!((few, pool.reserved()), (100, 100 << 20));
        drop(held);
        let one_by_one: Vec<_> = (0..5).map_while(|_| taken(512 << 20).ok()).collect();
        let sizes: Vec<u64> = one_by_one.iter().map(|(mib, _)| *mib).collect();
        assert_eq!(sizes, [512, 256, 128, 64]);
        drop(one_by_one);

        let at_once: Vec<_> = std::thread::scope(|threads| {
            let of_each = [(); 16].map(|()| threads.spawn(|| taken(512 << 20).ok()));
            of_each
                .into_iter()
                .filter_map(|one| one.join().unwrap())
                .collect()
        });
        assert_eq!(at_once.len(), 4);
        assert_eq!(pool.reserved(), 960 << 20);
        drop(at_once);
        assert_eq!(pool.reserved(), 0);
    }
}
