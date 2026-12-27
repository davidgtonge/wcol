//! A query of WCOL's as a leaf of a DataFusion plan that runs.

use std::fmt;
use std::iter::successors;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::SchemaRef;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{internal_err, resources_err, Result};
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::StreamExt;
use wcol::query::{Limits, Planned};

use crate::{failed, Asked};

/// The least memory a query is run in.
pub const LEAST_MEMORY: u64 = 64 << 20;

/// Whose a query's memory is, up to its [`Limits`].
#[derive(Clone, Copy, Debug)]
pub enum Memory {
    /// Its own, which who asked it gave it.
    Given,
    /// The session's pool's, for as long as it runs.
    OfPool,
}

/// A query whose answer has the columns of `schema`, or, if that has none, only as many rows. They
/// come in one partition and in no order.
pub struct WcolExec {
    asked: Asked,
    /// What is asked, if it is planned.
    planned: Option<Arc<Planned>>,
    memory: Memory,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl WcolExec {
    pub fn new(
        asked: Asked,
        planned: Option<Arc<Planned>>,
        memory: Memory,
        schema: SchemaRef,
    ) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            asked,
            planned,
            memory,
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
        write!(f, "WcolExec: {}", self.asked.sql.replace('\n', " "))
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

    fn execute(&self, _: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let stop = StopOnDrop::default();
        let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 1);
        let (to, schema) = (stream.tx(), Arc::clone(&self.schema));
        let (mut asked, mut planned) = (self.asked.clone(), self.planned.clone());
        let held = match self.memory {
            Memory::Given => None,
            Memory::OfPool => Some(reserved(asked.limits.memory, &context)?),
        };
        if let Some((_, memory)) = held {
            if memory < asked.limits.memory {
                // It is planned for more.
                planned = None;
                asked.limits = Limits {
                    memory,
                    ..asked.limits
                };
            }
        }
        let stopped = Arc::clone(&stop.0);
        // WCOL has threads of its own, and this one waits for them.
        stream.spawn_blocking(move || {
            let _held = held;
            let batches = match planned {
                Some(planned) => wcol_arrow::planned_batches(planned, asked.threads, stopped),
                None => wcol_arrow::record_batches(asked.query(), asked.threads, stopped),
            };
            for batch in batches.map_err(failed)? {
                if to.blocking_send(as_table(batch?, &schema)).is_err() {
                    break; // Nothing reads the stream any more.
                }
            }
            Ok(())
        });
        let batches = stream.build().inspect(move |_| {
            let _held = &stop;
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}

/// As much of `most` bytes as the pool of `context` gives, by halves, and how much that is.
fn reserved(most: u64, context: &TaskContext) -> Result<(MemoryReservation, u64)> {
    let consumer = MemoryConsumer::new("WcolExec").with_can_spill(true);
    let held = consumer.register(context.memory_pool());
    let mut halves = successors(Some(most), |bytes| Some(bytes / 2));
    let given = halves
        .by_ref()
        .take_while(|bytes| *bytes >= LEAST_MEMORY)
        .find(|bytes| held.try_grow(*bytes as usize).is_ok());
    match given {
        Some(bytes) => Ok((held, bytes)),
        None => resources_err!("the memory pool has less than {LEAST_MEMORY} bytes left for WCOL"),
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
