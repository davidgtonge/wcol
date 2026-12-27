//! WCOL beside DataFusion (`docs/datafusion.md`): the answer of a WCOL query as a table of
//! DataFusion's ([`WcolTable`]), and what a DataFusion query gives as a table of WCOL's
//! ([`arrow_table`]). Batches change hands as Arrow, without a copy.

#![warn(clippy::unwrap_used)]

mod filter;
mod pushdown;

use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchOptions};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use datafusion_catalog::{Session, TableProvider};
use datafusion_common::{plan_err, DataFusionError, Result};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion_physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion_physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion_physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use wcol::arrow_c::ArrowTable;
use wcol::query::{Limits, Planned, Query, Tables};
use wcol::Threads;
use wcol_data::error::WcolError;

pub use pushdown::optimizer_rules;
use pushdown::Select;

/// The answer of a WCOL query as a table. It is worked out anew by each scan, which asks WCOL for
/// no more than the columns, the rows and, as far as WCOL has them, the filters that DataFusion
/// wants of it.
#[derive(Clone)]
pub struct WcolTable {
    asked: Asked,
    schema: SchemaRef,
    pushed: Option<Arc<Pushed>>,
}

/// A part of a plan that a rule has WCOL do.
struct Pushed {
    /// What it asks, for any of its columns.
    select: Select,
    /// That for all of them, which WCOL has planned to see that it takes it.
    whole: Arc<Planned>,
}

/// A query to ask WCOL, and what it may take of the machine.
#[derive(Clone)]
struct Asked {
    tables: Arc<Tables>,
    sql: String,
    limits: Limits,
    threads: Threads,
}

impl fmt::Debug for Asked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WCOL({})", self.sql)
    }
}

impl fmt::Debug for WcolTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.asked.fmt(f)
    }
}

impl WcolTable {
    /// The answer of `sql`, a `SELECT`, over `tables`, each scan of it run on `threads` within
    /// `limits`. This plans the query to learn its columns, and runs a subquery that it has to
    /// run first, so it may block: from async code call it as such. Two columns of one name are
    /// refused, as upper and lower case are to WCOL.
    pub fn new(
        tables: Arc<Tables>,
        sql: impl Into<String>,
        limits: Limits,
        threads: Threads,
    ) -> Result<Self> {
        let asked = Asked {
            tables,
            sql: sql.into().trim_end().trim_end_matches(';').into(),
            limits,
            threads,
        };
        // Ended by a semicolon, SQL that has one already, before a comment, is refused: no query
        // can be put around it.
        let ended = Asked {
            sql: format!("{}\n;", asked.sql),
            ..asked.clone()
        };
        let schema = ended.schema()?;
        let mut names = HashSet::new();
        for field in schema.fields() {
            if !names.insert(field.name().to_lowercase()) {
                let name = field.name();
                return plan_err!("a WCOL query has two columns called {name}: rename one with AS");
            }
        }
        Ok(Self {
            asked,
            schema,
            pushed: None,
        })
    }

    /// The answer of `select`, which is over this one, with the columns of `schema`: `None` if WCOL
    /// refuses it, or would have to run a part of it to plan the rest.
    fn pushed(self, select: Select, schema: Schema) -> Option<Self> {
        let names = schema.fields().iter().map(|field| field.name().as_str());
        let asked = Asked {
            sql: select.sql(names.enumerate()),
            ..self.asked
        };
        let whole = asked.query().planned().ok()?;
        whole.columns()?;
        Some(Self {
            asked,
            schema: Arc::new(schema),
            pushed: Some(Arc::new(Pushed {
                select,
                whole: Arc::new(whole),
            })),
        })
    }

    /// What to ask for the columns `wanted` and those that `filters` are over, and the columns of
    /// its answer: of SQL that it was given, all.
    fn reading(&self, wanted: &[usize], filters: &[Expr]) -> Result<(Asked, SchemaRef)> {
        let Some(Pushed { select, .. }) = self.pushed.as_deref() else {
            return Ok((self.asked.clone(), Arc::clone(&self.schema)));
        };
        let mut read = wanted.to_vec();
        for column in filters.iter().flat_map(Expr::column_refs) {
            let at = self.schema.index_of(&column.name)?;
            if !read.contains(&at) {
                read.push(at);
            }
        }
        let schema = Arc::new(self.schema.project(&read)?);
        let names = schema.fields().iter().map(|field| field.name().as_str());
        let asked = Asked {
            sql: select.sql(read.into_iter().zip(names)),
            ..self.asked.clone()
        };
        Ok((asked, schema))
    }
}

impl Asked {
    /// `columns` of its answer's rows, those that `filters` keep and at most `limit` of them. WCOL
    /// may have to run a query whole before one around it, so for all of an answer ask itself.
    fn part(&self, columns: &str, filters: &[String], limit: Option<usize>) -> Self {
        // On a line of its own, as the query may end in a comment.
        let mut sql = format!("SELECT {columns} FROM ({}\n) AS t", self.sql);
        if !filters.is_empty() {
            sql += &format!(" WHERE {}", filters.join(" AND "));
        }
        if let Some(limit) = limit {
            sql += &format!(" LIMIT {limit}");
        }
        Self {
            sql,
            ..self.clone()
        }
    }

    fn query(&self) -> Query {
        Query {
            tables: Arc::clone(&self.tables),
            sql: self.sql.clone(),
            limits: self.limits,
        }
    }

    fn schema(&self) -> Result<SchemaRef> {
        wcol_arrow::answer_schema(self.query(), self.threads).map_err(failed)
    }
}

#[async_trait]
impl TableProvider for WcolTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn get_table_definition(&self) -> Option<&str> {
        Some(&self.asked.sql)
    }

    /// DataFusion filters again what a filter leaves, so that one need not mean the same to both
    /// of a value that it keeps.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let support = |sql: Option<String>| match sql {
            Some(_) => TableProviderFilterPushDown::Inexact,
            None => TableProviderFilterPushDown::Unsupported,
        };
        let filters = filter::each(filters.iter().copied(), &filter::columns_of(&self.schema));
        Ok(filters.into_iter().map(support).collect())
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(columns) => Arc::new(self.schema.project(columns)?),
            None => Arc::clone(&self.schema),
        };
        let every: Vec<usize> = (0..self.schema.fields().len()).collect();
        let (asked, given) = self.reading(projection.unwrap_or(&every), filters)?;
        let whole = schema == given && filters.is_empty() && limit.is_none();
        let planned = self
            .pushed
            .as_ref()
            .filter(|_| whole && given == self.schema);
        // DataFusion filters again, and may drop more than WCOL does: the first rows here need not
        // be the first there.
        let limit = limit.filter(|_| filters.is_empty());
        let filters = filter::each(filters, &filter::columns_of(&self.schema));
        let filters: Vec<String> = filters.into_iter().flatten().collect();
        let scan = Scan {
            asked: match whole {
                true => asked,
                false => asked.part(&columns(&schema), &filters, limit),
            },
            planned: planned.map(|pushed| Arc::clone(&pushed.whole)),
            schema: Arc::clone(&schema),
        };
        let plan =
            StreamingTableExec::try_new(schema, vec![Arc::new(scan)], None, [], false, limit);
        Ok(Arc::new(plan?))
    }
}

/// The columns of `schema` in a `SELECT`. It must have one: for the count of rows alone, a number.
fn columns(schema: &Schema) -> String {
    let names: Vec<String> = (schema.fields().iter())
        .map(|field| filter::quoted(field.name()))
        .collect();
    match names.is_empty() {
        true => "1 AS n".into(),
        false => names.join(", "),
    }
}

/// A query whose answer has the columns of `schema`, or, if that has none, only as many rows.
struct Scan {
    asked: Asked,
    /// What is asked, if it is planned.
    planned: Option<Arc<Planned>>,
    schema: SchemaRef,
}

impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (f.debug_struct("Scan"))
            .field("asked", &self.asked)
            .field("schema", &self.schema)
            .finish()
    }
}

impl PartitionStream for Scan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let stop = StopOnDrop::default();
        let mut stream = RecordBatchReceiverStream::builder(Arc::clone(&self.schema), 1);
        let (to, schema) = (stream.tx(), Arc::clone(&self.schema));
        let (asked, planned) = (self.asked.clone(), self.planned.clone());
        let stopped = Arc::clone(&stop.0);
        // WCOL has threads of its own, and this one waits for them.
        stream.spawn_blocking(move || {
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
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ))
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

/// All that `stream` gives, such as a `DataFrame`'s `execute_stream`, as a table for
/// [`Tables::with_arrow`]: held in memory, without a copy. Every row is looked at once, to see that
/// it can be read, on the thread that polls this: for a large table, spawn it.
pub async fn arrow_table(stream: SendableRecordBatchStream) -> Result<ArrowTable> {
    let schema = stream.schema();
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    let batches = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    wcol_arrow::table(batches).map_err(failed)
}

fn failed(why: WcolError) -> DataFusionError {
    DataFusionError::External(Box::new(why))
}

/// The examples of its document, compiled as tests.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/datafusion.md")]
struct Examples;
