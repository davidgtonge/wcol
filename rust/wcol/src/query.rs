//! One SQL query over a table's Parquet files on this machine's disk, for the `wcol` command
//! and for a program that has WCOL inside it. Its answer is the JSON a caller gets
//! ([`Query::json`]), or its rows as they are made, a batch of typed columns at a time
//! ([`Query::rows`]).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde_json::{json, Map, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{OwnedColumn, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::tasks::finalise::json::{check_time_of_day, ResultColumn};
use wcol_exec::transport::stream_pool::MAX_STREAM_INPUT_PORTS;
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{answer_types, plan_rows, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType};

use crate::native_job::{
    footer, graph_run, json_body, last_graph, plan, run_job, run_steps, JobRun,
};
use crate::run_native::{run_until_stopped, Executor, Source, Threads};

/// Rows of a scan's batches (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;

/// The most files a table has: a scan reads one, and a graph has as many as a task has inputs.
pub const MAX_FILES: usize = MAX_STREAM_INPUT_PORTS;

/// The table a query reads.
pub struct Table {
    /// Its name in the SQL.
    pub name: String,
    /// Its files, in order: at most [`MAX_FILES`]. They have one schema.
    pub files: Vec<PathBuf>,
    /// What integer columns hold that the files do not say (`DATE`, `TIMESTAMP_S`), by name.
    pub types: Map<String, Value>,
}

/// How much of the machine a query's graphs take.
#[derive(Clone, Copy)]
pub struct Limits {
    /// The most scans a graph has ([`default_scans`](crate::native_job::default_scans)), but for
    /// a table of more files, which has one for each.
    pub scans: u32,
    /// Bytes each graph runs within.
    pub memory: u64,
}

/// A query, its files open and their footers read. It may run more than once.
pub struct Query {
    files: Vec<File>,
    footers: Vec<Arc<Plan>>,
    body: String,
    limits: Limits,
}

/// What [`Query::rows`] gives: the columns, once and first, then the rows in order.
pub enum Answer {
    Columns(Vec<Column>),
    Rows(Batch),
}

/// A column of an answer. Its type never depends on the rows ([`ResultType`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ResultType,
}

/// Rows of an answer, by value: one vector of values for each of its [`Column`]s, in their
/// order, none of them a dictionary's. A column whose rows here are all NULL may come as
/// integers, whatever its type.
pub struct Batch {
    pub rows: usize,
    pub columns: Vec<OwnedColumn>,
}

impl Query {
    /// `sql` over `table`. Its JSON holds at most `row_cap` rows (0: all of them).
    pub fn open(table: &Table, sql: &str, row_cap: u32, limits: Limits) -> WcolResult<Self> {
        let count = table.files.len();
        if count > MAX_FILES {
            let why = format!("a table of {count} files: WCOL reads at most {MAX_FILES}");
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let body = json_body(&table.name, sql, row_cap, Some(limits.memory), &Map::new());
        let mut body: Value = serde_json::from_str(&body).expect("a job's body is JSON");
        // The planner reads no more of a file's name than that it differs from the others'.
        let keys: Vec<String> = (0..table.files.len())
            .map(|file| format!("http://x/{file}.parquet"))
            .collect();
        body["sources"][&table.name] = json!({ "keys": keys, "types": table.types });
        let (files, footers) = (table.files.iter())
            .map(|path| open_file(path))
            .collect::<WcolResult<(Vec<_>, Vec<_>)>>()?;
        Ok(Self {
            files,
            footers,
            body: body.to_string(),
            limits: Limits {
                scans: limits.scans.max(count as u32),
                ..limits
            },
        })
    }

    fn request(&self) -> PlanRequest<'_> {
        PlanRequest {
            max_nodes: self.limits.scans,
            batch_rows: BATCH_ROWS,
            body: &self.body,
            footers: self.footers.clone(),
            min_bytes_per_node: None,
            hash_reducers: None,
        }
    }

    fn sources(&self) -> impl Iterator<Item = Source<'_>> {
        self.files.iter().map(Source::File)
    }

    /// Run it on `executor`: the answer as JSON.
    pub fn json(&self, executor: Executor) -> WcolResult<JobRun> {
        let request = self.request();
        let job = plan(&request)?;
        let sources: Vec<Source> = self.sources().collect();
        run_job(&sources, &request, &job, executor, Some(self.limits.memory))
    }

    /// Run it on `threads`, giving `to` the answer as it is made, from one thread at a time. The
    /// run waits while `to` does, holding no more than its memory, and ends early, with an
    /// error, once `stop` is set or `to` fails.
    pub fn rows(
        &self,
        threads: Threads,
        stop: &AtomicBool,
        mut to: impl FnMut(Answer) -> WcolResult<()> + Send,
    ) -> WcolResult<()> {
        let request = self.request();
        let memory = self.limits.memory;
        let next = |steps: &[&[u8]]| plan_rows(&request, steps);
        let job = next(&[])?;
        let steps = run_steps(&job, next, |exec, tables| {
            let outs = tables.outs(exec)?;
            let sources: Vec<Source> = self.sources().chain(tables.sources()).collect();
            let run = run_until_stopped(exec, &sources, threads, memory, stop, outs)?;
            graph_run(exec, run)
        })?;
        let last = last_graph(steps.last.as_ref().unwrap_or(&job))?;
        // After its plans, so that what those refuse is refused in their words, as in the JSON.
        let types = answer_types(&request)?;
        to(Answer::Columns(named(last.columns, &types)?))?;
        let mut failed = None;
        let mut rows = Some(Rows {
            frames: RowBatchWcsIngress::new(),
            columns: last.columns.iter().map(|column| column.column).collect(),
            types,
            to,
            failed: &mut failed,
        });
        let mut root = || rows.take().expect("a graph has one root");
        let ran = match last.exec {
            ExecutionPlan::Footer(frames) => root().take(frames),
            graph => {
                let sources: Vec<Source> = self.sources().chain(steps.tables.sources()).collect();
                run_until_stopped(graph, &sources, threads, memory, stop, |_| root())
                    .map(drop)
                    .map_err(WcolError::from)
            }
        };
        match failed {
            Some(why) => Err(why),
            None => ran,
        }
    }
}

/// `path`'s file and footer.
fn open_file(path: &Path) -> WcolResult<(File, Arc<Plan>)> {
    let bad = |why: String| WcolError::new(ErrorClass::BadInput, why).context(path.display());
    let file = File::open(path).map_err(|err| bad(err.to_string()))?;
    let footer = footer(&file).map_err(bad)?;
    Ok((file, footer))
}

/// `columns`, each with its type.
fn named(columns: &[ResultColumn], types: &[ResultType]) -> WcolResult<Vec<Column>> {
    if columns.len() != types.len() {
        return Err(format!("{} types for {} columns", types.len(), columns.len()).into());
    }
    let named = |(column, ty): (&ResultColumn, &ResultType)| Column {
        name: column.name.clone(),
        ty: *ty,
    };
    Ok(columns.iter().zip(types).map(named).collect())
}

/// Where the root writes its row frames: each batch goes on as soon as its last byte is here.
struct Rows<'a, To> {
    frames: RowBatchWcsIngress,
    /// The answer's columns, by the ids their rows carry. One may be there twice.
    columns: Vec<u32>,
    types: Vec<ResultType>,
    to: To,
    /// Why it took no more, which the run's own error says only in words.
    failed: &'a mut Option<WcolError>,
}

impl<To: FnMut(Answer) -> WcolResult<()>> Rows<'_, To> {
    fn take(&mut self, frames: &[u8]) -> WcolResult<()> {
        self.frames.feed(frames)?;
        for batch in self.frames.take_batches() {
            let batch = in_order(batch, &self.columns)?;
            for (column, ty) in batch.columns.iter().zip(&self.types) {
                check(column, *ty)?;
            }
            (self.to)(Answer::Rows(batch))?;
        }
        Ok(())
    }
}

impl<To: FnMut(Answer) -> WcolResult<()>> io::Write for Rows<'_, To> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.take(bytes).map_err(|why| {
            *self.failed = Some(why.clone());
            io::Error::other(why)
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Refuse the values that the JSON refuses of a column of `ty`, so that no reader has to.
fn check(column: &OwnedColumn, ty: ResultType) -> WcolResult<()> {
    let (ResultType::Time { unit, .. }, OwnedColumn::I64 { values, nulls, .. }) = (ty, column)
    else {
        return Ok(());
    };
    (values.view().iter().zip(nulls))
        .filter(|(_, valid)| **valid != 0)
        .try_for_each(|(value, _)| check_time_of_day(value, unit))
}

/// `batch`'s columns in the order of `ids`, with their dictionaries' entries in place.
fn in_order(mut batch: OwnedWcolBatch, ids: &[u32]) -> WcolResult<Batch> {
    let rows = batch.row_count();
    batch.expand_dicts(ids)?;
    let mut held = batch.into_columns();
    let columns = ids.iter().enumerate().map(|(at, id)| {
        let found = held.iter().position(|column| column.column() == *id);
        let found = found.ok_or_else(|| format!("the rows have no column {id}"))?;
        Ok(match ids[at + 1..].contains(id) {
            true => held[found].clone(),
            false => held.swap_remove(found),
        })
    });
    Ok(Batch {
        rows,
        columns: columns.collect::<WcolResult<_>>()?,
    })
}
