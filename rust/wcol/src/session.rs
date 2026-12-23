//! WCOL as a library (`docs/arrow.md`): a [`Session`] runs SQL over a table, and its [`Answer`]
//! gives Arrow record batches as the query makes them. Queries share nothing but their table's
//! open file, so any number may run at once, each on its own threads and memory.

use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use serde_json::{Map, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::tasks::finalise::json::ResultColumn;
use wcol_exec::tasks::scan::memory::HeldTable;
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{plan_next, JobPlan, PlanRequest};
use wcol_plan::plan::result_types::ResultType;
use wcol_plan::plan::ExecutionPlan;

use crate::arrow::{record_batch, schema};
use crate::arrow_table::ArrowTable;
use crate::native_job::{default_scans, footer, json_body, run_steps, GraphRun, StepTables};
use crate::run_native::{run_until_stopped, Source, Threads};

const BATCH_ROWS: u32 = 32_768;
/// Batches made and not yet taken: past them the query waits for its reader.
const BATCHES_AHEAD: usize = 2;

/// A table to query and what a query may use.
#[derive(Clone)]
pub struct Session {
    name: String,
    table: Arc<Table>,
    threads: usize,
    memory: u64,
}

struct Table {
    held: Held,
    footer: Arc<Plan>,
}

/// Where a table's rows are.
enum Held {
    File(File),
    Memory(HeldTable),
}

impl Held {
    fn source(&self) -> Source<'_> {
        match self {
            Self::File(file) => Source::File(file),
            Self::Memory(table) => Source::Table(table),
        }
    }
}

impl Session {
    /// The Parquet file at `path` as table `name`, its footer read once.
    pub fn parquet(name: &str, path: impl AsRef<Path>) -> WcolResult<Self> {
        let path = path.as_ref();
        let bad = |why: String| {
            WcolError::new(ErrorClass::BadInput, format!("{}: {why}", path.display()))
        };
        let file = File::open(path).map_err(|err| bad(err.to_string()))?;
        let footer = footer(&file).map_err(bad)?;
        let held = Held::File(file);
        Ok(Self::over(name, Table { held, footer }))
    }

    /// `batches`, each of `schema`, as table `name`: read where they lie, and held until the
    /// session and its queries are dropped.
    pub fn arrow(name: &str, schema: &SchemaRef, batches: &[RecordBatch]) -> WcolResult<Self> {
        let ArrowTable { plan, batches, .. } = ArrowTable::new(schema, batches)?;
        let (held, footer) = (Held::Memory(batches), plan);
        Ok(Self::over(name, Table { held, footer }))
    }

    fn over(name: &str, table: Table) -> Self {
        Self {
            name: name.to_string(),
            table: Arc::new(table),
            threads: std::thread::available_parallelism().map_or(1, |cores| cores.get()),
            memory: 1 << 30,
        }
    }

    /// Run each query on `threads` threads, at least one.
    pub fn threads(self, threads: usize) -> Self {
        Self {
            threads: threads.max(1),
            ..self
        }
    }

    /// Run each query within `memory` bytes: one that cannot is refused before it starts.
    pub fn memory(self, memory: u64) -> Self {
        Self { memory, ..self }
    }

    /// Start `sql` on threads of its own: its answer, once its columns are known. A query with
    /// subqueries runs them first.
    pub fn query(&self, sql: &str) -> WcolResult<Answer> {
        let (to, from) = sync_channel(BATCHES_AHEAD);
        let stop = Arc::new(AtomicBool::new(false));
        let run = Run {
            session: self.clone(),
            sql: sql.to_string(),
            stop: Arc::clone(&stop),
            to,
        };
        std::thread::Builder::new()
            .name("wcol query".into())
            .spawn(move || run.answer())
            .map_err(|err| WcolError::new(ErrorClass::Retryable, err.to_string()))?;
        match from.recv() {
            Ok(Sent::Columns(columns, types)) => Ok(Answer {
                schema: schema(&columns, &types),
                columns,
                types,
                from,
                stop: Cancel(stop),
                ended: false,
            }),
            Ok(Sent::Failed(why)) => Err(why),
            Ok(Sent::Rows(_) | Sent::Ended) | Err(_) => Err("a query gave no columns".into()),
        }
    }
}

/// A query's answer: record batches in order, each made as it is taken. Dropped, it cancels
/// what is left of the query.
pub struct Answer {
    schema: SchemaRef,
    columns: Vec<ResultColumn>,
    types: Vec<ResultType>,
    from: Receiver<Sent>,
    stop: Cancel,
    ended: bool,
}

/// Cancels a query from any thread: its answer's next batch is then an error.
#[derive(Clone)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Answer {
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn canceller(&self) -> Cancel {
        self.stop.clone()
    }
}

impl Answer {
    /// The next rows as WCOL holds them, each column of its type in [`Self::types`]: what every
    /// reader of an answer starts from, Arrow's record batches too.
    pub fn next_rows(&mut self) -> Option<WcolResult<OwnedWcolBatch>> {
        if self.ended {
            return None;
        }
        let rows = match self.from.recv() {
            Ok(Sent::Rows(rows)) => return Some(Ok(rows)),
            Ok(Sent::Ended) => None,
            Ok(Sent::Failed(why)) => Some(Err(why)),
            Ok(Sent::Columns(..)) | Err(_) => {
                Some(Err("a query ended without its answer's end".into()))
            }
        };
        self.ended = true;
        rows
    }

    pub fn types(&self) -> &[ResultType] {
        &self.types
    }
}

impl Iterator for Answer {
    type Item = WcolResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.next_rows()?;
        let batch =
            rows.and_then(|rows| record_batch(&self.schema, &self.columns, &self.types, rows));
        self.ended |= batch.is_err();
        Some(batch)
    }
}

/// An answer as Arrow's own reader, which its C stream interface takes.
pub struct Reader(pub Answer);

impl Iterator for Reader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.0.next()?;
        Some(batch.map_err(|why| ArrowError::ExternalError(Box::new(why))))
    }
}

impl RecordBatchReader for Reader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// What a query's thread sends its answer: its columns, its rows, then its end or why it failed.
enum Sent {
    Columns(Vec<ResultColumn>, Vec<ResultType>),
    Rows(OwnedWcolBatch),
    Ended,
    Failed(WcolError),
}

/// A query on its own thread.
struct Run {
    session: Session,
    sql: String,
    stop: Arc<AtomicBool>,
    to: SyncSender<Sent>,
}

impl Run {
    fn answer(self) {
        let end = match self.run() {
            Ok(()) => Sent::Ended,
            Err(why) => Sent::Failed(why),
        };
        // An answer dropped takes no more.
        let _ = self.to.send(end);
    }

    fn run(&self) -> WcolResult<()> {
        let Session {
            name,
            table,
            threads,
            memory,
        } = &self.session;
        let body = rows_body(name, &self.sql, *memory);
        let request = PlanRequest {
            max_nodes: default_scans(*threads),
            batch_rows: BATCH_ROWS,
            body: &body,
            footers: vec![Arc::clone(&table.footer)],
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let workers = Threads::new(*threads);
        let own = table.held.source();
        let job = plan_next(&request, &[])?;
        let mut tables = StepTables::default();
        let last = run_steps(
            &request,
            &job,
            &mut tables,
            &mut Vec::new(),
            &mut |exec, tables| {
                let outs = tables.outs(exec)?;
                let sources: Vec<Source> = [own].into_iter().chain(tables.sources()).collect();
                let run = run_until_stopped(exec, &sources, workers, *memory, &self.stop, outs)?;
                let kinds = Vec::new();
                Ok(GraphRun { kinds, run })
            },
        )?;
        let JobPlan::Json {
            exec,
            columns,
            types,
            ..
        } = last.unwrap_or(job)
        else {
            return Err("not a query that gives rows".into());
        };
        // Its reader may be gone: the first rows it sends then stop the run.
        let _ = self.to.send(Sent::Columns(columns, types));
        let rows = || Rows {
            frames: RowBatchWcsIngress::new(),
            to: self.to.clone(),
        };
        if let ExecutionPlan::Footer(frames) = &exec {
            return io::Write::write_all(&mut rows(), frames)
                .map_err(|err| WcolError::from(err.to_string()));
        }
        let sources: Vec<Source> = [own].into_iter().chain(tables.sources()).collect();
        run_until_stopped(&exec, &sources, workers, *memory, &self.stop, |_| rows())?;
        Ok(())
    }
}

/// The job body of `sql` whose root sends typed row frames, all of them.
fn rows_body(table: &str, sql: &str, memory: u64) -> String {
    let body = json_body(table, sql, 0, Some(memory), &Map::new());
    let mut body: Value = serde_json::from_str(&body).expect("a job body is JSON");
    body["output"]["rows"] = Value::Bool(true);
    body.to_string()
}

/// The root's sink: its row frames decoded to batches as they arrive, each sent to the answer.
struct Rows {
    frames: RowBatchWcsIngress,
    to: SyncSender<Sent>,
}

impl io::Write for Rows {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.frames.feed(bytes).map_err(io::Error::other)?;
        for batch in self.frames.take_batches() {
            let sent = self.to.send(Sent::Rows(batch));
            sent.map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "the answer was dropped"))?;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
