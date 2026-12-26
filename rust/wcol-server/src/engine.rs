//! A query over tables of files, here and elsewhere: its plan and its run.

use std::fs::File;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use wcol::native_job::{
    default_scans, plan, remote_scans, run_graph_until_stopped, run_job_on, GraphRun, StepTables,
};
use wcol::query::{self, Opened};
use wcol::run_native::{Source, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{
    check_table_names, Dialect, Job, JobRequest, NamedObject, PlannerHints, Sql, TableLocation,
};
use wcol_plan::plan::job_plan::{answer_types, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};

use crate::lake::{DataFile, Lake, PREFETCHES, REQUESTS};
use crate::prefetch;
use crate::remote::{CachedFile, Remote};
use crate::tables::{Snapshot, Table, Version};

/// Rows of a scan's batches, as `wcol::query` has them.
const BATCH_ROWS: u32 = 32_768;

/// What runs queries: over files on this machine, and over others where it has what reads them.
pub struct Engine {
    pub remote: Option<Remote>,
}

/// The files of one of a query's tables.
enum Open {
    Files(Arc<query::Tables>),
    Lake(Vec<Arc<DataFile>>),
}

impl Open {
    fn files(&self) -> Vec<Opened<'_>> {
        match self {
            Self::Files(tables) => tables.opened().collect(),
            Self::Lake(files) => (files.iter())
                .map(|data| Opened::Elsewhere(&data.file))
                .collect(),
        }
    }

    fn any_elsewhere(&self) -> bool {
        match self {
            Self::Files(tables) => tables.any_elsewhere(),
            Self::Lake(_) => true,
        }
    }
}

/// A file as a run reads it.
enum Input<'a> {
    Here(&'a File),
    Elsewhere(CachedFile<'a>),
}

impl<'a> Input<'a> {
    fn source(&self) -> Source<'_> {
        match self {
            Self::Here(file) => Source::File(file),
            Self::Elsewhere(file) => Source::Remote(file),
        }
    }

    fn cached(&self) -> Option<&CachedFile<'a>> {
        match self {
            Self::Here(_) => None,
            Self::Elsewhere(file) => Some(file),
        }
    }
}

/// How much of the machine a query takes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Its threads.
    pub workers: usize,
    /// Bytes each graph runs within.
    pub memory: u64,
    /// The most rows of an answer (0: all).
    pub row_cap: u32,
    /// Bytes of the cache it fills at most ahead of its scans.
    pub ahead: u64,
    /// How long it may run, `None` for as long as it takes.
    pub time: Option<Duration>,
}

/// Where a query's time went.
#[derive(Clone, Copy, Debug)]
pub struct Times {
    pub metadata: Duration,
    pub footers: Duration,
    pub plan: Duration,
    pub run: Duration,
}

pub struct Answer {
    /// As a job's caller gets it.
    pub json: String,
    /// Its columns' types.
    pub types: Vec<ResultType>,
    /// Data files that may hold rows the query keeps.
    pub files: usize,
    pub times: Times,
}

/// A query that is ready to run.
pub struct Planned<'a> {
    engine: &'a Engine,
    request: PlanRequest,
    job: JobPlan,
    /// Its tables' files, in the job's order.
    tables: Vec<Open>,
    limits: Limits,
    metadata: Duration,
    footers: Duration,
    plan: Duration,
}

impl Engine {
    fn remote(&self) -> WcolResult<&Remote> {
        let none = || WcolError::new(ErrorClass::BadInput, "nothing here reads files elsewhere");
        self.remote.as_ref().ok_or_else(none)
    }

    pub fn lake(&self) -> WcolResult<&Lake> {
        let none = || {
            WcolError::new(
                ErrorClass::BadInput,
                "there is no catalog of Iceberg tables",
            )
        };
        let remote = self.remote.as_ref();
        remote
            .and_then(|remote| remote.lake.as_ref())
            .ok_or_else(none)
    }

    fn is_current(&self, files: &query::Tables) -> WcolResult<bool> {
        match &self.remote {
            Some(remote) => remote.stores.is_current(files),
            None => Ok(files.current()),
        }
    }

    /// `table` as it is now: `held`, if it is that still.
    pub fn locate(&self, table: &Table, held: Option<&Version>) -> WcolResult<Version> {
        match (table, held) {
            (Table::Files(_), Some(Version::Files(files))) if self.is_current(files)? => {
                Ok(Version::Files(Arc::clone(files)))
            }
            (Table::Files(table), _) => {
                let tables = vec![table.clone()];
                let files = match &self.remote {
                    Some(remote) => remote.stores.open(tables)?,
                    None => query::Tables::open(tables)?,
                };
                Ok(Version::Files(Arc::new(files)))
            }
            (Table::Iceberg { name, of }, _) => Ok(Version::Snapshot(Snapshot {
                name: name.clone(),
                of: of.clone(),
                location: self.lake()?.metadata_location(of)?,
            })),
        }
    }

    /// [`Self::locate`], with all that planning a query over it needs read, for the queries to come.
    pub fn read(&self, table: &Table, held: Option<&Version>) -> WcolResult<Version> {
        let version = self.locate(table, held)?;
        if let Version::Snapshot(now) = &version {
            if !matches!(held, Some(Version::Snapshot(held)) if held == now) {
                self.lake()?.warm(now)?;
            }
        }
        Ok(version)
    }

    /// Plan `sql` over `tables`, to run within `limits`.
    pub fn plan(
        &self,
        tables: &[Version],
        sql: Sql<'_>,
        limits: Limits,
    ) -> WcolResult<Planned<'_>> {
        let sources: Vec<NamedObject> = tables.iter().flat_map(named).collect();
        check_table_names(sources.iter().map(|source| source.table.as_str()))?;
        let mut clock = Clock(Instant::now());

        // One at a time: each may take the planner's whole room for metadata.
        let snapshots = tables.iter().filter_map(|version| match version {
            Version::Snapshot(snapshot) => Some(snapshot),
            Version::Files(_) => None,
        });
        let found = snapshots
            .map(|snapshot| self.lake()?.find(snapshot, Some(sql)))
            .collect::<WcolResult<Vec<_>>>()?;
        let metadata = clock.lap();

        let (iceberg, objects): (Vec<_>, Vec<_>) = (found.into_iter())
            .map(|found| (found.table, found.files))
            .unzip();
        let mut lakes = match objects.is_empty() {
            true => Vec::new(),
            false => self.lake()?.data_files(&objects)?,
        }
        .into_iter();
        let footers = clock.lap();

        let tables: Vec<Open> = (tables.iter())
            .map(|version| match version {
                Version::Files(files) => Open::Files(Arc::clone(files)),
                Version::Snapshot(_) => Open::Lake(lakes.next().unwrap_or_default()),
            })
            .collect();
        let files = tables.iter().flat_map(|open| match open {
            Open::Files(files) => files.files().cloned().collect(),
            Open::Lake(files) => (files.iter())
                .map(|file| TableFile::Parquet(Arc::clone(&file.plan)))
                .collect::<Vec<_>>(),
        });
        let request = PlanRequest {
            max_nodes: match tables.iter().any(Open::any_elsewhere) {
                true => remote_scans(limits.workers, limits.memory),
                false => default_scans(limits.workers),
            },
            batch_rows: BATCH_ROWS,
            job: Job {
                request: JobRequest::Json {
                    idempotency_key: None,
                    sources,
                    sql: sql.text.into(),
                    row_cap: limits.row_cap,
                },
                dialect: sql.dialect,
                hints: PlannerHints::native(Some(limits.memory)),
            },
            files: files.collect(),
            iceberg,
            min_bytes_per_node: None,
            hash_reducers: None,
            append: None,
        };
        let job = plan(&request)?;
        Ok(Planned {
            engine: self,
            request,
            job,
            tables,
            limits,
            metadata,
            footers,
            plan: clock.lap(),
        })
    }
}

/// `version`'s table as a job names it.
fn named(version: &Version) -> Vec<NamedObject> {
    match version {
        Version::Files(files) => files.named_objects().collect(),
        Version::Snapshot(snapshot) => vec![NamedObject {
            table: snapshot.name.clone(),
            location: TableLocation::Iceberg(snapshot.of.clone()),
            types: Vec::new(),
        }],
    }
}

impl Planned<'_> {
    /// The bytes of the tables' files that its first graph may scan: a rough measure of what it
    /// costs, known before it runs. What a step's rows let a later graph skip or read is not.
    pub fn scanned(&self) -> u64 {
        let (JobPlan::Json { exec, .. }
        | JobPlan::StepJson { exec, .. }
        | JobPlan::Parquet { exec, .. }
        | JobPlan::StepParquet { exec, .. }
        | JobPlan::CreateModel { exec, .. }) = &self.job;
        let own = self.tables.iter().map(|open| open.files().len()).sum();
        prefetch::scanned(exec, own)
    }

    /// Run it on `workers`, until `stop` is set.
    pub fn run(&self, workers: usize, stop: &AtomicBool) -> WcolResult<Answer> {
        let started = Instant::now();
        let inputs = self.inputs()?;
        let ran = run_job_on(&self.request, &self.job, |exec, tables| {
            self.run_graph(exec, &inputs, tables, workers, started, stop)
        });
        // First, as it is why what was read of such a file made no sense.
        for open in &self.tables {
            if let Open::Files(files) = open {
                files.check_unwritten()?;
            }
        }
        let ran = ran?;
        Ok(Answer {
            json: match self.request.job.dialect {
                Dialect::DuckDb => ran.json,
                Dialect::Trino => in_lower_case(&ran.json)?,
            },
            types: answer_types(&self.request, &ran.columns)?,
            files: self.request.files.len(),
            times: Times {
                metadata: self.metadata,
                footers: self.footers,
                plan: self.plan,
                run: started.elapsed(),
            },
        })
    }

    /// Its tables' files, as one query reads them.
    fn inputs(&self) -> WcolResult<Vec<Input<'_>>> {
        let query = self.engine.remote.as_ref().map_or(0, Remote::begin);
        let input = |file| match file {
            Opened::Here(file) => Ok(Input::Here(file)),
            Opened::Elsewhere(file) => {
                Ok(Input::Elsewhere(self.engine.remote()?.cached(file, query)))
            }
        };
        self.tables
            .iter()
            .flat_map(Open::files)
            .map(input)
            .collect()
    }

    /// Run `exec`, a graph over `inputs` and then `tables`, on `workers`, fetching ahead what its
    /// scans may read of files elsewhere, for a query that `started` then, until `stop` is set: at
    /// its time limit it is, here.
    fn run_graph(
        &self,
        exec: &ExecutionPlan,
        inputs: &[Input<'_>],
        tables: &mut StepTables,
        workers: usize,
        started: Instant,
        stop: &AtomicBool,
    ) -> WcolResult<GraphRun> {
        let limits = self.limits;
        let sources: Vec<Source> = inputs.iter().map(Input::source).collect();
        let file = |source: usize| inputs.get(source).and_then(Input::cached);
        let threads = match inputs.iter().any(|input| input.cached().is_some()) {
            true => Threads {
                io: REQUESTS,
                io_places: REQUESTS,
                ..Threads::new(workers)
            },
            false => Threads::new(workers),
        };
        let ahead = prefetch::requests(exec, |source| file(source).is_some(), limits.ahead);
        let requests: Vec<(&CachedFile, Range<u64>)> = (ahead.into_iter())
            .filter_map(|request| Some((file(request.source)?, request.blocks)))
            .filter(|(file, blocks)| !file.has(blocks.clone()))
            .collect();
        let (next, done, late) = (
            AtomicUsize::new(0),
            AtomicBool::new(false),
            AtomicBool::new(false),
        );
        let prefetch = || {
            while !done.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
                let Some((file, blocks)) = requests.get(next.fetch_add(1, Ordering::Relaxed))
                else {
                    break;
                };
                // A scan that needs these blocks asks for them itself, and says why it failed.
                let _ = file.fill(blocks.clone());
            }
        };
        thread::scope(|scope| {
            for _ in 0..PREFETCHES.min(requests.len()) {
                scope.spawn(prefetch);
            }
            let (running, ended) = channel::<()>();
            if let Some(time) = limits.time {
                let (late, left) = (&late, time.saturating_sub(started.elapsed()));
                scope.spawn(move || {
                    if ended.recv_timeout(left) == Err(RecvTimeoutError::Timeout) {
                        late.store(true, Ordering::Relaxed);
                        stop.store(true, Ordering::Relaxed);
                    }
                });
            }
            let ran = run_graph_until_stopped(&sources, exec, threads, limits.memory, tables, stop);
            drop(running);
            done.store(true, Ordering::Relaxed);
            ran.map_err(|why| match limits.time {
                Some(time) if late.load(Ordering::Relaxed) => {
                    let why = format!("stopped at its time limit of {} s", time.as_secs_f64());
                    WcolError::new(ErrorClass::Refused, why)
                }
                _ => why,
            })
        })
    }
}

/// `answer` with its columns named in lower case, as Trino names them.
fn in_lower_case(answer: &str) -> WcolResult<String> {
    const HEAD: &str = "{\"columns\":";
    let wrong = || WcolError::new(ErrorClass::Bug, "an answer without columns");
    let rest = answer.strip_prefix(HEAD).ok_or_else(wrong)?;
    // Its rows, which may be many, are not parsed.
    let mut names = serde_json::Deserializer::from_str(rest).into_iter::<Vec<String>>();
    let Some(Ok(columns)) = names.next() else {
        return Err(wrong());
    };
    let rows = &rest[names.byte_offset()..];
    let columns: Vec<String> = columns.iter().map(|name| name.to_lowercase()).collect();
    Ok(format!("{HEAD}{}{rows}", serde_json::json!(columns)))
}

struct Clock(Instant);

impl Clock {
    /// The time since the last lap.
    fn lap(&mut self) -> Duration {
        let now = Instant::now();
        now - std::mem::replace(&mut self.0, now)
    }
}

#[cfg(test)]
mod tests {
    use super::in_lower_case;

    #[test]
    fn names_columns_in_lower_case() {
        let answer = r#"{"columns":["URL","_col1"],"rows":[["A]",1]]}"#;
        let named = r#"{"columns":["url","_col1"],"rows":[["A]",1]]}"#;
        assert_eq!(in_lower_case(answer).unwrap(), named);
        assert!(in_lower_case("{}").is_err());
    }
}
