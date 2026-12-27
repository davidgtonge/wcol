//! A query over tables of files, here and elsewhere: its plan and its run.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use wcol::native_job::{
    default_scans, plan, remote_scans, run_job_on, GraphRun, Runner, StepTables,
};
use wcol::query::{self, Lent, RemoteVersion};
use wcol_data::error::{ErrorClass, TooLarge, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_host::run_native::{Source, Threads};
use wcol_lake::{Lake, Snapshot};
use wcol_plan::plan::job::{
    check_table_names, Dialect, Job, JobRequest, NamedObject, PlannerHints, Sql, TableLocation,
};
use wcol_plan::plan::job_plan::{answer_types, JobPlan, JsonGraph, ParquetGraph, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};

use crate::footers::DataFile;
use crate::prefetch;
use crate::remote::{CachedFile, Remote, PREFETCHES, REQUESTS};
use crate::tables::{Table, Version};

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
    fn any_elsewhere(&self) -> bool {
        match self {
            Self::Files(tables) => tables.any_elsewhere(),
            Self::Lake(_) => true,
        }
    }
}

/// A file as a run reads it.
enum Input<'a> {
    Here(Source<'a>),
    Elsewhere(CachedFile<'a>),
}

impl Input<'_> {
    fn source(&self) -> Source<'_> {
        match self {
            Self::Here(source) => *source,
            Self::Elsewhere(file) => Source::Remote(file),
        }
    }

    fn cached(&self) -> Option<&CachedFile<'_>> {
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
    /// The most bytes of one, which are outside its memory.
    pub answer: u64,
    /// Bytes of the cache it fills at most ahead of its scans.
    pub ahead: u64,
    /// How long it may work, `None` for as long as it takes. Whoever runs it holds it to that
    /// ([`Watch`](wcol_request::stop::Watch)).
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
    until: Until,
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
        self.remote()?.lake()
    }

    fn is_current(&self, files: &query::Tables, until: &Until) -> WcolResult<bool> {
        match &self.remote {
            Some(remote) => remote.stores.is_current(files, until),
            None => Ok(files.current()),
        }
    }

    /// `table` as it is now: `held`, if it is that still. Whoever has it is asked `until` then.
    pub fn locate(
        &self,
        table: &Table,
        held: Option<&Version>,
        until: &Until,
    ) -> WcolResult<Version> {
        match (table, held) {
            (Table::Files(_), Some(Version::Files(files))) if self.is_current(files, until)? => {
                Ok(Version::Files(Arc::clone(files)))
            }
            (Table::Files(table), _) => {
                let tables = vec![table.clone()];
                let files = match &self.remote {
                    Some(remote) => remote.stores.open(tables, until)?,
                    None => query::Tables::open(tables)?,
                };
                Ok(Version::Files(Arc::new(files)))
            }
            (Table::Iceberg { name, of }, _) => Ok(Version::Snapshot(Snapshot {
                name: name.clone(),
                of: of.clone(),
                location: self.lake()?.metadata_location(of, until)?,
            })),
        }
    }

    /// [`Self::locate`], with all that planning a query over it needs read, for the queries to come.
    pub fn read(
        &self,
        table: &Table,
        held: Option<&Version>,
        until: &Until,
    ) -> WcolResult<Version> {
        let version = self.locate(table, held, until)?;
        if let Version::Snapshot(now) = &version {
            if !matches!(held, Some(Version::Snapshot(held)) if held == now) {
                self.remote()?.warm(now, until)?;
            }
        }
        Ok(version)
    }

    /// Plan `sql` over `tables`, to run within `limits`, `until` then.
    pub fn plan(
        &self,
        tables: &[Version],
        sql: Sql<'_>,
        limits: Limits,
        until: &Until,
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
            .map(|snapshot| self.lake()?.find(snapshot, Some(sql), until))
            .collect::<WcolResult<Vec<_>>>()?;
        let metadata = clock.lap();

        let (iceberg, objects): (Vec<_>, Vec<_>) = (found.into_iter())
            .map(|found| (found.table, found.files))
            .unzip();
        let mut lakes = match objects.is_empty() {
            true => Vec::new(),
            false => {
                let remote = self.remote()?;
                (remote.footers).of(&remote.lake()?.s3, &objects, until)?
            }
        }
        .into_iter();
        let footers = clock.lap();

        let tables: Vec<Open> = (tables.iter())
            .map(|version| match version {
                Version::Files(files) => Ok(Open::Files(Arc::clone(files))),
                Version::Snapshot(_) => lakes.next().map(Open::Lake).ok_or_else(misplaced),
            })
            .collect::<WcolResult<_>>()?;
        let files = tables.iter().flat_map(|open| match open {
            Open::Files(files) => files.files().cloned().collect(),
            Open::Lake(files) => (files.iter())
                .map(|file| TableFile::Parquet(Arc::clone(&file.plan)))
                .collect::<Vec<_>>(),
        });
        // An Iceberg table's files are chosen for each query.
        let statistics = tables.iter().flat_map(|open| match open {
            Open::Files(files) => files.statistics().collect(),
            Open::Lake(_) => vec![None],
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
            statistics: statistics.collect(),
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
            until: until.clone(),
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
        let (JobPlan::Json(_, JsonGraph { exec, .. })
        | JobPlan::Parquet(_, ParquetGraph { exec, .. })
        | JobPlan::CreateModel { exec, .. }) = &self.job;
        prefetch::scanned(exec, self.request.files.len())
    }

    /// Run it on `workers`.
    pub fn run(&self, workers: usize) -> WcolResult<Result<Answer, TooLarge>> {
        let started = Instant::now();
        let threads = match self.tables.iter().any(Open::any_elsewhere) {
            true => Threads {
                io: REQUESTS,
                io_places: REQUESTS,
                ..Threads::new(workers)
            },
            false => Threads::new(workers),
        };
        let files: Vec<&query::Tables> = (self.tables.iter())
            .filter_map(|open| match open {
                Open::Files(files) => Some(&**files),
                Open::Lake(_) => None,
            })
            .collect();
        let ran = query::read(&files, |lent| {
            let inputs = self.inputs(lent)?;
            let sources: Vec<Source> = inputs.iter().map(Input::source).collect();
            let on = Runner {
                sources: &sources,
                executor: threads.into(),
                memory: self.limits.memory,
                answer: self.limits.answer,
                stop: self.until.flag(),
            };
            run_job_on(&self.request, &self.job, |exec, tables| {
                self.run_graph(&on, &inputs, exec, tables)
            })
        });
        let ran = ran.map_err(|why| match why.source() {
            // Without its path, as those who ask may not know it.
            Some(_) => why.context("a table's file"),
            None => why,
        })?;
        let most = self.limits.answer;
        let ran = match ran {
            Ok(ran) if ran.json.len() as u64 <= most => ran,
            Ok(_) | Err(_) => return Ok(Err(TooLarge(most))),
        };
        Ok(Ok(Answer {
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
        }))
    }

    /// Its files in the order it was planned over, `lent` being those that are of no lake.
    fn inputs<'a>(&'a self, lent: &[Lent<'a>]) -> WcolResult<Vec<Input<'a>>> {
        let query = self.engine.remote.as_ref().map_or(0, Remote::begin);
        let elsewhere = |file: &'a dyn RemoteVersion| -> WcolResult<Input<'a>> {
            let remote = self.engine.remote()?;
            Ok(Input::Elsewhere(remote.cached(file, query, &self.until)))
        };
        let mut lent = lent.iter();
        let mut inputs = Vec::with_capacity(self.request.files.len());
        for open in &self.tables {
            match open {
                Open::Files(tables) => {
                    for _ in tables.files() {
                        inputs.push(match lent.next().ok_or_else(misplaced)? {
                            Lent::Here(source) => Input::Here(*source),
                            Lent::Elsewhere(file) => elsewhere(*file)?,
                        });
                    }
                }
                Open::Lake(files) => {
                    for data in files {
                        inputs.push(elsewhere(&data.file)?);
                    }
                }
            }
        }
        // A plan names its files by their place alone, so one too few would have others read as it.
        match lent.next().is_none() && inputs.len() == self.request.files.len() {
            true => Ok(inputs),
            false => Err(misplaced()),
        }
    }

    /// Run `exec`, a graph over its files and then `tables`, fetching ahead what its scans may read
    /// of those of `inputs` that are elsewhere.
    fn run_graph(
        &self,
        on: &Runner,
        inputs: &[Input],
        exec: &ExecutionPlan,
        tables: &mut StepTables,
    ) -> WcolResult<Result<GraphRun, TooLarge>> {
        let file = |source: usize| inputs.get(source)?.cached();
        let ahead = prefetch::requests(exec, |source| file(source).is_some(), self.limits.ahead);
        let requests: Vec<(&CachedFile, Range<u64>)> = (ahead.into_iter())
            .filter_map(|request| Some((file(request.source)?, request.blocks)))
            .filter(|(file, blocks)| !file.has(blocks.clone()))
            .collect();
        let (next, done) = (AtomicUsize::new(0), AtomicBool::new(false));
        let prefetch = || {
            while !done.load(Ordering::Relaxed) && !on.stop.load(Ordering::Relaxed) {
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
            let ran = on.run_graph(exec, tables);
            done.store(true, Ordering::Relaxed);
            ran
        })
    }
}

fn misplaced() -> WcolError {
    let why = "a query's files are not those it was planned over";
    WcolError::new(ErrorClass::Bug, why)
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
    use wcol::query;
    use wcol_data::error::ErrorClass;
    use wcol_data::stop::Until;

    use super::{in_lower_case, Engine, Limits, Open};
    use crate::tables::Table;

    /// Files that are not those of the plan are a fault, and never read as each other.
    #[test]
    fn a_query_whose_files_are_out_of_step_fails() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/flat.parquet"
        );
        let table = Table::Files(query::Table {
            name: "t".into(),
            files: vec![path.into()],
            types: Vec::new(),
            uncut: false,
        });
        let limits = Limits {
            workers: 1,
            memory: 1 << 30,
            row_cap: 0,
            answer: u64::MAX,
            ahead: 0,
            time: None,
        };
        let engine = Engine { remote: None };
        let version = engine.locate(&table, None, &Until::Never).unwrap();
        let sql = "SELECT COUNT(*) FROM t";
        let planned = || {
            let planned = engine.plan(
                std::slice::from_ref(&version),
                sql.into(),
                limits,
                &Until::Never,
            );
            planned.unwrap()
        };
        assert!(planned().run(1).unwrap().is_ok());

        let (mut fewer, mut more) = (planned(), planned());
        fewer.tables = vec![Open::Lake(Vec::new())];
        more.request.files.push(more.request.files[0].clone());
        for planned in [fewer, more] {
            let failed = planned.run(1).err().unwrap();
            assert_eq!(failed.class(), ErrorClass::Bug, "{failed}");
        }
    }

    #[test]
    fn names_columns_in_lower_case() {
        let answer = r#"{"columns":["URL","_col1"],"rows":[["A]",1]]}"#;
        let named = r#"{"columns":["url","_col1"],"rows":[["A]",1]]}"#;
        assert_eq!(in_lower_case(answer).unwrap(), named);
        assert!(in_lower_case("{}").is_err());
    }
}
