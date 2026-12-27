//! A query over tables of files and of a lake: its plan and its run.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use wcol::native_job::{
    default_scans, plan, remote_scans, run_job_on, GraphRun, Runner, StepTables, TooLarge,
};
use wcol::query;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::{Source, Threads};
use wcol_plan::plan::job::{
    check_table_names, Dialect, Job, JobRequest, NamedObject, PlannerHints, Sql, TableLocation,
};
use wcol_plan::plan::job_plan::{answer_types, JobPlan, JsonGraph, ParquetGraph, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};
use wcol_remote::stop::Until;

use crate::lake::{DataFile, Lake, PREFETCHES, REQUESTS};
use crate::prefetch;
use crate::tables::{Snapshot, Table, Version};

/// Rows of a scan's batches, as `wcol::query` has them.
const BATCH_ROWS: u32 = 32_768;

/// What runs queries: over files, and over a catalog's tables where there is a lake.
pub struct Engine {
    pub lake: Option<Lake>,
}

/// The files of one of a query's tables.
enum Open<'a> {
    Files(Arc<query::Tables>),
    Lake(Vec<DataFile<'a>>),
}

impl Open<'_> {
    /// How many files it has.
    fn count(&self) -> usize {
        match self {
            Self::Files(tables) => tables.files().count(),
            Self::Lake(files) => files.len(),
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
    /// Bytes of a lake's cache it fills at most ahead of its scans.
    pub ahead: u64,
    /// How long it may work, `None` for as long as it takes. Whoever runs it holds it to that
    /// ([`Watch`](crate::stop::Watch)).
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
    request: PlanRequest,
    job: JobPlan,
    /// Its tables' files, in the job's order.
    tables: Vec<Open<'a>>,
    limits: Limits,
    until: Until,
    metadata: Duration,
    footers: Duration,
    plan: Duration,
}

impl Engine {
    fn lake(&self) -> WcolResult<&Lake> {
        let none = || {
            WcolError::new(
                ErrorClass::BadInput,
                "there is no catalog of Iceberg tables",
            )
        };
        self.lake.as_ref().ok_or_else(none)
    }

    /// `table` as it is now: `held`, if it is that still. A catalog is asked `until` then.
    pub fn locate(
        &self,
        table: &Table,
        held: Option<&Version>,
        until: &Until,
    ) -> WcolResult<Version> {
        match (table, held) {
            (Table::Files(_), Some(Version::Files(files))) if files.current() => {
                Ok(Version::Files(Arc::clone(files)))
            }
            (Table::Files(table), _) => {
                let files = query::Tables::open(vec![table.clone()])?;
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
                self.lake()?.warm(now, until)?;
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
        let mut lakes = match &self.lake {
            Some(lake) => lake.data_files(objects, until)?,
            None => Vec::new(),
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
                .map(|file| TableFile::Parquet(file.plan()))
                .collect::<Vec<_>>(),
        });
        let request = PlanRequest {
            max_nodes: match any_remote(&tables) {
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

fn any_remote(tables: &[Open]) -> bool {
    tables.iter().any(|open| matches!(open, Open::Lake(_)))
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
        let own = self.tables.iter().map(|open| open.count()).sum();
        prefetch::scanned(exec, own)
    }

    /// Run it on `workers`.
    pub fn run(&self, workers: usize) -> WcolResult<Result<Answer, TooLarge>> {
        let started = Instant::now();
        let threads = match any_remote(&self.tables) {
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
        let ran = query::read(&files, |files| {
            let (sources, files) = self.sources(files);
            let on = Runner {
                sources: &sources,
                executor: threads.into(),
                memory: self.limits.memory,
                answer: self.limits.answer,
                stop: self.until.flag(),
            };
            run_job_on(&self.request, &self.job, |exec, tables| {
                self.run_graph(&on, &files, exec, tables)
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

    /// The files of its tables as a run's sources, `files` being those that are of no lake, and the
    /// data file that each is of one.
    fn sources<'a>(
        &'a self,
        files: &[Source<'a>],
    ) -> (Vec<Source<'a>>, Vec<Option<&'a DataFile<'a>>>) {
        let mut files = files.iter().copied();
        let of = |open: &'a Open| match open {
            Open::Files(_) => (files.by_ref().take(open.count()))
                .map(|file| (file, None))
                .collect::<Vec<_>>(),
            Open::Lake(files) => (files.iter())
                .map(|file| (Source::Remote(file), Some(file)))
                .collect(),
        };
        self.tables.iter().flat_map(of).unzip()
    }

    /// Run `exec`, a graph over `files` and then `tables`, fetching ahead what its scans may read of
    /// a lake.
    fn run_graph(
        &self,
        on: &Runner,
        files: &[Option<&DataFile>],
        exec: &ExecutionPlan,
        tables: &mut StepTables,
    ) -> WcolResult<Result<GraphRun, TooLarge>> {
        let file = |source: usize| files.get(source).copied().flatten();
        let ahead = prefetch::requests(exec, |source| file(source).is_some(), self.limits.ahead);
        let requests: Vec<(&DataFile, Range<u64>)> = (ahead.into_iter())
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
