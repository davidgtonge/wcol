//! A query over Iceberg tables: each table's metadata, its data files' footers, the plan and
//! the run.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use wcol::native_job::{plan, run_graph_until_stopped, run_job_on, GraphRun, StepTables};
use wcol::remote::open_parquet;
use wcol::run_native::{RangeRead, Source, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::Plan;
use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};
use wcol_plan::plan::job::{
    check_table_names, Dialect, IcebergName, Job, JobRequest, NamedObject, PlannerHints, Sql,
    TableLocation,
};
use wcol_plan::plan::job_plan::{answer_types, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};
use wcol_remote::concurrent;
use wcol_remote::s3::{Config, Object, S3};
use wcol_remote::RemoteFile;

use crate::blocks::{Blocks, Sized};
use crate::catalog::Catalog;
use crate::kept::Kept;
use crate::prefetch;

/// Requests to S3 in flight at once for one query. Each holds a thread that mostly waits.
const REQUESTS: usize = 64;
/// The most bytes of one file of a table's metadata.
const METADATA_FILE_BYTES: u64 = 64 << 20;
/// Requests in flight at once ahead of a query's scans, beside the scans' own.
const PREFETCHES: usize = 32;
/// The requests of all queries in flight at once: what one alone may use, and room beside it.
pub const S3_REQUESTS: usize = 256;
/// Memory for tables' metadata files, and as much again for footers.
pub const KEPT_BYTES: u64 = 256 << 20;
/// Data files whose footers are read before a query asks: of a table with more, the first ones,
/// as all of theirs might not fit in what is kept.
const WARM_FILES: usize = 1000;
/// Rows of a scan's batches, as `wcol::query` has them.
const BATCH_ROWS: u32 = 32_768;

/// Tables of one catalog, in one store, and what is kept of them between queries.
pub struct Lake {
    catalog: Catalog,
    pub s3: Arc<S3>,
    pub blocks: Blocks,
    /// The catalog's, once it has said.
    prefix: OnceLock<String>,
    metadata: Kept<Arc<Vec<u8>>>,
    footers: Kept<Arc<Footer>>,
    /// Queries begun, which number them.
    queries: AtomicU32,
}

/// A data file as it was when its footer was read.
struct Footer {
    file: RemoteFile<Config>,
    plan: Arc<Plan>,
}

/// A data file as one query's source, read through the lake's blocks.
struct DataFile<'a> {
    lake: &'a Lake,
    footer: Arc<Footer>,
    sized: Sized,
    query: u32,
}

impl DataFile<'_> {
    fn fetch(&self, bytes: Range<u64>) -> WcolResult<Vec<u8>> {
        let mut fetched = vec![0; (bytes.end - bytes.start) as usize];
        (self.footer.file).read_exact_at(&mut fetched, bytes.start)?;
        Ok(fetched)
    }
}

impl fmt::Debug for DataFile<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.footer.file, f)
    }
}

impl RangeRead for DataFile<'_> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes);
        (self.lake.blocks).read(&self.sized, offset, buf, self.query, fetch)
    }
}

/// A table under its name in the SQL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub name: String,
    pub iceberg: IcebergName,
}

/// A table as of one of its snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub table: Table,
    /// Its metadata file.
    location: String,
}

/// How much of the machine a query takes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub scans: u32,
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
    lake: &'a Lake,
    request: PlanRequest,
    job: JobPlan,
    files: Vec<DataFile<'a>>,
    limits: Limits,
    metadata: Duration,
    footers: Duration,
    plan: Duration,
}

/// A table's metadata as planning takes it, and its data files.
struct Found {
    table: IcebergTable,
    files: Vec<Object>,
}

impl Lake {
    pub fn new(catalog: Catalog, s3: S3, blocks: Blocks) -> Self {
        Self {
            catalog,
            s3: Arc::new(s3),
            blocks,
            prefix: OnceLock::new(),
            metadata: Kept::new(KEPT_BYTES),
            footers: Kept::new(KEPT_BYTES),
            queries: AtomicU32::new(0),
        }
    }

    /// `table` as the catalog has it now.
    pub fn locate(&self, table: &Table) -> WcolResult<Version> {
        let prefix = match self.prefix.get() {
            Some(prefix) => prefix,
            None => {
                let prefix = self.catalog.prefix()?;
                self.prefix.get_or_init(|| prefix)
            }
        };
        Ok(Version {
            table: table.clone(),
            location: self.catalog.metadata_location(prefix, &table.iceberg)?,
        })
    }

    /// Have as many connections open as a query may use, by way of a file of `version`. One opened
    /// while a query's blocks fill the line may lose its first packet, and then waits 1 s.
    pub fn connect(&self, version: &Version) -> WcolResult<()> {
        let object = Object::parse(&version.location)?;
        self.s3.connect(&object, REQUESTS + PREFETCHES)
    }

    /// Read what planning a query over `version` needs, to be kept for the queries to come.
    pub fn warm(&self, version: &Version) -> WcolResult<()> {
        let mut files = self.find(version, None)?.files;
        files.truncate(WARM_FILES);
        concurrent::map(&files, REQUESTS, |file| self.footer(file)).map(drop)
    }

    /// Plan `sql` over `tables`, to run within `limits`.
    pub fn plan(
        &self,
        tables: &[Version],
        sql: Sql<'_>,
        limits: Limits,
    ) -> WcolResult<Planned<'_>> {
        check_table_names(tables.iter().map(|version| version.table.name.as_str()))
            .map_err(|why| WcolError::new(ErrorClass::BadInput, why))?;
        let mut clock = Clock(Instant::now());

        // One at a time: each may take the planner's whole room for metadata.
        let found = (tables.iter())
            .map(|version| self.find(version, Some(sql)))
            .collect::<WcolResult<Vec<_>>>()?;
        let metadata = clock.lap();

        let (iceberg, files): (Vec<_>, Vec<_>) = found
            .into_iter()
            .map(|found| (found.table, found.files))
            .unzip();
        let files: Vec<Object> = files.into_iter().flatten().collect();
        let footers = concurrent::map(&files, REQUESTS, |file| self.footer(file))?;
        let footers_read = clock.lap();

        let request = PlanRequest {
            max_nodes: limits.scans,
            batch_rows: BATCH_ROWS,
            job: job(tables, sql, limits),
            files: (footers.iter())
                .map(|footer| TableFile::Parquet(Arc::clone(&footer.plan)))
                .collect(),
            iceberg,
            min_bytes_per_node: None,
            hash_reducers: None,
            append: None,
        };
        let job = plan(&request)?;
        let planned = clock.lap();

        let query = self.queries.fetch_add(1, Ordering::Relaxed);
        let files: Vec<DataFile> = (files.iter().zip(footers))
            .map(|(object, footer)| DataFile {
                lake: self,
                sized: Sized::new(object, footer.file.size()),
                footer,
                query,
            })
            .collect();
        Ok(Planned {
            lake: self,
            request,
            job,
            files,
            limits,
            metadata,
            footers: footers_read,
            plan: planned,
        })
    }

    /// Run `exec`, a graph over `files` and then `tables`, fetching ahead what its scans may read,
    /// for a query that `started` then, until `stop` is set: at its time limit it is, here.
    #[expect(clippy::too_many_arguments, reason = "all of them one query's")]
    fn run(
        &self,
        exec: &ExecutionPlan,
        files: &[DataFile],
        tables: &mut StepTables,
        limits: Limits,
        workers: usize,
        started: Instant,
        stop: &AtomicBool,
    ) -> WcolResult<GraphRun> {
        let sources: Vec<Source> = files.iter().map(|file| Source::Remote(file)).collect();
        let threads = Threads {
            io: REQUESTS,
            io_places: REQUESTS,
            ..Threads::new(workers)
        };
        let mut requests = prefetch::requests(exec, files.len(), limits.ahead);
        requests.retain(|request| {
            let blocks = request.blocks.clone();
            !self.blocks.has(&files[request.source].sized, blocks)
        });
        let (next, done, late) = (
            AtomicUsize::new(0),
            AtomicBool::new(false),
            AtomicBool::new(false),
        );
        let prefetch = || {
            while !done.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
                let Some(request) = requests.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    break;
                };
                let file = &files[request.source];
                let blocks = request.blocks.clone();
                let fetch = |bytes| file.fetch(bytes);
                // A scan that needs these blocks asks for them itself, and says why it failed.
                let _ = self.blocks.fill(&file.sized, blocks, file.query, fetch);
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

    /// What planning needs of `version`, and its data files: of those, for `sql`, the ones that may
    /// hold rows it keeps.
    fn find(&self, version: &Version, sql: Option<Sql<'_>>) -> WcolResult<Found> {
        let mut next = vec![MetadataFile {
            path: version.location.clone(),
            range: None,
        }];
        let mut read: Vec<Arc<Vec<u8>>> = Vec::new();
        loop {
            read.extend(concurrent::map(&next, REQUESTS, |file| {
                self.metadata(file)
            })?);
            let bytes: Vec<&[u8]> = read.iter().map(|file| file.as_slice()).collect();
            match read_table(&version.table.name, sql, &bytes)? {
                TableRead::Next(files) => next = files,
                TableRead::Whole { table, files } => {
                    let files = files.iter().map(|path| Object::parse(path));
                    return Ok(Found {
                        table: IcebergTable::parse(table.as_bytes())?,
                        files: files.collect::<WcolResult<_>>()?,
                    });
                }
            }
        }
    }

    fn metadata(&self, file: &MetadataFile) -> WcolResult<Arc<Vec<u8>>> {
        let name = format!("{}{:?}", file.path, file.range);
        self.metadata.get(name, || {
            let bytes = self.read_metadata(file)?;
            Ok((bytes.len() as u64, Arc::new(bytes)))
        })
    }

    fn read_metadata(&self, file: &MetadataFile) -> WcolResult<Vec<u8>> {
        let object = Object::parse(&file.path)?;
        let Some((offset, length)) = file.range else {
            return self.s3.whole(&object, METADATA_FILE_BYTES);
        };
        if length > METADATA_FILE_BYTES {
            let why = format!("{object}: {length} bytes of deleted rows");
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let mut bytes = vec![0; length as usize];
        self.s3.range(&object, offset, &mut bytes)?;
        Ok(bytes)
    }

    fn footer(&self, object: &Object) -> WcolResult<Arc<Footer>> {
        self.footers.get(object.to_string(), || {
            let (file, plan) = open_parquet(&self.s3, object.clone())?;
            let bytes = plan_bytes(&plan);
            let plan = Arc::new(plan);
            Ok((bytes, Arc::new(Footer { file, plan })))
        })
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
        prefetch::scanned(exec, self.files.len())
    }

    /// Run it on `workers`, until `stop` is set.
    pub fn run(&self, workers: usize, stop: &AtomicBool) -> WcolResult<Answer> {
        let started = Instant::now();
        let ran = run_job_on(&self.request, &self.job, |exec, tables| {
            (self.lake).run(
                exec,
                &self.files,
                tables,
                self.limits,
                workers,
                started,
                stop,
            )
        })?;
        Ok(Answer {
            json: match self.request.job.dialect {
                Dialect::DuckDb => ran.json,
                Dialect::Trino => in_lower_case(&ran.json)?,
            },
            types: answer_types(&self.request, &ran.columns)?,
            files: self.files.len(),
            times: Times {
                metadata: self.metadata,
                footers: self.footers,
                plan: self.plan,
                run: started.elapsed(),
            },
        })
    }
}

fn job(tables: &[Version], sql: Sql<'_>, limits: Limits) -> Job {
    let source = |Version { table, .. }: &Version| NamedObject {
        table: table.name.clone(),
        location: TableLocation::Iceberg(table.iceberg.clone()),
        types: Vec::new(),
    };
    Job {
        request: JobRequest::Json {
            idempotency_key: None,
            sources: tables.iter().map(source).collect(),
            sql: sql.text.into(),
            row_cap: limits.row_cap,
        },
        dialect: sql.dialect,
        hints: PlannerHints::native(Some(limits.memory)),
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

/// The heap a parsed footer holds, near enough to bound what is kept by: its column chunks, row
/// groups, leaves and each leaf's statistic bounds.
fn plan_bytes(plan: &Plan) -> u64 {
    let bounds = |bounds: &[Option<Vec<u8>>]| -> usize {
        let bytes: usize = bounds.iter().flatten().map(Vec::len).sum();
        size_of_val(bounds) + bytes
    };
    let names: usize = plan.leaves.iter().map(|leaf| leaf.name.len()).sum();
    let bytes = size_of_val(plan.chunks.as_slice())
        + size_of_val(plan.row_groups.as_slice())
        + size_of_val(plan.leaves.as_slice())
        + size_of_val(plan.field_ids.as_slice())
        + names
        + bounds(&plan.min_bytes)
        + bounds(&plan.max_bytes);
    bytes as u64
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
