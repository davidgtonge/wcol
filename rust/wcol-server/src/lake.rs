//! A query over Iceberg tables: each table's metadata, its data files' footers, the plan and
//! the run.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use wcol::footer_cache::plan_bytes;
use wcol::native_job::{
    default_scans, footer_range, plan, run_graph, run_job_on, GraphRun, StepTables, TRAILER_BYTES,
};
use wcol::run_native::{Executor, ReadAt, Source, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};
use wcol_plan::plan::job::{
    check_table_names, IcebergName, Job, JobRequest, NamedObject, PlannerHints, TableLocation,
};
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::{ExecutionPlan, TableFile};

use crate::blocks::{Blocks, Sized};
use crate::catalog::Catalog;
use crate::concurrent;
use crate::kept::Kept;
use crate::prefetch;
use crate::s3::{Object, S3};

/// Requests to S3 in flight at once for one query. Each holds a thread that mostly waits.
const REQUESTS: usize = 64;
/// The most bytes of one file of a table's metadata.
const METADATA_FILE_BYTES: u64 = 64 << 20;
/// What is read of a data file's end at first: most footers whole, so that they take one request.
const TAIL_BYTES: u64 = 64 << 10;
/// Requests in flight at once ahead of a query's scans, beside the scans' own.
const PREFETCHES: usize = 32;
/// The connections a lake's one query uses at most.
pub const CONNECTIONS: usize = REQUESTS + PREFETCHES;
/// Memory for tables' metadata files, and as much again for footers.
const KEPT_BYTES: u64 = 256 << 20;
/// Rows of a scan's batches, as `wcol::query` has them.
const BATCH_ROWS: u32 = 32_768;

/// A scan mostly waits for S3, so each worker has several to run: against one of 30 ms a request,
/// four took 40% off seven queries' runs.
const SCANS_PER_WORKER: usize = 4;
/// The least memory for each scan past one a worker: a page must fit in a scan's share, and URLs
/// have pages of 21 MB.
const SCAN_BYTES: u64 = 64 << 20;

/// The scans of a query on `workers` within `memory` bytes.
pub fn scans(workers: usize, memory: u64) -> u32 {
    let most = default_scans(workers.saturating_mul(SCANS_PER_WORKER));
    let fit = u32::try_from(memory / SCAN_BYTES).unwrap_or(u32::MAX);
    most.min(fit).max(default_scans(workers))
}

/// Tables of one catalog, in one store, and what is kept of them between queries.
pub struct Lake {
    catalog: Catalog,
    pub s3: S3,
    pub blocks: Blocks,
    /// The catalog's, once it has said.
    prefix: OnceLock<String>,
    metadata: Kept<Arc<Vec<u8>>>,
    footers: Kept<Arc<Footer>>,
    /// Queries begun, which number them.
    queries: AtomicU32,
}

struct Footer {
    /// The file's size.
    size: u64,
    plan: Arc<Plan>,
}

/// A data file as one query's source, read through the lake's blocks.
struct DataFile<'a> {
    lake: &'a Lake,
    object: Object,
    sized: Sized,
    query: u32,
}

impl DataFile<'_> {
    fn fetch(&self, bytes: Range<u64>) -> WcolResult<Vec<u8>> {
        let mut fetched = vec![0; (bytes.end - bytes.start) as usize];
        self.lake
            .s3
            .range(&self.object, bytes.start, &mut fetched)?;
        Ok(fetched)
    }
}

impl fmt::Debug for DataFile<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.object.fmt(f)
    }
}

impl ReadAt for DataFile<'_> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes);
        (self.lake.blocks).read(&self.sized, offset, buf, self.query, fetch)
    }
}

/// A table under its name in the SQL.
#[derive(Clone, Debug)]
pub struct Table {
    pub name: String,
    pub iceberg: IcebergName,
}

/// How much of the machine a query takes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub workers: usize,
    pub scans: u32,
    /// Bytes each graph runs within.
    pub memory: u64,
    /// The most rows of an answer (0: all).
    pub row_cap: u32,
}

/// Where a query's time went.
#[derive(Clone, Copy, Debug)]
pub struct Times {
    pub catalog: Duration,
    pub metadata: Duration,
    pub footers: Duration,
    pub plan: Duration,
    pub run: Duration,
}

pub struct Answer {
    /// As a job's caller gets it.
    pub json: String,
    /// Data files that may hold rows the query keeps.
    pub files: usize,
    pub times: Times,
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
            s3,
            blocks,
            prefix: OnceLock::new(),
            metadata: Kept::new(KEPT_BYTES),
            footers: Kept::new(KEPT_BYTES),
            queries: AtomicU32::new(0),
        }
    }

    /// Run `sql` over `tables`, each as of its snapshot now.
    pub fn query(&self, tables: &[Table], sql: &str, limits: Limits) -> WcolResult<Answer> {
        check_table_names(tables.iter().map(|table| table.name.as_str()))
            .map_err(|why| WcolError::new(ErrorClass::BadInput, why))?;
        let mut clock = Clock(Instant::now());

        let prefix = match self.prefix.get() {
            Some(prefix) => prefix,
            None => {
                let prefix = self.catalog.prefix()?;
                self.prefix.get_or_init(|| prefix)
            }
        };
        let located = concurrent::map(tables, REQUESTS, |table| {
            self.catalog.metadata_location(prefix, &table.iceberg)
        })?;
        let catalog = clock.lap();

        // One at a time: each may take the planner's whole room for metadata.
        let found = tables
            .iter()
            .zip(&located)
            .map(|(table, location)| self.find(&table.name, sql, location))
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
        };
        let job = plan(&request)?;
        let planned = clock.lap();

        let query = self.queries.fetch_add(1, Ordering::Relaxed);
        let files: Vec<DataFile> = (files.into_iter().zip(&footers))
            .map(|(object, footer)| DataFile {
                lake: self,
                sized: Sized::new(&object, footer.size),
                object,
                query,
            })
            .collect();
        let ran = run_job_on(&request, &job, |exec, tables| {
            self.run(exec, &files, tables, limits)
        })?;
        Ok(Answer {
            json: ran.json,
            files: files.len(),
            times: Times {
                catalog,
                metadata,
                footers: footers_read,
                plan: planned,
                run: clock.lap(),
            },
        })
    }

    /// Run `exec`, a graph over `files` and then `tables`, fetching ahead what its scans may read.
    fn run(
        &self,
        exec: &ExecutionPlan,
        files: &[DataFile],
        tables: &mut StepTables,
        limits: Limits,
    ) -> WcolResult<GraphRun> {
        let sources: Vec<Source> = files.iter().map(|file| Source::Remote(file)).collect();
        let threads = Threads {
            io: REQUESTS,
            io_places: REQUESTS,
            ..Threads::new(limits.workers)
        };
        // Half the cache, so that what is fetched is there still when its scan comes to it.
        let mut requests = prefetch::requests(exec, files.len(), self.blocks.capacity() / 2);
        requests.retain(|request| {
            let blocks = request.blocks.clone();
            !self.blocks.has(&files[request.source].sized, blocks)
        });
        let (next, over) = (AtomicUsize::new(0), AtomicBool::new(false));
        let prefetch = || {
            while !over.load(Ordering::Relaxed) {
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
            let executor = Executor::Threads(threads);
            let ran = run_graph(&sources, exec, executor, Some(limits.memory), tables);
            over.store(true, Ordering::Relaxed);
            ran
        })
    }

    /// The table whose metadata file is at `location`, called `name` in `sql`.
    fn find(&self, name: &str, sql: &str, location: &str) -> WcolResult<Found> {
        let mut next = vec![MetadataFile {
            path: location.into(),
            range: None,
        }];
        let mut read: Vec<Arc<Vec<u8>>> = Vec::new();
        loop {
            read.extend(concurrent::map(&next, REQUESTS, |file| {
                self.metadata(file)
            })?);
            let bytes: Vec<&[u8]> = read.iter().map(|file| file.as_slice()).collect();
            match read_table(name, Some(sql), &bytes)? {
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

    fn footer(&self, file: &Object) -> WcolResult<Arc<Footer>> {
        self.footers.get(file.to_string(), || {
            let footer = self.read_footer(file)?;
            Ok((plan_bytes(&footer.plan), Arc::new(footer)))
        })
    }

    fn read_footer(&self, file: &Object) -> WcolResult<Footer> {
        let bad = |why: String| WcolError::new(ErrorClass::BadInput, format!("{file}: {why}"));
        let (size, tail) = self.s3.last(file, TAIL_BYTES)?;
        let Some((_, trailer)) = tail.split_last_chunk::<{ TRAILER_BYTES as usize }>() else {
            return Err(bad("not a Parquet file".into()));
        };
        let at = footer_range(*trailer, size).map_err(|why| bad(why.to_string()))?;
        let tail_from = size - tail.len() as u64;
        let mut rest = Vec::new();
        let footer = if at.start >= tail_from {
            &tail[(at.start - tail_from) as usize..(at.end - tail_from) as usize]
        } else {
            rest.resize((at.end - at.start) as usize, 0);
            self.s3.range(file, at.start, &mut rest)?;
            &rest
        };
        let plan = plan_footer(footer, size).map_err(|err| bad(format!("{err:?}")))?;
        Ok(Footer {
            size,
            plan: Arc::new(plan),
        })
    }
}

fn job(tables: &[Table], sql: &str, limits: Limits) -> Job {
    let source = |table: &Table| NamedObject {
        table: table.name.clone(),
        location: TableLocation::Iceberg(table.iceberg.clone()),
        types: Vec::new(),
    };
    Job {
        request: JobRequest::Json {
            idempotency_key: None,
            sources: tables.iter().map(source).collect(),
            sql: sql.into(),
            row_cap: limits.row_cap,
        },
        hints: PlannerHints::native(Some(limits.memory)),
    }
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
    use super::scans;

    #[test]
    fn scans_are_several_a_worker_where_memory_allows() {
        assert_eq!(scans(4, 4 << 30), 16);
        assert_eq!(scans(4, 512 << 20), 8);
        assert_eq!(scans(4, 256 << 20), 4);
        assert_eq!(scans(4, 1), 4);
    }
}
