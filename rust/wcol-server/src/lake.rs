//! Iceberg tables whose files are in S3: each table's metadata, its data files' footers, and the
//! files as a query reads them.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use wcol::remote::open_parquet;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::RangeRead;
use wcol_parquet::Plan;
use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};
use wcol_plan::plan::job::{IcebergName, Sql};
use wcol_remote::concurrent;
use wcol_remote::s3::{Config, Object, S3};
use wcol_remote::stop::Until;
use wcol_remote::RemoteFile;

use crate::blocks::{Blocks, Sized};
use crate::catalog::Catalog;
use crate::kept::Kept;
use crate::tables::Snapshot;

/// Requests to S3 in flight at once for one query. Each holds a thread that mostly waits.
pub const REQUESTS: usize = 64;
/// The most bytes of one file of a table's metadata.
const METADATA_FILE_BYTES: u64 = 64 << 20;
/// Requests in flight at once ahead of a query's scans, beside the scans' own.
pub const PREFETCHES: usize = 32;
/// The requests of all queries in flight at once: what one alone may use, and room beside it.
pub const S3_REQUESTS: usize = 256;
/// Memory for tables' metadata files, and as much again for footers.
pub const KEPT_BYTES: u64 = 256 << 20;
/// Data files whose footers are read before a query asks: of a table with more, the first ones,
/// as all of theirs might not fit in what is kept.
const WARM_FILES: usize = 1000;

/// Tables of one catalog, in one store, and what is kept of them between queries.
pub struct Lake {
    catalog: Catalog,
    pub s3: Arc<S3>,
    pub blocks: Blocks,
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
pub struct DataFile<'a> {
    lake: &'a Lake,
    footer: Arc<Footer>,
    sized: Sized,
    query: u32,
    /// How long the query wants it.
    until: Until,
}

impl DataFile<'_> {
    fn fetch(&self, bytes: Range<u64>) -> WcolResult<Vec<u8>> {
        let mut fetched = vec![0; (bytes.end - bytes.start) as usize];
        (self.footer.file).read_exact_at(&mut fetched, bytes.start, &self.until)?;
        Ok(fetched)
    }

    /// What planning needs of it.
    pub fn plan(&self) -> Arc<Plan> {
        Arc::clone(&self.footer.plan)
    }

    /// Whether `blocks` of it are in the cache.
    pub fn has(&self, blocks: Range<u64>) -> bool {
        self.lake.blocks.has(&self.sized, blocks)
    }

    /// Have `blocks` of it in the cache.
    pub fn fill(&self, blocks: Range<u64>) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes);
        (self.lake.blocks).fill(&self.sized, blocks, self.query, fetch)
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
        (self.lake.blocks).read(&self.sized, offset, buf, self.query, &self.until, fetch)
    }
}

/// A table's metadata as planning takes it, and its data files.
pub struct Found {
    pub table: IcebergTable,
    pub files: Vec<Object>,
}

impl Lake {
    pub fn new(catalog: Catalog, s3: S3, blocks: Blocks) -> Self {
        Self {
            catalog,
            s3: Arc::new(s3),
            blocks,
            metadata: Kept::new(KEPT_BYTES),
            footers: Kept::new(KEPT_BYTES),
            queries: AtomicU32::new(0),
        }
    }

    /// The metadata file of `table` as the catalog has it now.
    pub fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        self.catalog.metadata_location(table, until)
    }

    /// Have as many connections open as a query may use, by way of a file of `version`. One opened
    /// while a query's blocks fill the line may lose its first packet, and then waits 1 s.
    pub fn connect(&self, version: &Snapshot) -> WcolResult<()> {
        let object = Object::parse(&version.location)?;
        self.s3.connect(&object, REQUESTS + PREFETCHES)
    }

    /// Read what planning a query over `version` needs, to be kept for the queries to come.
    pub fn warm(&self, version: &Snapshot, until: &Until) -> WcolResult<()> {
        let mut files = self.find(version, None, until)?.files;
        files.truncate(WARM_FILES);
        concurrent::map(&files, REQUESTS, |file| self.footer(file, until)).map(drop)
    }

    /// The files of each of `tables`, for one query to read `until` then.
    pub fn data_files(
        &self,
        tables: Vec<Vec<Object>>,
        until: &Until,
    ) -> WcolResult<Vec<Vec<DataFile<'_>>>> {
        let query = self.queries.fetch_add(1, Ordering::Relaxed);
        let objects: Vec<&Object> = tables.iter().flatten().collect();
        let footers = concurrent::map(&objects, REQUESTS, |object| self.footer(object, until))?;
        let mut files = (objects.into_iter().zip(footers)).map(|(object, footer)| DataFile {
            lake: self,
            sized: Sized::new(object, footer.file.size()),
            footer,
            query,
            until: until.clone(),
        });
        let own = |table: &Vec<Object>| files.by_ref().take(table.len()).collect();
        Ok(tables.iter().map(own).collect())
    }

    /// What planning needs of `version`, and its data files: of those, for `sql`, the ones that may
    /// hold rows it keeps.
    pub fn find(
        &self,
        version: &Snapshot,
        sql: Option<Sql<'_>>,
        until: &Until,
    ) -> WcolResult<Found> {
        let mut next = vec![MetadataFile {
            path: version.location.clone(),
            range: None,
        }];
        let mut read: Vec<Arc<Vec<u8>>> = Vec::new();
        loop {
            read.extend(concurrent::map(&next, REQUESTS, |file| {
                self.metadata(file, until)
            })?);
            let bytes: Vec<&[u8]> = read.iter().map(|file| file.as_slice()).collect();
            match read_table(&version.name, sql, &bytes)? {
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

    fn metadata(&self, file: &MetadataFile, until: &Until) -> WcolResult<Arc<Vec<u8>>> {
        let name = format!("{}{:?}", file.path, file.range);
        self.metadata.get(name, || {
            let bytes = self.read_metadata(file, until)?;
            Ok((bytes.len() as u64, Arc::new(bytes)))
        })
    }

    fn read_metadata(&self, file: &MetadataFile, until: &Until) -> WcolResult<Vec<u8>> {
        let object = Object::parse(&file.path)?;
        let Some((offset, length)) = file.range else {
            return self.s3.whole(&object, METADATA_FILE_BYTES, until);
        };
        if length > METADATA_FILE_BYTES {
            let why = format!("{object}: {length} bytes of deleted rows");
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let mut bytes = vec![0; length as usize];
        self.s3.range(&object, offset, &mut bytes, until)?;
        Ok(bytes)
    }

    fn footer(&self, object: &Object, until: &Until) -> WcolResult<Arc<Footer>> {
        self.footers.get(object.to_string(), || {
            let (file, plan) = open_parquet(&self.s3, object.clone(), until)?;
            let bytes = plan_bytes(&plan);
            let plan = Arc::new(plan);
            Ok((bytes, Arc::new(Footer { file, plan })))
        })
    }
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
