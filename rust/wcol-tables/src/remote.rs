//! What reads files elsewhere: those of a catalog's Iceberg tables ([`Lake`]), and Parquet files in
//! S3 and at URLs that are tables themselves. Queries read them all through one cache of blocks.

use std::fs::File;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use wcol::query::RemoteVersion;
use wcol::remote::Stores;
use wcol_cache::Blocks;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_host::file_at::{read_exact_at, write_all_at};
use wcol_host::run_native::RangeRead;
use wcol_lake::{Lake, Snapshot};
use wcol_remote::client::Usage;

use crate::footers::Footers;

/// Requests in flight at once for one query. Each holds a thread that mostly waits.
pub const REQUESTS: usize = 64;
/// Requests in flight at once ahead of a query's scans, beside the scans' own.
pub const PREFETCHES: usize = 32;
/// Data files whose footers are read before a query asks: of a table with more, the first ones,
/// as all of theirs might not fit in what is kept.
const WARM_FILES: usize = 1000;
/// The requests of all queries in flight at once, to each host: what one alone may use, and room
/// beside it. The buckets of an S3 endpoint share its host, and so these. Over all hosts, their
/// threads bound them: those of the queries that run, and of the tables that are looked at.
pub const STORE_REQUESTS: usize = 256;

pub struct Remote {
    lake: Option<Lake>,
    /// Of the lake's tables.
    pub footers: Footers,
    /// Of the files that are tables themselves.
    pub stores: Stores,
    pub blocks: Arc<Blocks>,
    /// Queries begun, which number them.
    queries: AtomicU32,
}

impl Remote {
    pub fn new(lake: Option<Lake>, blocks: Blocks) -> Self {
        Self {
            lake,
            footers: Footers::default(),
            stores: Stores::new(STORE_REQUESTS),
            blocks: Arc::new(blocks),
            queries: AtomicU32::new(0),
        }
    }

    pub fn lake(&self) -> WcolResult<&Lake> {
        let none = || {
            WcolError::new(
                ErrorClass::BadInput,
                "there is no catalog of Iceberg tables",
            )
        };
        self.lake.as_ref().ok_or_else(none)
    }

    /// Read what planning a query over `version` needs, to be kept for the queries to come.
    pub fn warm(&self, version: &Snapshot, until: &Until) -> WcolResult<()> {
        let lake = self.lake()?;
        let mut files = lake.find(version, None, until)?.files;
        files.truncate(WARM_FILES);
        self.footers.of(&lake.s3, &[&files], until).map(drop)
    }

    /// Have as many connections open as a query may use, by way of a file of `version`. One opened
    /// while a query's blocks fill the line may lose its first packet, and then waits 1 s.
    pub fn connect(&self, version: &Snapshot) -> WcolResult<()> {
        self.lake()?.connect(version, REQUESTS + PREFETCHES)
    }

    /// A number for a query, by which the cache tells its reads from others'.
    pub fn begin(&self) -> u32 {
        self.queries.fetch_add(1, Ordering::Relaxed)
    }

    /// `file` as the source of `query`, which wants it `until` then.
    pub fn cached(&self, file: &Arc<dyn RemoteVersion>, query: u32, until: &Until) -> CachedFile {
        CachedFile {
            id: wcol_cache::File::new(file.identity(), file.size()),
            file: Arc::clone(file),
            blocks: Arc::clone(&self.blocks),
            query,
            until: until.clone(),
        }
    }

    /// What was asked of all servers of files.
    pub fn usage(&self) -> Usage {
        let lake = self.lake.as_ref().map(|lake| lake.s3.usage());
        let all = lake.into_iter().chain(self.stores.usage());
        all.fold(Usage::default(), |a, b| a + b)
    }
}

/// A file elsewhere as one query's source, read through the cache.
#[derive(Clone)]
pub struct CachedFile {
    file: Arc<dyn RemoteVersion>,
    id: wcol_cache::File,
    blocks: Arc<Blocks>,
    query: u32,
    until: Until,
}

impl CachedFile {
    fn fetch(&self, bytes: Range<u64>, until: &Until) -> WcolResult<Vec<u8>> {
        let mut fetched = vec![0; (bytes.end - bytes.start) as usize];
        (self.file).read_until(&mut fetched, bytes.start, until)?;
        Ok(fetched)
    }

    /// Whether `blocks` of it are in the cache.
    pub fn has(&self, blocks: Range<u64>) -> bool {
        self.blocks.has(&self.id, blocks)
    }

    /// Have `blocks` of it in the cache, which are wanted `until` then.
    pub fn fill(&self, blocks: Range<u64>, until: &Until) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes, until);
        self.blocks.fill(&self.id, blocks, self.query, fetch)
    }
}

impl std::fmt::Debug for CachedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.file.fmt(f)
    }
}

impl RangeRead for CachedFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes, &self.until);
        (self.blocks).read(&self.id, offset, buf, self.query, &self.until, fetch)
    }
}

/// A file of this process's own for the cache's blocks.
pub struct CacheFile(pub File);

impl wcol_cache::Disk for CacheFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        read_exact_at(&self.0, buf, offset)
    }

    fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        write_all_at(&self.0, bytes, offset)
    }
}
