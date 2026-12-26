//! What reads files elsewhere: those of a catalog's Iceberg tables ([`Lake`]), and Parquet files in
//! S3 and at URLs that are tables themselves. Queries read them all through one cache of blocks.

use std::fs::File;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};

use wcol::file_at::{read_exact_at, write_all_at};
use wcol::query::RemoteVersion;
use wcol::remote::Stores;
use wcol::run_native::RangeRead;
use wcol_cache::Blocks;
use wcol_data::error::WcolResult;
use wcol_remote::client::Usage;

use crate::lake::Lake;

/// The requests of all queries in flight at once, of each store: what one alone may use, and room
/// beside it.
pub const STORE_REQUESTS: usize = 256;

pub struct Remote {
    pub lake: Option<Lake>,
    /// Of the files that are tables themselves.
    pub stores: Stores,
    pub blocks: Blocks,
    /// Queries begun, which number them.
    queries: AtomicU32,
}

impl Remote {
    pub fn new(lake: Option<Lake>, blocks: Blocks) -> Self {
        Self {
            lake,
            stores: Stores::new(STORE_REQUESTS),
            blocks,
            queries: AtomicU32::new(0),
        }
    }

    /// A number for a query, by which the cache tells its reads from others'.
    pub fn begin(&self) -> u32 {
        self.queries.fetch_add(1, Ordering::Relaxed)
    }

    /// `file` as the source of `query`.
    pub fn cached<'a>(&'a self, file: &'a dyn RemoteVersion, query: u32) -> CachedFile<'a> {
        CachedFile {
            id: wcol_cache::File::new(file.identity(), file.size()),
            file,
            blocks: &self.blocks,
            query,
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
#[derive(Clone, Copy)]
pub struct CachedFile<'a> {
    file: &'a dyn RemoteVersion,
    id: wcol_cache::File,
    blocks: &'a Blocks,
    query: u32,
}

impl CachedFile<'_> {
    fn fetch(&self, bytes: Range<u64>) -> WcolResult<Vec<u8>> {
        let mut fetched = vec![0; (bytes.end - bytes.start) as usize];
        self.file.read_exact_at(&mut fetched, bytes.start)?;
        Ok(fetched)
    }

    /// Whether `blocks` of it are in the cache.
    pub fn has(&self, blocks: Range<u64>) -> bool {
        self.blocks.has(&self.id, blocks)
    }

    /// Have `blocks` of it in the cache.
    pub fn fill(&self, blocks: Range<u64>) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes);
        self.blocks.fill(&self.id, blocks, self.query, fetch)
    }
}

impl std::fmt::Debug for CachedFile<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.file.fmt(f)
    }
}

impl RangeRead for CachedFile<'_> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let fetch = |bytes| self.fetch(bytes);
        (self.blocks).read(&self.id, offset, buf, self.query, fetch)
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
