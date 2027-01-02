//! What tables are now, here and elsewhere, and their files as one query reads them.

use std::any::Any;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol::native_job::Ahead;
use wcol::query::{self, RemoteVersion, Through};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_host::run_native::RangeRead;
use wcol_lake::{Lake, Snapshot};
use wcol_plan::plan::job::Sql;
use wcol_plan::plan::ExecutionPlan;

use crate::prefetch::{self, Fetching};
use crate::remote::{CachedFile, Remote};
use crate::tables::{Table, Version};

/// What opens tables: of files on this machine, and of others where it has what reads them.
pub struct Engine {
    pub remote: Option<Remote>,
}

/// A query's files that are elsewhere, read through the cache, and fetched ahead of its scans up to
/// so many bytes for each graph.
struct Cached {
    /// By their places among the query's files.
    files: Vec<Option<CachedFile>>,
    ahead: u64,
}

impl Cached {
    fn at(&self, source: usize) -> Option<&CachedFile> {
        self.files.get(source)?.as_ref()
    }
}

impl Through for Cached {
    fn file(&self, source: usize) -> Option<&dyn RangeRead> {
        self.at(source).map(|file| file as &dyn RangeRead)
    }
}

impl Ahead for Cached {
    fn begin(&self, exec: &ExecutionPlan) -> Box<dyn Any> {
        let requests = prefetch::requests(exec, |source| self.at(source).is_some(), self.ahead);
        let requests = (requests.into_iter())
            .filter_map(|request| Some((self.at(request.source)?, request.blocks)))
            .filter(|(file, blocks)| !file.has(blocks.clone()))
            .map(|(file, blocks)| (file.clone(), blocks));
        Box::new(Fetching::begin(
            requests.collect(),
            |(file, blocks), until| {
                // A scan that needs these blocks asks for them itself, and says why it failed.
                let _ = file.fill(blocks.clone(), until);
            },
        ))
    }
}

/// A query's tables, open, and how long it took to find their files and to read those's footers.
pub struct Opened {
    pub tables: query::Tables,
    pub metadata: Duration,
    pub footers: Duration,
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

    /// Open `tables` for the query `sql`, which wants them `until` then: of an Iceberg table, the
    /// files that may hold rows it keeps. Up to `ahead` bytes of files elsewhere are fetched ahead of
    /// each of its graphs' scans.
    pub fn open(
        &self,
        tables: &[Version],
        sql: Sql<'_>,
        ahead: u64,
        until: &Until,
    ) -> WcolResult<Opened> {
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
        let objects: Vec<_> = found.iter().map(|found| found.files.as_slice()).collect();
        let files = match objects.is_empty() {
            true => Vec::new(),
            false => {
                let remote = self.remote()?;
                (remote.footers).of(&remote.lake()?.s3, &objects, until)?
            }
        };
        let footers = clock.lap();

        let mut lakes = found.into_iter().zip(files);
        let parts = tables.iter().map(|version| match version {
            Version::Files(files) => Ok(Arc::clone(files)),
            Version::Snapshot(Snapshot { name, of, .. }) => {
                let none = || WcolError::new(ErrorClass::Bug, "an Iceberg table was not read");
                let (found, files) = lakes.next().ok_or_else(none)?;
                let files =
                    (files.iter()).map(|read| (Arc::clone(&read.file), Arc::clone(&read.plan)));
                let (name, of) = (name.clone(), of.clone());
                let table = query::Tables::of_iceberg(name, of, found.table, files);
                Ok(Arc::new(table))
            }
        });
        let tables = query::Tables::joined(&parts.collect::<WcolResult<Vec<_>>>()?)?;
        let query = self.remote.as_ref().map_or(0, Remote::begin);
        let cached = |file: &Arc<dyn RemoteVersion>| Ok(self.remote()?.cached(file, query, until));
        let files = tables.elsewhere().map(|file| file.map(cached).transpose());
        let files = files.collect::<WcolResult<_>>()?;
        Ok(Opened {
            tables: tables.read_through(Arc::new(Cached { files, ahead })),
            metadata,
            footers,
        })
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
