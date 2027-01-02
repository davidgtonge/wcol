//! The Iceberg tables of a catalog as queries here read them: [`wcol_lake`] says which files a table
//! is of, and the footers of those are kept in memory between queries.

mod footers;

use std::sync::Arc;
use std::time::Instant;

use wcol::query;
use wcol_data::error::WcolResult;
use wcol_data::stop::Until;
pub use wcol_lake::Snapshot;
use wcol_plan::plan::job::{at_home, IcebergName, Sql};
use wcol_remote::client::Usage;
use wcol_remote::s3::S3;

use crate::engine::Took;
use crate::remote::{PREFETCHES, REQUESTS};
use crate::tables::Version;
use footers::{Footers, FOOTER_BYTES};

/// Memory for what is kept of a lake's tables between queries.
pub const KEPT_BYTES: u64 = wcol_lake::KEPT_BYTES + FOOTER_BYTES;
/// Data files whose footers are read before a query asks: of a table with more, the first ones,
/// as all of theirs might not fit in what is kept.
const WARM_FILES: usize = 1000;

/// Tables of one catalog, in one store.
pub struct Lake {
    tables: wcol_lake::Lake,
    footers: Footers,
}

impl Lake {
    pub fn new(tables: wcol_lake::Lake) -> Self {
        Self {
            tables,
            footers: Footers::default(),
        }
    }

    pub fn s3(&self) -> &Arc<S3> {
        &self.tables.s3
    }

    pub(crate) fn usage(&self) -> Usage {
        self.tables.s3.usage()
    }

    /// Have as many connections open as a query may use, by way of a file of `version`. One opened
    /// while a query's blocks fill the line may lose its first packet, and then waits 1 s.
    pub fn connect(&self, version: &Snapshot) -> WcolResult<()> {
        self.tables.connect(version, REQUESTS + PREFETCHES)
    }

    /// The table that the SQL calls `name` and the catalog `of`, as it is now.
    pub(crate) fn locate(
        &self,
        name: &str,
        of: &IcebergName,
        until: &Until,
    ) -> WcolResult<Snapshot> {
        Ok(Snapshot {
            name: name.into(),
            of: of.clone(),
            location: self.tables.metadata_location(of, until)?,
        })
    }

    /// Read what planning a query over `version` needs, to be kept for the queries to come.
    pub(crate) fn warm(&self, version: &Snapshot, until: &Until) -> WcolResult<()> {
        let mut files = self.tables.find(version, None, until)?.files;
        files.truncate(WARM_FILES);
        self.footers.of(self.s3(), &[&files], until).map(drop)
    }

    /// Each of `versions` open for the query `sql`, of the files that may hold rows it keeps.
    pub(crate) fn open(
        &self,
        versions: &[&Snapshot],
        sql: Sql<'_>,
        until: &Until,
    ) -> WcolResult<(Vec<query::Tables>, Took)> {
        let began = Instant::now();
        // One at a time: each may take the planner's whole room for metadata.
        let found = versions.iter();
        let found = found.map(|version| self.tables.find(version, Some(sql), until));
        let found = found.collect::<WcolResult<Vec<_>>>()?;
        let metadata = began.elapsed();

        let began = Instant::now();
        let objects: Vec<_> = found.iter().map(|found| found.files.as_slice()).collect();
        let files = self.footers.of(self.s3(), &objects, until)?;
        let footers = began.elapsed();

        let tables = (versions.iter().zip(found).zip(files)).map(|((version, found), files)| {
            let files = (files.iter()).map(|read| (Arc::clone(&read.file), Arc::clone(&read.plan)));
            let (name, of) = (version.name.clone(), version.of.clone());
            query::Tables::of_iceberg(name, of, found.table, files)
        });
        Ok((tables.collect(), Took { metadata, footers }))
    }
}

/// `version` under its name in the schema `home`.
pub(crate) fn at(version: Snapshot, home: &[String]) -> Version {
    Version::Snapshot(Snapshot {
        name: at_home(home, &version.name),
        ..version
    })
}
