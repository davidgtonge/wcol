//! Iceberg tables of a catalog, whose files are in S3 or storage that speaks its protocol.
//!
//! A [`Lake`] says which files a table is of now, and of those which a query may need. The catalog
//! ([`catalog`]) says where a table's metadata is, the planner reads that and names the next files
//! to read, and this fetches them, and keeps them in memory between queries. It reads no data file:
//! that is for whoever runs the query.

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

pub mod catalog;

use std::sync::Arc;

use wcol_cache::Kept;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};
use wcol_plan::plan::job::{IcebergName, Sql};
use wcol_remote::concurrent;
use wcol_remote::s3::{Object, S3};

use crate::catalog::Catalog;

/// Files of a table's metadata asked for at once. Each holds a thread that mostly waits.
const REQUESTS: usize = 64;
/// The most bytes of one file of a table's metadata.
const METADATA_FILE_BYTES: u64 = 64 << 20;
/// Memory for tables' metadata files.
pub const KEPT_BYTES: u64 = 256 << 20;

/// Tables of one catalog, in one store, and what is kept of them between queries.
pub struct Lake {
    catalog: Catalog,
    pub s3: Arc<S3>,
    metadata: Kept<Arc<Vec<u8>>>,
}

/// An Iceberg table as of one of its snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// Its name in the SQL.
    pub name: String,
    pub of: IcebergName,
    /// Its metadata file.
    pub location: String,
}

/// A table's metadata as planning takes it, and its data files.
pub struct Found {
    pub table: IcebergTable,
    pub files: Vec<Object>,
}

impl Lake {
    pub fn new(catalog: Catalog, s3: S3) -> Self {
        Self {
            catalog,
            s3: Arc::new(s3),
            metadata: Kept::new(KEPT_BYTES),
        }
    }

    /// The metadata file of `table` as the catalog has it now.
    pub fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        self.catalog.metadata_location(table, until)
    }

    /// Have `count` connections open to where the files of `version` are.
    pub fn connect(&self, version: &Snapshot, count: usize) -> WcolResult<()> {
        self.s3.connect(&Object::parse(&version.location)?, count)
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
}
