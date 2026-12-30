//! The tables that queries read, each of files on this machine or an Iceberg one, and what each was
//! when it was last looked at.

use std::sync::Arc;

use wcol::query;
use wcol_lake::Snapshot;
use wcol_plan::plan::job::{at_home, IcebergName};

/// A table under its name in the SQL.
#[derive(Clone, Debug)]
pub enum Table {
    /// Of Parquet files of one schema, on this machine, in S3 or at URLs; or of a CSV file, on this
    /// machine.
    Files(query::Table),
    /// Of the catalog's.
    Iceberg { name: String, of: IcebergName },
}

impl Table {
    pub fn name(&self) -> &str {
        match self {
            Self::Files(table) => &table.name,
            Self::Iceberg { name, .. } => name,
        }
    }
}

/// A table as it was at one time.
#[derive(Clone)]
pub enum Version {
    /// Its files, open, and what planning needs of them.
    Files(Arc<query::Tables>),
    Snapshot(Snapshot),
}

impl Version {
    /// It under its name in the schema `home`. Files are in none.
    pub fn at(self, home: &[String]) -> Self {
        match self {
            Self::Snapshot(snapshot) => Self::Snapshot(Snapshot {
                name: at_home(home, &snapshot.name),
                ..snapshot
            }),
            Self::Files(files) => Self::Files(files),
        }
    }
}
