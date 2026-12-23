//! The files of a job's tables, as planning reads them: Parquet footers, or what samples say of
//! a CSV file.

use std::sync::Arc;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::Plan;

#[cfg(feature = "csv")]
use crate::plan::csv::CsvFile;
use crate::plan::physical_plan::ParquetMetadataCatalog;

/// One of a job's files, shared, as a long-lived host keeps what it read of them between jobs.
#[derive(Clone, Debug)]
pub enum TableFile {
    Parquet(Arc<Plan>),
    #[cfg(feature = "csv")]
    Csv(Arc<CsvFile>),
}

impl TableFile {
    pub(crate) fn leaves(&self) -> &[Leaf] {
        match self {
            Self::Parquet(footer) => &footer.leaves,
            #[cfg(feature = "csv")]
            Self::Csv(csv) => &csv.leaves,
        }
    }

    /// The file, a CSV one not cut into splits.
    pub fn uncut(self) -> Self {
        match self {
            Self::Parquet(footer) => Self::Parquet(footer),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => Self::Csv(Arc::new(Arc::unwrap_or_clone(csv).uncut())),
        }
    }

    /// Its rows, or of a CSV file about as many.
    pub(crate) fn rows(&self) -> u64 {
        match self {
            Self::Parquet(footer) => footer.rows,
            #[cfg(feature = "csv")]
            Self::Csv(csv) => csv.rows(),
        }
    }
}

/// The files of one table.
#[derive(Clone)]
pub(crate) enum TableFiles<'a> {
    /// Its objects, each an id and its footer, in job-source order.
    Parquet(Vec<(&'a str, &'a Plan)>),
    #[cfg(feature = "csv")]
    Csv(&'a str, &'a CsvFile),
}

impl<'a> TableFiles<'a> {
    /// The files `files`, by id, of one table: a CSV file is a table of its own
    /// ([`crate::plan::job_plan`]).
    pub fn of(files: &'a [(String, TableFile)]) -> Self {
        #[cfg(feature = "csv")]
        if let [(id, TableFile::Csv(csv))] = files {
            return Self::Csv(id, csv);
        }
        let footer = |(id, file): &'a (String, TableFile)| match file {
            TableFile::Parquet(footer) => Some((id.as_str(), footer.as_ref())),
            #[cfg(feature = "csv")]
            TableFile::Csv(_) => None,
        };
        Self::Parquet(files.iter().filter_map(footer).collect())
    }

    /// Its Parquet objects: none of a CSV file.
    pub fn objects(&self) -> &[(&'a str, &'a Plan)] {
        match self {
            Self::Parquet(objects) => objects,
            #[cfg(feature = "csv")]
            Self::Csv(..) => &[],
        }
    }

    pub fn ids(&self) -> Vec<&'a str> {
        match self {
            Self::Parquet(objects) => objects.iter().map(|(id, _)| *id).collect(),
            #[cfg(feature = "csv")]
            Self::Csv(id, _) => vec![id],
        }
    }

    /// The columns its files share: the first's, once each other's match them.
    pub fn leaves(&self) -> WcolResult<&'a [Leaf]> {
        let objects = match self {
            Self::Parquet(objects) => objects,
            #[cfg(feature = "csv")]
            Self::Csv(_, csv) => return Ok(&csv.leaves),
        };
        let [(_, first), rest @ ..] = objects.as_slice() else {
            return Err(WcolError::new(
                ErrorClass::BadInput,
                "a table needs at least one object",
            ));
        };
        match (rest.iter()).find(|(_, footer)| footer.leaves != first.leaves) {
            None => Ok(&first.leaves),
            Some((id, _)) => Err(WcolError::new(
                ErrorClass::BadInput,
                format!("object {id} has a different schema from the table's first object"),
            )),
        }
    }

    /// Its columns as the tasks' catalog: BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY are text, and a
    /// column is null-free when every object's statistics count no NULL in it.
    pub fn catalog(&self) -> WcolResult<Vec<CatalogColumn>> {
        let leaves = self.leaves()?;
        let null_free = match self {
            Self::Parquet(objects) => {
                let chunks: Vec<_> = (objects.iter())
                    .flat_map(|(_, footer)| &footer.chunks)
                    .collect();
                wcol_parquet::leaf_null_free(leaves, &chunks)
            }
            #[cfg(feature = "csv")]
            Self::Csv(..) => vec![false; leaves.len()],
        };
        let column = |(leaf, null_free): (&Leaf, bool)| CatalogColumn {
            name: leaf.name.clone(),
            kind: match wcol_parquet::physical_type::is_bytes(leaf.physical) {
                true => ColumnKind::Text,
                false => ColumnKind::Number,
            },
            physical: leaf.physical,
            type_length: leaf.type_length.unwrap_or(-1),
            logical: leaf.logical,
            max_def: leaf.max_def,
            max_rep: leaf.max_rep,
            null_free,
        };
        Ok(leaves.iter().zip(null_free).map(column).collect())
    }

    /// Its rows, or of a CSV file about as many.
    pub fn rows(&self) -> u64 {
        match self {
            Self::Parquet(objects) => objects.iter().map(|(_, footer)| footer.rows).sum(),
            #[cfg(feature = "csv")]
            Self::Csv(_, csv) => csv.rows(),
        }
    }

    /// The bytes of the columns `read`, once decompressed: of a CSV file, by their share of its
    /// columns.
    pub fn uncompressed_bytes(&self, read: impl Fn(u32) -> bool) -> u64 {
        match self {
            Self::Parquet(objects) => (objects.iter().flat_map(|(_, footer)| &footer.chunks))
                .filter(|chunk| read(chunk.leaf))
                .fold(0, |sum, chunk| sum.saturating_add(chunk.pages.uncompressed)),
            #[cfg(feature = "csv")]
            Self::Csv(_, csv) => {
                let columns = csv.leaves.len().max(1) as u64;
                let share = (0..csv.leaves.len() as u32).filter(|&column| read(column));
                csv.bytes() / columns * share.count() as u64
            }
        }
    }

    /// What the files of table `name` say of its columns' values: nothing but their types, of
    /// a CSV file.
    pub fn statistics(&self, name: &str) -> ParquetMetadataCatalog {
        match self {
            Self::Parquet(objects) => ParquetMetadataCatalog::from_footers(name, objects),
            #[cfg(feature = "csv")]
            Self::Csv(_, csv) => ParquetMetadataCatalog::without_statistics(&csv.leaves),
        }
    }
}
