//! The files of a job's tables, as planning reads them: Parquet and Vortex footers, what samples say
//! of a CSV file, or what a table in memory is in place of a file.

use crate::plan::refusal::{bad_input, Unread};
use std::sync::Arc;

use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::Plan;

#[cfg(feature = "csv")]
use crate::plan::csv::CsvFile;
#[cfg(feature = "native")]
use crate::plan::held::HeldFile;
use crate::plan::physical_plan::ParquetMetadataCatalog;
#[cfg(feature = "vortex")]
use crate::plan::vortex::VortexFile;

/// One of a job's files, shared, as a long-lived host keeps what it read of them between jobs.
#[derive(Clone, Debug)]
pub enum TableFile {
    Parquet(Arc<Plan>),
    #[cfg(feature = "csv")]
    Csv(Arc<CsvFile>),
    #[cfg(feature = "native")]
    Held(Arc<HeldFile>),
    #[cfg(feature = "vortex")]
    Vortex(Arc<VortexFile>),
}

impl TableFile {
    /// A Parquet file's.
    pub(crate) fn footer(&self) -> Option<&Plan> {
        match self {
            Self::Parquet(footer) => Some(footer),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(_) => None,
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => None,
        }
    }

    pub(crate) fn leaves(&self) -> &[Leaf] {
        match self {
            Self::Parquet(footer) => &footer.leaves,
            #[cfg(feature = "csv")]
            Self::Csv(csv) => &csv.leaves,
            #[cfg(feature = "native")]
            Self::Held(held) => held.leaves(),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.leaves(),
        }
    }

    /// The file, a CSV one not cut into splits.
    pub fn uncut(self) -> Self {
        match self {
            Self::Parquet(footer) => Self::Parquet(footer),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => Self::Csv(Arc::new(Arc::unwrap_or_clone(csv).uncut())),
            #[cfg(feature = "native")]
            Self::Held(held) => Self::Held(held),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => Self::Vortex(vortex),
        }
    }

    /// Its rows, or of a CSV file about as many.
    pub(crate) fn rows(&self) -> u64 {
        match self {
            Self::Parquet(footer) => footer.rows,
            #[cfg(feature = "csv")]
            Self::Csv(csv) => csv.rows(),
            #[cfg(feature = "native")]
            Self::Held(held) => held.rows(),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.rows(),
        }
    }
}

/// The files of one table.
#[derive(Clone)]
pub(crate) enum TableFiles<'a> {
    /// Its objects, each an id and its footer, in job-source order.
    Parquet(Vec<(&'a str, &'a Plan)>),
    #[cfg(feature = "csv")]
    Csv(&'a CsvFile),
    #[cfg(feature = "native")]
    Held(&'a HeldFile),
    #[cfg(feature = "vortex")]
    Vortex(&'a VortexFile),
}

impl<'a> TableFiles<'a> {
    /// The files `files`, by id, of one table: a CSV file is a table of its own
    /// ([`crate::plan::job_plan`]).
    pub fn of(files: &'a [(String, TableFile)]) -> Self {
        #[cfg(feature = "csv")]
        if let [(_, TableFile::Csv(csv))] = files {
            return Self::Csv(csv);
        }
        #[cfg(feature = "native")]
        if let [(_, TableFile::Held(held))] = files {
            return Self::Held(held);
        }
        #[cfg(feature = "vortex")]
        if let [(_, TableFile::Vortex(vortex))] = files {
            return Self::Vortex(vortex);
        }
        let footer = |(id, file): &'a (String, TableFile)| Some((id.as_str(), file.footer()?));
        Self::Parquet(files.iter().filter_map(footer).collect())
    }

    /// Its Parquet objects: none of a CSV file.
    pub fn objects(&self) -> &[(&'a str, &'a Plan)] {
        match self {
            Self::Parquet(objects) => objects,
            #[cfg(feature = "csv")]
            Self::Csv(_) => &[],
            #[cfg(feature = "native")]
            Self::Held(_) => &[],
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => &[],
        }
    }

    /// Why no query reads `column` whatever its leaf says, if none does: one whose value a file
    /// leaves to a partition that does not tell it, or of a table in memory or a Vortex file, whose
    /// types may be none of a Parquet file's.
    pub fn unread(&self, column: u32) -> Option<Unread> {
        match self {
            Self::Parquet(objects) => {
                let mut constants = objects.iter().flat_map(|(_, file)| file.constants.iter());
                let untold = constants.any(|(leaf, value)| *leaf == column && value.is_none());
                untold.then_some(Unread::Partition)
            }
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(held) => held.unread(column).map(|ty| Unread::Held { ty: ty.into() }),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => {
                (vortex.unread(column)).map(|why| Unread::Vortex { why: why.into() })
            }
        }
    }

    /// The columns its files share: the first's, once each other's match them.
    pub fn leaves(&self) -> WcolResult<&'a [Leaf]> {
        let objects = match self {
            Self::Parquet(objects) => objects,
            #[cfg(feature = "csv")]
            Self::Csv(csv) => return Ok(&csv.leaves),
            #[cfg(feature = "native")]
            Self::Held(held) => return Ok(held.leaves()),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => return Ok(vortex.leaves()),
        };
        let [(_, first), rest @ ..] = objects.as_slice() else {
            return Err(bad_input("a table needs at least one object"));
        };
        match (rest.iter().zip(2..)).find(|((_, footer), _)| footer.leaves != first.leaves) {
            None => Ok(&first.leaves),
            Some(((id, footer), number)) => {
                let differ = difference(&first.leaves, &footer.leaves);
                Err(bad_input(format!(
                    "file {number} of a table, {id}, does not match its first: {differ}"
                )))
            }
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
            Self::Csv(_) => vec![false; leaves.len()],
            #[cfg(feature = "native")]
            Self::Held(held) => held.null_free().collect(),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex
                .leaves()
                .iter()
                .map(|leaf| leaf.max_def == 0)
                .collect(),
        };
        let column = |(leaf, null_free): (&Leaf, bool)| CatalogColumn {
            name: leaf.name.clone(),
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
            Self::Csv(csv) => csv.rows(),
            #[cfg(feature = "native")]
            Self::Held(held) => held.rows(),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.rows(),
        }
    }

    /// About the bytes of the columns `read`, once decompressed: of a CSV file, by their share of
    /// its columns.
    pub fn uncompressed_bytes(&self, read: impl Fn(u32) -> bool) -> u64 {
        match self {
            Self::Parquet(objects) => (objects.iter().flat_map(|(_, footer)| &footer.chunks))
                .filter(|chunk| read(chunk.leaf))
                .fold(0, |sum, chunk| sum.saturating_add(chunk.pages.weight())),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => {
                let columns = csv.leaves.len().max(1) as u64;
                let share = (0..csv.leaves.len() as u32).filter(|&column| read(column));
                csv.bytes() / columns * share.count() as u64
            }
            #[cfg(feature = "native")]
            Self::Held(held) => held.bytes(read),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => vortex.bytes(read),
        }
    }

    /// What the files say of the table's columns' values: nothing but their types, of
    /// a CSV file.
    pub fn statistics(&self) -> ParquetMetadataCatalog {
        match self {
            Self::Parquet(objects) => ParquetMetadataCatalog::from_footers(objects),
            #[cfg(feature = "csv")]
            Self::Csv(csv) => ParquetMetadataCatalog::without_statistics(&csv.leaves),
            #[cfg(feature = "native")]
            Self::Held(held) => ParquetMetadataCatalog::without_statistics(held.leaves()),
            #[cfg(feature = "vortex")]
            Self::Vortex(vortex) => ParquetMetadataCatalog::without_statistics(vortex.leaves()),
        }
    }
}

/// Where the columns of a table's `first` file and of an `other`, which are not the same, first
/// differ.
fn difference(first: &[Leaf], other: &[Leaf]) -> String {
    let same = (first.iter().zip(other)).take_while(|(first, other)| first == other);
    let at = same.count();
    let column = |leaves: &[Leaf]| leaves.get(at).map_or("missing".to_string(), declared);
    format!(
        "column {} is {}, and in the first {}",
        at + 1,
        column(other),
        column(first)
    )
}

/// A column as its file declares it: every field two files' columns are compared by.
fn declared(leaf: &Leaf) -> String {
    let levels = match (leaf.max_def, leaf.max_rep) {
        (0, 0) => "REQUIRED".to_string(),
        (1, 0) => "OPTIONAL".to_string(),
        (def, rep) => format!("nested (levels {def} and {rep})"),
    };
    let width = leaf.type_length.map(|width| format!("({width})"));
    format!(
        "{} {levels} {}{} ({})",
        leaf.name,
        leaf.physical.name(),
        width.unwrap_or_default(),
        leaf.logical
    )
}

#[cfg(test)]
mod tests {
    use wcol_data::catalog::Logical;
    use wcol_data::error::ErrorClass;
    use wcol_parquet::Physical;

    use super::*;

    fn file(leaves: Vec<Leaf>) -> Plan {
        Plan {
            rows: 0,
            field_ids: vec![None; leaves.len()],
            leaves,
            row_groups: Vec::new(),
            deleted: Vec::new(),
            constants: Default::default(),
            chunks: Vec::new(),
            split_hints: Vec::new(),
        }
    }

    #[test]
    fn a_file_unlike_its_tables_first_is_refused_naming_it_and_both_columns() {
        let id = || Leaf::flat("id", Physical::Int64, false);
        let url = |optional| Leaf {
            logical: Logical::String,
            ..Leaf::flat("URL", Physical::ByteArray, optional)
        };
        let refusal = |other: Vec<Leaf>| {
            let (first, other) = (file(vec![id(), url(false)]), file(other));
            let files = vec![("hits#0", &first), ("hits#1", &first), ("hits#2", &other)];
            let refused = TableFiles::Parquet(files).leaves().unwrap_err();
            assert_eq!(refused.class(), ErrorClass::BadInput);
            refused.to_string()
        };
        let url_is = |other: &str| {
            format!(
                "file 3 of a table, hits#2, does not match its first: column 2 is {other}, and \
                 in the first URL REQUIRED BYTE_ARRAY (STRING)"
            )
        };
        for (other, declared) in [
            (url(true), "URL OPTIONAL BYTE_ARRAY (STRING)"),
            (
                Leaf::flat("URL", Physical::ByteArray, false),
                "URL REQUIRED BYTE_ARRAY (no logical type)",
            ),
            (
                Leaf::flat("Uid", Physical::FixedLenByteArray(16), false),
                "Uid REQUIRED FIXED_LEN_BYTE_ARRAY(16) (no logical type)",
            ),
            (
                Leaf {
                    max_rep: 1,
                    ..url(true)
                },
                "URL nested (levels 1 and 1) BYTE_ARRAY (STRING)",
            ),
        ] {
            assert_eq!(refusal(vec![id(), other]), url_is(declared));
        }
        assert_eq!(refusal(vec![id()]), url_is("missing"));
        assert_eq!(
            refusal(vec![id(), url(false), id()]),
            "file 3 of a table, hits#2, does not match its first: column 3 is id REQUIRED INT64 \
             (no logical type), and in the first missing"
        );
    }
}
