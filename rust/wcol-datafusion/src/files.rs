//! The files of DataFusion's Parquet tables, open for WCOL.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::{DataType, Schema, TimeUnit};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingTable, ListingTableUrl};
use datafusion::object_store::local::LocalFileSystem;
use datafusion::object_store::ObjectMeta;
use datafusion_catalog::default_table_source::source_as_provider;
use datafusion_catalog::Session;
use datafusion_common::Result;
use datafusion_execution::cache::TableScopedPath;
use datafusion_expr::TableScan;
use futures::TryStreamExt;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::{TableFile, Threads, WcolResult};
use wcol_data::catalog::Logical;
use wcol_parquet::codec::Codec;

use crate::filter;
use crate::select::Left;

/// The one table's name in WCOL's SQL.
pub const NAME: &str = "t";

/// The most bytes of metadata kept of files between queries: as many as DataFusion itself keeps.
const MOST_KEPT: usize = 50 << 20;

/// The most files kept open between queries, and the most of one table. Each takes one of those that
/// the whole program may have open, which may be 256.
const MOST_FILES: usize = 100;

/// Tables that queries read, open since the first of them, the latest used last. One is used again
/// only while its files are the ones that its paths name, with nothing written to them.
#[derive(Default)]
pub struct Files {
    kept: Mutex<Vec<Kept>>,
}

struct Kept {
    paths: Vec<PathBuf>,
    open: Arc<Open>,
    bytes: usize,
}

/// A table that is open, and what queries found of it that is so for as long as it is.
pub struct Open {
    pub tables: Arc<Tables>,
    /// The type that WCOL gives each column as, of those that were read.
    types: Mutex<HashMap<String, DataType>>,
}

impl Files {
    /// The table of the files at `paths`. It may read their metadata, and so block.
    pub fn open(&self, paths: Vec<PathBuf>) -> WcolResult<Arc<Open>> {
        if let Some(open) = self.current(&paths) {
            return Ok(open);
        }
        let table = Table {
            name: NAME.into(),
            files: paths.clone(),
            types: Vec::new(),
            uncut: false,
        };
        self.make_room(paths.len());
        let open = Arc::new(Open {
            tables: Arc::new(Tables::open(vec![table])?),
            types: Mutex::default(),
        });
        self.keep(Kept {
            paths,
            bytes: metadata_bytes(&open.tables),
            open: Arc::clone(&open),
        });
        Ok(open)
    }

    fn current(&self, paths: &[PathBuf]) -> Option<Arc<Open>> {
        let of = |kept: &Kept| kept.paths == paths;
        let open = {
            let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
            let at = kept.iter().position(of)?;
            kept[at..].rotate_left(1);
            Arc::clone(&kept.last()?.open)
        };
        // Asks the disk, with nothing locked.
        open.tables.current().then_some(open)
    }

    fn keep(&self, new: Kept) {
        // Another query may have kept some since there was room.
        self.make_room(new.paths.len());
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.retain(|old| old.paths != new.paths);
        kept.push(new);
        while kept.iter().map(|one| one.bytes).sum::<usize>() > MOST_KEPT {
            kept.remove(0);
        }
    }

    /// Closes the tables used longest ago, until `files` more may be open.
    fn make_room(&self, files: usize) {
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let open = |kept: &[Kept]| kept.iter().map(|one| one.paths.len()).sum::<usize>();
        while !kept.is_empty() && open(&kept) + files > MOST_FILES {
            kept.remove(0);
        }
    }
}

/// About as many bytes as the metadata of `tables` takes: its chunks, and as much again for what
/// planning keeps of them.
fn metadata_bytes(tables: &Tables) -> usize {
    let chunks = tables.files().map(|file| match file {
        TableFile::Parquet(footer) => size_of_val(footer.chunks.as_slice()),
        _ => 0,
    });
    2 * chunks.sum::<usize>()
}

/// The files of a table, as DataFusion lists them now.
pub struct Listed {
    pub paths: Vec<PathBuf>,
    /// The rows of them all, which DataFusion knows unless the session collects no statistics.
    pub rows: Option<usize>,
}

/// The files that `scan` is of.
pub async fn listed(scan: &TableScan, session: &dyn Session) -> Result<Listed, Left> {
    let provider = source_as_provider(&scan.source).ok();
    let table = (provider.as_deref()).and_then(|table| table.downcast_ref::<ListingTable>());
    let table = table.ok_or(Left::Table("its table is not one of files"))?;
    let options = table.options();
    let format = options.format.downcast_ref::<ParquetFormat>();
    let format = format.ok_or(Left::Table("its table's files are not Parquet"))?;
    let crypto = &format.options().crypto;
    let why = match table.table_paths().first() {
        None => Some("its table has no files"),
        _ if crypto.file_decryption.is_some() || crypto.factory_id.is_some() => {
            Some("its table's files may be encrypted")
        }
        _ if !options.table_partition_cols.is_empty() => Some("its table has partition columns"),
        _ if table.expr_adapter_factory().is_some() => Some("its table adapts expressions"),
        Some(path) => {
            // Another store may be registered for the same URLs.
            let store = session.runtime_env().object_store(path).ok();
            let here = store.is_some_and(|store| {
                path.scheme() == "file" && store.to_string() == LocalFileSystem::new().to_string()
            });
            (!here).then_some("its table's files are not on this machine's disk")
        }
    };
    if let Some(why) = why {
        return Err(Left::Table(why));
    }
    // DataFusion lists them again, and says why it cannot.
    let unlisted = |_| Left::Table("its table's files cannot be listed");
    let files = files_of(table, session).await.map_err(unlisted)?;
    let paths = files.iter().map(|(_, file)| {
        let path = LocalFileSystem::new().path_to_filesystem(&file.location);
        path.map_err(|_| Left::Table("a file of its table has no path"))
    });
    let paths = paths.collect::<Result<Vec<_>, _>>()?;
    if paths.is_empty() {
        return Err(Left::Table("its table has no files"));
    }
    if paths.len() > MOST_FILES {
        return Err(Left::Table("its table has more than 100 files"));
    }
    let rows = match kept_rows(&files, session) {
        Some(rows) => Some(rows),
        None => {
            let listed = table.list_files_for_scan(session, &[], None).await;
            let statistics = listed.map_err(unlisted)?.statistics;
            statistics.num_rows.get_value().copied()
        }
    };
    Ok(Listed { paths, rows })
}

/// The files of `table` that have any bytes, as `list_files_for_scan` finds them, each with the
/// path of the table's that names it. That also sums up the statistics of every column, which a
/// short query of many files would feel.
async fn files_of<'a>(
    table: &'a ListingTable,
    session: &dyn Session,
) -> Result<Vec<(&'a ListingTableUrl, ObjectMeta)>> {
    let mut files = Vec::new();
    for path in table.table_paths() {
        let store = session.runtime_env().object_store(path)?;
        let ending = &table.options().file_extension;
        let listed = path.list_all_files(session, &store, ending).await?;
        let listed: Vec<ObjectMeta> = listed.try_collect().await?;
        let listed = listed.into_iter().filter(|file| file.size > 0);
        files.extend(listed.map(|file| (path, file)));
    }
    // Two of the table's paths may name one file.
    files.sort_unstable_by(|(_, one), (_, other)| one.location.cmp(&other.location));
    files.dedup_by(|(_, one), (_, other)| one.location == other.location);
    Ok(files)
}

/// The rows of `files`, if the session has kept the statistics of each since it was last written.
fn kept_rows(files: &[(&ListingTableUrl, ObjectMeta)], session: &dyn Session) -> Option<usize> {
    let kept = session
        .runtime_env()
        .cache_manager
        .get_file_statistic_cache()?;
    let rows = files.iter().map(|(path, file)| {
        let of_file = kept.get(&TableScopedPath {
            table: path.get_table_ref().clone(),
            path: file.location.clone(),
        })?;
        let is_same =
            (of_file.meta.size, of_file.meta.last_modified) == (file.size, file.last_modified);
        let rows = of_file.statistics.num_rows.get_value().copied();
        rows.filter(|_| is_same)
    });
    rows.sum()
}

/// Whether this build of WCOL reads `tables`' files as they are compressed, which it would else say
/// only as it runs.
pub fn decoded(tables: &Tables) -> Result<(), Left> {
    let is_read = |code| Codec::from_code(code).is_some_and(Codec::decodes);
    let all_read = tables.files().all(|file| match file {
        TableFile::Parquet(footer) => footer.chunks.iter().all(|chunk| is_read(chunk.pages.codec)),
        _ => true,
    });
    let why = "its table's files are compressed as this build of WCOL does not read";
    all_read.then_some(()).ok_or(Left::Table(why))
}

/// Whether `open` has each column of `scan`, and those of its filters, by the same name and of the
/// type that DataFusion reads it as.
pub fn same_columns(scan: &TableScan, open: &Open, limits: Limits) -> Result<(), Left> {
    let table = scan.source.schema();
    let read = scan.projected_schema.fields().iter();
    let mut names: Vec<&str> = read.map(|field| field.name().as_str()).collect();
    let filtered = scan.filters.iter().flat_map(|filter| filter.column_refs());
    for column in filtered {
        if !names.contains(&column.name.as_str()) {
            names.push(&column.name);
        }
    }
    if names.is_empty() {
        return Ok(());
    }
    // WCOL takes no table whose files' columns differ from its first's.
    let leaves = match open.tables.files().next() {
        Some(TableFile::Parquet(footer)) => footer.leaves.as_slice(),
        _ => &[],
    };
    let folded: Vec<String> = leaves.iter().map(|leaf| leaf.name.to_lowercase()).collect();
    // Upper and lower case are the same to WCOL, and to DataFusion a column of neither is NULLs.
    let is_the_one = |name: &str| {
        let alike = name.to_lowercase();
        leaves.iter().any(|leaf| leaf.name == name)
            && folded.iter().filter(|other| **other == alike).count() == 1
    };
    if let Some(name) = names.iter().find(|name| !is_the_one(name)) {
        return Err(Left::Column(name.to_string()));
    }
    for (name, given) in names.iter().zip(open.types_of(&names, limits)?) {
        let leaf = leaves.iter().find(|leaf| leaf.name == *name);
        let bits = leaf.map_or(32, |leaf| signed_bits(leaf.logical));
        if !type_of(&table, name).is_some_and(|ty| is_read_as(&ty, &given, bits)) {
            return Err(Left::Column(name.to_string()));
        }
    }
    Ok(())
}

impl Open {
    /// The type of each column of `names`. WCOL is asked for those that no query has read, by
    /// planning one, which a short query would feel.
    fn types_of(&self, names: &[&str], limits: Limits) -> Result<Vec<DataType>, Left> {
        let mut types = self.types.lock().unwrap_or_else(PoisonError::into_inner);
        let unknown = names.iter().filter(|name| !types.contains_key(**name));
        let unknown: Vec<&str> = unknown.copied().collect();
        if !unknown.is_empty() {
            let quoted: Vec<String> = unknown.iter().map(|name| filter::quoted(name)).collect();
            let query = Query {
                tables: Arc::clone(&self.tables),
                sql: format!("SELECT {} FROM {NAME}", quoted.join(", ")),
                limits,
            };
            let given = wcol_arrow::answer_schema(query, Threads::new(1));
            let given = given.map_err(Left::Unplanned)?;
            let given = given.fields().iter().map(|field| field.data_type().clone());
            types.extend(unknown.into_iter().map(String::from).zip(given));
        }
        Ok(names.iter().map(|name| types[*name].clone()).collect())
    }
}

fn type_of(schema: &Schema, name: &str) -> Option<DataType> {
    Some(schema.field_with_name(name).ok()?.data_type().clone())
}

/// The bits that a file's INT32 column of `logical` has at most, as a signed number.
fn signed_bits(logical: Logical) -> u8 {
    match logical {
        Logical::Integer { bits, signed: true } => bits,
        _ => 32,
    }
}

/// Whether a column that DataFusion reads as `ty` holds the same to WCOL, which gives it as
/// `given`, and an INT32 of at most `bits`: DataFusion fails on a value that `ty` has no place for.
fn is_read_as(ty: &DataType, given: &DataType, bits: u8) -> bool {
    match ty {
        DataType::Int8 => *given == DataType::Int32 && bits <= 8,
        DataType::Int16 => *given == DataType::Int32 && bits <= 16,
        DataType::Int32 => *given == DataType::Int32,
        ty if filter::is_text(ty) => filter::is_text(given),
        DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Boolean
        | DataType::Date32
        | DataType::Timestamp(TimeUnit::Microsecond, None) => ty == given,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};
    use datafusion::parquet::arrow::ArrowWriter;

    #[test]
    fn only_so_many_files_are_kept_open() {
        let folder = std::env::temp_dir().join(format!("wcol-files-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let column = Arc::new(Int64Array::from(vec![1])) as _;
        let rows = RecordBatch::try_from_iter([("a", column)]).unwrap();
        let tables: Vec<Vec<PathBuf>> = (0..4)
            .map(|table| {
                let paths = (0..40).map(|file| folder.join(format!("{table}-{file}")));
                paths.collect()
            })
            .collect();
        for path in tables.iter().flatten() {
            let file = std::fs::File::create(path).unwrap();
            let mut writer = ArrowWriter::try_new(file, rows.schema(), None).unwrap();
            writer.write(&rows).unwrap();
            writer.close().unwrap();
        }
        let files = Files::default();
        let kept = || -> Vec<Vec<PathBuf>> {
            let kept = files.kept.lock().unwrap();
            kept.iter().map(|one| one.paths.clone()).collect()
        };
        for table in &tables[..2] {
            files.open(table.clone()).unwrap();
        }
        assert_eq!(kept(), tables[..2]);
        // The first is used again, so the second goes for the third.
        for table in [&tables[0], &tables[2]] {
            files.open(table.clone()).unwrap();
        }
        assert_eq!(kept(), [tables[0].clone(), tables[2].clone()]);
        std::fs::remove_dir_all(&folder).unwrap();
    }
}
