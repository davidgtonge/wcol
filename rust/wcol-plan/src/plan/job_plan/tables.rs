//! The tables a job reads: its files in the tables' order, each column read as the job types it.

#[cfg(feature = "csv")]
use crate::plan::csv::CsvFile;
use crate::plan::job::{NamedObject, TableLocation};
use crate::plan::job_plan::PlanRequest;
use crate::plan::physical_plan::ParquetMetadataCatalog;
use crate::plan::refusal::{bad_input, refused};
use crate::plan::sources::Sources;
use crate::plan::table_files::TableFile;
#[cfg(feature = "vortex")]
use crate::plan::vortex::VortexFile;
use std::sync::Arc;
use wcol_data::catalog::Logical;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::WcolResult;
#[cfg(feature = "csv")]
use wcol_exec::tasks::scan::csv::values::Kind;
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::Plan;

/// Planner ids of a table's `objects`, in its order. One object keeps the table's name.
fn object_ids(table: &str, objects: usize) -> Vec<String> {
    match objects {
        1 => vec![table.to_string()],
        n => (0..n).map(|index| format!("{table}#{index}")).collect(),
    }
}

/// What the footers of `files`, all of table `table`'s, say of its columns, for a host to keep as
/// long as the files ([`PlanRequest::statistics`]). `None` if they are not Parquet.
pub fn table_statistics(table: &str, files: &[TableFile]) -> Option<Arc<ParquetMetadataCatalog>> {
    let footers: Vec<&Plan> = files.iter().map(TableFile::footer).collect::<Option<_>>()?;
    let ids = object_ids(table, footers.len());
    let objects: Vec<_> = ids.iter().map(String::as_str).zip(footers).collect();
    Some(Arc::new(ParquetMetadataCatalog::from_footers(&objects)))
}

/// The tables of `host`'s job, their objects its files in the tables' order, each table's columns
/// read as it types them, before any table step's. An Iceberg table's objects are the data files
/// of its own of `iceberg`, which are in the tables' order too.
pub(super) fn job_tables(host: &PlanRequest) -> WcolResult<Sources> {
    let request = &host.job.request;
    let mut sources = Sources::default();
    let (mut rest, mut iceberg) = (host.files.as_slice(), host.iceberg.iter());
    let mut take = |files: usize| {
        let (own, after) = rest
            .split_at_checked(files)
            .ok_or("fewer files than the job has source objects")?;
        rest = after;
        WcolResult::Ok(own)
    };
    for (at, source) in request.sources().iter().enumerate() {
        let table = &source.table;
        // They are of physical types alone, which typing a column leaves as it is.
        let statistics = host.statistics.get(at).cloned().flatten();
        let read = match &source.location {
            TableLocation::Objects(objects) => typed_files(source, take(objects.len())?)?,
            TableLocation::Host { files } => typed_files(source, take(*files)?)?,
            // A footer knows neither the rows an Iceberg table deleted nor its columns' ids.
            TableLocation::Iceberg(_) if statistics.is_some() => {
                return Err(format!("statistics of footers for the Iceberg table {table}").into());
            }
            TableLocation::Iceberg(_) => {
                let iceberg = iceberg
                    .next()
                    .ok_or("an Iceberg table without its metadata")?;
                if iceberg.file_count() == 0 {
                    sources.add_empty(table, iceberg.without_rows());
                    continue;
                }
                iceberg.data_files(take(iceberg.file_count())?)?
            }
        };
        let ids = object_ids(table, read.len());
        if statistics
            .as_ref()
            .is_some_and(|known| !are_of(known, &read))
        {
            return Err(format!("statistics of other files than table {table} has").into());
        }
        sources.add_own(table, ids.into_iter().zip(read).collect(), statistics);
    }
    if !rest.is_empty() || iceberg.next().is_some() {
        return Err("more files or Iceberg tables than the job has".into());
    }
    Ok(sources)
}

/// Whether `known` may be the statistics of `files`: it is of as many, each of as many rows.
fn are_of(known: &ParquetMetadataCatalog, files: &[TableFile]) -> bool {
    let rows = known.objects.iter().map(|object| object.rows);
    rows.eq(files.iter().map(TableFile::rows))
}

/// What a table is called of which `file` is the only one, as any but a Parquet file is.
fn alone(file: &TableFile) -> Option<&'static str> {
    match file {
        TableFile::Parquet(_) => None,
        #[cfg(feature = "csv")]
        TableFile::Csv(_) => Some("of CSV"),
        #[cfg(feature = "native")]
        TableFile::Held(_) => Some("in memory"),
        #[cfg(feature = "vortex")]
        TableFile::Vortex(_) => Some("of Vortex"),
    }
}

/// `files`, all of `source`'s, with each column it types read as its type.
fn typed_files(source: &NamedObject, files: &[TableFile]) -> WcolResult<Vec<TableFile>> {
    if let (2.., Some(kind)) = (files.len(), files.iter().find_map(alone)) {
        return Err(refused(format!(
            "table {} has several files: a table {kind} has one",
            source.table
        )));
    }
    let typed = files.iter().map(|file| typed_file(file, &source.types));
    typed.collect()
}

/// `file` with each column `types` names read as its type.
fn typed_file(file: &TableFile, types: &[(String, Logical)]) -> WcolResult<TableFile> {
    Ok(match file {
        TableFile::Parquet(footer) => TableFile::Parquet(typed_footer(footer, types)?),
        #[cfg(feature = "csv")]
        TableFile::Csv(csv) => TableFile::Csv(typed_csv(csv, types)?),
        #[cfg(feature = "native")]
        TableFile::Held(held) if types.is_empty() => TableFile::Held(Arc::clone(held)),
        #[cfg(feature = "native")]
        TableFile::Held(_) => return Err(bad_input("a table in memory has its own types")),
        #[cfg(feature = "vortex")]
        TableFile::Vortex(vortex) => {
            let mut typed = VortexFile::clone(vortex);
            type_integers(&mut typed.leaves, types)?;
            TableFile::Vortex(Arc::new(typed))
        }
    })
}

/// `footer` with each column `types` names read as its type: a DATE of an INT32, a TIMESTAMP
/// of an INT64, each of a column the file declares a plain integer.
fn typed_footer(footer: &Arc<Plan>, types: &[(String, Logical)]) -> WcolResult<Arc<Plan>> {
    if types.is_empty() {
        return Ok(Arc::clone(footer));
    }
    let mut typed = Plan::clone(footer);
    type_integers(&mut typed.leaves, types)?;
    Ok(Arc::new(typed))
}

/// Read each column of `leaves` that `types` names as its type.
fn type_integers(leaves: &mut [Leaf], types: &[(String, Logical)]) -> WcolResult<()> {
    for (name, logical) in types {
        let leaf = leaf_to_type(leaves, name)?;
        let physical = match logical {
            Logical::Date => Some(PhysicalType::Int32),
            Logical::Timestamp { .. } => Some(PhysicalType::Int64),
            _ => None,
        };
        if Some(leaf.physical) != physical
            || !matches!(leaf.logical, Logical::None | Logical::Integer { .. })
        {
            let message = format!("{name} is not a plain integer to read as {logical}");
            return Err(bad_input(message));
        }
        leaf.logical = *logical;
    }
    Ok(())
}

/// `csv` with each column `types` names read as text, whatever its samples hold.
#[cfg(feature = "csv")]
fn typed_csv(csv: &Arc<CsvFile>, types: &[(String, Logical)]) -> WcolResult<Arc<CsvFile>> {
    let mut typed = Arc::clone(csv);
    for (name, logical) in types {
        let leaf = leaf_to_type(&mut Arc::make_mut(&mut typed).leaves, name)?;
        if *logical != Logical::String {
            let message = format!("{name} of a CSV file can be typed VARCHAR alone");
            return Err(refused(message));
        }
        (leaf.physical, leaf.logical) = Kind::Text.types();
    }
    Ok(typed)
}

/// The column of `leaves` that a source's `types` call `name`.
fn leaf_to_type<'a>(leaves: &'a mut [Leaf], name: &str) -> WcolResult<&'a mut Leaf> {
    let unknown = || bad_input(format!("no column {name} to type"));
    (leaves.iter_mut().find(|leaf| leaf.name == name)).ok_or_else(unknown)
}
