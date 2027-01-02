//! An Iceberg table's columns, data files and deleted rows, found by reading its metadata a file
//! at a time. What to read next is decided here; the host reads it.

use std::fmt::Write;

use serde_json::Value;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_iceberg::{
    manifests, vector_rows, Bounds, Column, Constant, Constants, Content, Deletes, Error, Ranges,
    Room, Table, TableFiles,
};
use wcol_parquet::footer_plan::Plan;
use wcol_predicate::Predicate;

#[cfg(feature = "trino")]
use crate::plan::column_types::alike;
use crate::plan::column_types::key_kind;
use crate::plan::iceberg_deletes::position_rows;
use crate::plan::job::TableLocation;
use crate::plan::job_plan::{take_byte_list, take_job, take_u32};
use crate::plan::lake_files::{data_files, footers, without_rows};
use crate::plan::physical_plan::no_row_can_pass;
use crate::plan::query_dispatch::{leaf_columns, parse_sql};
use crate::plan::sql_parser::{
    at_home, inline, names_read, read_filters, subquery, Answer, Ident, Names, Nesting, Sql,
    TableShape,
};
use crate::plan::TableFile;

/// What a deleted row takes until the host has them all: its number, in a list that grows by
/// doubling, then its text, which is copied into the table's and the host's.
const DELETED_ROW_BYTES: u64 = 32;

/// What a table's metadata, as far as it was read, says to do.
#[derive(Debug, PartialEq)]
pub enum TableRead {
    /// Read these too, in this order.
    Next(Vec<MetadataFile>),
    Whole {
        /// What planning needs of it, for [`IcebergTable::parse`].
        table: String,
        /// Its data files that may hold rows the job's query keeps: the job's sources.
        files: Vec<String>,
    },
}

/// A file to read whole, or `length` bytes of it from `offset`.
#[derive(Clone, Debug, PartialEq)]
pub struct MetadataFile {
    pub path: String,
    pub range: Option<(u64, u64)>,
}

/// A table as [`read_table`] found it, beside its data files.
#[derive(Clone, Debug, PartialEq)]
pub struct IcebergTable {
    pub columns: Vec<Column>,
    /// How many data files it has, of those the job reads.
    pub files: usize,
    /// The deleted rows of each data file, by their index in it, ascending. Empty when the
    /// table has none.
    pub deleted: Vec<Vec<u64>>,
    /// The values that each data file's partition holds. Empty when no file has one.
    pub partitioned: Vec<Constants>,
}

/// The table whose metadata file, then manifest list, then manifests, then files of deleted
/// rows, in the order asked for, are `read`, as far as they were read, for a job of `sql` that
/// calls it `name`.
pub fn read_table(name: &str, sql: Option<Sql<'_>>, read: &[&[u8]]) -> WcolResult<TableRead> {
    let Some((metadata, read)) = read.split_first() else {
        return Err("no table metadata".into());
    };
    let mut room = Room::WHOLE;
    let table = Table::parse(metadata, &mut room).map_err(classed)?;
    let Some(list) = &table.manifest_list else {
        return Ok(whole(&table.schema, TableFiles::default(), &[]));
    };
    let Some((named, read)) = read.split_first() else {
        return Ok(TableRead::Next(vec![all_of(list.clone())]));
    };
    let columns = &table.columns;
    let reads = sql.map_or_else(Vec::new, |sql| table_filters(name, sql, columns));
    let mut tested = Vec::new();
    (reads.iter()).for_each(|filter| columns_tested(filter, &mut tested));
    let tested: Vec<&Column> = (tested.iter())
        .filter_map(|&at| columns.get(at as usize))
        .collect();
    let may_hold_rows = |ranges: &Ranges| {
        let ruled_out = |test: &Predicate| {
            let column = test
                .column()
                .and_then(|column| columns.get(column as usize));
            column.is_some_and(|column| ranges_rule_out(test, column.id, ranges))
        };
        reads.is_empty()
            || !reads
                .iter()
                .all(|filter| no_row_can_pass(filter, &ruled_out))
    };
    let mut named = manifests(&table, named, &tested, &mut room).map_err(classed)?;
    named.retain(|manifest| {
        manifest.of_files.content == Content::Deletes || may_hold_rows(&manifest.ranges)
    });
    if read.is_empty() && !named.is_empty() {
        let manifests = named.into_iter().map(|manifest| all_of(manifest.path));
        return Ok(TableRead::Next(manifests.collect()));
    }
    let Some((manifests, read)) = read.split_at_checked(named.len()) else {
        return Err("a table's manifests were not all read".into());
    };
    let mut files = TableFiles::default();
    for (manifest, bytes) in named.iter().zip(manifests) {
        (files.read(&table, manifest, bytes, &tested, &mut room)).map_err(classed)?;
        files.data.retain(|file| may_hold_rows(&file.ranges));
    }
    // Of files skipped, and of files gone: writers leave their deletes behind.
    let data = &files.data;
    (files.deletes).retain(|deletes| data.iter().any(|file| deletes.applies(file)));
    let records = files.deletes.iter().map(|deletes| deletes.records);
    let rows = records.fold(0, u64::saturating_add);
    let room = (room.less(rows.saturating_mul(DELETED_ROW_BYTES))).map_err(classed)?;
    if read.is_empty() && !files.deletes.is_empty() {
        let deletes = files.deletes.into_iter().map(|file| MetadataFile {
            path: file.path,
            range: match file.deletes {
                Deletes::Positions { .. } => None,
                Deletes::Vector { offset, length, .. } => Some((offset, length)),
            },
        });
        return Ok(TableRead::Next(deletes.collect()));
    }
    if read.len() != files.deletes.len() {
        return Err("a table's deleted rows were not all read".into());
    }
    let deleted = deleted_rows(&files, read, room)?;
    Ok(whole(&table.schema, files, &deleted))
}

/// Whether `ranges` say that no row passes `test`, of column `id`.
fn ranges_rule_out(test: &Predicate, id: i32, ranges: &Ranges) -> bool {
    let mut of_column = ranges.iter().filter(|(column, _)| *column == id);
    of_column.any(|(_, bounds)| match bounds {
        Bounds::Int(least, most) => !test.may_pass_int_range(*least, *most),
        Bounds::Text(least, most) => !test.may_pass_text_range(least, most),
    })
}

/// The names `sql` reads rows by, for a host with more tables than a query names, that it may read
/// the metadata of those alone: a table's own, of those in the schema `home`, or in none if that is
/// empty. A name may also be of a query of the WITH.
pub fn tables_named(sql: &str, home: &[String]) -> WcolResult<Vec<String>> {
    Ok(names_read(sql, home)?)
}

/// A table as a query names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedTable {
    /// The schema it is in, after the catalog that is in: none of one named alone.
    pub within: Vec<String>,
    pub name: String,
}

impl NamedTable {
    /// What its host calls it, for the query to find it.
    pub fn called(&self) -> String {
        at_home(&self.within, &self.name)
    }
}

/// The tables that `sql` reads, for a host with several schemas: each once, however often `sql` names
/// it, and no query of its WITH.
pub fn tables_read(sql: &str) -> WcolResult<Vec<NamedTable>> {
    let read = crate::plan::sql_parser::tables_read(sql)?.into_iter();
    let table = |mut within: Vec<String>| {
        let name = within.pop()?;
        Some(NamedTable { within, name })
    };
    Ok(read.filter_map(table).collect())
}

/// What `sql` keeps of the rows of table `name`, of `columns`, each time it reads them
/// ([`read_filters`]): a row that passes none is not needed. Nothing is known (no list) of a
/// query that does not plan, which planning the job then says.
fn table_filters(name: &str, sql: Sql<'_>, columns: &[Column]) -> Vec<Vec<Predicate>> {
    let footer = without_rows(columns);
    let columns = leaf_columns(&footer.leaves, &[]);
    let shape = TableShape {
        name,
        columns: columns.iter().map(|column| column.name).collect(),
        #[cfg(feature = "trino")]
        alike: footer.leaves.iter().map(alike).collect(),
        key: Box::new(|at| key_kind(&footer.leaves[at])),
        stored: footer.leaves.iter().map(|leaf| leaf.physical).collect(),
        rows: 0,
        values: Box::new(|_| None),
    };
    let names = Names::default();
    let Ok(written) = parse_sql(sql, &[shape], &names, None) else {
        return Vec::new();
    };
    let mut filters = Vec::new();
    let mut answers: Vec<Answer> = Vec::new();
    loop {
        let id = answers.len();
        let answer = match subquery(&written, id, &answers) {
            Err(_) => return Vec::new(),
            Ok(None) => break,
            // Its readers read what it reads.
            Ok(Some(nested)) if nested.nesting == Nesting::Merged => Answer::Merged,
            Ok(Some(nested)) => {
                filters.extend(read_filters(&nested.query, Ident(name), &columns));
                match nested.nesting {
                    Nesting::Table | Nesting::Operand { .. } => Answer::Table(format!("#{id}")),
                    // It has no answer yet, so what tests its values stays, and does not plan.
                    Nesting::Listed | Nesting::Value | Nesting::Lookup { .. } | Nesting::Merged => {
                        Answer::Merged
                    }
                }
            }
        };
        answers.push(answer);
    }
    match inline(&written, &answers) {
        Ok((query, _)) => filters.extend(read_filters(&query, Ident(name), &columns)),
        Err(_) => return Vec::new(),
    }
    filters
}

fn columns_tested(filter: &[Predicate], tested: &mut Vec<u32>) {
    for column in filter.iter().flat_map(Predicate::columns) {
        if !tested.contains(&column) {
            tested.push(column);
        }
    }
}

fn all_of(path: String) -> MetadataFile {
    MetadataFile { path, range: None }
}

/// The rows of each of `files`' data files that its delete files, whose bytes are `read`,
/// delete: ascending, each once. Reading a file takes from `room`.
fn deleted_rows(files: &TableFiles, read: &[&[u8]], room: Room) -> WcolResult<Vec<Vec<u64>>> {
    let mut deleted = vec![Vec::new(); files.data.len()];
    for (deletes, bytes) in files.deletes.iter().zip(read) {
        let applied = (files.data.iter().enumerate()).filter(|(_, file)| deletes.applies(file));
        match &deletes.deletes {
            Deletes::Vector { .. } => {
                let rows = vector_rows(bytes, deletes.records).map_err(classed)?;
                for (at, _) in applied {
                    deleted[at].extend_from_slice(&rows);
                }
            }
            Deletes::Positions { .. } => {
                let paths = applied.map(|(at, file)| (file.path.as_bytes(), at));
                let mut paths: Vec<_> = paths.collect();
                paths.sort_unstable();
                position_rows(bytes, deletes.records, &paths, room, &mut deleted)
                    .map_err(|err| err.context(format!("deleted rows of {}", deletes.path)))?;
            }
        }
    }
    for rows in &mut deleted {
        rows.sort_unstable();
        rows.dedup();
    }
    Ok(deleted)
}

fn whole(schema: &Value, files: TableFiles, deleted: &[Vec<u64>]) -> TableRead {
    let mut table = serde_json::json!({ "schema": schema, "files": files.data.len() });
    if deleted.iter().any(|rows| !rows.is_empty()) {
        table["deleted"] = deleted.iter().map(|rows| gaps(rows)).collect();
    }
    if files.data.iter().any(|file| !file.partitioned.is_empty()) {
        let partitioned = files
            .data
            .iter()
            .map(|file| constants_json(&file.partitioned));
        table["partitioned"] = partitioned.collect();
    }
    TableRead::Whole {
        table: table.to_string(),
        files: files.data.into_iter().map(|file| file.path).collect(),
    }
}

/// `constants` as `[[id, value], ..]`, where a null is of one that is not told.
fn constants_json(constants: &Constants) -> Value {
    let json = constants.iter().map(|(id, constant)| {
        let value = match constant {
            Constant::Int(value) => Value::from(*value),
            Constant::Bytes(bytes) => std::str::from_utf8(bytes).map_or(Value::Null, Value::from),
            // No manifest's is NULL or a float.
            Constant::Null | Constant::Float(_) | Constant::Untold => Value::Null,
        };
        serde_json::json!([id, value])
    });
    json.collect()
}

fn constants_of_json(constants: Vec<(i32, Value)>) -> Option<Constants> {
    let constant = |(id, value)| {
        let constant = match value {
            Value::Number(number) => Constant::Int(number.as_i64()?),
            Value::String(text) => Constant::Bytes(text.into_bytes()),
            Value::Null => Constant::Untold,
            _ => return None,
        };
        Some((id, constant))
    };
    constants.into_iter().map(constant).collect()
}

/// `rows` as text: the rows kept before each, since the last.
fn gaps(rows: &[u64]) -> String {
    let mut text = String::new();
    let mut next = 0;
    for &row in rows {
        let space = if text.is_empty() { "" } else { " " };
        write!(text, "{space}{}", row - next).expect("a String takes all text");
        next = row + 1;
    }
    text
}

fn rows_of_gaps(text: &str) -> Option<Vec<u64>> {
    let mut next = 0u64;
    let mut row = |gap: &str| {
        let row = next.checked_add(gap.parse().ok()?)?;
        next = row.checked_add(1)?;
        Some(row)
    };
    text.split_ascii_whitespace().map(&mut row).collect()
}

impl IcebergTable {
    /// The table of `text`, which [`read_table`] gave.
    pub fn parse(text: &[u8]) -> WcolResult<Self> {
        let mut table: Value =
            serde_json::from_slice(text).map_err(|err| format!("a table is not JSON: {err}"))?;
        let deleted = match table.get("deleted") {
            None => Some(Vec::new()),
            Some(deleted) => deleted.as_array().and_then(|files| {
                let files = files.iter();
                files.map(|rows| rows_of_gaps(rows.as_str()?)).collect()
            }),
        };
        let files = table["files"]
            .as_u64()
            .ok_or("a table without its count of files")?;
        let deleted = deleted.ok_or("a table's deleted rows are not its planner's")?;
        if !deleted.is_empty() && deleted.len() as u64 != files {
            return Err("an Iceberg table's deleted rows are not of its files".into());
        }
        let partitioned = match table.get_mut("partitioned") {
            None => Some(Vec::new()),
            Some(files) => serde_json::from_value::<Vec<Vec<(i32, Value)>>>(files.take())
                .ok()
                .and_then(|files| files.into_iter().map(constants_of_json).collect()),
        };
        let partitioned: Vec<Constants> =
            partitioned.ok_or("a table's partitioned columns are not its planner's")?;
        if !partitioned.is_empty() && partitioned.len() as u64 != files {
            return Err("an Iceberg table's partitioned columns are not of its files".into());
        }
        Ok(Self {
            files: files as usize,
            partitioned,
            columns: wcol_iceberg::columns(&table["schema"]).map_err(classed)?,
            deleted,
        })
    }

    pub(crate) fn file_count(&self) -> usize {
        self.files
    }

    /// The footer of this table when no file of it is read.
    pub(crate) fn without_rows(&self) -> Plan {
        without_rows(&self.columns)
    }

    /// `files`, its data files, each with the table's columns and without the rows it deletes.
    pub(crate) fn data_files(&self, files: &[TableFile]) -> WcolResult<Vec<TableFile>> {
        let footers = footers(files)?;
        data_files(&self.columns, &footers, &self.partitioned, &self.deleted)
    }
}

/// [`read_table`] from host input: bytes job JSON, `u32` which of its Iceberg tables, then the files
/// read as a `u32` count and each one's bytes. Output: [`table_read_json`].
pub fn read_table_wire(input: &[u8]) -> WcolResult<String> {
    let mut cur = input;
    let job = take_job(&mut cur)?;
    let at = take_u32(&mut cur)? as usize;
    let mut tables = (job.request.sources().iter())
        .filter(|source| matches!(source.location, TableLocation::Iceberg(_)));
    let source = tables.nth(at).ok_or("no such Iceberg table in the job")?;
    let read = take_byte_list(&mut cur)?;
    let read = read_table(
        &source.table,
        job.request.sql().map(|sql| job.written(sql)),
        &read,
    )?;
    Ok(table_read_json(&read))
}

/// `{"read": [{"path", "offset", "length"}, ..]}`, the last two only for a part of a file, or
/// `{"table": text, "files": [path, ..]}` for the host.
fn table_read_json(read: &TableRead) -> String {
    match read {
        TableRead::Next(files) => {
            let files = files.iter().map(|file| match file.range {
                None => serde_json::json!({ "path": file.path }),
                Some((offset, length)) => {
                    serde_json::json!({ "path": file.path, "offset": offset, "length": length })
                }
            });
            serde_json::json!({ "read": files.collect::<Vec<_>>() })
        }
        TableRead::Whole { table, files } => {
            serde_json::json!({ "table": table, "files": files })
        }
    }
    .to_string()
}

pub(crate) fn classed(error: Error) -> WcolError {
    let class = match error {
        Error::Malformed(_) => ErrorClass::BadInput,
        Error::Unsupported(_) => ErrorClass::Refused,
    };
    WcolError::new(class, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use wcol_iceberg::{DataFile, DeleteFile};

    /// A job that is not text is its sender's, as planning says of the same bytes.
    #[test]
    fn a_job_that_is_not_utf8_is_bad_input() {
        let error = read_table_wire(&[1, 0, 0, 0, 0xff]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput);
        assert_eq!(error.as_str(), "job is not UTF-8");
    }

    /// Its rows are read twice, so one deleted from the one alone would still be there.
    #[test]
    fn a_data_file_named_twice_is_twice_without_its_deleted_rows() {
        let bytes = include_bytes!("../../../../tests/fixtures/iceberg/deletes/positions.parquet");
        let name = "00000-0-62422afc-ab28-40b4-9943-422fe0796be9.parquet";
        let file = DataFile {
            path: format!("s3://warehouse/db/events/data/{name}"),
            sequence_number: 1,
            ranges: Vec::new(),
            partitioned: Vec::new(),
        };
        let deletes = DeleteFile {
            path: String::new(),
            length: 0,
            records: 7,
            sequence_number: 1,
            deletes: Deletes::Positions { data_file: None },
        };
        let files = TableFiles {
            data: vec![file.clone(), file],
            deletes: vec![deletes],
        };
        let deleted = deleted_rows(&files, &[bytes], Room::WHOLE).unwrap();
        assert!(!deleted[0].is_empty());
        assert_eq!(deleted[0], deleted[1]);
    }

    /// WCOL reads the Parquet data files of an Iceberg table and no others.
    #[cfg(feature = "csv")]
    #[test]
    fn a_data_file_that_is_not_parquet_is_refused() {
        let text = b"a,b\n1,2\n";
        let read = |at: u64, len: usize| Ok(text[at as usize..][..len].to_vec());
        let csv = crate::plan::csv::CsvFile::open(text.len() as u64, read).unwrap();
        let table = IcebergTable {
            columns: Vec::new(),
            files: 1,
            deleted: Vec::new(),
            partitioned: Vec::new(),
        };
        let error = table
            .data_files(&[TableFile::Csv(Arc::new(csv))])
            .unwrap_err();
        assert_eq!(error.class(), ErrorClass::Refused);
        assert_eq!(
            error.as_str(),
            "WCOL cannot read this table: a data file that is not Parquet"
        );
    }
}
