//! An Iceberg table's columns and data files, found by reading its metadata a file at a time.
//! What to read next is decided here; the host reads it.

use serde_json::Value;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_iceberg::{manifests, Column, Error, Table, TableFiles};

/// What a table's metadata, as far as it was read, says to do.
#[derive(Debug, PartialEq)]
pub enum TableRead {
    /// Read these too, in this order.
    Next(Vec<String>),
    Whole {
        /// Its current schema, for [`schema_columns`].
        schema: String,
        /// Its data files, the job's sources.
        files: Vec<String>,
    },
}

/// The table whose metadata file, then manifest list, then manifests, in the order it names
/// them, are `read`, as far as they were read.
pub fn read_table(read: &[&[u8]]) -> WcolResult<TableRead> {
    let Some((metadata, read)) = read.split_first() else {
        return Err("no table metadata".into());
    };
    let table = Table::parse(metadata).map_err(classed)?;
    let whole = |files: TableFiles| {
        if !files.deletes.is_empty() {
            return Err(WcolError::new(
                ErrorClass::Refused,
                "WCOL cannot read this Iceberg table: it has deleted rows",
            ));
        }
        Ok(TableRead::Whole {
            schema: table.schema.to_string(),
            files: files.data.into_iter().map(|file| file.path).collect(),
        })
    };
    let Some(list) = table.manifest_list.clone() else {
        return whole(TableFiles::default());
    };
    let Some((named, read)) = read.split_first() else {
        return Ok(TableRead::Next(vec![list]));
    };
    let named = manifests(named).map_err(classed)?;
    if read.is_empty() && !named.is_empty() {
        let paths = named.into_iter().map(|manifest| manifest.path);
        return Ok(TableRead::Next(paths.collect()));
    }
    if read.len() != named.len() {
        return Err("a table's manifests were not all read".into());
    }
    let mut files = TableFiles::default();
    for (manifest, bytes) in named.iter().zip(read) {
        files.read(manifest, bytes).map_err(classed)?;
    }
    whole(files)
}

/// The columns of `schema`, which [`read_table`] gave.
pub fn schema_columns(schema: &[u8]) -> WcolResult<Vec<Column>> {
    let schema: Value =
        serde_json::from_slice(schema).map_err(|_| "a table's schema is not JSON")?;
    wcol_iceberg::columns(&schema).map_err(classed)
}

/// `{"read": [path, ..]}` or `{"schema": text, "files": [path, ..]}` for the host.
pub fn table_read_json(read: &TableRead) -> String {
    match read {
        TableRead::Next(paths) => serde_json::json!({ "read": paths }),
        TableRead::Whole { schema, files } => {
            serde_json::json!({ "schema": schema, "files": files })
        }
    }
    .to_string()
}

fn classed(error: Error) -> WcolError {
    let class = match error {
        Error::Malformed(_) => ErrorClass::BadInput,
        Error::Unsupported(_) => ErrorClass::Refused,
    };
    WcolError::new(class, error.to_string())
}
