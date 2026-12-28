//! The tables as ADBC's metadata functions tell them. The database has no catalogs or schemas, so
//! all are in one of each that have no name.

use std::sync::Arc;

use adbc_core::options::ObjectDepth;
use adbc_core::schemas::{
    COLUMN_SCHEMA, GET_OBJECTS_SCHEMA, GET_TABLE_TYPES_SCHEMA, OBJECTS_DB_SCHEMA_SCHEMA,
    TABLE_SCHEMA,
};
use arrow_array::{
    new_null_array, Array, ArrayRef, Int32Array, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use wcol_arrow::answer_schema;
use wcol_data::error::{WcolError, WcolResult};

use crate::folder::{Folder, Table};

const TABLE: &str = "table";

/// What `GetObjects` is asked for. Names are patterns, as LIKE has them.
pub struct Asked<'a> {
    pub depth: ObjectDepth,
    pub catalog: Option<&'a str>,
    pub db_schema: Option<&'a str>,
    pub table: Option<&'a str>,
    pub table_types: Option<Vec<&'a str>>,
    pub column: Option<&'a str>,
}

/// The kinds of table there are.
pub fn table_types() -> WcolResult<RecordBatch> {
    let types = Arc::new(StringArray::from(vec![TABLE]));
    RecordBatch::try_new(Arc::clone(&GET_TABLE_TYPES_SCHEMA), vec![types]).map_err(ours)
}

/// The columns of `table`, as a query of them all gives them.
pub fn columns(folder: &Folder, table: &Table) -> WcolResult<Schema> {
    let (query, threads) = folder.query(&format!("SELECT * FROM \"{}\"", table.name))?;
    Ok(Schema::clone(&*answer_schema(query, threads)?))
}

/// What of `folder` is `asked` for, as a row for each catalog. A table that cannot be read fails
/// it where columns are asked for, and nowhere else.
pub fn list(folder: &Folder, asked: &Asked<'_>) -> WcolResult<RecordBatch> {
    if !passes(asked.catalog, "") {
        return Ok(RecordBatch::new_empty(Arc::clone(&GET_OBJECTS_SCHEMA)));
    }
    let mut known = Vec::new();
    if asked.depth != ObjectDepth::Catalogs {
        let schemas = db_schemas(folder, asked)?;
        known.push(("catalog_db_schemas", lists([schemas.len()], schemas)));
    }
    let catalog = DataType::Struct(GET_OBJECTS_SCHEMA.fields().clone());
    Ok(RecordBatch::from(rows_of(&catalog, 1, &known)?))
}

fn db_schemas(folder: &Folder, asked: &Asked<'_>) -> WcolResult<StructArray> {
    let rows = usize::from(passes(asked.db_schema, ""));
    let mut known = Vec::new();
    if rows > 0 && asked.depth != ObjectDepth::Schemas {
        let tables = tables(folder, asked)?;
        known.push(("db_schema_tables", lists([tables.len()], tables)));
    }
    rows_of(&OBJECTS_DB_SCHEMA_SCHEMA, rows, &known)
}

fn tables(folder: &Folder, asked: &Asked<'_>) -> WcolResult<StructArray> {
    let is_asked = |table: &Table| passes(asked.table, &table.name);
    let mut tables = folder.tables()?;
    tables.retain(is_asked);
    let types = asked.table_types.as_ref();
    if types.is_some_and(|types| !types.contains(&TABLE)) {
        tables.clear();
    }
    let names = StringArray::from_iter_values(tables.iter().map(|table| &table.name));
    let types = StringArray::from_iter_values(tables.iter().map(|_| TABLE));
    let mut known: Vec<(&str, ArrayRef)> = vec![
        ("table_name", Arc::new(names)),
        ("table_type", Arc::new(types)),
    ];
    if matches!(asked.depth, ObjectDepth::All | ObjectDepth::Columns) {
        known.push(("table_columns", columns_of(folder, &tables, asked.column)?));
    }
    rows_of(&TABLE_SCHEMA, tables.len(), &known)
}

/// The columns of each of `tables` whose names pass `asked`, as a list for each table.
fn columns_of(folder: &Folder, tables: &[Table], asked: Option<&str>) -> WcolResult<ArrayRef> {
    let (mut lengths, mut names, mut places) = (Vec::new(), Vec::new(), Vec::new());
    for table in tables {
        let before = names.len();
        for (place, field) in (1..).zip(columns(folder, table)?.fields()) {
            if passes(asked, field.name()) {
                names.push(field.name().clone());
                places.push(place);
            }
        }
        lengths.push(names.len() - before);
    }
    let rows = names.len();
    let known: [(&str, ArrayRef); 2] = [
        ("column_name", Arc::new(StringArray::from(names))),
        ("ordinal_position", Arc::new(Int32Array::from(places))),
    ];
    Ok(lists(lengths, rows_of(&COLUMN_SCHEMA, rows, &known)?))
}

/// As many `rows` of the struct `ty`: its columns that are `known`, by name, and the others NULL.
fn rows_of(ty: &DataType, rows: usize, known: &[(&str, ArrayRef)]) -> WcolResult<StructArray> {
    let DataType::Struct(fields) = ty else {
        return Err("ADBC lists objects as structs".into());
    };
    let column = |field: &Arc<Field>| {
        let known = known.iter().find(|(name, _)| name == field.name());
        known.map_or_else(
            || new_null_array(field.data_type(), rows),
            |(_, column)| Arc::clone(column),
        )
    };
    let columns = fields.iter().map(column).collect();
    StructArray::try_new(fields.clone(), columns, None).map_err(ours)
}

/// A list for each of `lengths`, of as many of `items` each.
fn lists(lengths: impl IntoIterator<Item = usize>, items: StructArray) -> ArrayRef {
    let item = Field::new_list_field(items.data_type().clone(), true);
    let ends = OffsetBuffer::from_lengths(lengths);
    Arc::new(ListArray::new(Arc::new(item), ends, Arc::new(items), None))
}

fn ours(why: ArrowError) -> WcolError {
    why.to_string().into()
}

/// Whether `name` is one of those asked for: all are, without a pattern.
fn passes(pattern: Option<&str>, name: &str) -> bool {
    pattern.is_none_or(|pattern| is_like(name, pattern))
}

/// Whether `text` is as `pattern` has it: `%` is any text, and `_` any character.
fn is_like(text: &str, pattern: &str) -> bool {
    let mut left = pattern.chars();
    let first = left.next();
    let left = left.as_str();
    match first {
        None => text.is_empty(),
        Some('%') => {
            let mut ends = text.char_indices().map(|(at, _)| at).chain([text.len()]);
            ends.any(|at| is_like(&text[at..], left))
        }
        Some(wanted) => {
            let mut text = text.chars();
            let is_it = |c| wanted == '_' || c == wanted;
            text.next().is_some_and(is_it) && is_like(text.as_str(), left)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_like;

    #[test]
    fn a_pattern_is_as_like_has_it() {
        for (text, pattern, passes) in [
            ("", "", true),
            ("", "%", true),
            ("", "_", false),
            ("orders", "orders", true),
            ("orders", "Orders", false),
            ("orders", "ord%", true),
            ("orders", "%de%", true),
            ("orders", "o_ders", true),
            ("orders", "order", false),
            ("orders", "%x%", false),
            ("é", "_", true),
        ] {
            assert_eq!(is_like(text, pattern), passes, "{text} LIKE {pattern}");
        }
    }
}
