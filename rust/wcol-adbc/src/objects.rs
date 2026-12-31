//! The tables as ADBC's metadata functions tell them. The database has no catalogs, so all are in
//! one that has no name, and those in no schema in one that has none either.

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

use crate::folder::{readable, Folder, Table};
use crate::session::whole;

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
pub fn columns(table: Table) -> WcolResult<Schema> {
    let (query, threads) = whole(table)?;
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
    let mut all = vec![(None, folder.tables()?)];
    for schema in folder.schemas()? {
        if let Some(tables) = readable(schema.tables())? {
            all.push((Some(schema.name().to_string()), tables));
        }
    }
    all.retain(|(name, _)| passes(asked.db_schema, name.as_deref().unwrap_or_default()));
    let rows = all.len();
    let (names, each): (Vec<_>, Vec<_>) = all.into_iter().unzip();
    let mut known: Vec<(&str, ArrayRef)> =
        vec![("db_schema_name", Arc::new(StringArray::from(names)))];
    if asked.depth != ObjectDepth::Schemas {
        known.push(("db_schema_tables", tables(each, asked)?));
    }
    rows_of(&OBJECTS_DB_SCHEMA_SCHEMA, rows, &known)
}

/// Those tables of `each` schema that are asked for, as a list for each.
fn tables(mut each: Vec<Vec<Table>>, asked: &Asked<'_>) -> WcolResult<ArrayRef> {
    let types = asked.table_types.as_ref();
    let is_kind_asked = types.is_none_or(|types| types.contains(&TABLE));
    for tables in &mut each {
        tables.retain(|table| is_kind_asked && passes(asked.table, &table.name));
    }
    let lengths: Vec<_> = each.iter().map(Vec::len).collect();
    let tables: Vec<Table> = each.into_iter().flatten().collect();
    let rows = tables.len();
    let names = StringArray::from_iter_values(tables.iter().map(|table| &table.name));
    let types = StringArray::from_iter_values(tables.iter().map(|_| TABLE));
    let mut known: Vec<(&str, ArrayRef)> = vec![
        ("table_name", Arc::new(names)),
        ("table_type", Arc::new(types)),
    ];
    if matches!(asked.depth, ObjectDepth::All | ObjectDepth::Columns) {
        known.push(("table_columns", columns_of(tables, asked.column)?));
    }
    Ok(lists(lengths, rows_of(&TABLE_SCHEMA, rows, &known)?))
}

/// The columns of each of `tables` whose names pass `asked`, as a list for each table.
fn columns_of(tables: Vec<Table>, asked: Option<&str>) -> WcolResult<ArrayRef> {
    let (mut lengths, mut names, mut places) = (Vec::new(), Vec::new(), Vec::new());
    for table in tables {
        let before = names.len();
        for (place, field) in (1..).zip(columns(table)?.fields()) {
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
    let (mut text, mut pattern) = (text.chars(), pattern.chars());
    // What to fit next if the rest does not: what follows the latest `%`, one character later. An
    // earlier `%` need not take more, as the latest can.
    let mut later = None;
    loop {
        let (mut text_after, mut pattern_after) = (text.clone(), pattern.clone());
        match (pattern_after.next(), text_after.next()) {
            (None, None) => return true,
            (Some('%'), _) => {
                later = Some((text.clone(), pattern_after.clone()));
                pattern = pattern_after;
            }
            (Some(wanted), Some(c)) if wanted == '_' || wanted == c => {
                (text, pattern) = (text_after, pattern_after);
            }
            _ => {
                let Some((from, rest)) = &mut later else {
                    return false;
                };
                if from.next().is_none() {
                    return false;
                }
                (text, pattern) = (from.clone(), rest.clone());
            }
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
            ("aab", "%ab", true),
            ("abab", "a%b", true),
            ("orders", "%_%_%s", true),
            ("orders", "o%d%x", false),
            ("100%", "100%", true),
        ] {
            assert_eq!(is_like(text, pattern), passes, "{text} LIKE {pattern}");
        }
    }

    /// Neither the stack nor the time grows with the ways that a pattern may fit.
    #[test]
    fn a_pattern_of_any_length_ends() {
        assert!(is_like("orders", &"%".repeat(1_000_000)));
        assert!(!is_like(
            &"a".repeat(200),
            &format!("{}b", "%a".repeat(100))
        ));
    }
}
