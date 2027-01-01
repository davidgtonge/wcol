//! A table's schema: its columns, and what its files call them.

use std::collections::BTreeSet;

use serde_json::Value as Json;
use wcol_iceberg::{Column, ColumnType};

use crate::log::text;
use crate::{malformed, Error};

/// The columns of `schema`, in order, and the name of each in the table's files, statistics and
/// partitions. Where `mapped`, the schema gives each column an id and that name, which a rename
/// keeps. Else the name is the column's own, and its id its place, from 1.
pub(crate) fn columns(schema: &Json, mapped: bool) -> Result<(Vec<Column>, Vec<String>), Error> {
    let fields = match (&schema["type"], &schema["fields"]) {
        (Json::String(of), Json::Array(fields)) if of == "struct" => fields,
        _ => return Err(malformed("a schema that is not a struct's")),
    };
    let (mut columns, mut physical) = (Vec::new(), Vec::new());
    for (place, field) in (1..).zip(fields) {
        let name = text(field, "name")?;
        let metadata = &field["metadata"];
        let (id, own) = match mapped {
            false => (place, name),
            true => (
                (metadata["delta.columnMapping.id"].as_i64())
                    .and_then(|id| id.try_into().ok())
                    .ok_or_else(|| malformed(format!("column {name} without its id")))?,
                text(metadata, "delta.columnMapping.physicalName")?,
            ),
        };
        let nullable = field["nullable"].as_bool();
        columns.push(Column {
            id,
            name: name.to_owned(),
            required: !nullable.ok_or_else(|| malformed("nullable is not true or false"))?,
            column_type: column_type(&field["type"])?,
            initial_default: None,
        });
        physical.push(own.to_owned());
    }
    // Two that were one in a file would both read it.
    let all_differ = all_differ(columns.iter().map(|column| &column.id))
        && all_differ(columns.iter().map(|column| &column.name))
        && all_differ(&physical);
    match all_differ {
        true => Ok((columns, physical)),
        false => Err(malformed("two columns of one name or id")),
    }
}

fn all_differ<T: Ord>(items: impl IntoIterator<Item = T>) -> bool {
    let mut seen = BTreeSet::new();
    items.into_iter().all(|item| seen.insert(item))
}

fn column_type(json: &Json) -> Result<ColumnType, Error> {
    let Some(name) = json.as_str() else {
        return match json.is_object() {
            true => Ok(ColumnType::Other),
            false => Err(malformed("a column without a type")),
        };
    };
    Ok(match name {
        "boolean" => ColumnType::Boolean,
        // Parquet stores all three as 32 bits.
        "byte" | "short" | "integer" => ColumnType::Int,
        "long" => ColumnType::Long,
        "float" => ColumnType::Float,
        "double" => ColumnType::Double,
        "date" => ColumnType::Date,
        "timestamp" => ColumnType::Timestamptz,
        "timestamp_ntz" => ColumnType::Timestamp,
        "string" => ColumnType::String,
        "binary" => ColumnType::Binary,
        _ => match name
            .strip_prefix("decimal(")
            .and_then(|of| of.strip_suffix(')'))
        {
            Some(sizes) => ColumnType::decimal(sizes)?,
            None => ColumnType::Other,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn field(name: &str, of: Json) -> Json {
        json!({"name": name, "type": of, "nullable": true, "metadata": {}})
    }

    fn schema(fields: &[Json]) -> Json {
        json!({"type": "struct", "fields": fields})
    }

    fn mapped(name: &str, id: Json, physical: Json) -> Json {
        let mut field = field(name, json!("long"));
        field["metadata"] = json!({
            "delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical,
        });
        field
    }

    #[test]
    fn every_type_is_a_column_type_or_one_that_no_query_reads() {
        let list = json!({"type": "array", "elementType": "long", "containsNull": true});
        let decimal = ColumnType::Decimal {
            precision: 12,
            scale: 2,
        };
        for (of, column_type) in [
            (json!("byte"), ColumnType::Int),
            (json!("short"), ColumnType::Int),
            (json!("integer"), ColumnType::Int),
            (json!("long"), ColumnType::Long),
            (json!("float"), ColumnType::Float),
            (json!("double"), ColumnType::Double),
            (json!("boolean"), ColumnType::Boolean),
            (json!("decimal(12,2)"), decimal),
            (json!("date"), ColumnType::Date),
            (json!("timestamp"), ColumnType::Timestamptz),
            (json!("timestamp_ntz"), ColumnType::Timestamp),
            (json!("string"), ColumnType::String),
            (json!("binary"), ColumnType::Binary),
            (json!("variant"), ColumnType::Other),
            (json!("void"), ColumnType::Other),
            (list, ColumnType::Other),
        ] {
            let (columns, names) = columns(&schema(&[field("a", of.clone())]), false).unwrap();
            assert_eq!(columns[0].column_type, column_type, "{of}");
            assert_eq!((columns[0].id, names), (1, vec!["a".to_string()]));
        }
    }

    #[test]
    fn a_mapped_column_has_the_id_and_the_name_it_was_made_with() {
        let fields = [
            mapped("now", json!(7), json!("col-a")),
            mapped("then", json!(3), json!("now")),
        ];
        let (found, names) = columns(&schema(&fields), true).unwrap();
        let found: Vec<_> = (found.iter().map(|column| (column.id, &column.name[..]))).collect();
        assert_eq!(found, [(7, "now"), (3, "then")]);
        assert_eq!(names, ["col-a", "now"]);
    }

    #[test]
    fn a_schema_that_does_not_tell_its_columns_apart_is_malformed() {
        let a = || field("a", json!("long"));
        let without = |key: &str| {
            let mut field = a();
            field[key] = Json::Null;
            field
        };
        for (fields, is_mapped) in [
            (vec![a(), a()], false),
            (vec![without("name")], false),
            (vec![without("type")], false),
            (vec![without("nullable")], false),
            (vec![field("a", json!("decimal(39,0)"))], false),
            (vec![a()], true),
            (vec![mapped("a", json!(1), Json::Null)], true),
            (vec![mapped("a", json!("1"), json!("p"))], true),
            (vec![mapped("a", json!(1_u64 << 32), json!("p"))], true),
            (
                vec![
                    mapped("a", json!(1), json!("p")),
                    mapped("b", json!(2), json!("p")),
                ],
                true,
            ),
            (
                vec![
                    mapped("a", json!(1), json!("p")),
                    mapped("b", json!(1), json!("q")),
                ],
                true,
            ),
        ] {
            let read = columns(&schema(&fields), is_mapped);
            assert!(
                matches!(read, Err(Error::Malformed(_))),
                "{fields:?}: {read:?}"
            );
        }
        for not_one in [json!({}), json!([]), json!({"type": "array", "fields": []})] {
            assert!(columns(&not_one, false).is_err(), "{not_one}");
        }
    }
}
