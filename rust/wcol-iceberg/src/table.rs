//! The table metadata JSON: the current schema's columns and the current snapshot.

use serde_json::Value;

use crate::inflate::{gunzip, gzipped};
use crate::partition::{specs, Spec};
use crate::room::{json_bytes, Room};
use crate::Error::{self, Malformed, Unsupported};

/// A table as its metadata file describes it. The file is immutable, so its location pins all of
/// this.
#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    /// The current schema, as the file holds it, for what reads the table elsewhere.
    pub schema: Value,
    /// The schema's columns, in order.
    pub columns: Vec<Column>,
    /// The current snapshot's manifest list; none for a table without a snapshot, which has no
    /// rows.
    pub manifest_list: Option<String>,
    pub(crate) specs: Vec<Spec>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    /// What names the column in a data file: a rename keeps it, and a new column of an old name
    /// gets another.
    pub id: i32,
    pub name: String,
    pub required: bool,
    pub column_type: ColumnType,
    /// The value of rows in files written before the column was added; none is null.
    pub initial_default: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Date,
    Time,
    /// Microseconds, without a zone.
    Timestamp,
    /// Microseconds, in UTC.
    Timestamptz,
    TimestampNs,
    TimestamptzNs,
    String,
    Uuid,
    Fixed(u32),
    Binary,
    /// A type WCOL has no column for (a struct, list, map, variant or geometry). Only a query
    /// that reads the column needs to refuse it.
    Other,
}

impl ColumnType {
    /// The decimal of `sizes`, its precision and scale as `P,S`.
    pub fn decimal(sizes: &str) -> Result<Self, Error> {
        let (precision, scale) = sizes.split_once(',').ok_or(Malformed("a decimal's size"))?;
        let size = |text: &str| {
            text.trim()
                .parse()
                .map_err(|_| Malformed("a decimal's size"))
        };
        let (precision, scale) = (size(precision)?, size(scale)?);
        if !(1..=38).contains(&precision) || scale > precision {
            return Err(Malformed("a decimal's size"));
        }
        Ok(Self::Decimal { precision, scale })
    }

    /// The integer a column of the type stores for `bound`, a value as manifests hold one. None
    /// for a type not stored as an integer, and for a value of the type the column had before
    /// it was widened, unless that was an int.
    pub(crate) fn integer(self, bound: &[u8]) -> Option<i64> {
        let int = || Some(i64::from(i32::from_le_bytes(bound.try_into().ok()?)));
        let long = || Some(i64::from_le_bytes(bound.try_into().ok()?));
        match self {
            Self::Int | Self::Date => int(),
            Self::Long => long().or_else(int),
            Self::Time
            | Self::Timestamp
            | Self::Timestamptz
            | Self::TimestampNs
            | Self::TimestamptzNs => long(),
            Self::Boolean
            | Self::Float
            | Self::Double
            | Self::Decimal { .. }
            | Self::String
            | Self::Uuid
            | Self::Fixed(_)
            | Self::Binary
            | Self::Other => None,
        }
    }
}

impl Table {
    /// The table a metadata file, plain or gzipped, describes, kept in `room`.
    pub fn parse(file: &[u8], room: &mut Room) -> Result<Self, Error> {
        let mut inflated = Vec::new();
        let (json, parsing) = match gzipped(file)? {
            Some(deflated) => gunzip(deflated, &mut inflated, *room)?,
            None => (file, *room),
        };
        let parsing = parsing.less(json_bytes(json))?;
        let json: Value =
            serde_json::from_slice(json).map_err(|_| Malformed("table metadata is not JSON"))?;
        match json["format-version"].as_i64() {
            Some(1..=3) => {}
            Some(version) => return Err(Unsupported(format!("format version {version}"))),
            None => return Err(Malformed("no format version")),
        }
        let schema = current_schema(&json)?;
        let columns = columns(schema)?;
        // Kept beside the whole file at first, whose snapshots and other schemas are let go of here.
        let kept = [schema, &json["partition-specs"], &json["partition-spec"]]
            .map(|kept| json_bytes(kept.to_string().as_bytes()));
        let kept = kept.iter().sum::<u64>() + column_bytes(&columns);
        parsing.less(kept)?;
        *room = room.less(kept)?;
        Ok(Self {
            schema: schema.clone(),
            columns,
            manifest_list: manifest_list(&json)?,
            specs: specs(&json)?,
        })
    }

    /// The partition spec `id`, by which a manifest says its files are partitioned.
    pub(crate) fn spec(&self, id: i64) -> Result<&Spec, Error> {
        let spec = self.specs.iter().find(|spec| spec.id == id);
        spec.ok_or(Malformed("a partition spec that the table does not list"))
    }
}

/// The integer `json` is, and none if it is absent or null. Anything else is not taken for none.
pub(crate) fn integer(json: &Value) -> Result<Option<i64>, Error> {
    match json {
        Value::Null => Ok(None),
        json => (json.as_i64().map(Some)).ok_or(Malformed("an id that is not an integer")),
    }
}

/// The field id `json` is, and none if it is absent or null.
pub(crate) fn field_id(json: &Value) -> Result<Option<i32>, Error> {
    let id = integer(json)?.map(i32::try_from).transpose();
    id.map_err(|_| Malformed("a field id past 32 bits"))
}

/// The snapshot id `json` is. No snapshot is an absent id, a null, or, from older writers, -1.
pub(crate) fn snapshot_id(json: &Value) -> Result<Option<i64>, Error> {
    Ok(integer(json)?.filter(|&id| id != -1))
}

fn current_schema(json: &Value) -> Result<&Value, Error> {
    if !json["schemas"].is_array() {
        // Version 1 may hold its one schema alone.
        return Some(&json["schema"])
            .filter(|schema| schema.is_object())
            .ok_or(Malformed("no schema"));
    }
    let id = json["current-schema-id"]
        .as_i64()
        .ok_or(Malformed("no current schema"))?;
    schema(json, id)
}

/// The item of `json`'s list `list` whose `key` is `id`.
pub(crate) fn item<'a>(json: &'a Value, list: &str, key: &str, id: i64) -> Option<&'a Value> {
    let mut items = json[list].as_array()?.iter();
    items.find(|item| item[key].as_i64() == Some(id))
}

/// The schema `id`, the current one.
pub(crate) fn schema(json: &Value, id: i64) -> Result<&Value, Error> {
    item(json, "schemas", "schema-id", id)
        .ok_or(Malformed("the current schema is not among the schemas"))
}

/// The snapshot `id`, the current one, and its manifest list.
pub(crate) fn snapshot(json: &Value, id: i64) -> Result<(&Value, &str), Error> {
    let snapshot = item(json, "snapshots", "snapshot-id", id)
        .ok_or(Malformed("the current snapshot is not among the snapshots"))?;
    match (&snapshot["manifest-list"], &snapshot["manifests"]) {
        (Value::String(list), _) => Ok((snapshot, list)),
        // Version 1 may name the manifests in place of a list of them.
        (Value::Null, Value::Array(_)) => {
            Err(Unsupported("a snapshot without a manifest list".into()))
        }
        _ => Err(Malformed("a snapshot without a manifest list")),
    }
}

/// A schema's top-level columns, in order.
pub fn columns(schema: &Value) -> Result<Vec<Column>, Error> {
    let fields = schema["fields"]
        .as_array()
        .ok_or(Malformed("a schema without fields"))?;
    fields.iter().map(column).collect()
}

/// What `columns` take, beside the schema they are read from.
fn column_bytes(columns: &Vec<Column>) -> u64 {
    let texts = columns.iter().map(|column| {
        let default = column.initial_default.as_ref();
        column.name.len() as u64
            + default.map_or(0, |value| json_bytes(value.to_string().as_bytes()))
    });
    (columns.capacity() * size_of::<Column>()) as u64 + texts.sum::<u64>()
}

fn column(field: &Value) -> Result<Column, Error> {
    Ok(Column {
        id: field_id(&field["id"])?.ok_or(Malformed("a column without an id"))?,
        name: field["name"]
            .as_str()
            .ok_or(Malformed("a column without a name"))?
            .to_owned(),
        required: field["required"]
            .as_bool()
            .ok_or(Malformed("a column's `required` is not true or false"))?,
        column_type: column_type(&field["type"])?,
        initial_default: Some(&field["initial-default"])
            .filter(|value| !value.is_null())
            .cloned(),
    })
}

fn column_type(json: &Value) -> Result<ColumnType, Error> {
    let Some(name) = json.as_str() else {
        return match json.is_object() {
            true => Ok(ColumnType::Other),
            false => Err(Malformed("a column without a type")),
        };
    };
    Ok(match name {
        "boolean" => ColumnType::Boolean,
        "int" => ColumnType::Int,
        "long" => ColumnType::Long,
        "float" => ColumnType::Float,
        "double" => ColumnType::Double,
        "date" => ColumnType::Date,
        "time" => ColumnType::Time,
        "timestamp" => ColumnType::Timestamp,
        "timestamptz" => ColumnType::Timestamptz,
        "timestamp_ns" => ColumnType::TimestampNs,
        "timestamptz_ns" => ColumnType::TimestamptzNs,
        "string" => ColumnType::String,
        "uuid" => ColumnType::Uuid,
        "binary" => ColumnType::Binary,
        _ => sized_type(name)?,
    })
}

/// `decimal(P,S)`, `fixed[L]`, or a type this crate does not name.
fn sized_type(name: &str) -> Result<ColumnType, Error> {
    let within = |open: &str, close| name.strip_prefix(open)?.strip_suffix(close);
    if let Some(sizes) = within("decimal(", ')') {
        return ColumnType::decimal(sizes);
    }
    if let Some(length) = within("fixed[", ']') {
        let length = length.trim().parse();
        return Ok(ColumnType::Fixed(
            length.map_err(|_| Malformed("a fixed type's length"))?,
        ));
    }
    Ok(ColumnType::Other)
}

fn manifest_list(json: &Value) -> Result<Option<String>, Error> {
    snapshot_id(&json["current-snapshot-id"])?
        .map(|id| Ok(snapshot(json, id)?.1.to_owned()))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(json: Value) -> Result<Table, Error> {
        Table::parse(json.to_string().as_bytes(), &mut { Room::WHOLE })
    }

    #[test]
    fn a_table_reads_its_current_schema_and_snapshot() {
        let table = parse(json!({
            "format-version": 3,
            "current-schema-id": 1,
            "schemas": [
                {"schema-id": 0, "fields": []},
                {"schema-id": 1, "fields": [
                    {"id": 4, "name": "price", "required": true, "type": "decimal(9, 2)"},
                    {"id": 2, "name": "code", "required": false, "type": "fixed[16]",
                     "initial-default": "00"},
                    {"id": 7, "name": "tags", "required": false, "type": {"type": "list"}},
                    {"id": 9, "name": "any", "required": false, "type": "variant"},
                ]},
            ],
            // Beyond what a double holds exactly.
            "current-snapshot-id": 9_007_199_254_740_993_i64,
            "snapshots": [
                {"snapshot-id": 9_007_199_254_740_992_i64, "manifest-list": "old"},
                {"snapshot-id": 9_007_199_254_740_993_i64, "manifest-list": "new"},
            ],
        }))
        .unwrap();
        let columns = &table.columns;
        let types: Vec<_> = columns.iter().map(|c| (c.id, c.column_type)).collect();
        let price = ColumnType::Decimal {
            precision: 9,
            scale: 2,
        };
        assert_eq!(
            types,
            [
                (4, price),
                (2, ColumnType::Fixed(16)),
                (7, ColumnType::Other),
                (9, ColumnType::Other)
            ]
        );
        assert_eq!(columns[1].initial_default, Some(json!("00")));
        assert_eq!(table.manifest_list.as_deref(), Some("new"));
    }

    #[test]
    fn a_version_1_table_may_hold_one_schema_and_no_snapshot() {
        let table = |snapshot: Value| {
            parse(json!({
                "format-version": 1,
                "schema": {"fields": [{"id": 1, "name": "a", "required": true, "type": "int"}]},
                "current-snapshot-id": snapshot,
            }))
        };
        for none in [Value::Null, json!(-1)] {
            let table = table(none).unwrap();
            assert_eq!((table.columns.len(), table.manifest_list), (1, None));
        }
        assert!(matches!(table(json!(5)), Err(Malformed(_))));
    }

    /// Taken for absent, the first would make a table with rows an empty one, and the second a
    /// column that must have a value NULL.
    #[test]
    fn what_is_there_and_is_not_of_its_type_is_not_taken_for_absent() {
        let table = |snapshot: Value, required: Value| {
            let column = json!({"id": 1, "name": "a", "required": required, "type": "int"});
            parse(json!({
                "format-version": 1, "schema": {"fields": [column]}, "partition-spec": [],
                "current-snapshot-id": snapshot,
            }))
        };
        assert!(table(Value::Null, json!(true)).unwrap().columns[0].required);
        for snapshot in [
            json!("5"),
            json!(5.5),
            json!(1e30),
            json!(u64::MAX),
            json!([]),
        ] {
            let read = table(snapshot.clone(), json!(true));
            assert!(matches!(read, Err(Malformed(_))), "{snapshot}: {read:?}");
        }
        for required in [json!("true"), Value::Null] {
            let read = table(Value::Null, required);
            assert!(matches!(read, Err(Malformed(_))), "{read:?}");
        }
    }

    /// Version 1 may name a snapshot's manifests in it, which is not read; no version leaves both
    /// out.
    #[test]
    fn a_snapshot_without_a_manifest_list_is_refused_only_if_it_names_its_manifests() {
        let table = |manifests: Value| {
            parse(json!({
                "format-version": 1, "schema": {"fields": []}, "current-snapshot-id": 1,
                "snapshots": [{"snapshot-id": 1, "manifests": manifests}],
            }))
        };
        assert!(matches!(table(json!(["m"])), Err(Unsupported(_))));
        assert!(matches!(table(Value::Null), Err(Malformed(_))));
    }

    #[test]
    fn a_decimal_has_the_sizes_the_specification_allows() {
        let of = |name: &str| column_type(&json!(name));
        for (name, precision, scale) in [("decimal(1,0)", 1, 0), ("decimal(38, 38)", 38, 38)] {
            assert_eq!(of(name), Ok(ColumnType::Decimal { precision, scale }));
        }
        for name in [
            "decimal(0,0)",
            "decimal(39,2)",
            "decimal(5,6)",
            "decimal(9)",
        ] {
            assert!(matches!(of(name), Err(Malformed(_))), "{name}");
        }
    }

    /// A column a file leaves to its partition would be read as NULL.
    #[test]
    fn a_partition_spec_that_cannot_be_made_out_is_an_error() {
        let field = json!({"field-id": 1000, "source-id": 1, "transform": "identity"});
        let table = |spec: Value| {
            parse(json!({
                "format-version": 2, "schema": {"fields": []}, "partition-specs": [spec],
            }))
        };
        table(json!({"spec-id": 0, "fields": [field]})).unwrap();
        // A bucket's source bounds nothing, and version 3 may name several.
        let bucket = json!({"field-id": 1000, "source-ids": [1, 2], "transform": "bucket[4]"});
        table(json!({"spec-id": 0, "fields": [bucket]})).unwrap();
        let with = |key: &str, value: Value| {
            let mut field = field.clone();
            field[key] = value;
            json!({"spec-id": 0, "fields": [field]})
        };
        for spec in [
            json!({"fields": [field]}),
            json!({"spec-id": "0", "fields": [field]}),
            json!({"spec-id": 0}),
            with("source-id", Value::Null),
            with("source-id", json!("1")),
            with("field-id", json!("1000")),
            with("transform", Value::Null),
        ] {
            let read = table(spec.clone());
            assert!(matches!(read, Err(Malformed(_))), "{spec}: {read:?}");
        }
    }

    /// A corrupt file may still inflate, and to JSON: its trailer tells.
    #[test]
    fn a_gzipped_table_is_read_only_if_its_checksum_and_length_are_its_own() {
        // `{"format-version":4}`, as gzip writes it: 32 bytes, then the CRC-32 and the length.
        const FILE: [u8; 40] = [
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff, 0xab, 0x56, 0x4a, 0xcb,
            0x2f, 0xca, 0x4d, 0x2c, 0xd1, 0x2d, 0x4b, 0x2d, 0x2a, 0xce, 0xcc, 0xcf, 0x53, 0xb2,
            0x32, 0xa9, 0x05, 0x00, 0x5c, 0x96, 0x76, 0x5d, 0x14, 0x00, 0x00, 0x00,
        ];
        let parse = |file: &[u8]| Table::parse(file, &mut { Room::WHOLE });
        assert_eq!(parse(&FILE), Err(Unsupported("format version 4".into())));
        for (at, what) in [(32, "checksum"), (36, "length")] {
            let mut wrong = FILE;
            wrong[at] ^= 1;
            let corrupt = Malformed("a gzipped file does not inflate to what was gzipped");
            assert_eq!(parse(&wrong), Err(corrupt), "a wrong {what}");
        }
        for end in 32..40 {
            let cut = Malformed("a gzipped file is cut short");
            assert_eq!(parse(&FILE[..end]), Err(cut), "cut at {end}");
        }
    }

    #[test]
    fn a_later_version_is_refused() {
        assert!(matches!(
            parse(json!({"format-version": 4})),
            Err(Unsupported(_))
        ));
        assert!(matches!(
            Table::parse(b"{", &mut { Room::WHOLE }),
            Err(Malformed(_))
        ));
    }
}
