use super::*;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::ErrorClass;
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_iceberg::append::FormatVersion;
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

fn target(fields: Value) -> AppendTarget {
    AppendTarget(Target {
        format_version: FormatVersion::V2,
        uuid: "u".into(),
        location: "s3://b/t".into(),
        data_path: "s3://b/t/data".into(),
        metadata_path: "s3://b/t/metadata".into(),
        schema_id: 0,
        spec_id: 0,
        sort_order_id: 0,
        schema: json!({"type": "struct", "schema-id": 0, "fields": fields}),
    })
}

fn field(id: i32, name: &str, required: bool, of: &str) -> Value {
    json!({"id": id, "name": name, "required": required, "type": of})
}

fn column(name: &str, physical: PhysicalType, logical: Logical) -> ExportColumn {
    ExportColumn {
        name: name.into(),
        optional: true,
        physical,
        type_length: 0,
        logical,
        field_id: None,
    }
}

fn checked(fields: Value, mut file: Vec<ExportColumn>) -> WcolResult<Vec<ExportColumn>> {
    let target = target(fields);
    target.check(&target.0.columns().map_err(classed)?, &mut file)?;
    Ok(file)
}

#[test]
fn the_result_takes_the_tables_ids_and_requiredness_by_name() {
    let fields = json!([
        field(7, "id", true, "long"),
        field(9, "name", false, "string"),
        field(11, "price", false, "decimal(9,2)"),
    ]);
    // In another order, and without the optional decimal.
    let file = vec![
        column("name", PhysicalType::ByteArray, Logical::String),
        column("id", PhysicalType::Int64, Logical::None),
    ];
    let written = checked(fields, file).unwrap();
    let ids: Vec<_> = written.iter().map(|c| (c.field_id, c.optional)).collect();
    assert_eq!(ids, [(Some(9), true), (Some(7), false)]);
}

#[test]
fn a_result_the_table_cannot_take_is_refused() {
    let zoned = Logical::Timestamp {
        unit: TimeUnit::Micros,
        utc: true,
    };
    let millis = Logical::Timestamp {
        unit: TimeUnit::Millis,
        utc: false,
    };
    let unsigned = Logical::Integer {
        bits: 64,
        signed: false,
    };
    let cases = [
        (
            "long",
            PhysicalType::Int32,
            Logical::None,
            "is long in the table",
        ),
        (
            "int",
            PhysicalType::Int64,
            Logical::None,
            "is int in the table",
        ),
        ("long", PhysicalType::Int64, unsigned, "converts nothing"),
        (
            "double",
            PhysicalType::Float,
            Logical::None,
            "converts nothing",
        ),
        ("timestamp", PhysicalType::Int64, zoned, "converts nothing"),
        ("timestamp", PhysicalType::Int64, millis, "converts nothing"),
        (
            "date",
            PhysicalType::Int32,
            Logical::None,
            "converts nothing",
        ),
        (
            "string",
            PhysicalType::Int64,
            Logical::None,
            "converts nothing",
        ),
        (
            "decimal(9,2)",
            PhysicalType::Int64,
            Logical::None,
            "cannot write",
        ),
        (
            "uuid",
            PhysicalType::ByteArray,
            Logical::None,
            "cannot write",
        ),
        (
            "binary",
            PhysicalType::ByteArray,
            Logical::None,
            "cannot write",
        ),
        (
            "fixed[4]",
            PhysicalType::ByteArray,
            Logical::None,
            "cannot write",
        ),
        ("time", PhysicalType::Int64, Logical::None, "cannot write"),
    ];
    for (of, physical, logical, why) in cases {
        let file = vec![column("c", physical, logical)];
        let error = checked(json!([field(1, "c", false, of)]), file).unwrap_err();
        assert!(error.to_string().contains(why), "{of}: {error}");
        assert_eq!(error.class(), ErrorClass::Refused);
    }
    let long = || column("c", PhysicalType::Int64, Logical::None);
    let table = |more: Value| json!([field(1, "c", false, "long"), more]);
    let with_default = |key: &str| {
        let mut column = field(2, "d", false, "long");
        column[key] = 1.into();
        table(column)
    };
    for (fields, file, why) in [
        (
            table(field(2, "d", true, "long")),
            vec![long()],
            "requires column d",
        ),
        (
            with_default("write-default"),
            vec![long()],
            "column d has a default",
        ),
        (
            with_default("initial-default"),
            vec![long()],
            "column d has a default",
        ),
        (
            table(field(2, "d", false, "long")),
            vec![long(), long()],
            "two columns",
        ),
        (
            table(field(2, "d", false, "long")),
            vec![column("C", PhysicalType::Int64, Logical::None)],
            "no column C",
        ),
    ] {
        let error = checked(fields, file).unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    }
}

/// A file as the export writes it, and what its manifest says of it.
#[test]
fn a_files_counts_and_bounds_come_from_its_footer() {
    let sink = |name: &str, physical, optional, field_id| ParquetSinkColumn {
        name: name.into(),
        optional,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: Some(field_id),
    };
    let schema = vec![
        sink("id", PhysicalType::Int64, false, 7),
        sink("n", PhysicalType::Int32, true, 9),
    ];
    let config = ParquetEncodeConfig {
        max_row_group_rows: 2,
        ..ParquetEncodeConfig::default()
    };
    let mut encode = ParquetEncode::open_typed(schema, config).unwrap();
    let mut columns = vec![OwnedColumn::i64(0, vec![5, -3, 8, 2, 4], vec![1; 5])];
    // A row group all NULL has no range, and takes nothing from the others'.
    columns.push(OwnedColumn::i64(
        1,
        vec![10, 20, 0, 0, 30],
        vec![1, 1, 0, 0, 1],
    ));
    let batch = OwnedWcolBatch::of_columns(columns).unwrap();
    encode.push_rows(&batch).unwrap();
    encode.finish_file().unwrap();
    let mut bytes = Vec::new();
    encode.take_output(&mut bytes);
    let footer_length = u32::from_le_bytes(bytes[bytes.len() - 8..][..4].try_into().unwrap());
    let footer = &bytes[bytes.len() - 8 - footer_length as usize..bytes.len() - 8];
    let fields = json!([field(7, "id", true, "long"), field(9, "n", false, "int")]);
    let columns = target(fields).0.columns().unwrap();
    let file = new_file("s3://b/f".into(), bytes.len() as u64, footer, &columns).unwrap();
    assert_eq!(file.records, 5);
    assert_eq!(file.split_offsets.len(), 3);
    assert_eq!(file.split_offsets[0], 4);
    let said: Vec<_> = (file.columns.iter())
        .map(|c| (c.field_id, c.nulls, c.bounds.clone()))
        .collect();
    let long = |v: i64| v.to_le_bytes().to_vec();
    let int = |v: i32| v.to_le_bytes().to_vec();
    assert_eq!(
        said,
        [
            (7, Some(0), Some((long(-3), long(8)))),
            (9, Some(2), Some((int(10), int(30)))),
        ]
    );
}

#[test]
fn a_string_column_refuses_bytes_that_are_not_text() {
    let schema = vec![ParquetSinkColumn {
        name: "s".into(),
        optional: false,
        physical: PhysicalType::ByteArray,
        type_length: 0,
        logical: Logical::String,
        field_id: Some(1),
    }];
    let mut encode = ParquetEncode::open_typed(schema, ParquetEncodeConfig::default()).unwrap();
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(0, vec![0, 1], vec![0xff], vec![1])])
            .unwrap();
    let error = encode.push_rows(&batch).unwrap_err();
    assert!(error.as_str().contains("not UTF-8"), "{error}");
}
