use super::*;
use serde_json::json;
use wcol_iceberg::ColumnType;

fn protocol() -> Json {
    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
}

/// A metadata action of the columns `names`, all longs.
fn metadata(names: &[&str]) -> Json {
    let fields: Vec<_> = (names.iter())
        .map(|name| json!({"name": name, "type": "long", "nullable": true, "metadata": {}}))
        .collect();
    json!({"metaData": {
        "id": "t", "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
        "partitionColumns": [], "configuration": {},
    }})
}

/// `metadata` with `value` as its `field`.
fn with(mut metadata: Json, field: &str, value: Json) -> Json {
    metadata["metaData"][field] = value;
    metadata
}

/// The table of commits from 0, each of these actions.
fn read(commits: &[&[Json]]) -> Result<Table, Error> {
    let commits: Vec<String> = (commits.iter())
        .map(|actions| actions.iter().map(|action| format!("{action}\n")).collect())
        .collect();
    let commits: Vec<Commit<'_>> = (0..)
        .zip(&commits)
        .map(|(version, text)| Commit {
            version,
            bytes: text.as_bytes(),
        })
        .collect();
    Table::read(&commits, &mut { Room::WHOLE })
}

#[test]
fn the_newest_protocol_and_metadata_are_the_tables() {
    let table = read(&[
        &[protocol(), metadata(&["a"])],
        &[json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}})],
        &[metadata(&["a", "b"]), json!({"add": {"path": "p"}})],
        &[json!({"commitInfo": {}})],
    ])
    .unwrap();
    let names: Vec<_> = table.columns.iter().map(|column| &column.name).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(table.columns[1].column_type, ColumnType::Long);
    assert_eq!(
        (table.found_by, table.deletion_vectors),
        (FoundBy::Name, false)
    );
}

#[test]
fn a_log_without_either_or_with_two_in_one_commit_is_malformed() {
    for commits in [
        &[][..],
        &[&[][..]],
        &[&[protocol()]],
        &[&[metadata(&["a"])]],
        &[&[protocol(), protocol(), metadata(&["a"])]],
        &[&[protocol(), metadata(&["a"]), metadata(&["b"])]],
    ] {
        let read = read(commits);
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{commits:?}: {read:?}"
        );
    }
}

#[test]
fn a_feature_that_is_not_known_refuses_the_table_naming_where_it_is_asked_for() {
    let asks = |features: &[&str]| {
        json!({"protocol": {
            "minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": features,
            "writerFeatures": features,
        }})
    };
    let of = |features: &[&str]| read(&[&[protocol(), metadata(&["a"])], &[asks(features)]]);
    assert!(of(&["deletionVectors"]).unwrap().deletion_vectors);
    for feature in ["typeWidening", "catalogManaged", "somethingNew"] {
        let why = format!("unsupported Delta table: the actions of version 1, line 1: the table feature {feature}");
        let refused = of(&["deletionVectors", feature]).unwrap_err();
        assert_eq!(refused.to_string(), why);
    }
}

#[test]
fn a_column_mapping_says_how_columns_are_found() {
    let field = json!({"name": "now", "type": "long", "nullable": true, "metadata": {
        "delta.columnMapping.id": 4, "delta.columnMapping.physicalName": "col-1",
    }});
    let schema = json!({"type": "struct", "fields": [field]}).to_string();
    let of = |reader: u64, mode: Json| {
        let protocol = json!({"protocol": {"minReaderVersion": reader}});
        let metadata = with(metadata(&[]), "schemaString", json!(schema));
        let configuration = json!({"delta.columnMapping.mode": mode});
        read(&[&[protocol, with(metadata, "configuration", configuration)]])
    };
    for (mode, found_by, id, physical) in [
        ("none", FoundBy::Name, 1, "now"),
        ("name", FoundBy::Name, 4, "col-1"),
        ("id", FoundBy::Id, 4, "col-1"),
    ] {
        let table = of(2, json!(mode)).unwrap();
        assert_eq!(
            (table.found_by, table.columns[0].id),
            (found_by, id),
            "{mode}"
        );
        assert_eq!(table.physical, [physical], "{mode}");
    }
    assert!(matches!(of(2, json!("new")), Err(Error::Unsupported(_))));
    assert!(matches!(of(2, json!(1)), Err(Error::Malformed(_))));
    // Read by its columns' own names, its files would seem to lack them all.
    assert!(matches!(of(1, json!("name")), Err(Error::Malformed(_))));
}

#[test]
fn metadata_that_does_not_say_what_the_table_is_is_an_error() {
    let of = |field: &str, value: Json| {
        read(&[&[protocol(), with(metadata(&["a", "b"]), field, value)]])
    };
    let table = of("partitionColumns", json!(["b"])).unwrap();
    assert_eq!(table.partitions, [1]);
    let orc = of("format", json!({"provider": "orc"}));
    assert!(matches!(orc, Err(Error::Unsupported(_))), "{orc:?}");
    for (field, value) in [
        ("format", Json::Null),
        ("schemaString", Json::Null),
        ("schemaString", json!("{")),
        ("schemaString", json!({"type": "struct", "fields": []})),
        ("partitionColumns", Json::Null),
        ("partitionColumns", json!(["c"])),
        ("partitionColumns", json!([1])),
    ] {
        let read = of(field, value.clone());
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "{field} {value}: {read:?}"
        );
    }
}
