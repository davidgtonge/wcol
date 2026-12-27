use super::*;
use crate::{manifests, Table, TableFiles};
use serde_json::json;

fn metadata(format_version: u8) -> Json {
    json!({
        "format-version": format_version,
        "table-uuid": "u-1",
        "location": "s3://lake/db/t/",
        "last-sequence-number": 0,
        "last-updated-ms": 5,
        "next-row-id": 0,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
    })
}

fn loaded(metadata: &Json) -> Loaded {
    let answer = json!({"metadata-location": "s3://lake/m.json", "metadata": metadata});
    Loaded::parse(answer.to_string().as_bytes(), &mut Room::WHOLE.clone()).unwrap()
}

fn file(name: &str, records: u64) -> NewFile {
    NewFile {
        path: format!("s3://lake/db/t/data/{name}"),
        length: 100 + records,
        records,
        columns: vec![FileColumn {
            field_id: 1,
            size: 40,
            nulls: Some(0),
            bounds: Some((3i64.to_le_bytes().into(), 9i64.to_le_bytes().into())),
        }],
        split_offsets: vec![4],
    }
}

/// Commit `files` on `metadata` as a catalog would, and the manifest list it names.
fn append(
    metadata: &mut Json,
    id: i64,
    files: &[NewFile],
    base: Option<&[u8]>,
) -> (Vec<u8>, Vec<u8>, Json) {
    let loaded = loaded(metadata);
    let (target, head) = (loaded.target().unwrap(), loaded.head().unwrap());
    let manifest = manifest(&target, id, files).unwrap();
    let added = Added {
        path: format!("s3://lake/db/t/metadata/m{id}.avro"),
        length: manifest.len() as u64,
        files: files.len() as u64,
        records: files.iter().map(|file| file.records).sum(),
        bytes: files.iter().map(|file| file.length).sum(),
    };
    let list = manifest_list(&target, &head, id, &added, base, Room::WHOLE).unwrap();
    let request: Json = serde_json::from_str(&commit_request(
        &target,
        &head,
        &added,
        &Snapshot {
            id,
            manifest_list: "s3://lake/list.avro",
            row_ids: list.row_ids,
            now_ms: 1,
            summary: &[("wcol.job-id", "j")],
        },
    ))
    .unwrap();
    let snapshot = request["updates"][0]["snapshot"].clone();
    metadata["last-sequence-number"] = snapshot["sequence-number"].clone();
    metadata["current-snapshot-id"] = id.into();
    if let Some(first) = snapshot["first-row-id"].as_i64() {
        metadata["next-row-id"] = (first + snapshot["added-rows"].as_i64().unwrap()).into();
    }
    metadata["snapshots"].as_array_mut().unwrap().push(snapshot);
    (manifest, list.file, request)
}

#[test]
fn a_second_append_keeps_the_first_and_counts_on_from_it() {
    for format_version in [2, 3] {
        let mut table = metadata(format_version);
        // Beyond what a double holds exactly.
        let (first, second) = (9_007_199_254_740_993, 2);
        let (manifest_1, list_1, request) = append(&mut table, first, &[file("a", 10)], None);
        assert_eq!(
            request["requirements"][1],
            json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null})
        );
        let (manifest_2, list_2, request) =
            append(&mut table, second, &[file("b", 5)], Some(&list_1));
        assert_eq!(request["requirements"][1]["snapshot-id"], first);
        assert_eq!(
            request["requirements"][0],
            json!({"type": "assert-table-uuid", "uuid": "u-1"})
        );
        let snapshot = &request["updates"][0]["snapshot"];
        assert_eq!(snapshot["parent-snapshot-id"], first);
        assert_eq!(snapshot["sequence-number"], 2);
        assert_eq!(snapshot["timestamp-ms"], 5, "not before the last update");
        let summary = &snapshot["summary"];
        assert_eq!(
            (&summary["total-records"], &summary["total-data-files"]),
            (&json!("15"), &json!("2"))
        );
        assert_eq!(summary["wcol.job-id"], "j");
        if format_version == 3 {
            assert_eq!(
                (&snapshot["first-row-id"], &snapshot["added-rows"]),
                (&json!(10), &json!(5))
            );
        } else {
            assert!(snapshot.get("first-row-id").is_none());
        }

        // Read back with this crate's own reader.
        let room = &mut Room::WHOLE.clone();
        let read = Table::parse(table.to_string().as_bytes(), room).unwrap();
        let named = manifests(&read, &list_2, &[], room).unwrap();
        let mut files = TableFiles::default();
        for (of, bytes) in named.iter().zip([&manifest_2, &manifest_1]) {
            assert_eq!(of.length, bytes.len() as u64);
            files.read(&read, of, bytes, &[], room).unwrap();
        }
        let read: Vec<_> = files
            .data
            .iter()
            .map(|f| (f.path.as_str(), f.sequence_number))
            .collect();
        assert_eq!(
            read,
            [("s3://lake/db/t/data/b", 2), ("s3://lake/db/t/data/a", 1)]
        );
    }
}

/// The coordinator compares it as text, to tell if the table moved on between two tries.
#[test]
fn a_heads_state_is_its_parent_its_sequence_number_and_its_next_row_id() {
    let mut table = metadata(3);
    let head = loaded(&table).head().unwrap();
    assert_eq!(
        (head.state().as_str(), head.manifest_list()),
        ("None 1 0", None)
    );
    append(&mut table, 7, &[file("a", 10)], None);
    let head = loaded(&table).head().unwrap();
    assert_eq!(head.state(), "Some(7) 2 10");
    assert_eq!(head.manifest_list(), Some("s3://lake/list.avro"));
}

#[test]
fn tables_an_append_does_not_keep_are_refused() {
    let refused = |change: fn(&mut Json), why: &str| {
        let mut table = metadata(2);
        change(&mut table);
        let error = loaded(&table).target().unwrap_err().to_string();
        assert!(error.contains(why), "{error}");
    };
    refused(|t| t["format-version"] = 1.into(), "not 1");
    refused(|t| t["format-version"] = 4.into(), "not 4");
    refused(
        |t| t["partition-specs"][0]["fields"] = json!([{"name": "day"}]),
        "partitioned",
    );
    refused(
        |t| t["sort-orders"][0]["fields"] = json!([{"source-id": 1}]),
        "sort order",
    );
    refused(
        |t| t["properties"]["encryption.key-id"] = "k".into(),
        "encrypted",
    );
}

/// An append would otherwise build on another snapshot than the branch's, or on none.
#[test]
fn a_head_that_cannot_be_made_out_is_an_error() {
    let mut table = metadata(2);
    append(&mut table, 7, &[file("a", 10)], None);
    table["refs"] = json!({"main": {"type": "branch", "snapshot-id": 7}});
    assert_eq!(loaded(&table).head().unwrap().parent_id(), Some(7));
    let malformed = |change: fn(&mut Json)| {
        let mut table = table.clone();
        change(&mut table);
        let head = loaded(&table).head();
        assert!(matches!(head, Err(Malformed(_))), "{head:?}");
    };
    malformed(|t| t["refs"]["main"]["snapshot-id"] = "7".into());
    malformed(|t| {
        t["refs"] = Json::Null;
        t["current-snapshot-id"] = "7".into();
    });
    malformed(|t| t["last-sequence-number"] = i64::MAX.into());
    malformed(|t| {
        t["format-version"] = 3.into();
        t["next-row-id"] = (-1).into();
    });
}

/// The list is written again, and what was dropped of it would be gone from the table.
#[test]
fn a_list_with_a_field_of_another_type_is_not_written_again_without_it() {
    let mut table = metadata(2);
    let (_, mut list, _) = append(&mut table, 1, &[file("a", 10)], None);
    let at = |text: &[u8]| list.windows(text.len()).position(|part| part == text);
    // The schema, up to the length of the key after it.
    let schema = at(b"{").unwrap()..at(b"avro.codec").unwrap() - 1;
    let mut json: Json = serde_json::from_slice(&list[schema.clone()]).unwrap();
    let mut fields = json["fields"].as_array_mut().unwrap().iter_mut();
    let partitions = fields.find(|field| field["name"] == "partitions").unwrap();
    // Its value, a list of none, is then the number 0.
    partitions["type"] = json!(["null", "long"]);
    let text = format!(
        "{json:<width$}",
        json = json.to_string(),
        width = schema.len()
    );
    list[schema].copy_from_slice(text.as_bytes());
    let loaded = loaded(&table);
    let (target, head) = (loaded.target().unwrap(), loaded.head().unwrap());
    let again = manifest_list(
        &target,
        &head,
        2,
        &Added::default(),
        Some(&list),
        Room::WHOLE,
    );
    assert!(matches!(again.map(|_| ()), Err(Malformed(_))));
}

#[test]
fn metadata_past_a_tables_memory_is_refused() {
    // An empty list of a few bytes stands for one of room for 4 values.
    let lists = vec!["[]"; 400_000].join(",");
    let answer = format!(r#"{{"metadata": {{"snapshots": [{lists}]}}}}"#);
    let error = Loaded::parse(answer.as_bytes(), &mut Room::WHOLE.clone()).unwrap_err();
    assert!(error.to_string().contains("40 MiB of memory"), "{error}");

    let mut table = metadata(2);
    let (_, list, _) = append(&mut table, 1, &[file("a", 10)], None);
    let (loaded, added) = (loaded(&table), Added::default());
    let (target, head) = (loaded.target().unwrap(), loaded.head().unwrap());
    let within = |room| manifest_list(&target, &head, 2, &added, Some(&list), room).map(|_| ());
    assert_eq!(within(Room::WHOLE), Ok(()));
    let error = within(Room::WHOLE.less(Room::MAX_BYTES - 64).unwrap()).unwrap_err();
    assert!(error.to_string().contains("40 MiB of memory"), "{error}");
}

#[test]
fn a_target_is_read_back_and_its_folders_follow_its_properties() {
    let mut table = metadata(2);
    let target = loaded(&table).target().unwrap();
    assert_eq!(target.data_path, "s3://lake/db/t/data");
    assert_eq!(Target::parse(&target.to_json()).unwrap(), target);
    table["properties"]["write.data.path"] = "s3://lake/elsewhere/".into();
    let target = loaded(&table).target().unwrap();
    assert_eq!(target.data_path, "s3://lake/elsewhere");
}
