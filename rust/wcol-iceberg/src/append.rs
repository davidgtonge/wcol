//! Appending data files to a table of format version 2 or 3 that has no partitions and no sort
//! order. From a catalog's answer for the table ([`Loaded`]) come what the files must be
//! ([`Target`]) and what the commit builds on ([`Head`]); from the files, their manifest
//! ([`manifest`]); and on a head, the manifest list ([`manifest_list`]) and the update-table
//! request that asserts it ([`commit_request`]). The host does the I/O.

use serde_json::{json, Map, Value as Json};

use crate::avro::{for_each_record, Record as Read, Value};
use crate::avro_write::{container, Record};
use crate::room::{json_bytes, Room};
use crate::table::{columns, Column};
use crate::Error::{self, Malformed, Unsupported};

/// A table as an append writes to it. A commit holds only while the table is still this.
#[derive(Clone, Debug, PartialEq)]
pub struct Target {
    pub format_version: u8,
    pub uuid: String,
    pub location: String,
    /// Where new data files and metadata files go.
    pub data_path: String,
    pub metadata_path: String,
    pub schema_id: i64,
    pub spec_id: i64,
    pub sort_order_id: i64,
    /// The current schema, as the metadata holds it.
    pub schema: Json,
}

/// What a new snapshot of the main branch builds on.
#[derive(Clone, Debug, PartialEq)]
pub struct Head {
    /// The main branch's snapshot, and its manifest list: none of an empty table.
    pub parent: Option<i64>,
    pub manifest_list: Option<String>,
    sequence_number: i64,
    updated_ms: i64,
    next_row_id: i64,
    /// The parent's summary.
    summary: Map<String, Json>,
    /// The main branch's ref, whose retention settings a commit keeps.
    main: Map<String, Json>,
}

/// A catalog's answer for a table.
#[derive(Clone, Debug)]
pub struct Loaded(Json);

impl Loaded {
    /// The answer to a REST catalog's load-table request, kept in `room`.
    pub fn parse(response: &[u8], room: &mut Room) -> Result<Self, Error> {
        *room = room.less(json_bytes(response))?;
        let mut answer: Json = serde_json::from_slice(response)
            .map_err(|_| Malformed("the catalog's answer is not JSON"))?;
        match answer.get_mut("metadata").map(Json::take) {
            Some(metadata @ Json::Object(_)) => Ok(Self(metadata)),
            _ => Err(Malformed("the catalog's answer has no table metadata")),
        }
    }

    /// Whether the table has the snapshot `id`, on any branch.
    pub fn has_snapshot(&self, id: i64) -> bool {
        self.snapshot(id).is_some()
    }

    fn snapshot(&self, id: i64) -> Option<&Json> {
        let snapshots = self.0["snapshots"].as_array()?;
        snapshots
            .iter()
            .find(|one| one["snapshot-id"].as_i64() == Some(id))
    }

    fn number(&self, key: &str) -> Result<i64, Error> {
        let number = self.0[key].as_i64();
        number.ok_or(Malformed("table metadata lacks a number it must have"))
    }

    fn text(&self, key: &str) -> Result<&str, Error> {
        let text = self.0[key].as_str().filter(|text| !text.is_empty());
        text.ok_or(Malformed("table metadata lacks a name it must have"))
    }

    /// The table, if an append can write to it.
    pub fn target(&self) -> Result<Target, Error> {
        let format_version = match self.number("format-version")? {
            2 => 2,
            3 => 3,
            version => {
                return Err(Unsupported(format!(
                    "WCOL appends to tables of format version 2 or 3, not {version}"
                )))
            }
        };
        let properties = &self.0["properties"];
        let encrypted = self.0["encryption-keys"]
            .as_array()
            .is_some_and(|keys| !keys.is_empty());
        if encrypted || !properties["encryption.key-id"].is_null() {
            return Err(Unsupported(
                "WCOL does not append to encrypted tables".into(),
            ));
        }
        let spec_id = self.number("default-spec-id")?;
        if !self.has_no_fields("partition-specs", "spec-id", spec_id)? {
            return Err(Unsupported(
                "WCOL does not append to a partitioned table".into(),
            ));
        }
        let sort_order_id = self.number("default-sort-order-id")?;
        if !self.has_no_fields("sort-orders", "order-id", sort_order_id)? {
            return Err(Unsupported(
                "WCOL does not append to a table with a sort order, as it would not sort by it"
                    .into(),
            ));
        }
        if self.0["refs"]["main"]["type"]
            .as_str()
            .is_some_and(|kind| kind != "branch")
        {
            return Err(Malformed("the ref main is not a branch"));
        }
        let schema_id = self.number("current-schema-id")?;
        let schema = self.0["schemas"]
            .as_array()
            .and_then(|all| {
                all.iter()
                    .find(|one| one["schema-id"].as_i64() == Some(schema_id))
            })
            .ok_or(Malformed("the current schema is not among the schemas"))?;
        columns(schema)?;
        let location = self.text("location")?.trim_end_matches('/');
        let folder = |property: &str, name: &str| match properties[property].as_str() {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{location}/{name}"),
        };
        Ok(Target {
            format_version,
            uuid: self.text("table-uuid")?.to_owned(),
            location: location.to_owned(),
            data_path: folder("write.data.path", "data"),
            metadata_path: folder("write.metadata.path", "metadata"),
            schema_id,
            spec_id,
            sort_order_id,
            schema: schema.clone(),
        })
    }

    /// Whether the entry of `list` whose `key` is `id` has no fields: no partitions, or no sort.
    fn has_no_fields(&self, list: &str, key: &str, id: i64) -> Result<bool, Error> {
        let entry = self.0[list]
            .as_array()
            .and_then(|all| all.iter().find(|one| one[key].as_i64() == Some(id)))
            .ok_or(Malformed("a default that the table does not list"))?;
        let fields = entry["fields"].as_array();
        Ok(fields.ok_or(Malformed("a list without fields"))?.is_empty())
    }

    /// What a snapshot added now builds on.
    pub fn head(&self) -> Result<Head, Error> {
        let main = &self.0["refs"]["main"];
        let current = main["snapshot-id"]
            .as_i64()
            .or_else(|| self.0["current-snapshot-id"].as_i64())
            .filter(|&id| id != -1);
        let (manifest_list, summary) = match current {
            None => (None, Map::new()),
            Some(id) => {
                let snapshot = self
                    .snapshot(id)
                    .ok_or(Malformed("the current snapshot is not among the snapshots"))?;
                let list = snapshot["manifest-list"]
                    .as_str()
                    .ok_or_else(|| Unsupported("a snapshot without a manifest list".to_owned()))?;
                let summary = snapshot["summary"].as_object().cloned();
                (Some(list.to_owned()), summary.unwrap_or_default())
            }
        };
        let v3 = self.number("format-version")? >= 3;
        Ok(Head {
            parent: current,
            manifest_list,
            sequence_number: self.number("last-sequence-number")?,
            updated_ms: self.number("last-updated-ms")?,
            next_row_id: if v3 { self.number("next-row-id")? } else { 0 },
            summary,
            main: main.as_object().cloned().unwrap_or_default(),
        })
    }
}

impl Head {
    /// What a commit takes from the table: another commit, on any branch, changes it.
    pub fn state(&self) -> String {
        format!(
            "{:?} {} {}",
            self.parent, self.sequence_number, self.next_row_id
        )
    }
}

impl Target {
    /// Its columns.
    pub fn columns(&self) -> Result<Vec<Column>, Error> {
        columns(&self.schema)
    }

    /// As text, for [`Target::parse`].
    pub fn to_json(&self) -> Json {
        json!({
            "format-version": self.format_version,
            "table-uuid": self.uuid,
            "location": self.location,
            "data-path": self.data_path,
            "metadata-path": self.metadata_path,
            "schema-id": self.schema_id,
            "spec-id": self.spec_id,
            "sort-order-id": self.sort_order_id,
            "schema": self.schema,
        })
    }

    /// The target [`Target::to_json`] gave.
    pub fn parse(json: &Json) -> Result<Self, Error> {
        const NOT_OURS: Error = Malformed("an append's table is not its planner's");
        let text = |key: &str| json[key].as_str().map(str::to_owned).ok_or(NOT_OURS);
        let number = |key: &str| json[key].as_i64().ok_or(NOT_OURS);
        Ok(Self {
            format_version: u8::try_from(number("format-version")?).map_err(|_| NOT_OURS)?,
            uuid: text("table-uuid")?,
            location: text("location")?,
            data_path: text("data-path")?,
            metadata_path: text("metadata-path")?,
            schema_id: number("schema-id")?,
            spec_id: number("spec-id")?,
            sort_order_id: number("sort-order-id")?,
            schema: json["schema"].clone(),
        })
    }
}

/// A data file to add, and what its footer says of its columns.
#[derive(Clone, Debug, PartialEq)]
pub struct NewFile {
    pub path: String,
    pub length: u64,
    pub records: u64,
    pub columns: Vec<FileColumn>,
    /// Where each row group starts.
    pub split_offsets: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FileColumn {
    pub field_id: i32,
    /// Bytes of its chunks.
    pub size: u64,
    /// Where the footer says.
    pub nulls: Option<u64>,
    /// The least and greatest value, serialized as Iceberg serializes a single value.
    pub bounds: Option<(Vec<u8>, Vec<u8>)>,
}

/// The manifest an append writes, as the manifest list names it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Added {
    pub path: String,
    pub length: u64,
    pub files: u64,
    pub records: u64,
    /// Of its data files.
    pub bytes: u64,
}

fn optional(id: i32, name: &str, of: Json) -> Json {
    json!({"name": name, "type": ["null", of], "default": null, "field-id": id})
}

fn required(id: i32, name: &str, of: Json) -> Json {
    json!({"name": name, "type": of, "field-id": id})
}

/// An optional map from a column's id to `value`, as Avro holds it: an array of pairs.
fn map(id: i32, name: &str, [key, value]: [i32; 2], of: &str) -> Json {
    let pair = json!({"type": "record", "name": format!("k{key}_v{value}"), "fields": [
        required(key, "key", json!("int")),
        required(value, "value", json!(of)),
    ]});
    optional(
        id,
        name,
        json!({"type": "array", "logicalType": "map", "items": pair}),
    )
}

fn entry_schema(format_version: u8) -> String {
    let mut data_file = vec![
        required(134, "content", json!("int")),
        required(100, "file_path", json!("string")),
        required(101, "file_format", json!("string")),
        required(
            102,
            "partition",
            json!({"type": "record", "name": "r102", "fields": []}),
        ),
        required(103, "record_count", json!("long")),
        required(104, "file_size_in_bytes", json!("long")),
        map(108, "column_sizes", [117, 118], "long"),
        map(109, "value_counts", [119, 120], "long"),
        map(110, "null_value_counts", [121, 122], "long"),
        map(125, "lower_bounds", [126, 127], "bytes"),
        map(128, "upper_bounds", [129, 130], "bytes"),
        optional(
            132,
            "split_offsets",
            json!({"type": "array", "items": "long", "element-id": 133}),
        ),
        optional(140, "sort_order_id", json!("int")),
    ];
    if format_version >= 3 {
        data_file.push(optional(142, "first_row_id", json!("long")));
    }
    json!({"type": "record", "name": "manifest_entry", "fields": [
        required(0, "status", json!("int")),
        optional(1, "snapshot_id", json!("long")),
        optional(3, "sequence_number", json!("long")),
        optional(4, "file_sequence_number", json!("long")),
        required(2, "data_file", json!({"type": "record", "name": "r2", "fields": data_file})),
    ]})
    .to_string()
}

/// The sync marker of a file of snapshot `id`: readers only need it not to occur in a block by
/// chance.
fn sync_marker(id: i64) -> [u8; 16] {
    let mut sync = *b"wcol-sync-marker";
    sync.iter_mut()
        .zip(id.to_le_bytes().iter().cycle())
        .for_each(|(byte, of)| *byte ^= of);
    sync
}

fn long(value: u64) -> Result<i64, Error> {
    i64::try_from(value).map_err(|_| Malformed("a count past 63 bits"))
}

/// The manifest of `files`, added by snapshot `snapshot_id`. Their sequence numbers are the
/// commit's, which readers give them from the manifest list, so the manifest holds for a
/// commit on any head.
pub fn manifest(target: &Target, snapshot_id: i64, files: &[NewFile]) -> Result<Vec<u8>, Error> {
    let mut records = Record::default();
    for file in files {
        let (records_of, length) = (long(file.records)?, long(file.length)?);
        records.long(1); // ADDED
        records.optional(Some(snapshot_id), Record::long);
        records.optional(None, Record::long);
        records.optional(None, Record::long);
        records.long(0); // DATA
        records.bytes(file.path.as_bytes());
        records.bytes(b"PARQUET");
        records.long(records_of);
        records.long(length);
        let counts = |records: &mut Record, of: Vec<(i32, i64)>| {
            records.optional(Some(of), |records, of| {
                records.array(&of, |records, &(id, count)| {
                    records.long(id.into());
                    records.long(count);
                });
            });
        };
        let mut sizes = Vec::new();
        for column in &file.columns {
            sizes.push((column.field_id, long(column.size)?));
        }
        counts(&mut records, sizes);
        // Top-level columns: a value, null or not, for each row.
        let values = file.columns.iter().map(|c| (c.field_id, records_of));
        counts(&mut records, values.collect());
        let mut nulls = Vec::new();
        for column in &file.columns {
            if let Some(count) = column.nulls {
                nulls.push((column.field_id, long(count)?));
            }
        }
        counts(&mut records, nulls);
        for upper in [false, true] {
            let bounds: Vec<(i32, &[u8])> = (file.columns.iter())
                .filter_map(|column| {
                    let (least, most) = column.bounds.as_ref()?;
                    let bound = if upper { most } else { least };
                    Some((column.field_id, &bound[..]))
                })
                .collect();
            records.optional(Some(bounds), |records, bounds| {
                records.array(&bounds, |records, &(id, bound)| {
                    records.long(id.into());
                    records.bytes(bound);
                });
            });
        }
        let mut offsets = Vec::new();
        for &offset in &file.split_offsets {
            offsets.push(long(offset)?);
        }
        records.optional(Some(offsets), |records, offsets| {
            records.array(&offsets, |records, &offset| records.long(offset));
        });
        records.optional(Some(0), Record::long); // Unsorted.
        if target.format_version >= 3 {
            records.optional(None, Record::long);
        }
    }
    let metadata = [
        ("schema", target.schema.to_string()),
        ("schema-id", target.schema_id.to_string()),
        ("partition-spec", "[]".to_owned()),
        ("partition-spec-id", target.spec_id.to_string()),
        ("format-version", target.format_version.to_string()),
        ("content", "data".to_owned()),
    ];
    Ok(container(
        &entry_schema(target.format_version),
        &metadata,
        sync_marker(snapshot_id),
        files.len(),
        records,
    ))
}

/// Field ids of a manifest list's records.
mod listed {
    pub const ALL: [i32; 20] = [
        500, 501, 502, 517, 515, 516, 503, 504, 505, 506, 512, 513, 514, 507, 509, 518, 510, 511,
        519, 520,
    ];
}

/// A manifest as a manifest list holds it.
#[derive(Debug, Default)]
struct Entry {
    path: String,
    length: i64,
    spec_id: i64,
    content: i64,
    sequence_number: i64,
    min_sequence_number: i64,
    added_snapshot_id: i64,
    /// Added, existing and deleted files, then rows.
    counts: [i64; 6],
    partitions: Option<Vec<Partition>>,
    key_metadata: Option<Vec<u8>>,
    first_row_id: Option<i64>,
}

#[derive(Debug)]
struct Partition {
    contains_null: bool,
    contains_nan: Option<bool>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

/// The ids of a manifest list's counts, in [`Entry::counts`]' order.
const COUNTS: [(i32, &str); 6] = [
    (504, "added_files_count"),
    (505, "existing_files_count"),
    (506, "deleted_files_count"),
    (512, "added_rows_count"),
    (513, "existing_rows_count"),
    (514, "deleted_rows_count"),
];

fn entry(record: &Read<'_>) -> Result<Entry, Error> {
    const LACKING: Error = Malformed("a manifest list entry lacks what it must have");
    let mut counts = [0; 6];
    for (count, (id, _)) in counts.iter_mut().zip(COUNTS) {
        // Version 1 may leave them out, and version 2 may not.
        *count = record.long(id)?.ok_or_else(|| {
            Unsupported("a manifest list without the counts of its files and rows".to_owned())
        })?;
    }
    let bytes = |record: &Read<'_>, id| match record.get(id) {
        Some(Value::Bytes(bytes)) => Some(bytes.to_vec()),
        _ => None,
    };
    let boolean = |record: &Read<'_>, id| match record.get(id) {
        Some(Value::Boolean(value)) => Some(*value),
        _ => None,
    };
    let partitions = match record.get(507) {
        Some(Value::Array(summaries)) => Some(
            summaries
                .iter()
                .map(|summary| match summary {
                    Value::Record(summary) => Ok(Partition {
                        contains_null: boolean(summary, 509).ok_or(LACKING)?,
                        contains_nan: boolean(summary, 518),
                        lower: bytes(summary, 510),
                        upper: bytes(summary, 511),
                    }),
                    _ => Err(LACKING),
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => None,
    };
    Ok(Entry {
        path: record.string(500)?.ok_or(LACKING)?.to_owned(),
        length: record.long(501)?.ok_or(LACKING)?,
        spec_id: record.long(502)?.unwrap_or(0),
        content: record.long(517)?.unwrap_or(0),
        sequence_number: record.long(515)?.unwrap_or(0),
        min_sequence_number: record.long(516)?.unwrap_or(0),
        added_snapshot_id: record.long(503)?.ok_or(LACKING)?,
        counts,
        partitions,
        key_metadata: bytes(record, 519),
        first_row_id: record.long(520)?,
    })
}

/// What `entry` takes while a list that has it is written: in a vector that grows by doubling,
/// then as its record, in a buffer that does, and in the file made of that and its copy for
/// the host.
fn entry_bytes(entry: &Entry) -> u64 {
    /// The most a record's numbers take.
    const NUMBERS: usize = 160;
    let length = |bytes: &Option<Vec<u8>>| bytes.as_ref().map_or(0, Vec::len);
    let partitions = entry.partitions.iter().flatten();
    let (summaries, bounds) = partitions.fold((0, 0), |(count, bytes), one| {
        (count + 1, bytes + length(&one.lower) + length(&one.upper))
    });
    let held = entry.path.len() + length(&entry.key_metadata) + bounds;
    let written = held + NUMBERS + summaries * NUMBERS / 4;
    (2 * size_of::<Entry>() + 2 * summaries * size_of::<Partition>() + held + 4 * written) as u64
}

fn list_schema(format_version: u8) -> String {
    let summary = json!({"type": "record", "name": "r508", "fields": [
        required(509, "contains_null", json!("boolean")),
        optional(518, "contains_nan", json!("boolean")),
        optional(510, "lower_bound", json!("bytes")),
        optional(511, "upper_bound", json!("bytes")),
    ]});
    let mut fields = vec![
        required(500, "manifest_path", json!("string")),
        required(501, "manifest_length", json!("long")),
        required(502, "partition_spec_id", json!("int")),
        required(517, "content", json!("int")),
        required(515, "sequence_number", json!("long")),
        required(516, "min_sequence_number", json!("long")),
        required(503, "added_snapshot_id", json!("long")),
    ];
    for (id, name) in COUNTS {
        let of = if id < 512 { "int" } else { "long" };
        fields.push(required(id, name, json!(of)));
    }
    fields.push(optional(
        507,
        "partitions",
        json!({"type": "array", "items": summary, "element-id": 508}),
    ));
    fields.push(optional(519, "key_metadata", json!("bytes")));
    if format_version >= 3 {
        fields.push(optional(520, "first_row_id", json!("long")));
    }
    json!({"type": "record", "name": "manifest_file", "fields": fields}).to_string()
}

fn write_entry(records: &mut Record, entry: &Entry, format_version: u8) {
    records.bytes(entry.path.as_bytes());
    for value in [
        entry.length,
        entry.spec_id,
        entry.content,
        entry.sequence_number,
        entry.min_sequence_number,
        entry.added_snapshot_id,
    ] {
        records.long(value);
    }
    entry.counts.iter().for_each(|&count| records.long(count));
    records.optional(entry.partitions.as_deref(), |records, partitions| {
        records.array(partitions, |records, partition| {
            records.boolean(partition.contains_null);
            records.optional(partition.contains_nan, Record::boolean);
            records.optional(partition.lower.as_deref(), Record::bytes);
            records.optional(partition.upper.as_deref(), Record::bytes);
        });
    });
    records.optional(entry.key_metadata.as_deref(), Record::bytes);
    if format_version >= 3 {
        records.optional(entry.first_row_id, Record::long);
    }
}

/// A manifest list, and, of a version 3 table, the rows its snapshot gives ids.
pub struct ManifestList {
    pub file: Vec<u8>,
    /// The first id given, and how many were.
    pub row_ids: Option<(i64, i64)>,
}

/// The manifest list of snapshot `snapshot_id` on `head`: the new manifest, then those of
/// `base`, the head's own list, as they were. It is made in `room`.
pub fn manifest_list(
    target: &Target,
    head: &Head,
    snapshot_id: i64,
    added: &Added,
    base: Option<&[u8]>,
    mut room: Room,
) -> Result<ManifestList, Error> {
    let sequence_number = head.sequence_number + 1;
    let mut entries = vec![Entry {
        path: added.path.clone(),
        length: long(added.length)?,
        spec_id: target.spec_id,
        content: 0,
        sequence_number,
        min_sequence_number: sequence_number,
        added_snapshot_id: snapshot_id,
        counts: [long(added.files)?, 0, 0, long(added.records)?, 0, 0],
        partitions: Some(Vec::new()),
        key_metadata: None,
        first_row_id: None,
    }];
    match (head.parent, base) {
        (None, None) => {}
        (Some(_), Some(base)) => for_each_record(base, &listed::ALL, &mut room, |record| {
            let entry = entry(record)?;
            let bytes = entry_bytes(&entry);
            entries.push(entry);
            Ok(bytes)
        })?,
        _ => return Err(Malformed("a head and its manifest list do not agree")),
    }
    let row_ids = (target.format_version >= 3).then(|| {
        let mut next = head.next_row_id;
        // Data manifests without ids, ours and any from before the table was version 3.
        let without = entries
            .iter_mut()
            .filter(|entry| entry.content == 0 && entry.first_row_id.is_none());
        for entry in without {
            entry.first_row_id = Some(next);
            next += entry.counts[3] + entry.counts[4];
        }
        (head.next_row_id, next - head.next_row_id)
    });
    let mut records = Record::default();
    for entry in &entries {
        write_entry(&mut records, entry, target.format_version);
    }
    let mut metadata = vec![
        ("snapshot-id", snapshot_id.to_string()),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", target.format_version.to_string()),
    ];
    if let Some(parent) = head.parent {
        metadata.push(("parent-snapshot-id", parent.to_string()));
    }
    if let Some((first, _)) = row_ids {
        metadata.push(("first-row-id", first.to_string()));
    }
    let file = container(
        &list_schema(target.format_version),
        &metadata,
        sync_marker(snapshot_id),
        entries.len(),
        records,
    );
    Ok(ManifestList { file, row_ids })
}

/// The snapshot's summary: what it added, and the totals after it where the parent's say what
/// they were before.
fn summary(head: &Head, added: &Added, more: &[(&str, &str)]) -> Map<String, Json> {
    let mut summary = Map::new();
    let mut set = |key: &str, value: String| summary.insert(key.to_owned(), Json::String(value));
    set("operation", "append".to_owned());
    set("added-data-files", added.files.to_string());
    set("added-records", added.records.to_string());
    set("added-files-size", added.bytes.to_string());
    set("changed-partition-count", "1".to_owned());
    for (total, adds) in [
        ("total-data-files", added.files),
        ("total-records", added.records),
        ("total-files-size", added.bytes),
        ("total-delete-files", 0),
        ("total-position-deletes", 0),
        ("total-equality-deletes", 0),
    ] {
        let before = match head.parent {
            None => Some(0),
            Some(_) => (head.summary.get(total))
                .and_then(Json::as_str)
                .and_then(|text| text.parse::<u64>().ok()),
        };
        if let Some(before) = before {
            set(total, before.saturating_add(adds).to_string());
        }
    }
    for &(key, value) in more {
        set(key, value.to_owned());
    }
    summary
}

/// What names a commit's snapshot.
pub struct Snapshot<'a> {
    pub id: i64,
    pub manifest_list: &'a str,
    pub row_ids: Option<(i64, i64)>,
    pub now_ms: i64,
    /// Summary entries besides the standard ones.
    pub summary: &'a [(&'a str, &'a str)],
}

/// The body of the update-table request that adds `snapshot` to the main branch, if the table
/// is still `target` and the branch still at `head`.
pub fn commit_request(target: &Target, head: &Head, added: &Added, snapshot: &Snapshot) -> String {
    let mut new = json!({
        "snapshot-id": snapshot.id,
        "sequence-number": head.sequence_number + 1,
        "timestamp-ms": snapshot.now_ms.max(head.updated_ms),
        "manifest-list": snapshot.manifest_list,
        "summary": summary(head, added, snapshot.summary),
        "schema-id": target.schema_id,
    });
    if let Some(parent) = head.parent {
        new["parent-snapshot-id"] = parent.into();
    }
    if let Some((first, rows)) = snapshot.row_ids {
        new["first-row-id"] = first.into();
        new["added-rows"] = rows.into();
    }
    let mut main = head.main.clone();
    main.insert("type".into(), "branch".into());
    main.insert("snapshot-id".into(), snapshot.id.into());
    let mut set_ref = Json::Object(main);
    set_ref["action"] = "set-snapshot-ref".into();
    set_ref["ref-name"] = "main".into();
    json!({
        "requirements": [
            {"type": "assert-table-uuid", "uuid": target.uuid},
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head.parent},
            {"type": "assert-current-schema-id", "current-schema-id": target.schema_id},
            {"type": "assert-default-spec-id", "default-spec-id": target.spec_id},
            {"type": "assert-default-sort-order-id", "default-sort-order-id": target.sort_order_id},
        ],
        "updates": [{"action": "add-snapshot", "snapshot": new}, set_ref],
    })
    .to_string()
}

#[cfg(test)]
mod tests;
