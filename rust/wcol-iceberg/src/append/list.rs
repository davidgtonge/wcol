//! The manifest list of an append's snapshot: its new manifest, then those of the snapshot it
//! builds on, read and written again as they were.

use serde_json::json;

use super::{long, optional, required, sync_marker, Added, Head, RowIds, Target};
use crate::avro::{for_each_record, Record as Read, Value};
use crate::avro_write::{container, Record};
use crate::room::Room;
use crate::Error::{self, Malformed, Unsupported};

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
    pub row_ids: Option<RowIds>,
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
    match (&head.parent, base) {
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
        RowIds {
            first: head.next_row_id,
            added: next - head.next_row_id,
        }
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
    if let Some(parent) = head.parent_id() {
        metadata.push(("parent-snapshot-id", parent.to_string()));
    }
    if let Some(rows) = row_ids {
        metadata.push(("first-row-id", rows.first.to_string()));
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
