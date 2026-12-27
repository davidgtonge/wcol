//! The manifest list of an append's snapshot: its new manifest, then those of the snapshot it
//! builds on, read and written again as they were.

use serde_json::json;

use super::{long, optional, required, sync_marker, Added, FormatVersion, Head, RowIds, Target};
use crate::avro::{for_each_record, Record as Read, Value};
use crate::avro_write::{container, Record};
use crate::field_ids::listed;
use crate::room::Room;
use crate::Error::{self, Malformed, Unsupported};

/// The [`Entry::content`] of a manifest of data files.
const DATA: i64 = 0;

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

/// A manifest list's counts, in [`Entry::counts`]' order: their ids, names and types.
const COUNTS: [(i32, &str, &str); 6] = [
    (listed::ADDED_FILES, "added_files_count", "int"),
    (listed::EXISTING_FILES, "existing_files_count", "int"),
    (listed::DELETED_FILES, "deleted_files_count", "int"),
    (listed::ADDED_ROWS, "added_rows_count", "long"),
    (listed::EXISTING_ROWS, "existing_rows_count", "long"),
    (listed::DELETED_ROWS, "deleted_rows_count", "long"),
];

fn entry(record: &Read<'_>) -> Result<Entry, Error> {
    const LACKING: Error = Malformed("a manifest list entry lacks what it must have");
    let mut counts = [0; 6];
    for (count, (id, ..)) in counts.iter_mut().zip(COUNTS) {
        // Version 1 may leave them out, and version 2 may not.
        *count = record.long(id)?.ok_or_else(|| {
            Unsupported("a manifest list without the counts of its files and rows".to_owned())
        })?;
        if *count < 0 {
            return Err(Malformed("a manifest list's negative count"));
        }
    }
    let bytes = |record: &Read<'_>, id| match record.get(id) {
        Some(Value::Bytes(bytes)) => Some(bytes.to_vec()),
        _ => None,
    };
    let boolean = |record: &Read<'_>, id| match record.get(id) {
        Some(Value::Boolean(value)) => Some(*value),
        _ => None,
    };
    let partitions = match record.get(listed::PARTITIONS) {
        Some(Value::Array(summaries)) => Some(
            summaries
                .iter()
                .map(|summary| match summary {
                    Value::Record(summary) => Ok(Partition {
                        contains_null: boolean(summary, listed::CONTAINS_NULL).ok_or(LACKING)?,
                        contains_nan: boolean(summary, listed::CONTAINS_NAN),
                        lower: bytes(summary, listed::LOWER_BOUND),
                        upper: bytes(summary, listed::UPPER_BOUND),
                    }),
                    _ => Err(LACKING),
                })
                .collect::<Result<_, _>>()?,
        ),
        _ => None,
    };
    Ok(Entry {
        path: record.string(listed::PATH)?.ok_or(LACKING)?.to_owned(),
        length: record.long(listed::LENGTH)?.ok_or(LACKING)?,
        spec_id: record.long(listed::SPEC)?.unwrap_or(0),
        content: record.long(listed::CONTENT)?.unwrap_or(0),
        sequence_number: record.long(listed::SEQUENCE_NUMBER)?.unwrap_or(0),
        min_sequence_number: record.long(listed::MIN_SEQUENCE_NUMBER)?.unwrap_or(0),
        added_snapshot_id: record.long(listed::ADDED_SNAPSHOT)?.ok_or(LACKING)?,
        counts,
        partitions,
        key_metadata: bytes(record, listed::KEY_METADATA),
        first_row_id: record.long(listed::FIRST_ROW)?,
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

fn list_schema(format_version: FormatVersion) -> String {
    let summary = json!({"type": "record", "name": "r508", "fields": [
        required(listed::CONTAINS_NULL, "contains_null", json!("boolean")),
        optional(listed::CONTAINS_NAN, "contains_nan", json!("boolean")),
        optional(listed::LOWER_BOUND, "lower_bound", json!("bytes")),
        optional(listed::UPPER_BOUND, "upper_bound", json!("bytes")),
    ]});
    let mut fields = vec![
        required(listed::PATH, "manifest_path", json!("string")),
        required(listed::LENGTH, "manifest_length", json!("long")),
        required(listed::SPEC, "partition_spec_id", json!("int")),
        required(listed::CONTENT, "content", json!("int")),
        required(listed::SEQUENCE_NUMBER, "sequence_number", json!("long")),
        required(
            listed::MIN_SEQUENCE_NUMBER,
            "min_sequence_number",
            json!("long"),
        ),
        required(listed::ADDED_SNAPSHOT, "added_snapshot_id", json!("long")),
    ];
    for (id, name, of) in COUNTS {
        fields.push(required(id, name, json!(of)));
    }
    fields.push(optional(
        listed::PARTITIONS,
        "partitions",
        json!({"type": "array", "items": summary, "element-id": listed::PARTITION}),
    ));
    fields.push(optional(
        listed::KEY_METADATA,
        "key_metadata",
        json!("bytes"),
    ));
    if format_version == FormatVersion::V3 {
        fields.push(optional(listed::FIRST_ROW, "first_row_id", json!("long")));
    }
    json!({"type": "record", "name": "manifest_file", "fields": fields}).to_string()
}

fn write_entry(records: &mut Record, entry: &Entry, format_version: FormatVersion) {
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
    if format_version == FormatVersion::V3 {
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
    let mut entries = vec![Entry {
        path: added.path.clone(),
        length: long(added.length)?,
        spec_id: target.spec_id,
        content: DATA,
        sequence_number: head.sequence_number,
        min_sequence_number: head.sequence_number,
        added_snapshot_id: snapshot_id,
        counts: [long(added.files)?, 0, 0, long(added.records)?, 0, 0],
        partitions: Some(Vec::new()),
        key_metadata: None,
        first_row_id: None,
    }];
    // Each is written again.
    let every_field: Vec<i32> = (listed::PATH..=listed::FIRST_ROW).collect();
    match (&head.parent, base) {
        (None, None) => {}
        (Some(_), Some(base)) => for_each_record(base, &every_field, &mut room, |record| {
            let entry = entry(record)?;
            let bytes = entry_bytes(&entry);
            entries.push(entry);
            Ok(bytes)
        })?,
        _ => return Err(Malformed("a head and its manifest list do not agree")),
    }
    let row_ids = (target.format_version == FormatVersion::V3).then(|| {
        let mut next = head.next_row_id;
        // Data manifests without ids, ours and any from before the table was version 3.
        let without = entries
            .iter_mut()
            .filter(|entry| entry.content == DATA && entry.first_row_id.is_none());
        for entry in without {
            entry.first_row_id = Some(next);
            next = (entry.counts[3].checked_add(entry.counts[4]))
                .and_then(|rows| next.checked_add(rows))
                .ok_or(Malformed("row ids past 63 bits"))?;
        }
        Ok(RowIds {
            first: head.next_row_id,
            added: next - head.next_row_id,
        })
    });
    let row_ids = row_ids.transpose()?;
    let mut records = Record::default();
    for entry in &entries {
        write_entry(&mut records, entry, target.format_version);
    }
    let mut metadata = vec![
        ("snapshot-id", snapshot_id.to_string()),
        ("sequence-number", head.sequence_number.to_string()),
        ("format-version", target.format_version.number().to_string()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::append::Parent;

    /// The row ids an append to a version 3 table gives, over a list from before it was one, of
    /// manifests of `rows` rows.
    fn row_ids(rows: &[i64]) -> Result<Option<RowIds>, Error> {
        let mut records = Record::default();
        for &added in rows {
            let entry = Entry {
                counts: [1, 0, 0, added, 0, 0],
                ..Entry::default()
            };
            write_entry(&mut records, &entry, FormatVersion::V2);
        }
        let schema = list_schema(FormatVersion::V2);
        let base = container(&schema, &[], [7; 16], rows.len(), records);
        let target = Target {
            format_version: FormatVersion::V3,
            uuid: String::new(),
            location: String::new(),
            data_path: String::new(),
            metadata_path: String::new(),
            schema_id: 0,
            spec_id: 0,
            sort_order_id: 0,
            schema: json!({}),
        };
        let head = Head {
            parent: Some(Parent {
                id: 1,
                manifest_list: String::new(),
                summary: Default::default(),
            }),
            sequence_number: 1,
            updated_ms: 0,
            next_row_id: 100,
            main: Default::default(),
        };
        let added = Added {
            records: 5,
            ..Added::default()
        };
        manifest_list(&target, &head, 2, &added, Some(&base), Room::WHOLE).map(|list| list.row_ids)
    }

    /// Ids counted from it would be given twice.
    #[test]
    fn a_list_of_row_counts_that_are_not_counts_is_malformed() {
        let ids = RowIds {
            first: 100,
            added: 5 + 20 + 30,
        };
        assert_eq!(row_ids(&[20, 30]), Ok(Some(ids)));
        for rows in [&[-20][..], &[i64::MAX], &[i64::MAX - 200, 200]] {
            let ids = row_ids(rows);
            assert!(matches!(ids, Err(Malformed(_))), "{rows:?}: {ids:?}");
        }
    }
}
