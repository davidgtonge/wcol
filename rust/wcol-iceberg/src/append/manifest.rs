//! The manifest of an append's data files.

use serde_json::{json, Value as Json};

use super::{long, optional, required, sync_marker, FormatVersion, Target};
use crate::avro_write::{container, Record};
use crate::field_ids::entry;
use crate::Error;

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

/// An optional map from a column's id to `value`, as Avro holds it: an array of pairs.
fn map([id, key, value]: [i32; 3], name: &str, of: &str) -> Json {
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

fn entry_schema(format_version: FormatVersion) -> String {
    let mut data_file = vec![
        required(entry::CONTENT, "content", json!("int")),
        required(entry::PATH, "file_path", json!("string")),
        required(entry::FORMAT, "file_format", json!("string")),
        required(
            entry::PARTITION,
            "partition",
            json!({"type": "record", "name": "r102", "fields": []}),
        ),
        required(entry::RECORDS, "record_count", json!("long")),
        required(entry::LENGTH, "file_size_in_bytes", json!("long")),
        map(entry::COLUMN_SIZES, "column_sizes", "long"),
        map(entry::VALUE_COUNTS, "value_counts", "long"),
        map(entry::NULL_COUNTS, "null_value_counts", "long"),
        map(entry::LOWER_BOUNDS, "lower_bounds", "bytes"),
        map(entry::UPPER_BOUNDS, "upper_bounds", "bytes"),
        optional(
            entry::SPLIT_OFFSETS,
            "split_offsets",
            json!({"type": "array", "items": "long", "element-id": entry::SPLIT_OFFSET}),
        ),
        optional(entry::SORT_ORDER, "sort_order_id", json!("int")),
    ];
    if format_version == FormatVersion::V3 {
        data_file.push(optional(entry::FIRST_ROW, "first_row_id", json!("long")));
    }
    json!({"type": "record", "name": "manifest_entry", "fields": [
        required(entry::STATUS, "status", json!("int")),
        optional(entry::SNAPSHOT, "snapshot_id", json!("long")),
        optional(entry::SEQUENCE_NUMBER, "sequence_number", json!("long")),
        optional(entry::FILE_SEQUENCE_NUMBER, "file_sequence_number", json!("long")),
        required(entry::DATA_FILE, "data_file", json!({"type": "record", "name": "r2", "fields": data_file})),
    ]})
    .to_string()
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
        if target.format_version == FormatVersion::V3 {
            records.optional(None, Record::long);
        }
    }
    let metadata = [
        ("schema", target.schema.to_string()),
        ("schema-id", target.schema_id.to_string()),
        ("partition-spec", "[]".to_owned()),
        ("partition-spec-id", target.spec_id.to_string()),
        ("format-version", target.format_version.number().to_string()),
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
