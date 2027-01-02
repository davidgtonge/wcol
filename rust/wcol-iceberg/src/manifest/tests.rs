//! Manifests encoded here, for what the PyIceberg fixture has none of: deletes, inherited
//! sequence numbers, files to refuse, and damage.

use super::*;
use crate::partition::Constant;
use serde_json::json;

fn long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push(zigzag as u8 | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
}

fn text(out: &mut Vec<u8>, value: &str) {
    long(out, value.len() as i64);
    out.extend_from_slice(value.as_bytes());
}

/// A table whose spec 0 is not partitioned, and whose spec 1 is, by the values of column 7.
fn table() -> Table {
    let by_value = json!({"source-id": 7, "field-id": 1000, "transform": "identity"});
    let metadata = json!({
        "format-version": 2,
        "schema": {"fields": []},
        "partition-specs": [{"spec-id": 0, "fields": []}, {"spec-id": 1, "fields": [by_value]}],
    });
    Table::parse(metadata.to_string().as_bytes(), &mut { Room::WHOLE }).unwrap()
}

fn field(id: i32, of: serde_json::Value) -> serde_json::Value {
    json!({"name": "f", "field-id": id, "type": of})
}

/// An Avro file of `count` records of `fields`, which are `block`.
fn avro(fields: serde_json::Value, count: usize, block: &[u8]) -> Vec<u8> {
    let schema = json!({"type": "record", "name": "r", "fields": fields});
    let mut out = b"Obj\x01".to_vec();
    long(&mut out, 1);
    text(&mut out, "avro.schema");
    text(&mut out, &schema.to_string());
    long(&mut out, 0);
    out.extend_from_slice(&[7; 16]);
    long(&mut out, count as i64);
    long(&mut out, block.len() as i64);
    out.extend_from_slice(block);
    out.extend_from_slice(&[7; 16]);
    out
}

/// A manifest entry's file; `None`s are null.
#[derive(Clone, Copy)]
struct File {
    status: i64,
    sequence_number: Option<i64>,
    content: i64,
    format: &'static str,
    key: Option<&'static str>,
    referenced: Option<&'static str>,
}

const ADDED: File = File {
    status: 1,
    sequence_number: None,
    content: 0,
    format: "PARQUET",
    key: None,
    referenced: None,
};

fn optional<T>(out: &mut Vec<u8>, value: Option<T>, write: impl Fn(&mut Vec<u8>, T)) {
    long(out, i64::from(value.is_some()));
    if let Some(value) = value {
        write(out, value);
    }
}

fn entry(out: &mut Vec<u8>, file: File) {
    long(out, file.status);
    optional(out, file.sequence_number, long);
    long(out, file.content);
    text(out, "s3://b/file");
    text(out, file.format);
    // Column sizes, passed over: a block of two that gives its length, then one of one.
    for (count, sized) in [(-2, Some(4)), (1, None), (0, None)] {
        long(out, count);
        sized.into_iter().for_each(|bytes| long(out, bytes));
        (0..count.unsigned_abs() * 2).for_each(|_| long(out, 5));
    }
    long(out, 10);
    long(out, 2000);
    optional(out, file.key, text);
    optional(out, file.referenced, text);
    long(out, 64);
    long(out, 32);
}

fn manifest_of(files: &[File]) -> Vec<u8> {
    let sizes = json!({"type": "array", "logicalType": "map", "items": {
        "type": "record", "name": "k", "fields": [field(117, json!("int")), field(118, json!("long"))],
    }});
    let fields = json!([
        field(entry::STATUS, json!("int")),
        field(entry::SEQUENCE_NUMBER, json!(["null", "long"])),
        field(
            entry::DATA_FILE,
            json!({"type": "record", "name": "r2", "fields": [
                field(entry::CONTENT, json!("int")),
                field(entry::PATH, json!("string")),
                field(entry::FORMAT, json!("string")),
                field(108, sizes),
                field(entry::RECORDS, json!("long")),
                field(entry::LENGTH, json!("long")),
                field(entry::KEY_METADATA, json!(["null", "bytes"])),
                field(entry::REFERENCED_FILE, json!(["null", "string"])),
                field(entry::VECTOR_OFFSET, json!("long")),
                field(entry::VECTOR_LENGTH, json!("long")),
            ]})
        ),
    ]);
    let mut block = Vec::new();
    files.iter().for_each(|&file| entry(&mut block, file));
    avro(fields, files.len(), &block)
}

/// The manifest of `content`, of files of spec `spec`, whose bytes are `bytes`.
fn manifest(content: Content, spec: i64, bytes: &[u8]) -> Manifest {
    Manifest {
        path: String::new(),
        length: bytes.len() as u64,
        of_files: Listed {
            spec,
            content,
            sequence_number: 9,
        },
        ranges: Vec::new(),
    }
}

fn read(content: Content, files: &[File]) -> Result<TableFiles, Error> {
    let bytes = manifest_of(files);
    let mut read = TableFiles::default();
    let room = &mut { Room::WHOLE };
    read.read(&table(), &manifest(content, 0, &bytes), &bytes, &[], room)?;
    Ok(read)
}

#[test]
fn an_added_file_inherits_its_manifests_sequence_number_and_a_kept_one_has_its_own() {
    let kept = File {
        status: 0,
        sequence_number: Some(4),
        ..ADDED
    };
    let gone = File { status: 2, ..kept };
    let files = read(Content::Data, &[ADDED, gone, kept]).unwrap();
    let numbers: Vec<_> = files.data.iter().map(|file| file.sequence_number).collect();
    assert_eq!(numbers, [9, 4]);
    let unnumbered = File {
        sequence_number: None,
        ..kept
    };
    assert!(matches!(
        read(Content::Data, &[unnumbered]),
        Err(Malformed(_))
    ));
}

#[test]
fn deleted_positions_are_a_parquet_file_or_a_vector_of_one_data_file() {
    let positions = File {
        content: 1,
        ..ADDED
    };
    let vector = File {
        format: "puffin",
        referenced: Some("s3://b/data"),
        ..positions
    };
    let files = read(Content::Deletes, &[positions, vector]).unwrap();
    let deletes: Vec<_> = files.deletes.into_iter().map(|file| file.deletes).collect();
    let vector_of = Deletes::Vector {
        data_file: "s3://b/data".into(),
        offset: 64,
        length: 32,
    };
    assert_eq!(deletes, [Deletes::Positions { data_file: None }, vector_of]);
}

#[test]
fn files_it_does_not_read_are_refused_not_passed_over() {
    let equality = File {
        content: 2,
        ..ADDED
    };
    let orc = File {
        format: "ORC",
        ..ADDED
    };
    let encrypted = File {
        key: Some("k"),
        ..ADDED
    };
    for (content, file) in [
        (Content::Deletes, equality),
        (Content::Data, orc),
        (Content::Data, encrypted),
    ] {
        assert!(matches!(read(content, &[file]), Err(Unsupported(_))));
    }
    // Deletes among data files would otherwise be read as rows.
    let positions = File {
        content: 1,
        ..ADDED
    };
    assert!(matches!(
        read(Content::Data, &[positions]),
        Err(Malformed(_))
    ));
}

#[test]
fn a_file_it_refuses_is_named_by_what_it_is() {
    let refused = |file: File| match read(Content::Deletes, &[file]) {
        Err(Unsupported(why)) => why,
        other => panic!("{:?}", other.map(|files| files.deletes.len())),
    };
    let positions = File {
        content: 1,
        ..ADDED
    };
    let orc = File {
        format: "ORC",
        ..positions
    };
    assert_eq!(refused(orc), "orc files");
    // A kind of content that a later version of the format may add, whatever its file is.
    let unknown = File {
        content: 3,
        ..positions
    };
    assert_eq!(
        refused(unknown),
        "a file of content 3, which is neither data nor deletes"
    );
}

#[test]
fn a_manifest_cut_short_or_damaged_is_an_error_and_never_a_panic() {
    let whole = manifest_of(&[ADDED, ADDED]);
    let manifest = manifest(Content::Data, 0, &whole);
    let read = |bytes: &[u8]| {
        let mut files = TableFiles::default();
        files
            .read(&table(), &manifest, bytes, &[], &mut { Room::WHOLE })
            .map(|()| files.data.len())
    };
    assert_eq!(read(&whole), Ok(2));
    // Cut right after the header it is a file of no blocks, which Avro allows: its length tells.
    for end in 0..whole.len() {
        assert!(read(&whole[..end]).is_err(), "cut at {end}");
    }
    for at in 0..whole.len() {
        for bits in [0x01, 0x80, 0xff] {
            let mut damaged = whole.clone();
            damaged[at] ^= bits;
            let _ = read(&damaged);
        }
    }
}

#[test]
fn a_manifest_may_be_longer_than_its_list_says_and_not_shorter() {
    let bytes = manifest_of(&[ADDED]);
    let read = |length| {
        let mut files = TableFiles::default();
        let listed = Manifest {
            length,
            ..manifest(Content::Data, 0, &bytes)
        };
        let room = &mut { Room::WHOLE };
        (files.read(&table(), &listed, &bytes, &[], room)).map(|()| files.data.len())
    };
    let length = bytes.len() as u64;
    for listed in [0, length - 1, length] {
        assert_eq!(read(listed), Ok(1), "{listed} of {length}");
    }
    assert!(matches!(read(length + 1), Err(Malformed(_))));
}

/// A column a file leaves to its partition would be read as NULL.
#[test]
fn a_manifest_of_a_spec_the_table_does_not_list_is_malformed() {
    let bytes = manifest_of(&[ADDED]);
    let read = |spec| {
        let mut files = TableFiles::default();
        let room = &mut { Room::WHOLE };
        files.read(
            &table(),
            &manifest(Content::Data, spec, &bytes),
            &bytes,
            &[],
            room,
        )
    };
    assert_eq!(read(0), Ok(()));
    assert!(matches!(read(5), Err(Malformed(_))));
    // Of a spec with fields, its files must say their partition.
    assert!(matches!(read(1), Err(Malformed(_))));
}

#[test]
fn a_partition_field_that_is_not_there_is_not_taken_for_null() {
    let held = |field_id: i32, value: Option<i64>| {
        let partition = json!([field(field_id, json!(["null", "long"]))]);
        let file = json!([
            field(entry::PATH, json!("string")),
            field(entry::FORMAT, json!("string")),
            field(
                entry::PARTITION,
                json!({"type": "record", "name": "p", "fields": partition})
            ),
            field(entry::RECORDS, json!("long")),
            field(entry::LENGTH, json!("long")),
        ]);
        let fields = json!([
            field(entry::STATUS, json!("int")),
            field(
                entry::DATA_FILE,
                json!({"type": "record", "name": "d", "fields": file})
            ),
        ]);
        let mut record = Vec::new();
        long(&mut record, 1);
        text(&mut record, "s3://b/file");
        text(&mut record, "PARQUET");
        optional(&mut record, value, long);
        long(&mut record, 10);
        long(&mut record, 2000);
        let bytes = avro(fields, 1, &record);
        let mut files = TableFiles::default();
        let room = &mut { Room::WHOLE };
        (files.read(
            &table(),
            &manifest(Content::Data, 1, &bytes),
            &bytes,
            &[],
            room,
        ))
        .unwrap();
        files.data.remove(0).partitioned
    };
    assert_eq!(held(1000, Some(3)), [(7, Constant::Int(3))]);
    assert!(held(1000, None).is_empty());
    assert_eq!(held(1001, Some(3)), [(7, Constant::Untold)]);
}

/// Numbered 0 its deletes would apply to no file, and the rows they delete would stay.
#[test]
fn a_manifest_of_deletes_without_a_sequence_number_is_malformed() {
    let read = |content: i64, sequence_number: Option<i64>| {
        let fields = json!([
            field(listed::PATH, json!("string")),
            field(listed::LENGTH, json!("long")),
            field(listed::CONTENT, json!("int")),
            field(listed::SEQUENCE_NUMBER, json!(["null", "long"])),
        ]);
        let mut record = Vec::new();
        text(&mut record, "s3://b/m");
        long(&mut record, 5);
        long(&mut record, content);
        optional(&mut record, sequence_number, long);
        let room = &mut { Room::WHOLE };
        manifests(&table(), &avro(fields, 1, &record), &[], room)
            .map(|manifests| manifests[0].of_files.clone())
            .map(|listed| (listed.content, listed.sequence_number))
    };
    // Version 1 numbers nothing, and has data files only.
    assert_eq!(read(0, None), Ok((Content::Data, 0)));
    assert_eq!(read(1, Some(4)), Ok((Content::Deletes, 4)));
    assert!(matches!(read(1, None), Err(Malformed(_))));
}
