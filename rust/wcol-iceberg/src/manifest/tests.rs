//! Manifests encoded here, for what the PyIceberg fixture has none of: deletes, inherited
//! sequence numbers, files to refuse, and damage.

use super::*;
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

/// A table that is not partitioned.
fn table() -> Table {
    Table {
        schema: json!({"fields": []}),
        columns: Vec::new(),
        manifest_list: None,
        specs: Vec::new(),
    }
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
    let field = |id: i32, of: serde_json::Value| json!({"name": "f", "field-id": id, "type": of});
    let sizes = json!({"type": "array", "logicalType": "map", "items": {
        "type": "record", "name": "k", "fields": [field(117, json!("int")), field(118, json!("long"))],
    }});
    let schema = json!({"type": "record", "name": "manifest_entry", "fields": [
        field(entry::STATUS, json!("int")),
        field(entry::SEQUENCE_NUMBER, json!(["null", "long"])),
        field(entry::DATA_FILE, json!({"type": "record", "name": "r2", "fields": [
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
        ]})),
    ]});
    let mut out = b"Obj\x01".to_vec();
    long(&mut out, 1);
    text(&mut out, "avro.schema");
    text(&mut out, &schema.to_string());
    long(&mut out, 0);
    out.extend_from_slice(&[7; 16]);
    let mut block = Vec::new();
    files.iter().for_each(|&file| entry(&mut block, file));
    long(&mut out, files.len() as i64);
    long(&mut out, block.len() as i64);
    out.extend_from_slice(&block);
    out.extend_from_slice(&[7; 16]);
    out
}

fn read(content: Content, files: &[File]) -> Result<TableFiles, Error> {
    let manifest = Manifest {
        path: String::new(),
        length: 0,
        sequence_number: 9,
        content,
        spec: 0,
        ranges: Vec::new(),
    };
    let mut read = TableFiles::default();
    read.read(&table(), &manifest, &manifest_of(files), &[], &mut {
        Room::WHOLE
    })?;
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
    assert_eq!((files.data[0].length, files.data[0].records), (2000, 10));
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
    let manifest = Manifest {
        path: String::new(),
        length: 0,
        sequence_number: 1,
        content: Content::Data,
        spec: 0,
        ranges: Vec::new(),
    };
    let read = |bytes: &[u8]| {
        let mut files = TableFiles::default();
        files
            .read(&table(), &manifest, bytes, &[], &mut { Room::WHOLE })
            .map(|()| files.data.len())
    };
    assert_eq!(read(&whole), Ok(2));
    // Cut right after the header it is a file of no blocks, which Avro allows.
    let blocks = whole.windows(16).position(|w| w == [7; 16]).unwrap() + 16;
    for end in (0..whole.len()).filter(|&end| end != blocks) {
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
