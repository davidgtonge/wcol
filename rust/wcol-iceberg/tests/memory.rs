//! A table's metadata takes no more memory than its limit, whatever is in it: files of each
//! shape that takes the most for its bytes, larger and larger until one is refused.

#[path = "../../wcol/tests/common/counting.rs"]
mod counting;

use counting::peak_of;
use serde_json::{json, Value};
use wcol_iceberg::{manifests, Column, ColumnType, Error, Room, Table, TableFiles};

/// Avro's zigzag varint.
fn long(value: i64) -> Vec<u8> {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    let mut out = Vec::new();
    while zigzag >= 0x80 {
        out.push(zigzag as u8 | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
    out
}

fn text(value: &str) -> Vec<u8> {
    [&long(value.len() as i64), value.as_bytes()].concat()
}

/// An Avro file of `count` records of `fields`, each its id and type, that are `record`.
fn avro(fields: Value, count: usize, record: &[u8]) -> Vec<u8> {
    let schema = json!({"type": "record", "name": "r", "fields": fields}).to_string();
    let block = record.repeat(count);
    let mut out = b"Obj\x01".to_vec();
    out.extend([long(1), text("avro.schema"), text(&schema), long(0)].concat());
    out.extend([7; 16]);
    out.extend([long(count as i64), long(block.len() as i64)].concat());
    out.extend(block);
    out.extend([7; 16]);
    out
}

fn field(id: i32, of: Value) -> Value {
    json!({"name": "f", "field-id": id, "type": of})
}

/// A manifest list of `count` manifests of the path `path`.
fn list(count: usize, path: &str) -> Vec<u8> {
    let fields = json!([field(500, json!("string")), field(501, json!("long"))]);
    avro(fields, count, &[text(path), long(1)].concat())
}

/// A manifest of `count` data files of the path `path`, each with `bounds` empty lower bounds.
fn manifest(count: usize, path: &str, bounds: usize) -> Vec<u8> {
    let bound = json!([field(126, json!("int")), field(127, json!("bytes"))]);
    let bound = json!({"type": "record", "name": "b", "fields": bound});
    let file = json!([
        field(100, json!("string")),
        field(101, json!("string")),
        field(103, json!("long")),
        field(104, json!("long")),
        field(125, json!({"type": "array", "items": bound})),
    ]);
    let fields = json!([
        field(0, json!("int")),
        field(2, json!({"type": "record", "name": "d", "fields": file})),
    ]);
    let bounds = match bounds {
        0 => long(0),
        some => [long(some as i64), vec![0; 2 * some], long(0)].concat(),
    };
    let numbers = [long(1), long(1)].concat();
    let file = [text(path), text("PARQUET"), numbers, bounds].concat();
    avro(fields, count, &[long(1), file].concat())
}

/// Read files of `make`, each twice as large as the one before, until one is refused.
#[track_caller]
fn refused_in_time(
    what: &str,
    make: impl Fn(usize) -> Vec<u8>,
    read: impl Fn(&[u8]) -> Result<(), Error>,
) {
    let mut size = 1000;
    loop {
        let file = make(size);
        assert!(file.len() < 64 << 20, "{what}: not refused");
        let (read, peak) = peak_of(|| read(&file));
        let most = Room::MAX_BYTES as usize;
        assert!(peak <= most, "{what}: {peak} bytes for {}", file.len());
        match read {
            Err(Error::Unsupported(_)) => return,
            read => read.unwrap_or_else(|err| panic!("{what}: {err}")),
        }
        size *= 2;
    }
}

#[test]
fn metadata_takes_no_more_memory_than_its_limit() {
    let table = |json: &[u8]| Table::parse(json, &mut { Room::WHOLE }).map(drop);
    let schema = r#""format-version": 2, "schema": {"fields": []}, "partition-spec": []"#;
    for item in ["[0]", r#"{"":0}"#, r#"{"a":{"b":[1]}}"#, r#""\n""#] {
        let list = |size| vec![item; size].join(",");
        let make = |size| format!("{{{schema}, \"x\": [{}]}}", list(size)).into_bytes();
        refused_in_time(item, make, table);
    }
    let fields = |size| {
        (0..size)
            .map(|n| format!(", \"{n}\": 0"))
            .collect::<String>()
    };
    let make = |size| format!("{{{schema}{}}}", fields(size)).into_bytes();
    refused_in_time("fields", make, table);
    let make =
        |size| format!("{{{schema}, \"x\": \"{}\"}}", "xxxxxxxx\\n".repeat(size)).into_bytes();
    refused_in_time("one text", make, table);

    let table = Table::parse(format!("{{{schema}}}").as_bytes(), &mut { Room::WHOLE }).unwrap();
    let paths = ["", &"p".repeat(1000)];
    for path in paths {
        let read = |file: &[u8]| manifests(&table, file, &[], &mut { Room::WHOLE }).map(drop);
        refused_in_time("a manifest list", |size| list(size, path), read);
    }

    let column = Column {
        id: 1,
        name: "id".into(),
        required: true,
        column_type: ColumnType::Long,
        initial_default: None,
    };
    let named = &manifests(&table, &list(1, "m"), &[], &mut { Room::WHOLE }).unwrap()[0];
    // Four manifests of one table, whose files are held together.
    let read = |file: &[u8]| {
        let (mut files, mut room) = (TableFiles::default(), Room::WHOLE);
        let mut named = named.clone();
        named.length = file.len() as u64;
        (0..4).try_for_each(|_| files.read(&table, &named, file, &[&column], &mut room))
    };
    for path in paths {
        refused_in_time("manifests", |size| manifest(size, path, 0), read);
    }
    refused_in_time("bounds", |size| manifest(1, "p", size), read);
}
