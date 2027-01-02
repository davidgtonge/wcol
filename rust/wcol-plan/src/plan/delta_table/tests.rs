use super::*;
use serde_json::{json, Value};
use std::sync::Arc;
use wcol_iceberg::Column;
use wcol_parquet::footer;
use wcol_parquet::footer_plan::{Chunk, SplitHint};

/// The names of a log's files: `commits` of them, from the first.
fn names(commits: u64) -> Vec<String> {
    (0..commits).map(commit_name).collect()
}

/// A field of a schema, whose files call it `physical` where columns are mapped.
fn field(name: &str, of: Value, id: i32, physical: &str) -> Value {
    json!({"name": name, "type": of, "nullable": true, "metadata": {
        "delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical,
    }})
}

/// The first commit of a table of `fields`, mapped by `mode`, with `actions`.
fn first(fields: &[Value], mode: &str, actions: &[Value]) -> String {
    let features = ["columnMapping", "deletionVectors"];
    let head = [
        json!({"protocol": {"minReaderVersion": 3, "readerFeatures": features}}),
        json!({"metaData": {
            "format": {"provider": "parquet"}, "partitionColumns": [],
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "configuration": {"delta.columnMapping.mode": mode},
        }}),
    ];
    let lines = head.iter().chain(actions).map(Value::to_string);
    lines.collect::<Vec<_>>().join("\n")
}

fn longs(names: &[&str]) -> Vec<Value> {
    let field = |name: &&str| field(name, json!("long"), 1, name);
    names.iter().map(field).collect()
}

fn add(path: &str) -> Value {
    json!({"add": {"path": path, "partitionValues": {}}})
}

/// The table of one commit, which needs nothing else read.
fn table(commit: &str) -> DeltaTable {
    match read_table(&names(1), &[commit.as_bytes()]).unwrap() {
        DeltaRead::Whole(table) => table,
        next => panic!("{next:?}"),
    }
}

/// A data file without rows whose leaves are `columns`, each of a name and a field id.
fn file(columns: &[(&str, Option<i32>)]) -> TableFile {
    let leaves = columns.iter().map(|&(name, id)| {
        let column = Column {
            id: id.unwrap_or_default(),
            name: name.into(),
            required: false,
            column_type: ColumnType::Long,
            initial_default: None,
        };
        (column, id)
    });
    let (columns, field_ids): (Vec<_>, Vec<_>) = leaves.unzip();
    TableFile::Parquet(Arc::new(Plan {
        row_groups: vec![10],
        rows: 10,
        chunks: chunks(columns.len()),
        split_hints: vec![SplitHint::Unknown; columns.len()],
        field_ids,
        ..without_rows(&columns)
    }))
}

/// A chunk of each leaf, told apart by its length, from 1.
fn chunks(leaves: usize) -> Vec<Chunk> {
    let chunk = |leaf: usize| Chunk {
        leaf: leaf as u32,
        row_group: 0,
        pages: footer::Chunk {
            len: leaf as u64 + 1,
            ..footer::Chunk::ABSENT
        },
        has_page_index: false,
        int_range: None,
        distinct_count: None,
        null_count: None,
    };
    (0..leaves).map(chunk).collect()
}

/// The names of `file`'s columns, and the length of the chunk that each is read from.
fn read_from(file: &TableFile) -> Vec<(&str, u64)> {
    let file = file.footer().unwrap();
    assert_eq!(file.leaves.len(), file.chunks.len());
    (file.leaves.iter().zip(&file.chunks))
        .map(|(leaf, chunk)| (leaf.name.as_str(), chunk.pages.len))
        .collect()
}

#[test]
fn a_log_is_read_then_its_deletion_vectors_then_the_table_is_whole() {
    let paths = |read: DeltaRead| match read {
        DeltaRead::Next(files) => files,
        whole => panic!("{whole:?}"),
    };
    let listed = [names(2), vec!["_last_checkpoint".into()]].concat();
    let log = paths(read_table(&listed, &[]).unwrap());
    let whole = |path: &str| MetadataFile {
        path: path.into(),
        range: None,
    };
    let commits = [
        whole("_delta_log/00000000000000000000.json"),
        whole("_delta_log/00000000000000000001.json"),
    ];
    assert_eq!(log, commits);

    let vector = |kind: &str, at: &str, offset: Value, size: u64| {
        json!({
            "storageType": kind, "pathOrInlineDv": at, "offset": offset, "sizeInBytes": size,
            "cardinality": 6,
        })
    };
    let in_log = "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L";
    let (mut b, mut c) = (add("b"), add("c"));
    b["add"]["deletionVector"] = vector("i", in_log, Value::Null, 44);
    c["add"]["deletionVector"] = vector("u", "^-aqEH.-t@S}K{vb[*k^", json!(1), 44);
    let first = first(&longs(&["n"]), "none", &[add("a"), b]);
    let second = c.to_string();
    let log = [first.as_bytes(), second.as_bytes()];
    let vectors = paths(read_table(&listed, &log).unwrap());
    let in_file = MetadataFile {
        path: "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin".into(),
        range: Some((1, 52)),
    };
    assert_eq!(vectors, [in_file]);

    // The same bitmap as the log's, between its length and its checksum.
    let blob = blob_of_log();
    let whole = match read_table(&listed, &[log[0], log[1], &blob]).unwrap() {
        DeltaRead::Whole(table) => table,
        next => panic!("{next:?}"),
    };
    assert_eq!(whole.files().collect::<Vec<_>>(), ["a", "b", "c"]);
    let six = vec![3, 4, 7, 11, 18, 29];
    assert_eq!(whole.deleted, [vec![], six.clone(), six]);
    assert_eq!(whole.log_file(), commits[1].path);
    assert_eq!(whole.next_commit(), "_delta_log/00000000000000000002.json");

    let mut damaged = blob;
    damaged[20] ^= 1;
    let error = read_table(&listed, &[log[0], log[1], &damaged]).unwrap_err();
    assert_eq!(error.class(), ErrorClass::BadInput);
    assert!(error.to_string().contains("deleted rows of c: "), "{error}");
}

/// A deletion vector in a file: rows 3, 4, 7, 11, 18 and 29.
fn blob_of_log() -> Vec<u8> {
    let rows = [3_u16, 4, 7, 11, 18, 29];
    let words = [0x6439_d3d1, 1, 0, 0, 12346, 1, 5 << 16, 16_u32];
    let words = words.iter().flat_map(|word| word.to_le_bytes());
    let body: Vec<u8> = words
        .chain(rows.iter().flat_map(|row| row.to_le_bytes()))
        .collect();
    let crc = !body.iter().fold(u32::MAX, |crc, &byte| {
        (0..8).fold(crc ^ u32::from(byte), |crc, _| {
            (crc >> 1) ^ ((crc & 1) * 0xedb8_8320)
        })
    });
    [
        &(body.len() as u32).to_be_bytes()[..],
        &body,
        &crc.to_be_bytes(),
    ]
    .concat()
}

#[test]
fn what_is_not_read_is_refused_and_what_is_damaged_is_bad_input() {
    let class = |names: &[String], read: &[&[u8]]| read_table(names, read).unwrap_err().class();
    let of_v2 = "00000000000000000007.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet";
    assert_eq!(class(&[of_v2.to_string()], &[]), ErrorClass::Refused);
    assert_eq!(class(&names(3)[1..], &[]), ErrorClass::BadInput);
    assert_eq!(class(&names(1), &[b"{"]), ErrorClass::BadInput);
}

#[test]
fn columns_are_found_by_name_and_one_a_file_lacks_is_null() {
    let table = table(&first(&longs(&["a", "b"]), "none", &[add("p"), add("q")]));
    let files = [
        file(&[("gone", None), ("b", None), ("a", None)]),
        // The ids that other writers give say nothing of a table whose columns are not mapped.
        file(&[("a", Some(2))]),
    ];
    let read = table.data_files(&files).unwrap();
    assert_eq!(read_from(&read[0]), [("a", 3), ("b", 2)]);
    assert_eq!(read_from(&read[1]), [("a", 1), ("b", 0)]);
}

#[test]
fn mapped_columns_are_found_by_the_name_or_the_id_they_were_made_with() {
    // `now` was called `then`, which is another column's name now.
    let fields = [
        field("now", json!("long"), 7, "then"),
        field("then", json!("long"), 3, "col-3"),
    ];
    let files = [file(&[("col-3", Some(7)), ("then", Some(3))])];
    let read = |mode| {
        let read = table(&first(&fields, mode, &[add("p")])).data_files(&files);
        let read = read.unwrap();
        read_from(&read[0]).iter().map(|(_, len)| *len).collect()
    };
    let by_name: Vec<u64> = read("name");
    assert_eq!(by_name, [2, 1]);
    let by_id: Vec<u64> = read("id");
    assert_eq!(by_id, [1, 2]);
    let without_ids = [file(&[("col-3", None), ("then", None)])];
    let refused = table(&first(&fields, "id", &[add("p")])).data_files(&without_ids);
    let refused = refused.unwrap_err();
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert!(
        refused.to_string().contains("without field ids"),
        "{refused}"
    );
}

/// Each would be read as NULL, or as another column.
#[test]
fn a_column_that_a_file_may_name_otherwise_is_refused() {
    let point = json!({"type": "struct", "fields": []});
    let nested = [
        field("p", point, 1, "p"),
        field("p.x", json!("long"), 2, "p.x"),
        field("n", json!("long"), 3, "n"),
    ];
    for (fields, leaves, why) in [
        (longs(&["id", "n"]), vec!["ID", "n"], "in another case"),
        (longs(&["n"]), vec!["n", "n"], "twice"),
        (nested.to_vec(), vec!["p.x", "n"], "twice"),
        (longs(&["n"]), vec!["m"], "without any"),
    ] {
        let leaves: Vec<_> = leaves.iter().map(|&name| (name, None)).collect();
        let read = table(&first(&fields, "none", &[add("p")])).data_files(&[file(&leaves)]);
        let refused = read.unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        assert!(refused.to_string().contains(why), "{refused}");
    }
}

const WRITTEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/delta");

/// Read the table that Spark wrote at `name`, as if its log had only the files that `keep` does.
fn written(name: &str, keep: impl Fn(&str) -> bool) -> WcolResult<DeltaTable> {
    let folder = std::path::Path::new(WRITTEN).join(name).join("delta");
    let log = std::fs::read_dir(folder.join(LOG)).unwrap();
    let names = log.map(|file| file.unwrap().file_name().into_string().unwrap());
    let names: Vec<String> = names.filter(|name| keep(name)).collect();
    let mut read: Vec<Vec<u8>> = Vec::new();
    loop {
        let bytes: Vec<&[u8]> = read.iter().map(Vec::as_slice).collect();
        match read_table(&names, &bytes)? {
            DeltaRead::Whole(table) => return Ok(table),
            DeltaRead::Next(files) => read.extend(files.iter().map(|file| {
                let bytes = std::fs::read(folder.join(&file.path)).unwrap();
                match file.range {
                    Some((at, len)) => bytes[at as usize..][..len as usize].to_vec(),
                    None => bytes,
                }
            })),
        }
    }
}

/// Some of these tables' data files have partitions and deleted rows, in files of their own.
#[test]
fn a_checkpoint_makes_the_table_that_the_commits_before_it_do() {
    for (name, version, deleted) in [
        ("basic-with-inserts-deletes-checkpoint", 10, 0),
        ("dv-partitioned-with-checkpoint", 10, 2),
        ("dv-with-columnmapping", 10, 2),
        ("multi-part-checkpoint", 1, 0),
        ("only-checkpoint-files", 2, 0),
    ] {
        let is_checkpoint = |name: &str| name.contains(".checkpoint.");
        let commits = written(name, |file| !is_checkpoint(file)).unwrap();
        assert_eq!(commits.log.checkpoint, None, "{name}");
        let of_it = |file: &str| {
            let of = file.get(..20).and_then(|of| of.parse::<u64>().ok());
            of.is_some_and(|of| of <= version)
        };
        let cleaned = written(name, |file| is_checkpoint(file) || !of_it(file)).unwrap();
        let both = written(name, |_| true).unwrap();
        for saved in [cleaned, both] {
            let from = saved.log.checkpoint.unwrap();
            assert_eq!(from.version, version, "{name}");
            assert_eq!(saved.table, commits.table, "{name}");
            assert_eq!(saved.files, commits.files, "{name}");
            assert_eq!(saved.deleted, commits.deleted, "{name}");
            assert_eq!(saved.log.version(), commits.log.version(), "{name}");
        }
        let rows: usize = commits.deleted.iter().map(Vec::len).sum();
        assert_eq!(rows, deleted, "{name}");
    }
}
