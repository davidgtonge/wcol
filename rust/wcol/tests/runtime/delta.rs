//! Delta tables in folders on this machine: a query of one answers as the same query of the rows
//! that its log says it has. Most logs are written here by hand, and their data files by WCOL;
//! `tests/fixtures/delta` has tables that Spark wrote.

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde_json::{json, Value};
use wcol::export::Target;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::{ErrorClass, Executor, Order, Threads, WcolError, WcolResult};

const PEOPLE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/features/people.parquet"
);

/// Rows 3, 4, 7, 11, 18 and 29 of a file, in the log.
const IN_LOG: &str = "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L";

/// The same in a file, after its first byte, which says the file's version.
const IN_FILE: &str =
    "010000002cd1d339640100000000000000000000003a3000000100000000000500100000000300\
                       040007000b0012001d00acd74a79";

/// The ids of a second file, after those of `people`, which may be NULL as those may.
const LATER: &str = "CASE WHEN id >= 0 THEN id + 40 END";

/// A new folder for a Delta table, removed when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wcol-delta-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join("_delta_log")).unwrap();
        Self(path)
    }

    /// Write what `sql` selects of the table `people` as a data file.
    fn file(&self, name: &str, sql: &str) {
        let query = query(vec![Table::new("people", vec![PEOPLE.into()])], sql).unwrap();
        let target = Target::File(self.0.join(name));
        let never = AtomicBool::new(false);
        query
            .export(target, None, Threads::new(2), &never)
            .map(drop)
            .unwrap();
    }

    fn commit(&self, version: u64, actions: &[Value]) {
        let lines: String = actions.iter().map(|action| format!("{action}\n")).collect();
        let name = format!("_delta_log/{version:020}.json");
        fs::write(self.0.join(name), lines).unwrap();
    }

    fn json(&self, sql: &str) -> WcolResult<Value> {
        json_of(vec![Table::new("t", vec![self.0.clone()])], sql)
    }

    /// Why no query of it is answered.
    fn why(&self) -> (ErrorClass, String) {
        let why = self.json("SELECT COUNT(*) FROM t").unwrap_err();
        (why.class(), why.to_string())
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn query(tables: Vec<Table>, sql: &str) -> WcolResult<Query> {
    let tables = Arc::new(Tables::open(tables)?);
    Ok(Query::new(tables, sql, Limits::new(2, 1 << 30)))
}

fn json_of(tables: Vec<Table>, sql: &str) -> WcolResult<Value> {
    let ran = query(tables, sql)?.json(0, Executor::Single(Order::Tiers))?;
    Ok(serde_json::from_str(&ran.json).unwrap())
}

fn field(name: &str, of: &str) -> Value {
    json!({"name": name, "type": of, "nullable": true, "metadata": {}})
}

fn protocol() -> Value {
    json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors", "columnMapping"],
    }})
}

fn metadata(fields: &[Value], partitions: &[&str], mode: &str) -> Value {
    json!({"metaData": {
        "id": "a", "format": {"provider": "parquet", "options": {}},
        "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
        "partitionColumns": partitions, "configuration": {"delta.columnMapping.mode": mode},
    }})
}

fn add(path: &str) -> Value {
    json!({"add": {"path": path, "partitionValues": {}, "size": 1, "dataChange": true}})
}

fn remove(path: &str) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 1, "dataChange": true}})
}

fn with_vector(mut add: Value, kind: &str, at: &str, offset: Option<u64>) -> Value {
    add["add"]["deletionVector"] = json!({
        "storageType": kind, "pathOrInlineDv": at, "offset": offset, "sizeInBytes": 44,
        "cardinality": 6,
    });
    add
}

const QUERIES: [&str; 5] = [
    "SELECT COUNT(*), SUM(id), COUNT(city), SUM(score) FROM t",
    "SELECT id, name, city, score FROM t ORDER BY id",
    "SELECT id FROM t WHERE id BETWEEN 2 AND 45 ORDER BY id DESC LIMIT 7",
    "SELECT city, COUNT(*) AS n, MAX(name) FROM t GROUP BY city ORDER BY city",
    "SELECT t.id, p.day FROM t JOIN people AS p ON t.id = p.id WHERE p.day > DATE '2020-01-03' \
     ORDER BY t.id",
];

#[test]
fn a_table_answers_as_the_rows_its_log_says_it_has() {
    let folder = Folder::new("rows");
    folder.file("a.parquet", "SELECT id, name, city FROM people ORDER BY id");
    // Its columns in another order, one more, and a name that the log writes as a URI does.
    folder.file(
        "b c.parquet",
        &format!("SELECT score, city, name, {LATER} AS id FROM people ORDER BY people.id"),
    );
    folder.file("gone.parquet", "SELECT id, name, city FROM people");
    let bytes: Vec<u8> = (0..IN_FILE.len() / 2)
        .map(|at| u8::from_str_radix(&IN_FILE[2 * at..2 * at + 2], 16).unwrap())
        .collect();
    let vector = "deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";
    fs::write(folder.0.join(vector), bytes).unwrap();

    let three = [
        field("id", "long"),
        field("name", "string"),
        field("city", "string"),
    ];
    let four = [&three[..], &[field("score", "double")]].concat();
    let first = [
        protocol(),
        metadata(&three, &[], "none"),
        add("gone.parquet"),
    ];
    folder.commit(0, &first);
    folder.commit(1, &[remove("gone.parquet"), add("a.parquet")]);
    folder.commit(
        2,
        &[metadata(&four, &[], "none"), add("b%20c.parquet"), {
            json!({"commitInfo": {"operation": "WRITE"}})
        }],
    );
    folder.commit(
        3,
        &[
            remove("a.parquet"),
            with_vector(add("a.parquet"), "i", IN_LOG, None),
            remove("b%20c.parquet"),
            with_vector(add("b%20c.parquet"), "u", "^-aqEH.-t@S}K{vb[*k^", Some(1)),
        ],
    );

    let rows = Folder::new("rows-alone");
    let kept = "FROM people WHERE id NOT IN (3, 4, 7, 11, 18, 29)";
    rows.file(
        "rows.parquet",
        &format!("SELECT id, name, city, CASE WHEN id < 0 THEN score END AS score {kept}"),
    );
    rows.file(
        "more.parquet",
        &format!("SELECT {LATER} AS id, name, city, score {kept}"),
    );
    let alone = ["rows.parquet", "more.parquet"].map(|name| rows.0.join(name));
    for sql in QUERIES {
        let of = |files: &[PathBuf]| {
            let people = Table::new("people", vec![PEOPLE.into()]);
            let ran = json_of(vec![Table::new("t", files.to_vec()), people], sql);
            ran.unwrap()
        };
        assert_eq!(of(std::slice::from_ref(&folder.0)), of(&alone), "{sql}");
    }
    let count = folder.json("SELECT COUNT(*) FROM t").unwrap();
    assert_eq!(count["rows"], json!([[68]]));
}

#[test]
fn a_mapped_column_has_the_name_that_the_table_gives_it() {
    let folder = Folder::new("mapped");
    folder.file(
        "a.parquet",
        "SELECT id AS \"col-1\", name AS \"col-2\" FROM people WHERE id < 3",
    );
    let mapped = |name: &str, of: &str, id: u32| {
        let mut field = field(name, of);
        field["metadata"] = json!({
            "delta.columnMapping.id": id, "delta.columnMapping.physicalName": format!("col-{id}"),
        });
        field
    };
    let fields = [mapped("who", "string", 2), mapped("n", "long", 1)];
    let actions = [protocol(), metadata(&fields, &[], "name"), add("a.parquet")];
    folder.commit(0, &actions);
    let all = folder.json("SELECT * FROM t ORDER BY n").unwrap();
    let rows = json!([["person 0", 0], ["person 1", 1], ["person 2", 2]]);
    assert_eq!(all, json!({"columns": ["who", "n"], "rows": rows}));
}

#[test]
fn a_table_without_files_has_columns_and_no_rows() {
    let folder = Folder::new("empty");
    let fields = [field("id", "long"), field("name", "string")];
    folder.commit(0, &[protocol(), metadata(&fields, &[], "none")]);
    let all = folder.json("SELECT * FROM t").unwrap();
    assert_eq!(all, json!({"columns": ["id", "name"], "rows": []}));
    let sql = "SELECT COUNT(*), SUM(id) FROM t WHERE name = 'a'";
    assert_eq!(folder.json(sql).unwrap()["rows"], json!([[0, null]]));
}

/// A program that keeps tables open asks this before it uses them again.
#[test]
fn a_table_with_a_newer_version_is_not_current() {
    let folder = Folder::new("newer");
    folder.file("a.parquet", "SELECT id FROM people WHERE id < 3");
    let head = [protocol(), metadata(&[field("id", "long")], &[], "none")];
    folder.commit(0, &[&head[..], &[add("a.parquet")]].concat());
    let open = || Tables::open(vec![Table::new("t", vec![folder.0.clone()])]).unwrap();
    let tables = open();
    assert!(tables.current());
    folder.commit(1, &[remove("a.parquet")]);
    assert!(!tables.current());
    assert!(open().current());
}

#[test]
fn a_table_that_cannot_be_read_whole_is_refused() {
    let folder = Folder::new("refused");
    folder.file("a.parquet", "SELECT id FROM people WHERE id < 3");
    let fields = [field("id", "long"), field("city", "string")];
    let first = |partitions: &[&str], actions: &[Value]| {
        let head = [protocol(), metadata(&fields, partitions, "none")];
        folder.commit(0, &[&head[..], actions].concat());
    };
    let named = |why: &str| why.starts_with(&folder.0.display().to_string());

    // The file does not have the column, whose value is in the log alone.
    let mut partitioned = add("a.parquet");
    partitioned["add"]["partitionValues"] = json!({"city": "Oslo"});
    first(&["city"], &[partitioned]);
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::Refused);
    assert!(named(&why) && why.contains("column city"), "{why}");

    first(&[], &[add("../a.parquet")]);
    assert!(matches!(folder.why(), (ErrorClass::Refused, _)));
    first(&[], &[add("missing.parquet")]);
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::BadInput);
    assert!(why.contains("missing.parquet"), "{why}");

    let log = folder.0.join("_delta_log");
    let from = log.join("00000000000000000000.json");
    fs::rename(from, log.join("00000000000000000008.json")).unwrap();
    fs::write(log.join("00000000000000000007.checkpoint.parquet"), b"").unwrap();
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::Refused);
    assert!(named(&why) && why.contains("checkpoint"), "{why}");

    fs::remove_dir_all(log).unwrap();
    let why: WcolError = folder.json("SELECT id FROM t").unwrap_err();
    assert_eq!(why.class(), ErrorClass::BadInput);
}

const WRITTEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/delta");

/// The tables that Spark wrote and WCOL reads whole, each with how many rows it has.
const READ: [(&str, usize); 8] = [
    ("basic-with-inserts-deletes-checkpoint", 41),
    ("basic-with-inserts-merge", 140),
    ("basic-with-inserts-updates", 100),
    ("data-reader-primitives", 11),
    ("log-replay-dv-key-cases", 47),
    ("log-replay-special-characters", 0),
    ("multi-part-checkpoint", 31),
    ("only-checkpoint-files", 25),
];

/// The others, each with what its refusal names.
const NOT_READ: [(&str, &str); 8] = [
    ("data-reader-partition-values", "leaves to its partition"),
    ("data-reader-timestamp_ntz", "leaves to its partition"),
    ("dv-partitioned-with-checkpoint", "leaves to its partition"),
    ("dv-with-columnmapping", "leaves to its partition"),
    ("kernel-timestamp-int96", "leaves to its partition"),
    // Their timestamps are INT96.
    ("table-with-columnmapping-mode-id", "column TimestampType"),
    ("table-with-columnmapping-mode-name", "column TimestampType"),
    ("versions-not-contiguous", "lacks commit 1"),
];

/// `rows` in an order that does not depend on which file a row came from.
fn sorted(ran: &Value) -> Vec<String> {
    let rows = ran["rows"].as_array().unwrap();
    let mut rows: Vec<String> = rows.iter().map(Value::to_string).collect();
    rows.sort_unstable();
    rows
}

#[test]
fn a_table_that_spark_wrote_has_the_rows_that_come_with_it() {
    for (name, count) in READ {
        let folder = PathBuf::from(WRITTEN).join(name);
        let all = |files| json_of(vec![Table::new("t", files)], "SELECT * FROM t").unwrap();
        let read = all(vec![folder.join("delta")]);
        let expected = fs::read_dir(folder.join("expected")).unwrap();
        let expected = all(expected.map(|file| file.unwrap().path()).collect());
        assert_eq!(read["columns"], expected["columns"], "{name}");
        assert_eq!(sorted(&read), sorted(&expected), "{name}");
        assert_eq!(sorted(&read).len(), count, "{name}");
    }
}

#[test]
fn a_table_that_spark_wrote_and_wcol_cannot_read_is_refused() {
    for (name, says) in NOT_READ {
        let folder = PathBuf::from(WRITTEN).join(name).join("delta");
        let why = json_of(
            vec![Table::new("t", vec![folder])],
            "SELECT COUNT(*) FROM t",
        );
        let why = why.unwrap_err().to_string();
        assert!(why.contains(says), "{name}: {why}");
    }
}

#[test]
fn the_command_takes_a_tables_folder_for_a_file() {
    let folder = Folder::new("command");
    folder.file("a.parquet", "SELECT id FROM people WHERE id < 30");
    let head = [protocol(), metadata(&[field("id", "long")], &[], "none")];
    let deleted = with_vector(add("a.parquet"), "i", IN_LOG, None);
    folder.commit(0, &[&head[..], &[deleted]].concat());
    let ran = Command::new(env!("CARGO_BIN_EXE_wcol"))
        .arg(&folder.0)
        .args(["SELECT COUNT(*) AS n FROM t", "--table", "t"])
        .output()
        .expect("the command runs");
    let printed = String::from_utf8_lossy(&ran.stdout);
    assert_eq!(printed, "{\"columns\":[\"n\"],\"rows\":[[24]]}\n");
}
