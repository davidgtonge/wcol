//! Delta tables in folders on this machine: a query of one answers as the same query of the rows
//! that its log says it has. Most logs are written here by hand, and their data files by WCOL;
//! `tests/fixtures/delta` has tables that Spark wrote.

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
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

    /// A copy of the table that Spark wrote at `name`, in which files may be changed.
    fn copied(name: &str) -> Self {
        static COPIES: AtomicU32 = AtomicU32::new(0);
        let copy = Self::new(&format!(
            "{}-{name}",
            COPIES.fetch_add(1, Ordering::Relaxed)
        ));
        let from = PathBuf::from(WRITTEN).join(name).join("delta");
        for (from, to) in [
            (from.clone(), copy.0.clone()),
            (from.join("_delta_log"), copy.0.join("_delta_log")),
        ] {
            for file in fs::read_dir(from).unwrap().map(Result::unwrap) {
                if file.file_type().unwrap().is_file() {
                    fs::copy(file.path(), to.join(file.file_name())).unwrap();
                }
            }
        }
        copy
    }

    /// Remove the commits up to that of `version`, as a clean-up of the log does.
    fn clean_up(&self, version: u64) {
        for version in 0..=version {
            fs::remove_file(self.log(&format!("{version:020}.json"))).unwrap();
        }
    }

    fn log(&self, file: &str) -> PathBuf {
        self.0.join("_delta_log").join(file)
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
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::BadInput);
    assert!(named(&why) && why.contains("lacks commit 0"), "{why}");
    // A checkpoint whose actions are in files of their own.
    let other = "00000000000000000007.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet";
    fs::write(log.join(other), b"").unwrap();
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::Refused);
    assert!(
        named(&why) && why.contains("the checkpoint of version 7"),
        "{why}"
    );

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

/// Those of `READ` with a checkpoint, and its version.
const SAVED: [(&str, u64); 3] = [
    ("basic-with-inserts-deletes-checkpoint", 10),
    ("multi-part-checkpoint", 1),
    ("only-checkpoint-files", 2),
];

const ALL: &str = "SELECT * FROM t";

#[test]
fn a_table_whose_old_commits_are_gone_is_read_from_its_checkpoint() {
    for (name, version) in SAVED {
        let folder = Folder::copied(name);
        let whole = folder.json(ALL).unwrap();
        let (_, count) = READ.into_iter().find(|read| read.0 == name).unwrap();
        assert_eq!(sorted(&whole).len(), count, "{name}");
        folder.clean_up(version);
        let cleaned = folder.json(ALL).unwrap();
        assert_eq!(cleaned["columns"], whole["columns"], "{name}");
        assert_eq!(sorted(&cleaned), sorted(&whole), "{name}");
        // And from the commits alone, as before there was a checkpoint.
        let commits = Folder::copied(name);
        for file in fs::read_dir(commits.0.join("_delta_log")).unwrap() {
            let file = file.unwrap();
            if file.file_name().to_string_lossy().contains(".checkpoint.") {
                fs::remove_file(file.path()).unwrap();
            }
        }
        assert_eq!(
            sorted(&commits.json(ALL).unwrap()),
            sorted(&whole),
            "{name}"
        );
    }
}

/// What a later commit says of a file, and of the table's columns, is so in place of what the
/// checkpoint does.
#[test]
fn commits_after_a_checkpoint_are_read_over_it() {
    let folder = Folder::copied("only-checkpoint-files");
    folder.clean_up(2);
    let whole = folder.json(ALL).unwrap();
    let [column] = whole["columns"].as_array().unwrap().as_slice() else {
        panic!("{whole}");
    };
    let column = column.as_str().unwrap();
    folder.file(
        "more.parquet",
        &format!("SELECT {LATER} AS \"{column}\", city FROM people WHERE id < 3"),
    );
    folder.commit(3, &[add("more.parquet")]);
    let more = folder.json(ALL).unwrap();
    assert_eq!(sorted(&more).len(), sorted(&whole).len() + 3);

    let fields = [field(column, "long"), field("city", "string")];
    folder.commit(4, &[protocol(), metadata(&fields, &[], "none")]);
    let wider = folder.json(ALL).unwrap();
    assert_eq!(wider["columns"], json!([column, "city"]));
    assert_eq!(sorted(&wider).len(), sorted(&more).len());

    let files = fs::read_dir(&folder.0).unwrap().map(Result::unwrap);
    let old = files.filter_map(|file| file.file_name().into_string().ok());
    let old = old.filter(|name| name.starts_with("part-"));
    let removes: Vec<Value> = old.map(|name| remove(&name)).collect();
    folder.commit(5, &removes);
    assert_eq!(sorted(&folder.json(ALL).unwrap()).len(), 3);
    folder.commit(6, &[remove("more.parquet")]);
    let none = json!({"columns": [column, "city"], "rows": []});
    assert_eq!(folder.json(ALL).unwrap(), none);
}

#[test]
fn a_checkpoint_without_a_part_is_used_by_no_query() {
    let folder = Folder::copied("multi-part-checkpoint");
    let whole = folder.json(ALL).unwrap();
    let part = "00000000000000000001.checkpoint.0000000002.0000000002.parquet";
    fs::remove_file(folder.log(part)).unwrap();
    assert_eq!(sorted(&folder.json(ALL).unwrap()), sorted(&whole));
    folder.clean_up(1);
    let (class, why) = folder.why();
    assert_eq!(class, ErrorClass::BadInput);
    assert!(
        why.contains("parts of the checkpoint of version 1"),
        "{why}"
    );

    // An older one that is whole, and the commits since.
    let folder = Folder::copied("only-checkpoint-files");
    let whole = folder.json(ALL).unwrap();
    let newest = "00000000000000000002.checkpoint";
    let part = folder.log(&format!("{newest}.0000000001.0000000002.parquet"));
    fs::rename(folder.log(&format!("{newest}.parquet")), part).unwrap();
    folder.clean_up(1);
    assert_eq!(sorted(&folder.json(ALL).unwrap()), sorted(&whole));
}

#[test]
fn a_damaged_checkpoint_is_an_error_even_where_every_commit_is_left() {
    for cleaned in [true, false] {
        let folder = Folder::copied("basic-with-inserts-deletes-checkpoint");
        if cleaned {
            folder.clean_up(10);
        }
        let name = "00000000000000000010.checkpoint.parquet";
        let whole = fs::read(folder.log(name)).unwrap();
        for len in [0, 3, 12, whole.len() / 2, whole.len() - 1] {
            fs::write(folder.log(name), &whole[..len]).unwrap();
            let (class, why) = folder.why();
            assert_eq!(class, ErrorClass::BadInput, "{len} bytes: {why}");
            assert!(why.contains(name), "{why}");
        }
        let mut damaged = whole.clone();
        damaged[4..whole.len() / 2].fill(0xff);
        fs::write(folder.log(name), damaged).unwrap();
        assert_eq!(folder.why().0, ErrorClass::BadInput);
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
