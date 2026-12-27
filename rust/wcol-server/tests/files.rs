//! Queries over files on this machine: alone, with no catalog or store, and beside Iceberg tables.

mod common;
mod warehouse;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use common::TOKEN;
use serde_json::{json, Value};
use wcol::query;
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_remote::stop::Until;
use wcol_server::engine::{Engine, Limits};
use wcol_server::tables::{Table, Version};

const LIMITS: Limits = Limits {
    workers: 2,
    memory: 1 << 30,
    row_cap: 0,
    answer: u64::MAX,
    ahead: 32 << 20,
    time: None,
};

/// A folder of `test`'s own, with nothing in it.
fn folder(test: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

fn files(name: &str, files: &[&Path]) -> Table {
    Table::Files(query::Table {
        name: name.into(),
        files: files.iter().map(|&file| file.into()).collect(),
        types: Vec::new(),
        uncut: false,
    })
}

fn rows(engine: &Engine, tables: &[Version], sql: &str) -> WcolResult<Value> {
    let planned = engine.plan(tables, sql.into(), LIMITS, &Until::Never)?;
    let answer = planned.run(LIMITS.workers)??;
    let answer: Value = serde_json::from_str(&answer.json).unwrap();
    Ok(answer["rows"].clone())
}

#[test]
fn files_need_no_lake_and_join_the_tables_of_one() {
    let folder = folder("joined");
    let names = folder.join("names.csv");
    std::fs::write(&names, "id,name\n100,a\n150,gone\n399,b\n").unwrap();
    let names = files("names", &[&names]);

    let alone = Engine { lake: None };
    let version = alone.locate(&names, None, &Until::Never).unwrap();
    let sql = "SELECT name FROM names WHERE id > 120 ORDER BY name";
    assert_eq!(
        rows(&alone, &[version], sql).unwrap(),
        json!([["b"], ["gone"]])
    );
    let events = warehouse::table("events", "events");
    assert_eq!(
        alone
            .locate(&events, None, &Until::Never)
            .err()
            .unwrap()
            .class(),
        ErrorClass::BadInput
    );

    let engine = warehouse::client(&Arc::new(warehouse::warehouse()), TOKEN);
    let sql = "SELECT names.name FROM events JOIN names ON events.id = names.id ORDER BY name";
    // In either order, as the planner numbers their files together.
    for tables in [[&events, &names], [&names, &events]] {
        let versions = tables.map(|table| engine.locate(table, None, &Until::Never).unwrap());
        assert_eq!(
            rows(&engine, &versions, sql).unwrap(),
            json!([["a"], ["b"]])
        );
    }
}

/// A version stays what it was when it is replaced, and is no answer once it is written over.
#[test]
fn a_file_is_read_as_the_version_that_was_opened() {
    let path = folder("versions").join("t.csv");
    let engine = Engine { lake: None };
    let table = files("t", &[&path]);
    let sum = |version: &Version| {
        rows(
            &engine,
            std::slice::from_ref(version),
            "SELECT SUM(id) FROM t",
        )
    };

    std::fs::write(&path, "id\n1\n2\n").unwrap();
    let first = engine.read(&table, None, &Until::Never).unwrap();
    let held = engine.read(&table, Some(&first), &Until::Never).unwrap();
    let is_same = |a: &Version, b: &Version| match (a, b) {
        (Version::Files(a), Version::Files(b)) => Arc::ptr_eq(a, b),
        _ => false,
    };
    assert!(is_same(&first, &held));

    let next = path.with_extension("next");
    std::fs::write(&next, "id\n10\n20\n30\n").unwrap();
    std::fs::rename(&next, &path).unwrap();
    let second = engine.read(&table, Some(&first), &Until::Never).unwrap();
    assert!(!is_same(&first, &second));
    assert_eq!(sum(&first).unwrap(), json!([[3]]));
    assert_eq!(sum(&second).unwrap(), json!([[60]]));

    std::fs::write(&path, "id\n7\n").unwrap();
    assert_eq!(sum(&second).unwrap_err().class(), ErrorClass::Retryable);
    let third = engine.read(&table, Some(&second), &Until::Never).unwrap();
    assert_eq!(sum(&third).unwrap(), json!([[7]]));
}

struct Running(std::process::Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The command serves files with nothing in its environment.
#[test]
fn the_command_serves_files() {
    let path = folder("command").join("days.csv");
    std::fs::write(&path, "day,code\n2013-07-14,1\n2013-07-15,2\n").unwrap();
    let source = format!("days={}", path.display());
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wcol-server"));
        command.env_clear().args(["--source", &source]);
        command
    };
    let sql = "SELECT code FROM days WHERE day > '2013-07-14'";
    let one = |args: &[&str]| {
        // As the image has it, whose server's settings are not for one query.
        let mut command = command();
        command.env("WCOL_LISTEN", "0.0.0.0:8080");
        let ran = command.args(args).arg(sql).output().unwrap();
        assert!(ran.status.success(), "{ran:?}");
        serde_json::from_slice::<Value>(&ran.stdout).unwrap()["rows"].take()
    };
    assert_eq!(one(&[]), json!([[2]]));
    assert_eq!(one(&["--types", "code=VARCHAR"]), json!([["2"]]));

    let served = command()
        .args(["--listen", "127.0.0.1:0"])
        .stderr(Stdio::piped())
        .spawn();
    let mut served = Running(served.unwrap());
    let mut said = BufReader::new(served.0.stderr.take().unwrap()).lines();
    let line = said.next().unwrap().unwrap();
    let address = line.strip_prefix("listening on ").unwrap();
    let asked = ureq::post(&format!("http://{address}/query")).send_string(sql);
    let answer: Value = serde_json::from_reader(asked.unwrap().into_reader()).unwrap();
    assert_eq!(answer["rows"], json!([[2]]));
    let status = ureq::get(&format!("http://{address}/status")).call();
    let status: Value = serde_json::from_reader(status.unwrap().into_reader()).unwrap();
    assert!(status["tables"]["days"]["age"].is_number(), "{status}");
    assert!(status["s3"].is_null() && status["answered"].is_null());

    for wrong in [["--types", "code=TIME"], ["--listen", "127.0.0.1:0"]] {
        let refused = command().args(wrong).arg(sql).output().unwrap();
        assert!(!refused.status.success(), "{wrong:?}");
    }

    // Whoever asks is told that it is gone, and not where it was.
    std::fs::remove_file(&path).unwrap();
    let folder = path.parent().unwrap().to_str().unwrap();
    loop {
        let status = ureq::get(&format!("http://{address}/status")).call();
        let status = status.unwrap().into_string().unwrap();
        assert!(!status.contains(folder), "{status}");
        if status.contains("could not be read") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}
