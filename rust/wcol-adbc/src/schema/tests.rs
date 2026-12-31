use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Barrier;
use std::thread;

use super::*;
use crate::change::NothingToDo::{Failure, Fine};
use crate::folder::Folder;

/// A database of its own for a test, gone with it.
struct Database(PathBuf);

impl Database {
    fn new(test: &str) -> Self {
        let name = format!("wcol-adbc-schema-{}-{test}", process::id());
        let folder = std::env::temp_dir().join(name);
        fs::create_dir_all(&folder).unwrap();
        // As the driver has it, whose links are followed.
        Self(fs::canonicalize(folder).unwrap())
    }

    fn folder(&self) -> Folder {
        Folder::open(self.0.to_str().unwrap()).unwrap()
    }

    fn all(&self, folder: &str) -> Vec<String> {
        let mut all = all(&self.0.join(folder)).unwrap();
        all.sort();
        all
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn main() -> SchemaName {
    SchemaName::default()
}

fn table() -> TableName {
    TableName::new("t").unwrap()
}

/// An export of `rows`, for a file that no query reads.
fn export(rows: &'static str) -> impl FnOnce(&Path) -> WcolResult<u64> {
    move |to| {
        assert!(!to.exists(), "an export replaces nothing");
        fs::write(to, rows).map_err(|err| path_failed(to, err))?;
        Ok(1)
    }
}

/// The process ends when the new file is whole and has not the table's name: nothing after that
/// runs, as after a panic.
#[test]
fn a_crash_before_a_new_file_has_its_name_leaves_the_old_table() {
    let database = Database::new("crash");
    let folder = database.folder();
    folder.make_schema(&main(), Failure).unwrap();
    let schema = folder.schema(&main()).unwrap();
    schema
        .create(&table(), Existing::Refused, export("old"))
        .unwrap();
    let crashed = catch_unwind(AssertUnwindSafe(|| {
        schema.create(&table(), Existing::Replaced, |to| {
            fs::write(to, "new").unwrap();
            // And one of an export's, which are folders.
            let export = to.with_file_name(".t.parquet.wcol-1");
            fs::create_dir(&export).unwrap();
            fs::write(export.join("part-00000.parquet"), "new").unwrap();
            panic!("the process ends");
        })
    }));
    assert!(crashed.is_err());
    assert_eq!(database.all("main").len(), 4);

    // The table is the old one, and the only one.
    let file = database.0.join("main/t.parquet");
    assert_eq!(fs::read_to_string(&file).unwrap(), "old");
    assert_eq!(schema.tables().unwrap().len(), 1);
    schema
        .create(&table(), Existing::Replaced, export("newer"))
        .unwrap();
    assert_eq!(fs::read_to_string(&file).unwrap(), "newer");
    // What it left is in nobody's way, and goes with the schema.
    schema.drop_table(&table()).unwrap();
    schema.drop().unwrap();
    assert!(database.all("").is_empty());
}

#[test]
fn a_crash_before_a_new_schema_has_its_name_leaves_none() {
    let database = Database::new("crash-schema");
    let folder = database.folder();
    let hidden = database.0.join(unfinished("main"));
    fs::create_dir(&hidden).unwrap();
    fs::File::create(hidden.join(MARK)).unwrap();
    assert!(folder.schemas().unwrap().is_empty() && folder.tables().unwrap().is_empty());
    folder.make_schema(&main(), Failure).unwrap();
    assert_eq!(folder.schemas().unwrap().len(), 1);

    // One that ends as it drops a schema leaves an empty folder, which is nobody's.
    fs::remove_file(database.0.join("main").join(MARK)).unwrap();
    assert!(folder.schemas().unwrap().is_empty());
    folder.make_schema(&main(), Failure).unwrap();
    assert_eq!(database.all("main"), [MARK]);
}

/// What `times` threads that begin at once each give.
fn at_once<T: Send>(times: usize, run: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let (barrier, run) = (Barrier::new(times), &run);
    thread::scope(|scope| {
        let ran: Vec<_> = (0..times)
            .map(|at| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    run(at)
                })
            })
            .collect();
        ran.into_iter().map(|ran| ran.join().unwrap()).collect()
    })
}

#[test]
fn of_several_that_make_one_schema_at_once_one_does() {
    let database = Database::new("race");
    let folder = database.folder();
    for _ in 0..200 {
        let made = at_once(4, |at| {
            // Of two spellings, on any disk.
            let name = SchemaName::new(["main", "Main"][at % 2]).unwrap();
            folder.make_schema(&name, [Failure, Fine][at / 2])
        });
        let (failure, fine) = made.split_at(2);
        assert!(fine.iter().all(Result::is_ok), "{fine:?}");
        let exists = |made: &&_| matches!(made, Err(Unchanged::Exists(_)));
        let refused = failure.iter().filter(exists).count();
        assert_eq!(refused + failure.iter().flatten().count(), 2, "{failure:?}");
        assert!(refused > 0);
        assert_eq!(database.all(""), ["main"]);
        assert_eq!(database.all("main"), [MARK]);
        folder.schema(&main()).unwrap().drop().unwrap();
    }
}

/// Either the table is there with its schema, or neither is.
#[test]
fn a_schema_dropped_while_a_table_is_made_in_it_loses_no_table() {
    let database = Database::new("drop-race");
    let folder = database.folder();
    for round in 0..200 {
        folder.make_schema(&main(), Fine).unwrap();
        let existing = [Existing::Refused, Existing::Replaced][round % 2];
        let made = at_once(2, |at| {
            let schema = folder.schema(&main())?;
            match at {
                0 => schema.drop().map(|()| 0),
                _ => schema.create(&table(), existing, export("rows")),
            }
        });
        if made[1].is_ok() {
            assert!(made[0].is_err(), "{made:?}");
            let schema = folder.schema(&main()).unwrap();
            assert_eq!(schema.tables().unwrap().len(), 1);
            schema.drop_table(&table()).unwrap();
        }
        if let Ok(schema) = folder.schema(&main()) {
            schema.drop().unwrap();
        }
        assert!(database.all("").is_empty(), "{:?}", database.all(""));
    }
}
