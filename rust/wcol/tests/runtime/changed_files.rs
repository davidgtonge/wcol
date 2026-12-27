//! A file that changes while a query reads it: however the query is run, it ends with an error
//! that says so, and an export leaves nothing. A file that only got another name or other
//! permissions is still read.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use wcol::export::{Options, Progress, Target, Unfinished};
use wcol::query::{Batch, Limits, Query, Table, Tables};
use wcol::{ErrorClass, Executor, Order, Threads, WcolError, WcolResult};

/// The ways to run a query, of which an export writes in a folder.
type Way = fn(&Query, &Path) -> WcolResult<()>;

const WAYS: [(&str, Way); 5] = [
    ("JSON on one thread", |query, _| {
        query.json(0, Executor::Single(Order::Tiers)).map(drop)
    }),
    ("JSON", |query, _| query.json(0, threads().into()).map(drop)),
    ("rows", |query, _| {
        query.rows(threads(), &AtomicBool::new(false), |_| {
            Ok(|_: Batch| Ok(()))
        })
    }),
    ("export to a file", |query, folder| {
        export(query, Target::File(folder.join("out.parquet")))
    }),
    ("export to a folder", |query, folder| {
        export(query, Target::Folder(folder.join("out")))
    }),
];

/// One graph reads the file; and a step does before the last graph.
const QUERIES: [&str; 2] = [
    "SELECT n, s FROM t",
    "SELECT n FROM t WHERE e = (SELECT MAX(e + 1) - 1 FROM t)",
];

fn threads() -> Threads {
    Threads::new(2)
}

fn export(query: &Query, target: Target) -> WcolResult<()> {
    let begin = || Unfinished::begin(target.clone(), &Progress::default());
    let never = AtomicBool::new(false);
    let ran = query.export(
        &target,
        &Options::default(),
        threads().into(),
        &never,
        begin,
    );
    ran.map(drop)
}

/// A new folder with a copy of a fixture in it, removed when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wcol-changed-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    /// The copy, last written to an hour ago: a clock's tick may hold two writes made at once.
    fn source(&self) -> PathBuf {
        let path = self.0.join("source.parquet");
        fs::write(&path, fixture()).unwrap();
        let file = File::options().write(true).open(&path).unwrap();
        let hour = Duration::from_secs(3600);
        file.set_modified(SystemTime::now() - hour).unwrap();
        path
    }

    fn names(&self) -> Vec<String> {
        let entries = fs::read_dir(&self.0).unwrap();
        let name = |entry: std::io::Result<fs::DirEntry>| entry.unwrap().file_name();
        entries.map(|e| name(e).into_string().unwrap()).collect()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture() -> Vec<u8> {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/ranges/duckdb_ranges.parquet"
    );
    fs::read(path).unwrap()
}

/// `sql` over the file at `path`, open and its footer read.
fn open(path: &Path, sql: &str) -> Query {
    let table = Table {
        name: "t".into(),
        files: vec![path.into()],
        types: Vec::new(),
        uncut: false,
    };
    Query {
        tables: Arc::new(Tables::open(vec![table]).unwrap()),
        sql: sql.into(),
        limits: Limits {
            scans: 2,
            memory: 1 << 30,
        },
    }
}

#[test]
fn a_file_that_changes_fails_the_query_that_reads_it() {
    let folder = Folder::new("written");
    let whole = fixture();
    let mut damaged = whole.clone();
    // Its pages, between the magic and the footer.
    let end = whole.len() - 8;
    let footer = u32::from_le_bytes(whole[end..end + 4].try_into().unwrap());
    damaged[4..end - footer as usize].fill(0xff);
    // The bytes it had, of which every read succeeds, and others, which fail a graph.
    for bytes in [&whole, &damaged] {
        for sql in QUERIES {
            for (way, run) in WAYS {
                let path = folder.source();
                let query = open(&path, sql);
                fs::write(&path, bytes).unwrap();
                let why = format!("{}: it changed while a query read it", path.display());
                let changed = WcolError::new(ErrorClass::Retryable, why).of_source(0);
                assert_eq!(run(&query, &folder.0), Err(changed), "{way}: {sql}");
                assert_eq!(folder.names(), ["source.parquet"], "{way}: {sql}");
            }
        }
    }
}

/// Which changes the file's change time, and none of its bytes.
#[cfg(unix)]
#[test]
fn a_file_with_another_name_or_permissions_is_still_read() {
    use std::os::unix::fs::PermissionsExt;
    for (at, (way, run)) in WAYS.into_iter().enumerate() {
        let folder = Folder::new(&format!("renamed-{at}"));
        let path = folder.source();
        let query = open(&path, QUERIES[0]);
        fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
        fs::rename(&path, folder.0.join("renamed.parquet")).unwrap();
        fs::write(&path, b"another file of its name").unwrap();
        assert_eq!(run(&query, &folder.0), Ok(()), "{way}");
    }
}
