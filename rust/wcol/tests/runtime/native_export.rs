//! A query's rows as Parquet files on disk (`wcol::export`), and the `wcol` command's `--output`.
//! Each kind of export is read back by WCOL and has DuckDB's rows, on every executor.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use duckdb::duckdb_answers;
use jobs::{
    fixture_path, hits_subset_path, json_rows, same_answer, staged_answer, staged_tables_answer,
    table_answer, thread_counts, FileRun,
};
use wcol::export::{
    parquet_job, run_export, Exported, Options, Progress, Target, Unfinished, Work, Written,
};
use wcol::native_job::{footer, plan, table_file, NativeTable, Runner};
use wcol_data::catalog::{Logical, PhysicalType, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::{Executor, Order, Source, Threads};
use wcol_parquet::footer::Leaf;
use wcol_parquet::footer_plan::Chunk;
use wcol_parquet::Plan;
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::{JobPlan, ParquetGraph, PlanRequest, Stage};
use wcol_plan::plan::TableFile;

const RANGES: &str = "ranges/duckdb_ranges.parquet";
const NULLS: &str = "duckdb_nulls.parquet";
const TEXT: &str = "text/duckdb_text.parquet";
const TYPES: &str = "types/duckdb_types.parquet";
const BUDGET: u64 = 1 << 30;

/// A new folder of the system's temporary directory, removed with all it holds when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wcol-export-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// The names in it, hidden ones among them.
    fn names(&self) -> Vec<String> {
        names(&self.0)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn names(folder: &Path) -> Vec<String> {
    let entries = fs::read_dir(folder).unwrap();
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// The Parquet files of the export at `path`, in the order of their names.
fn files(path: &Path) -> Vec<PathBuf> {
    if path.is_file() {
        return vec![path.to_path_buf()];
    }
    let entries = names(path).into_iter().map(|name| path.join(name));
    entries.flat_map(|entry| files(&entry)).collect()
}

/// The request to export `sql` over the file `source`, as table `t`, by at most three scans.
fn export_request(
    source: &Path,
    file: &File,
    sql: &str,
    target: &Target,
    options: &Options,
    budget: u64,
) -> WcolResult<PlanRequest> {
    let hints = PlannerHints::native(Some(budget));
    let job = parquet_job(&[NativeTable::one("t")], sql, target, options, hints);
    Ok(PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: vec![table_file(source, file)?],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    })
}

/// Export `sql` over the file `source` ([`export_request`]).
fn export(
    source: &Path,
    sql: &str,
    target: Target,
    options: &Options,
    executor: Executor,
    budget: u64,
) -> WcolResult<Exported> {
    let file = File::open(source).unwrap();
    let request = export_request(source, &file, sql, &target, options, budget)?;
    let job = plan(&request)?;
    let to = Unfinished::begin(target, &Progress::default())?;
    let sources = [Source::File(&file)];
    let on = Runner {
        memory: budget,
        ..Runner::new(&sources, executor)
    };
    run_export(&on, &request, &job, to)
}

/// The rows of `sql` over the export at `path`, one file after another, as JSON arrays.
fn read_back(path: &Path, sql: &str) -> Vec<String> {
    let run = FileRun {
        table: "t",
        types: &[],
        batch_rows: 1024,
        nodes: 1,
        executor: Executor::Single(Order::Tiers),
        budget: Some(BUDGET),
        hash_reducers: None,
    };
    let rows = |file: &PathBuf| json_rows(&staged_answer(file, sql, &run).unwrap(), false);
    files(path).iter().flat_map(rows).collect()
}

fn executors() -> impl Iterator<Item = Executor> {
    std::iter::once(Executor::Single(Order::Tiers)).chain(thread_counts().map(Executor::from))
}

fn threads() -> Executor {
    Executor::Threads(Threads::new(4))
}

/// Exports of a fixture, each with the files its folder has, and the file of DuckDB's answers.
struct Cases {
    fixture: &'static str,
    golden: &'static str,
    exports: &'static [(&'static str, usize)],
}

const CASES: [Cases; 4] = [
    Cases {
        fixture: RANGES,
        golden: "native_export_ranges",
        exports: &[
            // Each scan writes its rows.
            ("SELECT * FROM t WHERE n % 10 = 0", 3),
            // Workers each sort and write a range.
            ("SELECT n, s FROM t WHERE n % 10 = 0 ORDER BY n DESC", 2),
            // One root sorts, or stops.
            ("SELECT s, n FROM t ORDER BY s, n LIMIT 700", 1),
            // Aggregates: of groups, and of all rows.
            (
                "SELECT s, MIN(n) AS low, AVG(e) AS mean FROM t GROUP BY s",
                1,
            ),
            ("SELECT COUNT(*) AS c, MAX(e) AS top FROM t", 1),
            // Joins: of rows as they come, sorted, and grouped.
            (
                "SELECT a.n, b.s FROM t AS a LEFT JOIN t AS b ON a.n = b.n AND b.e > 2 \
                 WHERE a.n % 100 = 0",
                1,
            ),
            (
                "SELECT a.n, b.e FROM t AS a JOIN t AS b ON a.n = b.n ORDER BY a.n LIMIT 50",
                1,
            ),
            (
                "SELECT b.s, COUNT(*) AS c FROM t AS a JOIN t AS b ON a.n = b.n GROUP BY b.s",
                1,
            ),
            // No rows.
            ("SELECT * FROM t WHERE e < 0", 1),
            (
                "SELECT s, COUNT(*) AS c FROM t WHERE e = 1 AND n = 0 GROUP BY s",
                1,
            ),
            // Steps before the last graph: a subquery's rows, and a CTE's table.
            ("SELECT n FROM t WHERE e = (SELECT MAX(e) FROM t)", 1),
            (
                "WITH g AS (SELECT s, COUNT(*) AS c FROM t GROUP BY s) \
                 SELECT c, COUNT(*) AS n FROM g GROUP BY c",
                1,
            ),
        ],
    },
    Cases {
        fixture: NULLS,
        golden: "native_export_nulls",
        exports: &[
            ("SELECT p, d FROM t WHERE d < 20 OR d IS NULL", 3),
            (
                "SELECT d, COUNT(*) AS c, SUM(p) AS total FROM t GROUP BY d",
                1,
            ),
        ],
    },
    Cases {
        fixture: TEXT,
        golden: "native_export_text",
        // NULLs, the empty text, and text not of ASCII.
        exports: &[("SELECT i, d, p, code FROM t", 1)],
    },
    Cases {
        fixture: TYPES,
        golden: "native_export_types",
        // A DATE, and TIMESTAMPs without a time zone and with one.
        exports: &[("SELECT i, d, ts_ms, tz FROM t", 1)],
    },
];

/// Every kind of export, to one file and to a folder of them, on every executor.
#[test]
fn an_export_has_duckdbs_rows() {
    let folder = Folder::new("shapes");
    for cases in &CASES {
        let source = fixture_path(cases.fixture);
        let queries: Vec<&str> = cases.exports.iter().map(|(sql, _)| *sql).collect();
        let answers = duckdb_answers(&source, cases.golden, &queries);
        for ((sql, in_folder), expected) in cases.exports.iter().zip(answers) {
            let count = json_rows(&expected, false).len() as u64;
            for executor in executors() {
                let file = folder.join("one.parquet");
                let many = folder.join("many");
                for (target, path, files_in) in [
                    (Target::File(file.clone()), &file, 1),
                    (Target::Folder(many.clone()), &many, *in_folder),
                ] {
                    let options = Options::default();
                    let exported = export(&source, sql, target, &options, executor, BUDGET)
                        .unwrap_or_else(|err| panic!("{sql}: {err}"));
                    let written = files(path);
                    assert_eq!(written.len(), files_in, "{sql}");
                    let bytes = |file: &PathBuf| fs::metadata(file).unwrap().len();
                    let said = Written {
                        rows: count,
                        bytes: written.iter().map(bytes).sum(),
                        files: files_in,
                    };
                    assert_eq!(exported.written, said, "{sql}");
                    let rows = read_back(path, "SELECT * FROM t").join(",");
                    let rows = format!(r#"{{"rows":[{rows}]}}"#);
                    let ordered = sql.contains("ORDER BY");
                    let same = same_answer(&rows, &expected, ordered);
                    assert!(same, "{sql}, on {executor:?}: {rows}");
                }
                fs::remove_file(&file).unwrap();
                fs::remove_dir_all(&many).unwrap();
                assert!(folder.names().is_empty(), "{sql}");
            }
        }
    }
}

/// The rows of four window tasks, in no order, have several writers: a file each in a folder, or
/// one file between them. They are the rows one task gives.
#[test]
fn window_rows_have_several_writers() {
    let folder = Folder::new("windows");
    let source = fixture_path(RANGES);
    let file = File::open(&source).unwrap();
    let sql = "SELECT n, s, ROW_NUMBER() OVER (PARTITION BY s ORDER BY n) AS r FROM t";
    let written = |target: Target, path: &Path, tasks: u32| {
        let options = Options::default();
        let request = PlanRequest {
            hash_reducers: Some(tasks),
            ..export_request(&source, &file, sql, &target, &options, BUDGET).unwrap()
        };
        let job = plan(&request).unwrap();
        let to = Unfinished::begin(target, &Progress::default()).unwrap();
        let sources = [Source::File(&file)];
        let on = Runner {
            memory: BUDGET,
            ..Runner::new(&sources, threads())
        };
        run_export(&on, &request, &job, to).unwrap();
        let mut rows = read_back(path, "SELECT * FROM t");
        rows.sort_unstable();
        (rows, files(path).len())
    };
    let (one, many) = (folder.join("one.parquet"), folder.join("many"));
    let alone = folder.join("alone.parquet");
    let (rows, _) = written(Target::File(alone.clone()), &alone, 1);
    assert_eq!(rows.len(), 6144);
    assert_eq!(
        written(Target::File(one.clone()), &one, 4),
        (rows.clone(), 1)
    );
    let (split, in_folder) = written(Target::Folder(many.clone()), &many, 4);
    assert_eq!(split, rows);
    assert!((2..=4).contains(&in_folder), "{in_folder} files");
}

/// One file written by three scans keeps what their footers say of its row groups, so a reader
/// skips those it does not need.
#[test]
fn a_joined_file_keeps_its_parts_statistics() {
    let folder = Folder::new("statistics");
    let path = folder.join("all.parquet");
    let target = Target::File(path.clone());
    let source = fixture_path(RANGES);
    export(
        &source,
        "SELECT * FROM t",
        target,
        &Options::default(),
        threads(),
        BUDGET,
    )
    .unwrap();
    let plan = footer(&File::open(&path).unwrap()).unwrap();
    assert_eq!(plan.rows, 6144);
    // `e` is an integer with NULLs, `n` the rows' numbers, `s` a text.
    let before = footer(&File::open(&source).unwrap()).unwrap();
    let nulls = |plan| -> u64 {
        let chunks = chunks_of(plan, "e").into_iter();
        chunks.map(|chunk| chunk.null_count.unwrap()).sum()
    };
    assert_eq!(nulls(&plan), nulls(&before));
    // A scan may take another's row groups, so which rows lie together is not given.
    let ranges: Vec<_> = (chunks_of(&plan, "n").into_iter())
        .map(|chunk| chunk.min_i64.unwrap()..=chunk.max_i64.unwrap())
        .collect();
    assert!((0..6144).all(|n| ranges.iter().any(|range| range.contains(&n))));
    assert!(ranges.iter().all(|range| *range.end() < 6144));
}

fn chunks_of<'a>(plan: &'a Plan, name: &str) -> Vec<&'a Chunk> {
    let named = |chunk: &&Chunk| plan.leaves[chunk.leaf as usize].name == name;
    plan.chunks.iter().filter(named).collect()
}

/// A CSV file's columns keep their types as Parquet, and its rows their values, within a budget
/// that holds little of them as within one that holds them all.
#[test]
fn a_csv_file_converts_to_parquet() {
    let folder = Folder::new("csv");
    let (csv, path) = (folder.join("t.csv"), folder.join("t.parquet"));
    let mut text = String::from("id,name,price,day,at,ok,gone\n");
    for id in 0..200_000 {
        let name = match id % 4 {
            0 => String::new(),
            1 => format!("\"a, {id}\""),
            2 => format!("\"line\nbreak {}\"", id % 9),
            _ => "\"say \"\"hi\"\"\"".into(),
        };
        let (day, second) = (1 + id % 28, id % 60);
        text += &format!(
            "{},{name},{}.25,2024-02-{day:02},2024-02-{day:02} 10:11:{second:02},{},\n",
            id * 40_000_000_000_i64,
            id % 100,
            id % 3 == 0,
        );
    }
    fs::write(&csv, text).unwrap();
    let single = Executor::Single(Order::Tiers);
    let queries = [
        "SELECT COUNT(*), COUNT(name), COUNT(gone), COUNT(DISTINCT name), SUM(id), SUM(price) FROM t",
        "SELECT name, day, at, ok, COUNT(*) AS c, MAX(id) FROM t WHERE price > 50 GROUP BY name, day, at, ok ORDER BY c DESC, name, day, at, ok LIMIT 50",
        "SELECT * FROM t WHERE id < 800000000000 ORDER BY id",
    ];
    for (executor, budget) in [(single, 64 << 20), (threads(), BUDGET)] {
        let target = Target::File(path.clone());
        let options = Options::default();
        let exported = export(&csv, "SELECT * FROM t", target, &options, executor, budget).unwrap();
        assert_eq!(exported.written.rows, 200_000);
        let leaves = &footer(&File::open(&path).unwrap()).unwrap().leaves;
        let types: Vec<_> = leaves
            .iter()
            .map(|leaf| (leaf.physical.code(), leaf.logical))
            .collect();
        let timestamp = Logical::Timestamp {
            unit: TimeUnit::Micros,
            utc: false,
        };
        let text = (6, Logical::String);
        assert_eq!(
            types,
            [
                (2, Logical::None),
                text,
                (5, Logical::None),
                (1, Logical::Date),
                (2, timestamp),
                (0, Logical::None),
                text
            ]
        );
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: 4096,
            nodes: 3,
            executor,
            budget: Some(BUDGET),
            hash_reducers: None,
        };
        for sql in queries {
            let [expected, answer] =
                [&csv, &path].map(|file| table_answer(file, sql, &run).unwrap());
            assert_eq!(
                json_rows(&answer, false),
                json_rows(&expected, false),
                "{sql}"
            );
        }
        fs::remove_file(&path).unwrap();
    }
}

/// `partitionBy` gives each value its folder, and a value's rows are all there: NULL's, the
/// empty text's and those of texts a disk may take for one another.
#[test]
fn rows_go_to_their_values_folders() {
    let folder = Folder::new("partitions");
    let source = fixture_path(TEXT);
    let by = Options {
        partition_by: vec!["d".into()],
        ..Options::default()
    };
    let sql = "SELECT i, d FROM t";
    let counts = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let [expected] = &duckdb_answers(&source, "native_export_partitions", &[counts])[..] else {
        panic!("one query, one answer");
    };
    for (run, executor) in executors().enumerate() {
        let path = folder.join(&run.to_string());
        let target = Target::Folder(path.clone());
        let exported = export(&source, sql, target, &by, executor, BUDGET).unwrap();
        assert_eq!(exported.written.rows, 12);
        // One file a value, as one scan wrote them.
        assert_eq!(exported.written.files, 10);
        assert_eq!(names(&path).len(), 10);
        let mut counted = read_back(&path, "SELECT COUNT(*) AS c FROM t");
        counted.sort();
        let rows = json_rows(expected, false).into_iter().map(|row| {
            let row: Vec<serde_json::Value> = serde_json::from_str(&row).unwrap();
            format!("[{}]", row[1])
        });
        let mut rows: Vec<String> = rows.collect();
        rows.sort();
        assert_eq!(counted, rows);
    }
    // Three scans write files of their own for a value.
    let path = folder.join("scans");
    let sql = "SELECT n, n % 2 AS odd FROM t";
    let target = Target::Folder(path.clone());
    let by = Options {
        partition_by: vec!["odd".into()],
        ..Options::default()
    };
    let exported = export(&fixture_path(RANGES), sql, target, &by, threads(), BUDGET).unwrap();
    assert_eq!(exported.written.rows, 6144);
    assert_eq!(exported.written.files, files(&path).len());
    assert_eq!(names(&path), ["odd=0", "odd=1"]);
}

/// The options of a job's `parquet` output do what they say there.
#[test]
fn options_size_the_files_and_row_groups() {
    let folder = Folder::new("options");
    let source = fixture_path(RANGES);
    let sql = "SELECT * FROM t";
    let (few, groups) = (folder.join("few"), folder.join("groups.parquet"));
    let options = Options {
        target_file_bytes: Some(512 << 20),
        ..Options::default()
    };
    let target = Target::Folder(few.clone());
    let exported = export(&source, sql, target, &options, threads(), BUDGET).unwrap();
    assert_eq!(exported.written.files, 1);
    let options = Options {
        target_row_group_rows: Some(1000),
        ..Options::default()
    };
    let target = Target::File(groups.clone());
    export(&source, sql, target, &options, threads(), BUDGET).unwrap();
    let plan = footer(&File::open(&groups).unwrap()).unwrap();
    assert!(plan.row_groups.iter().all(|rows| *rows <= 1000));
    assert_eq!(plan.row_groups.iter().sum::<u64>(), 6144);
}

/// Nothing is replaced, whatever has the name, and nothing is left where the export could not
/// begin.
#[test]
fn a_name_taken_is_refused() {
    let folder = Folder::new("taken");
    let source = folder.join("source.parquet");
    fs::copy(fixture_path(RANGES), &source).unwrap();
    let before = fs::read(&source).unwrap();
    let refused = |target: Target| {
        let options = Options::default();
        let exported = export(
            &source,
            "SELECT * FROM t",
            target,
            &options,
            threads(),
            BUDGET,
        );
        exported.unwrap_err().to_string()
    };
    // The file it reads too.
    assert!(refused(Target::File(source.clone())).contains("exists"));
    assert!(refused(Target::Folder(source.join(""))).contains("exists"));
    let empty = folder.join("empty");
    fs::create_dir(&empty).unwrap();
    assert!(refused(Target::Folder(empty.clone())).contains("exists"));
    assert!(refused(Target::File(empty.clone())).contains("exists"));
    #[cfg(unix)]
    {
        let link = folder.join("link");
        std::os::unix::fs::symlink(folder.join("nowhere"), &link).unwrap();
        assert!(refused(Target::File(link.clone())).contains("exists"));
        fs::remove_file(link).unwrap();
    }
    let error = refused(Target::File(folder.join("missing").join("out.parquet")));
    assert!(error.contains("does not exist"), "{error}");
    assert_eq!(fs::read(&source).unwrap(), before);
    assert_eq!(folder.names(), ["empty", "source.parquet"]);
}

/// Export to `out.parquet` in a new folder `name`, `meanwhile` done once the export has begun:
/// the folder, and why the export failed.
fn export_after(name: &str, meanwhile: impl FnOnce(&Path, &Progress)) -> (Folder, WcolError) {
    let folder = Folder::new(name);
    let path = folder.join("out.parquet");
    let source = File::open(fixture_path(RANGES)).unwrap();
    let target = Target::File(path.clone());
    let sql = "SELECT * FROM t";
    let hints = PlannerHints::native(None);
    let options = Options::default();
    let job = parquet_job(&[NativeTable::one("t")], sql, &target, &options, hints);
    let request = PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: vec![TableFile::Parquet(footer(&source).unwrap())],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).unwrap();
    let progress = Progress::default();
    let to = Unfinished::begin(target, &progress).unwrap();
    meanwhile(&path, &progress);
    let sources = [Source::File(&source)];
    let on = Runner::new(&sources, threads());
    let why = run_export(&on, &request, &job, to).unwrap_err();
    (folder, why)
}

/// A name taken while the export runs keeps what took it.
#[test]
fn a_name_taken_meanwhile_is_kept() {
    let taken = |path: &Path, _: &Progress| fs::write(path, "another's").unwrap();
    let (folder, _) = export_after("raced", taken);
    assert_eq!(fs::read(folder.join("out.parquet")).unwrap(), b"another's");
    assert_eq!(folder.names(), ["out.parquet"]);
}

/// A thread that ends the process removes an unfinished export's folder, which on Windows takes
/// a while: the export gets no name meanwhile, and no other begins.
#[test]
fn an_export_gets_no_name_once_the_process_is_ending() {
    let ending = WcolError::new(ErrorClass::Retryable, "the process is ending");
    let hidden = |_: &Path, progress: &Progress| {
        assert!(matches!(progress.end(), Work::Unfinished(folder) if folder.is_dir()));
    };
    let (folder, why) = export_after("ending", hidden);
    assert_eq!(why, ending);
    assert!(folder.names().is_empty());

    let progress = Progress::default();
    assert_eq!(progress.end(), Work::Running);
    let begun = Unfinished::begin(Target::File(folder.join("out.parquet")), &progress);
    assert_eq!(begun.err(), Some(ending));
    assert!(folder.names().is_empty());
}

/// The limit is on the work: once an answer is printed or an export has its name, a message that
/// waits for its reader does not make it a failure.
#[test]
fn a_command_that_is_done_is_not_out_of_time() {
    let folder = Folder::new("done");
    let source = fixture_path(RANGES);
    let query = [source.to_str().unwrap(), "SELECT COUNT(*) AS n FROM hits"];
    for output in [&[][..], &["--output", "out.parquet"]] {
        let (read, full) = std::io::pipe().unwrap();
        let mut fill = full.try_clone().unwrap();
        // It waits, once the pipe is full, for the reader to go.
        let filling = std::thread::spawn(move || while fill.write_all(&[0; 4096]).is_ok() {});
        let args = [&query[..], &["--timeout", "1"], output].concat();
        let mut command = wcol(&args);
        let command = command.current_dir(&folder.0).stderr(full);
        let mut child = command.stdout(Stdio::null()).spawn().unwrap();
        std::thread::sleep(Duration::from_secs(3));
        assert_eq!(child.try_wait().unwrap(), None, "{output:?}: it waits");
        drop(read);
        filling.join().unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(0), "{output:?}");
    }
    assert_eq!(folder.names(), ["out.parquet"]);
}

/// An export that fails as it runs leaves nothing: here, pages of the source are not what they
/// were, and it has written some rows by then.
#[test]
fn a_failed_export_leaves_nothing() {
    let folder = Folder::new("failed");
    let source = folder.join("source.parquet");
    let mut bytes = fs::read(fixture_path(RANGES)).unwrap();
    let plan = footer(&File::open(fixture_path(RANGES)).unwrap()).unwrap();
    let last = plan.chunks.last().unwrap().pages.start as usize;
    bytes[last..last + 64].fill(0xff);
    fs::write(&source, bytes).unwrap();
    let by = Options {
        partition_by: vec!["s".into()],
        ..Options::default()
    };
    for executor in executors() {
        for (target, options) in [
            (Target::File(folder.join("out.parquet")), Options::default()),
            (Target::Folder(folder.join("out")), Options::default()),
            (Target::Folder(folder.join("out")), by.clone()),
        ] {
            export(
                &source,
                "SELECT * FROM t",
                target,
                &options,
                executor,
                BUDGET,
            )
            .unwrap_err();
            assert_eq!(folder.names(), ["source.parquet"]);
        }
    }
}

fn wcol(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_wcol"));
    command.args(args);
    command
}

fn said(output: &Output) -> (&str, &str) {
    let text = |bytes| std::str::from_utf8(bytes).unwrap();
    (text(&output.stdout), text(&output.stderr))
}

/// The command says what it wrote beside its time, and prints nothing.
#[test]
fn the_command_writes_and_says_what() {
    let folder = Folder::new("command");
    let source = fixture_path(RANGES);
    let source = source.to_str().unwrap();
    let run = |sql: &str, options: &[&str]| {
        let args = [&[source, sql, "--table", "t"], options].concat();
        wcol(&args).current_dir(&folder.0).output().unwrap()
    };
    let output = run("SELECT * FROM t", &["--output", "out.parquet"]);
    let (stdout, stderr) = said(&output);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(stdout, "");
    let bytes = fs::metadata(folder.join("out.parquet")).unwrap().len();
    let wrote = format!(", 6144 rows, {bytes} bytes, 1 file\n");
    assert!(stderr.ends_with(&wrote), "{stderr}");

    let output = run(
        "SELECT s, n % 3 AS third FROM t",
        &["--output", "by", "--partition-by", "third"],
    );
    let (stdout, stderr) = said(&output);
    assert!(output.status.success(), "{stderr}");
    assert_eq!(stdout, "");
    assert_eq!(names(&folder.join("by")), ["third=0", "third=1", "third=2"]);

    for (options, why) in [
        (&["--output", "out.parquet"][..], "exists"),
        (&["--output", "no/out.parquet"], "does not exist"),
        (&["--partition-by", "s"], "--output"),
        (
            &["--output", "one.parquet", "--target-file-bytes", "9"],
            "folder",
        ),
    ] {
        let output = run("SELECT * FROM t", options);
        let (stdout, stderr) = said(&output);
        assert!(!output.status.success(), "{options:?}");
        assert_eq!(stdout, "");
        assert!(stderr.contains(why), "{options:?}: {stderr}");
    }
    assert_eq!(folder.names(), ["by", "out.parquet"]);
}

/// The signals that stop the command.
#[cfg(unix)]
const STOPS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];

/// The command, stopped by each of [`STOPS`] even where these tests run with one ignored, as SIGHUP
/// is under `nohup`: a child inherits that.
#[cfg(unix)]
fn stoppable(args: &[&str]) -> Command {
    use std::os::unix::process::CommandExt;
    let mut command = wcol(args);
    let to_default = || {
        for signal in STOPS {
            // SAFETY: it sets no handler.
            if unsafe { libc::signal(signal, libc::SIG_DFL) } == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    };
    // SAFETY: between the fork and the command it calls only `signal`, which may be called there.
    unsafe { command.pre_exec(to_default) };
    command
}

/// Send `child` a `signal`, and give its end. One that goes on for a minute is killed, and fails
/// its test.
#[cfg(unix)]
fn stopped(mut child: std::process::Child, signal: libc::c_int) -> Output {
    use std::time::Instant;
    // SAFETY: the child is not waited for yet, so its id is its own.
    unsafe { libc::kill(child.id() as libc::pid_t, signal) };
    let sent = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if sent.elapsed() > Duration::from_secs(60) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("signal {signal} did not stop it");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.wait_with_output().unwrap()
}

/// A signal ends the command and what it wrote: one file with its parts, or a folder. The source
/// claims billions of rows, so that no export of it ends before its signal.
#[cfg(unix)]
#[test]
fn a_stopped_command_leaves_nothing() {
    use std::os::unix::process::ExitStatusExt;
    let folder = Folder::new("stopped");
    let source = fixture_path("rows/billions_of_rows.parquet");
    let source = source.to_str().unwrap();
    let sql = "SELECT v, v % 7 AS b FROM t";
    for options in [
        &["--output", "out.parquet"][..],
        &["--output", "out/"],
        &["--output", "out", "--partition-by", "b"],
        &["--output", "out/", "--timeout", "600"],
    ] {
        for signal in STOPS {
            let args = [&[source, sql, "--table", "t"], options].concat();
            let mut child = stoppable(&args).current_dir(&folder.0).spawn().unwrap();
            while folder.names().is_empty() {
                assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
            }
            let ended = stopped(child, signal).status;
            assert_eq!(ended.signal(), Some(signal), "{options:?}: {ended}");
            assert!(
                folder.names().is_empty(),
                "{options:?}: {:?}",
                folder.names()
            );
        }
    }
}

/// So does one stopped as its tasks make files, which they no longer can: it says nothing of
/// that, and the signal is still its end.
#[cfg(unix)]
#[test]
fn a_command_stopped_as_it_makes_files_says_nothing() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::Stdio;
    let folder = Folder::new("stopped-making-files");
    let source = folder.join("source.parquet");
    fs::write(&source, many_rows()).unwrap();
    // 4096 folders, each made as its rows come.
    let sql = "SELECT a, a - a % 1024 AS p FROM t";
    let args = [source.to_str().unwrap(), sql, "--table", "t"];
    let args = [&args[..], &["--output", "out", "--partition-by", "p"]].concat();
    for signal in STOPS {
        let mut child = stoppable(&args);
        child.current_dir(&folder.0).stderr(Stdio::piped());
        let mut child = child.spawn().unwrap();
        let makes_files = || match &folder.names()[..] {
            [hidden, _source] => !names(&folder.join(hidden)).is_empty(),
            _ => false,
        };
        while !makes_files() {
            assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
        }
        let ended = stopped(child, signal);
        assert_eq!(said(&ended), ("", ""));
        assert_eq!(ended.status.signal(), Some(signal), "{}", ended.status);
        assert_eq!(folder.names(), ["source.parquet"]);
    }
}

/// So does its time limit.
#[test]
fn a_command_out_of_time_leaves_nothing() {
    let folder = Folder::new("out-of-time");
    let source = fixture_path("rows/billions_of_rows.parquet");
    let source = source.to_str().unwrap();
    for to in ["out.parquet", "out/"] {
        let args = [source, "SELECT v FROM t", "--table", "t", "--threads", "2"];
        let args = [&args[..], &["--output", to, "--timeout", "1"]].concat();
        let output = wcol(&args).current_dir(&folder.0).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        let why = "the query took longer than --timeout 1\n";
        assert_eq!(said(&output), ("", why));
        assert!(folder.names().is_empty(), "{:?}", folder.names());
    }
}

/// Under `nohup`, a closed terminal ends neither the command nor what it writes.
#[cfg(unix)]
#[test]
fn an_ignored_signal_stops_nothing() {
    use std::process::Stdio;
    let folder = Folder::new("ignored");
    let source = folder.join("source.parquet");
    fs::write(&source, many_rows()).unwrap();
    let mut child = Command::new("nohup")
        .arg(env!("CARGO_BIN_EXE_wcol"))
        .args([source.to_str().unwrap(), "SELECT a FROM t", "--table", "t"])
        .args(["--output", "out.parquet"])
        .current_dir(&folder.0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    while folder.names().len() == 1 {
        assert!(child.try_wait().unwrap().is_none(), "it ended too soon");
    }
    // SAFETY: the child is not waited for yet, so its id is its own.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGHUP) };
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", said(&output).1);
    assert_eq!(folder.names(), ["out.parquet", "source.parquet"]);
    let sums = "SELECT COUNT(*) AS c, SUM(a) AS s FROM t";
    assert_eq!(
        read_back(&folder.join("out.parquet"), sums),
        read_back(&source, sums)
    );
}

/// A Parquet file of four million rows, which take a while to export.
#[cfg(unix)]
fn many_rows() -> Vec<u8> {
    use wcol_data::{OwnedColumn, OwnedWcolBatch};
    use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
    const ROWS: i64 = 1 << 16;
    let column = ParquetSinkColumn {
        name: "a".into(),
        optional: false,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        field_id: None,
    };
    let config = ParquetEncodeConfig {
        max_row_group_rows: ROWS as usize,
        max_row_groups: 64,
        ..ParquetEncodeConfig::default()
    };
    let mut encode = ParquetEncode::open_typed(vec![column], config).unwrap();
    let mut file = Vec::new();
    for at in 0..64 {
        let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(
            0,
            (at * ROWS..(at + 1) * ROWS).collect(),
            vec![1; ROWS as usize],
        )])
        .unwrap();
        encode.push_rows(&batch).unwrap();
        encode.take_output(&mut file);
    }
    encode.finish_file().unwrap();
    encode.take_output(&mut file);
    file
}

/// A file says what each of its columns means as the JSON answer prints it, of a column the
/// query computes as of one a file holds: a DATE is an INT32 of days, a TIMESTAMP an INT64 in
/// its unit, an instant or not. Read back, the file has the answer's rows. Rows as they come,
/// sorted, cut short, windowed, joined and of a step's table are typed as groups are.
#[test]
fn a_computed_column_is_exported_as_it_prints() {
    const INT64: (i32, Logical) = (2, Logical::None);
    const DATE: (i32, Logical) = (1, Logical::Date);
    let timestamp = |unit, utc| (2, Logical::Timestamp { unit, utc });
    let millis = timestamp(TimeUnit::Millis, false);
    let micros = timestamp(TimeUnit::Micros, false);
    let instant = timestamp(TimeUnit::Micros, true);
    let cases: &[(&str, &[(i32, Logical)])] = &[
        ("SELECT i, CAST(ts_ms AS DATE) AS x FROM t", &[INT64, DATE]),
        (
            "SELECT i, DATE_TRUNC('month', ts_ms) AS x FROM t",
            &[INT64, millis],
        ),
        (
            "SELECT i, CAST(ts AS DATE) AS x, DATE_TRUNC('day', ts) AS y, \
             DATE_TRUNC('hour', tz) AS z, d, ts_ms FROM t",
            &[INT64, DATE, micros, instant, DATE, millis],
        ),
        (
            "SELECT i, DATE '2000-01-02' AS x, COALESCE(d, DATE '2000-01-01') AS y, \
             NULLIF(d, DATE '1969-12-25') AS z, GREATEST(d, DATE '1975-01-01') AS g FROM t",
            &[INT64, DATE, DATE, DATE, DATE],
        ),
        // Sorted by workers, and by one root that keeps the first rows: none is read late, as
        // a late read computes no column.
        (
            "SELECT CAST(ts AS DATE) AS x, i FROM t ORDER BY 1, 2",
            &[DATE, INT64],
        ),
        (
            "SELECT i, DATE_TRUNC('month', ts) AS x FROM t ORDER BY i LIMIT 5",
            &[INT64, micros],
        ),
        (
            "SELECT i AS a, CAST(ts AS DATE) AS x FROM t ORDER BY ts DESC, i LIMIT 3",
            &[INT64, DATE],
        ),
        // Windows: an aggregate's, and a value another row has.
        (
            "SELECT i, MAX(CAST(ts_ms AS DATE)) OVER (PARTITION BY bo) AS x, \
             LAG(DATE_TRUNC('hour', tz)) OVER (ORDER BY i) AS y, MIN(d) OVER () AS z FROM t",
            &[INT64, DATE, instant, DATE],
        ),
        // Groups, which were typed so before.
        (
            "SELECT CAST(ts AS DATE) AS x, MIN(DATE_TRUNC('month', ts_ms)) AS low, \
             MAX(CAST(ts_ms AS DATE)) AS top, COUNT(*) AS c FROM t GROUP BY 1",
            &[DATE, millis, DATE, INT64],
        ),
        (
            "SELECT a.i, CAST(b.ts AS DATE) AS x, DATE_TRUNC('hour', a.tz) AS y FROM t AS a \
             JOIN t AS b ON a.i = b.i",
            &[INT64, DATE, instant],
        ),
        // A step's table holds a computed DATE as the last graph reads one.
        (
            "WITH g AS (SELECT i, CAST(ts AS DATE) AS x, DATE_TRUNC('month', ts_ms) AS y FROM t) \
             SELECT i, x, y FROM g",
            &[INT64, DATE, millis],
        ),
        (
            "SELECT i, CAST(ts AS DATE) AS x FROM t UNION ALL SELECT i, d AS x FROM t",
            &[INT64, DATE],
        ),
    ];
    let folder = Folder::new("computed");
    let source = fixture_path(TYPES);
    for (sql, types) in cases {
        for executor in [Executor::Single(Order::Tiers), threads()] {
            let run = FileRun {
                table: "t",
                types: &[],
                batch_rows: 1024,
                nodes: 3,
                executor,
                budget: Some(BUDGET),
                hash_reducers: None,
            };
            let answer =
                table_answer(&source, sql, &run).unwrap_or_else(|err| panic!("{sql}: {err}"));
            let file = folder.join("one.parquet");
            let many = folder.join("many");
            for (target, path) in [
                (Target::File(file.clone()), &file),
                (Target::Folder(many.clone()), &many),
            ] {
                export(&source, sql, target, &Options::default(), executor, BUDGET)
                    .unwrap_or_else(|err| panic!("{sql}: {err}"));
                for written in files(path) {
                    let leaves = &footer(&File::open(written).unwrap()).unwrap().leaves;
                    let stored: Vec<_> = leaves
                        .iter()
                        .map(|leaf| (leaf.physical.code(), leaf.logical))
                        .collect();
                    assert_eq!(stored, *types, "{sql}");
                }
                let mut rows = read_back(path, "SELECT * FROM t");
                rows.sort();
                assert_eq!(rows, json_rows(&answer, true), "{sql}, on {executor:?}");
            }
            fs::remove_file(&file).unwrap();
            fs::remove_dir_all(&many).unwrap();
        }
    }
}

/// The name and type of each column of the one file at `path`.
fn file_columns(path: &Path) -> Vec<(String, i32, Logical)> {
    let leaves = &footer(&File::open(path).unwrap()).unwrap().leaves;
    let column = |leaf: &Leaf| (leaf.name.clone(), leaf.physical.code(), leaf.logical);
    leaves.iter().map(column).collect()
}

/// A few wide rows read late, by the row ids of the first, go to a file whose columns are the
/// query's result columns, each under its name and a column named twice written twice, typed as
/// the file of a query read in one pass types them.
#[test]
fn rows_read_late_are_exported_as_the_querys_columns() {
    const LIST: &str = "URL AS u, EventDate AS day, * FROM t WHERE URL LIKE '%google%'";
    let late = format!("SELECT {LIST} ORDER BY EventTime, WatchID LIMIT 10");
    let folder = Folder::new("late");
    let source = hits_subset_path();
    let (file, whole) = (folder.join("late.parquet"), folder.join("whole.parquet"));
    let options = Options::default();
    let planned = |sql: &str| {
        let target = Target::File(file.clone());
        let opened = File::open(&source).unwrap();
        plan(&export_request(&source, &opened, sql, &target, &options, BUDGET).unwrap()).unwrap()
    };
    // The late read's pick is a step that prints row ids; one pass has no step.
    let JobPlan::Parquet(Stage::Step, ParquetGraph { columns, .. }) = planned(&late) else {
        panic!("{late} is read late");
    };
    assert_eq!(columns[0].name, "__row_id");
    let one_pass = format!("SELECT {LIST}");
    assert!(matches!(
        planned(&one_pass),
        JobPlan::Parquet(Stage::Last, _)
    ));

    let executor = Executor::Single(Order::Tiers);
    export(
        &source,
        &late,
        Target::File(file.clone()),
        &options,
        executor,
        BUDGET,
    )
    .unwrap();
    export(
        &source,
        &one_pass,
        Target::File(whole.clone()),
        &options,
        executor,
        BUDGET,
    )
    .unwrap();
    let written = file_columns(&file);
    let table = file_columns(&source);
    let names: Vec<&str> = written.iter().map(|(name, ..)| name.as_str()).collect();
    let expected = ["u", "day"].into_iter();
    let expected: Vec<&str> = expected
        .chain(table.iter().map(|(name, ..)| name.as_str()))
        .collect();
    assert_eq!(names, expected);
    assert_eq!(written, file_columns(&whole));
    // A computed column is never read late: one root types it, as it prints.
    let computed = format!("SELECT EventTime + 1 AS next, {LIST} ORDER BY EventTime LIMIT 10");
    assert!(matches!(
        planned(&computed),
        JobPlan::Parquet(Stage::Last, _)
    ));

    let run = FileRun {
        table: "t",
        types: &[],
        batch_rows: 1024,
        nodes: 3,
        executor,
        budget: Some(BUDGET),
        hash_reducers: None,
    };
    let answer = table_answer(&source, &late, &run).unwrap();
    assert_eq!(
        read_back(&file, "SELECT * FROM t"),
        json_rows(&answer, false)
    );
}

/// A file cannot say what a DECIMAL, a TIME, a UUID or a TIMESTAMP in seconds is, so a query
/// whose answer prints one is refused before it writes anything, computed or not.
#[test]
fn a_column_a_file_cannot_type_is_refused() {
    let folder = Folder::new("untyped");
    let source = fixture_path(TYPES);
    for select in [
        "i, dec4 + 1 AS x",
        "i, dec4 AS x",
        "i, t AS x",
        "i, uuid AS x",
        // A DATE's months begin at midnights, which WCOL counts in seconds.
        "i, DATE_TRUNC('month', d) AS x",
        "i, MAX(DATE_TRUNC('month', d)) OVER (PARTITION BY bo) AS x",
        "bo, MIN(dec4 * 2) AS x",
        "DATE_TRUNC('month', d) AS x, COUNT(*) AS c",
    ] {
        let grouped = match select.starts_with("i,") {
            true => "",
            false => " GROUP BY 1",
        };
        let sql = format!("SELECT {select} FROM t{grouped}");
        let target = Target::File(folder.join("x.parquet"));
        let err = export(
            &source,
            &sql,
            target,
            &Options::default(),
            threads(),
            BUDGET,
        )
        .unwrap_err();
        assert_eq!(
            (err.class(), err.to_string().as_str()),
            (
                ErrorClass::Refused,
                "cannot export x: WCOL writes Parquet's DATE and TIMESTAMP and no other logical type"
            ),
            "{sql}"
        );
        assert!(folder.names().is_empty(), "{sql}");
    }
}

/// A TIMESTAMP is any INT64 of its unit, and one far enough ahead is a day past the INT32 of
/// a Parquet DATE: the rows are valid and no file holds their DATE, so the export is refused,
/// not a bug of the engine's.
#[test]
fn a_date_past_what_a_file_holds_is_refused() {
    use wcol_data::{OwnedColumn, OwnedWcolBatch};
    use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
    let column = ParquetSinkColumn {
        name: "ts".into(),
        optional: false,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::Timestamp {
            unit: TimeUnit::Millis,
            utc: false,
        },
        field_id: None,
    };
    let mut encode =
        ParquetEncode::open_typed(vec![column], ParquetEncodeConfig::default()).unwrap();
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![0, 1 << 60], vec![1, 1])])
        .unwrap();
    encode.push_rows(&batch).unwrap();
    encode.finish_file().unwrap();
    let mut file = Vec::new();
    encode.take_output(&mut file);
    let folder = Folder::new("far-date");
    let source = folder.join("far.parquet");
    fs::write(&source, file).unwrap();
    for executor in [Executor::Single(Order::Tiers), threads()] {
        let target = Target::File(folder.join("x.parquet"));
        let sql = "SELECT CAST(ts AS DATE) AS x FROM t";
        let err = export(&source, sql, target, &Options::default(), executor, BUDGET).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Refused, "{err}");
        let past = "value 13343998895 does not fit INT32";
        assert!(err.to_string().ends_with(past), "{err}");
    }
}

/// Export `sql` over `tables`, each a name and its file, by at most three scans and, where
/// `reducers` says so, that many window tasks.
fn export_tables(
    tables: &[(&str, PathBuf)],
    sql: &str,
    target: Target,
    reducers: Option<u32>,
) -> WcolResult<Exported> {
    let opened = tables.iter().map(|(_, path)| File::open(path).unwrap());
    let files: Vec<File> = opened.collect();
    let named: Vec<_> = (tables.iter())
        .map(|(name, _)| NativeTable::one(name))
        .collect();
    let hints = PlannerHints::native(Some(BUDGET));
    let job = parquet_job(&named, sql, &target, &Options::default(), hints);
    let read = (tables.iter().zip(&files)).map(|((_, path), file)| table_file(path, file));
    let request = PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: read.collect::<WcolResult<_>>()?,
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: reducers,
    };
    let job = plan(&request)?;
    let to = Unfinished::begin(target, &Progress::default())?;
    let sources: Vec<_> = files.iter().map(Source::File).collect();
    let on = Runner {
        memory: BUDGET,
        ..Runner::new(&sources, threads())
    };
    run_export(&on, &request, &job, to)
}

/// A window SUM is typed by its column in the scans' catalog, whatever the scans read: a file
/// with no rows or none a filter keeps, a computed column, a join's other side, a union's
/// second table, another window. Each answers and exports the same rows by one root and by
/// four window tasks, in the sum's order, and its file holds an integer sum as INT64 and a
/// float's as DOUBLE. Sums past BIGINT answer in the same order by both, as integers.
#[test]
fn a_window_sum_is_typed_over_whatever_its_scans_read() {
    let folder = Folder::new("window-sums");
    let join = "SELECT t.g, t.a, SUM(u.c) OVER (PARTITION BY t.g) AS s FROM t JOIN u \
                ON t.g = u.g ORDER BY s, t.g, t.a";
    let over = |sum: &str, from: &str| {
        format!("SELECT g, a, SUM({sum}) OVER (PARTITION BY g) AS s FROM {from} ORDER BY s, g, a")
    };
    let counted = "(SELECT g, a, ROW_NUMBER() OVER (PARTITION BY g ORDER BY a) AS n FROM t) x";
    let summed = "(SELECT g, a, SUM(b) OVER (PARTITION BY g) AS w FROM t) x";
    let united = "(SELECT g, g AS a, c AS b FROM u UNION ALL SELECT g, a, a + b AS b FROM t) x";
    // Each query, the tables it reads (`e` has no rows), its rows, and whether its sum is a float's.
    let cases = [
        (over("b", "t"), "e", 0, false),
        (over("b", "t WHERE a > 1000"), "p", 0, false),
        (over("a + b", "t"), "t", 40, false),
        (join.to_string(), "tu", 40, false),
        (over("n", counted), "t", 40, false),
        (over("w", summed), "t", 40, false),
        (over("b", united), "tu", 45, false),
        (over("b * 0.5", "t"), "t", 40, true),
    ];
    let answered = |tables: &[(&str, PathBuf)], sql: &str, reducers| {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: 1024,
            nodes: 3,
            executor: threads(),
            budget: Some(BUDGET),
            hash_reducers: reducers,
        };
        let tables: Vec<_> = (tables.iter())
            .map(|(name, path)| (*name, vec![path.clone()]))
            .collect();
        staged_tables_answer(&tables, sql, &run).map_err(|(_, err)| err)
    };
    for unit in [1000_i64, 1_000_000_000_000_000_000] {
        let (t, u) = (folder.join("t.csv"), folder.join("u.csv"));
        let (mut rows, mut right) = (String::from("g,a,b\n"), String::from("g,c\n"));
        for i in 0..40_i64 {
            rows += &format!("{},{i},{}\n", i % 5, (i % 5 + 1) * unit);
        }
        for g in 0..5_i64 {
            right += &format!("{g},{}\n", (g + 1) * unit);
        }
        fs::write(&t, rows).unwrap();
        fs::write(&u, right).unwrap();
        let (parquet, empty) = (folder.join("t.parquet"), folder.join("e.parquet"));
        let groups = Options {
            target_row_group_rows: Some(8),
            ..Options::default()
        };
        for (path, sql) in [
            (&parquet, "SELECT * FROM t"),
            (&empty, "SELECT * FROM t WHERE a < 0"),
        ] {
            let _ = fs::remove_file(path);
            export(
                &t,
                sql,
                Target::File(path.clone()),
                &groups,
                threads(),
                BUDGET,
            )
            .unwrap();
        }
        for (at, (sql, reads, count, float)) in cases.iter().enumerate() {
            let tables = match *reads {
                "e" => vec![("t", empty.clone())],
                "p" => vec![("t", parquet.clone())],
                "tu" => vec![("t", t.clone()), ("u", u.clone())],
                _ => vec![("t", t.clone())],
            };
            // A sum of sums past BIGINT has no table to be held in between its two graphs.
            if unit > 1000 && sql.contains("AS w") {
                continue;
            }
            let rows = json_rows(&answered(&tables, sql, None).unwrap(), false);
            assert_eq!(rows.len(), *count, "{sql}");
            let by_tasks = json_rows(&answered(&tables, sql, Some(4)).unwrap(), false);
            assert_eq!(by_tasks, rows, "{sql}");
            if unit > 1000 {
                // Past BIGINT a sum prints as text: in order as the integers they are.
                let sums = rows.iter().filter_map(|row| {
                    let sum = row
                        .rsplit_once(',')?
                        .1
                        .trim_end_matches(']')
                        .trim_matches('"');
                    sum.parse::<u128>().ok()
                });
                assert!(sums.is_sorted(), "{sql}: {rows:?}");
                continue;
            }
            for reducers in [None, Some(4)] {
                let out = folder.join(&format!("out-{at}-{}.parquet", reducers.is_some()));
                let exported = export_tables(&tables, sql, Target::File(out.clone()), reducers)
                    .unwrap_or_else(|err| panic!("{sql} by {reducers:?}: {err:?}"));
                assert_eq!(exported.written.rows, *count as u64, "{sql}");
                assert_eq!(read_back(&out, "SELECT * FROM t"), rows, "{sql}");
                let physical = match float {
                    true => PhysicalType::Double,
                    false => PhysicalType::Int64,
                };
                let sum = file_columns(&out).pop().unwrap();
                assert_eq!((sum.0.as_str(), sum.1), ("s", physical.code()), "{sql}");
            }
        }
    }
    // A CSV file of a header alone types no column a number: its SUM is refused, as it was.
    let none = folder.join("none.csv");
    fs::write(&none, "g,a,b\n").unwrap();
    for reducers in [None, Some(4)] {
        let refused = answered(&[("t", none.clone())], &over("b", "t"), reducers).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused, "{refused:?}");
        assert!(
            refused.as_str().contains("not a plain number"),
            "{refused:?}"
        );
    }
}

/// A SUM past BIGINT answers as rows, in text. A Parquet file's column and a nested query's
/// table hold an integer SUM as BIGINT, so exporting one, or reading it in an outer query, is
/// refused by the column's name and the value: an aggregate's and a window's alike, by one
/// root and by four reducers or window tasks. It is the rows' own value, not a bug of WCOL's.
#[test]
fn a_sum_past_bigint_is_refused_where_it_must_be_held_as_one() {
    let folder = Folder::new("past-bigint");
    let t = folder.join("t.csv");
    let mut rows = String::from("g,a,b\n");
    for i in 0..40_i64 {
        rows += &format!(
            "{},{i},{}\n",
            i % 5,
            (i % 5 + 1) * 1_000_000_000_000_000_000
        );
    }
    fs::write(&t, rows).unwrap();
    let tables = [("t", t.clone())];
    let grouped = "SELECT g, SUM(b) AS s FROM t GROUP BY g";
    let windowed = "SELECT g, a, SUM(b) OVER (PARTITION BY g) AS s FROM t";
    let nested = [
        format!("SELECT g, SUM(s) AS ss FROM ({grouped}) x GROUP BY g ORDER BY ss"),
        format!("WITH x AS ({grouped}) SELECT g, s FROM x WHERE g > 1 ORDER BY g"),
        format!(
            "SELECT g, a, SUM(s) OVER (PARTITION BY g) AS ss FROM ({windowed}) x ORDER BY g, a"
        ),
        format!("SELECT g, MAX(s) AS m FROM ({windowed}) x GROUP BY g ORDER BY g"),
    ];
    let refused = |err: WcolError, sql: &str| {
        assert_eq!(err.class(), ErrorClass::Refused, "{sql}: {err:?}");
        let said = "column s holds 16000000000000000000, past BIGINT: a Parquet file, and a \
                    nested query, hold an integer SUM as BIGINT";
        // Whichever group past BIGINT a task writes first is the one it names: not the first
        // group, whose sum fits.
        let mut past = (2..=5).map(|g| said.replace("16", &(8 * g).to_string()));
        let named = past.any(|said| err.as_str().ends_with(&said));
        assert!(named, "{sql}: {err:?}");
    };
    for reducers in [None, Some(4)] {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: 1024,
            nodes: 3,
            executor: threads(),
            budget: Some(BUDGET),
            hash_reducers: reducers,
        };
        let listed = [("t", vec![t.clone()])];
        let answered = |sql: &str| staged_tables_answer(&listed, sql, &run).map_err(|(_, err)| err);
        for (at, sql) in [grouped, windowed].into_iter().enumerate() {
            let sql = format!("{sql} ORDER BY s, g");
            let rows = json_rows(&answered(&sql).unwrap(), false);
            assert!(
                rows[0].ends_with(r#""8000000000000000000"]"#),
                "{sql}: {rows:?}"
            );
            let out = folder.join(&format!("out-{at}-{}.parquet", reducers.is_some()));
            let err =
                export_tables(&tables, &sql, Target::File(out.clone()), reducers).unwrap_err();
            refused(err, &sql);
            assert!(!out.exists(), "{sql}");
        }
        for sql in &nested {
            refused(answered(sql).unwrap_err(), sql);
        }
    }
}
