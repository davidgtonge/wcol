//! The rows and files of an export: DuckDB's rows whatever the query's shape, a row group's
//! statistics, a CSV file's types, `partitionBy`'s folders and the options that size files.

use super::*;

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
            ("SELECT n, s FROM t WHERE n % 10 = 0 ORDER BY n DESC", 3),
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
                    (Target::folder(many.clone()), &many, *in_folder),
                ] {
                    let exported = export(&source, sql, target, None, executor, BUDGET)
                        .unwrap_or_else(|err| panic!("{sql}: {err}"));
                    let written = files(path);
                    assert_eq!(written.len(), files_in, "{sql}");
                    let bytes = |file: &PathBuf| fs::metadata(file).unwrap().len();
                    let in_files: u64 = written.iter().map(bytes).sum();
                    let Written {
                        rows, bytes, files, ..
                    } = exported.written;
                    assert_eq!((rows, bytes, files), (count, in_files, files_in), "{sql}");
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

/// A footer WCOL wrote bounds no DOUBLE, nor does one bound a computed one, so nothing says where
/// to split a sort by it: one root sorts, NaN above every number and NULLs where the query says,
/// as DuckDB does. After a key with bounds it is sorted in the ranges of that one.
#[test]
fn a_sort_by_a_number_without_bounds_has_duckdbs_order() {
    let folder = Folder::new("unbounded");
    let source = folder.join("written.parquet");
    let written = "SELECT n, n % 4 AS four, CASE WHEN n % 7 = 0 THEN NULL \
                   WHEN n % 11 = 0 THEN CAST('NaN' AS DOUBLE) \
                   ELSE n % 20 / 8 - 1 END AS x FROM t WHERE n % 97 = 0";
    let sorted = |from: &Path, sql: &str, target, executor| {
        export(from, sql, target, None, executor, BUDGET)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
    };
    let ranges = fixture_path(RANGES);
    sorted(&ranges, written, Target::File(source.clone()), threads());
    // Its integers have bounds, and a worker for each scan the host may run.
    let many = folder.join("bounded");
    let by_integer = "SELECT n FROM t ORDER BY n DESC";
    let exported = sorted(&source, by_integer, Target::folder(many), threads());
    assert_eq!(exported.written.files, 3);
    let queries = [
        (1, "SELECT n FROM t ORDER BY x, n"),
        (1, "SELECT n FROM t ORDER BY x DESC, n"),
        (1, "SELECT n FROM t ORDER BY x NULLS FIRST, n DESC"),
        (1, "SELECT n FROM t ORDER BY x * 2 DESC NULLS FIRST, n"),
        (1, "SELECT n FROM t ORDER BY n % 20 / 8, n"),
        (3, "SELECT n FROM t ORDER BY four, x, n"),
        (
            3,
            "SELECT n FROM t ORDER BY four DESC, x * 2 DESC NULLS FIRST, n",
        ),
    ];
    let answers = duckdb_answers(
        &source,
        "native_export_unbounded",
        &queries.map(|(_, sql)| sql),
    );
    for ((files, sql), expected) in queries.into_iter().zip(answers) {
        for executor in executors() {
            let path = folder.join("sorted");
            let exported = sorted(&source, sql, Target::folder(path.clone()), executor);
            let written = (exported.written.rows, exported.written.files);
            assert_eq!(written, (64, files), "{sql}, on {executor:?}");
            let rows = read_back(&path, "SELECT * FROM t");
            assert_eq!(rows, json_rows(&expected, false), "{sql}, on {executor:?}");
            fs::remove_dir_all(&path).unwrap();
        }
    }
}

/// Rows sorted by a key of fewer values than the host has threads: a worker has all the rows of a
/// value, and they are DuckDB's, in its order but for ties.
#[test]
fn a_sort_by_few_values_has_duckdbs_order() {
    let folder = Folder::new("few");
    let source = folder.join("written.parquet");
    let written = "SELECT n, 5 AS one, n % 2 AS two, n % 3 AS three, \
                   CASE WHEN n % 7 = 0 THEN NULL ELSE 5 END AS gap FROM t WHERE n % 409 = 0";
    let ranges = fixture_path(RANGES);
    let target = Target::File(source.clone());
    export(&ranges, written, target, None, threads(), BUDGET).unwrap();
    // The number of keys, which come first, and of files.
    let queries = [
        (1, 1, "SELECT one, n FROM t ORDER BY one"),
        (1, 2, "SELECT two, n FROM t ORDER BY two DESC"),
        (1, 3, "SELECT three, n FROM t ORDER BY three"),
        (1, 3, "SELECT three, n FROM t ORDER BY three DESC"),
        (1, 1, "SELECT gap, n FROM t ORDER BY gap"),
        (1, 1, "SELECT gap, n FROM t ORDER BY gap DESC NULLS FIRST"),
        (2, 3, "SELECT two, three, n FROM t ORDER BY two DESC, three"),
        (1, 2, "SELECT 'a' AS same, n FROM t ORDER BY same"),
        (1, 1, "SELECT 7 AS same, n FROM t ORDER BY same DESC"),
    ];
    let answers = duckdb_answers(&source, "native_export_few", &queries.map(|(.., sql)| sql));
    let parsed = |rows: Vec<String>| -> Vec<Vec<serde_json::Value>> {
        let row = |row: String| serde_json::from_str(&row).unwrap();
        rows.into_iter().map(row).collect()
    };
    let by_number = |mut rows: Vec<Vec<serde_json::Value>>| {
        rows.sort_by_key(|row| row.last().unwrap().as_i64());
        rows
    };
    let file = File::open(&source).unwrap();
    for ((keys, files_in, sql), expected) in queries.into_iter().zip(answers) {
        let expected = parsed(json_rows(&expected, false));
        for executor in executors() {
            let path = folder.join("sorted");
            let target = Target::folder(path.clone());
            let request = PlanRequest {
                max_nodes: 8,
                ..export_request(&source, &file, sql, &target, None, BUDGET).unwrap()
            };
            let job = plan(&request).unwrap_or_else(|err| panic!("{sql}: {err}"));
            let to = Unfinished::begin(target, &Progress::default()).unwrap();
            let sources = [Source::File(&file)];
            let on = Runner {
                memory: BUDGET,
                ..Runner::new(&sources, executor)
            };
            let exported =
                run_export(&on, &request, &job, to).unwrap_or_else(|err| panic!("{sql}: {err}"));
            assert_eq!(exported.written.files, files_in, "{sql}");
            let rows = parsed(read_back(&path, "SELECT * FROM t"));
            let sorted_by = |rows: &[Vec<serde_json::Value>]| -> Vec<Vec<serde_json::Value>> {
                rows.iter().map(|row| row[..keys].to_vec()).collect()
            };
            assert_eq!(
                sorted_by(&rows),
                sorted_by(&expected),
                "{sql}, on {executor:?}"
            );
            assert_eq!(
                by_number(rows),
                by_number(expected.clone()),
                "{sql}, on {executor:?}"
            );
            fs::remove_dir_all(&path).unwrap();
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
        let request = PlanRequest {
            hash_reducers: Some(tasks),
            ..export_request(&source, &file, sql, &target, None, BUDGET).unwrap()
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
    let (split, in_folder) = written(Target::folder(many.clone()), &many, 4);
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
    export(&source, "SELECT * FROM t", target, None, threads(), BUDGET).unwrap();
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
        .map(|chunk| chunk.int_range.unwrap())
        .map(|(min, max)| min..=max)
        .collect();
    assert!((0..6144).all(|n| ranges.iter().any(|range| range.contains(&n))));
    assert!(ranges.iter().all(|range| *range.end() < 6144));
}

/// A join's batches each bring a dictionary of the texts they hold: a row group has the rows of
/// many, and each row its own texts.
#[test]
fn a_join_of_texts_writes_row_groups_of_many_batches() {
    let folder = Folder::new("joined-texts");
    let (many, path) = (folder.join("many.parquet"), folder.join("joined.parquet"));
    let source = fixture_path(RANGES);
    let write = |from: &Path, sql: &str, to: &Path| {
        let target = Target::File(to.to_path_buf());
        export(from, sql, target, None, threads(), BUDGET)
            .unwrap()
            .written
            .rows
    };
    let copies = "SELECT a.n * 50 + b.n AS k, a.s FROM t AS a JOIN t AS b ON a.n % 1 = b.n % 1 \
                  WHERE b.n < 50";
    assert_eq!(write(&source, copies, &many), 307_200);
    let join = "SELECT a.k, a.s, b.s AS r FROM t AS a \
                LEFT JOIN t AS b ON a.k = b.k AND b.k % 8 = 1 WHERE a.k % 5 = 0";
    assert_eq!(write(&many, join, &path), 61_440);
    // One for each 8,192 rows, and a shorter last one of each task that writes.
    let groups = footer(&File::open(&path).unwrap())
        .unwrap()
        .row_groups
        .len();
    assert!(groups <= 16, "{groups} row groups");
    let wrong = "SELECT COUNT(*) AS n, COUNT(r) AS found, SUM(k) AS total, \
                 SUM(CASE WHEN r <> s THEN 1 ELSE 0 END) AS wrong FROM t";
    let expected =
        "SELECT COUNT(*) AS n, SUM(CASE WHEN k % 8 = 1 AND s IS NOT NULL THEN 1 ELSE 0 END) \
                    AS found, SUM(k) AS total, 0 AS wrong FROM t WHERE k % 5 = 0";
    assert_eq!(read_back(&path, wrong), read_back(&many, expected));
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
        let exported = export(&csv, "SELECT * FROM t", target, None, executor, budget).unwrap();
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
    let sql = "SELECT i, d FROM t";
    let counts = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let [expected] = &duckdb_answers(&source, "native_export_partitions", &[counts])[..] else {
        panic!("one query, one answer");
    };
    for (run, executor) in executors().enumerate() {
        let path = folder.join(&run.to_string());
        let target = split_by("d", path.clone());
        let exported = export(&source, sql, target, None, executor, BUDGET).unwrap();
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
    let target = split_by("odd", path.clone());
    let exported = export(&fixture_path(RANGES), sql, target, None, threads(), BUDGET).unwrap();
    assert_eq!(exported.written.rows, 6144);
    assert_eq!(exported.written.files, files(&path).len());
    assert_eq!(names(&path), ["odd=0", "odd=1"]);
}

/// A partition whose folder a disk cannot have fails the export for good, and not as one to try
/// again: a value too long for a name, and on a disk that ignores case two that differ in it alone.
#[test]
fn a_value_the_disk_has_no_folder_for_is_not_to_be_tried_again() {
    let folder = Folder::new("folders");
    let ignores_case = {
        fs::create_dir(folder.join("case")).unwrap();
        folder.join("CASE").exists()
    };
    let export = |name: &str, values: &str| {
        let source = folder.join(&format!("{name}.csv"));
        fs::write(&source, format!("d,n\n{values}")).unwrap();
        let target = split_by("d", folder.join(name));
        export(
            &source,
            "SELECT d, n FROM t",
            target,
            None,
            threads(),
            BUDGET,
        )
    };

    let long = export("long", &format!("{},1\n", "x".repeat(300))).unwrap_err();
    assert_eq!(long.class(), ErrorClass::BadInput, "{long}");

    let both = export("both", "a,1\nA,2\n");
    if ignores_case {
        let why = both.unwrap_err();
        assert_eq!(why.class(), ErrorClass::Refused, "{why}");
        assert!(
            why.as_str().starts_with("this disk has one name for d="),
            "{why}"
        );
    } else {
        assert_eq!(names(&folder.join("both")), ["d=A", "d=a"]);
        assert_eq!(both.unwrap().written.rows, 2);
    }
}

/// A folder's files and an export's row groups have the size asked for.
#[test]
fn files_and_row_groups_have_the_size_asked_for() {
    let folder = Folder::new("sizes");
    let source = fixture_path(RANGES);
    let sql = "SELECT * FROM t";
    let sized = |path, bytes| Target::Folder {
        path,
        partition_by: Vec::new(),
        file_bytes: NonZeroU64::new(bytes),
    };
    let target = sized(folder.join("few"), 512 << 20);
    let exported = export(&source, sql, target, None, threads(), BUDGET).unwrap();
    assert_eq!(exported.written.files, 1);
    // A sorted folder's range workers are no more than the files asked for.
    let sorted = "SELECT * FROM t ORDER BY n";
    // The planner takes a value for 16 bytes.
    let columns = footer(&File::open(&source).unwrap()).unwrap().leaves.len() as u64;
    for (bytes, files) in [(1, 3), (6144 * 16 * columns / 2, 2)] {
        let target = sized(folder.join(&format!("sorted{files}")), bytes);
        let exported = export(&source, sorted, target, None, threads(), BUDGET).unwrap();
        assert_eq!(exported.written.files, files);
    }
    let groups = folder.join("groups.parquet");
    let (target, rows) = (Target::File(groups.clone()), NonZeroU32::new(1000));
    export(&source, sql, target, rows, threads(), BUDGET).unwrap();
    let plan = footer(&File::open(&groups).unwrap()).unwrap();
    assert!(plan.row_groups.iter().all(|rows| *rows <= 1000));
    assert_eq!(plan.row_groups.iter().sum::<u64>(), 6144);
}

/// Of a host that opened no table, as a query's rows are.
#[test]
fn a_query_that_reads_no_table_is_exported() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use wcol::query::{Limits, Query, Tables};

    let folder = Folder::new("no-table");
    let file = folder.join("made.parquet");
    let tables = Arc::new(Tables::open(Vec::new()).unwrap());
    let sql = "SELECT 1 AS a, 'x' AS b UNION ALL SELECT * FROM (VALUES (2, 'y')) ORDER BY a";
    let query = Query::new(tables, sql, Limits::new(2, BUDGET));
    let begin = |target| Unfinished::begin(target, &Progress::default());
    let never = AtomicBool::new(false);
    let to = Target::File(file.clone());
    let exported = query.export(to, None, threads(), &never, begin).unwrap();
    assert_eq!(exported.written.rows, 2);
    let rows = read_back(&file, "SELECT * FROM t ORDER BY a");
    assert_eq!(rows, [r#"[1,"x"]"#, r#"[2,"y"]"#]);
}
