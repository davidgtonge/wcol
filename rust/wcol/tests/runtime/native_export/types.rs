//! What an export's columns are typed as, and the values and types that no file can hold.

use super::*;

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
            "SELECT i, DATE_TRUNC('month', d) AS x, \
             MAX(DATE_TRUNC('month', d)) OVER (PARTITION BY bo) AS y FROM t",
            &[INT64, micros, micros],
        ),
        (
            "SELECT DATE_TRUNC('month', d) AS x, COUNT(*) AS c FROM t GROUP BY 1",
            &[micros, INT64],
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
        (
            "SELECT i, d - 7 AS x, 1 + d AS y FROM t",
            &[INT64, DATE, DATE],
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
            "SELECT i, MAX(d) - 1 AS x, 30 + MIN(d) AS y FROM t GROUP BY i",
            &[INT64, DATE, DATE],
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
            "WITH g AS (SELECT i, d - 7 AS x FROM t), h AS (SELECT i, MAX(d) - 1 AS y FROM t \
             GROUP BY i) SELECT g.i, x, y, y - x AS days FROM g JOIN h ON g.i = h.i",
            &[INT64, DATE, DATE, INT64],
        ),
        (
            "SELECT i, CAST(ts AS DATE) AS x FROM t UNION ALL SELECT i, d AS x FROM t",
            &[INT64, DATE],
        ),
        // Of no table.
        (
            "SELECT 1 AS a, DATE '2024-03-01' - DATE '2024-02-01' AS b, \
             CAST(NULL AS DATE) AS c, TIMESTAMP '2024-01-01 00:00:00' AS d",
            &[INT64, INT64, DATE, micros],
        ),
        (
            "SELECT DATE '2024-01-01' AS x, 1 AS n UNION ALL SELECT NULL, 2",
            &[DATE, INT64],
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
                (Target::folder(many.clone()), &many),
            ] {
                export(&source, sql, target, None, executor, BUDGET)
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

/// A file's columns are of one type whether a subquery has a value, has NULL or has no row, and
/// beside the other queries of a UNION too. One no file can type is refused either way.
#[test]
fn a_files_types_do_not_depend_on_a_subquerys_rows() {
    const ORDERS: &str = "features/orders.parquet";
    const DECIMALS: &str = "features/decimals.parquet";
    let folder = Folder::new("null_types");
    let written = |source: &Path, sql: &str| {
        let to = folder.join("t.parquet");
        let (target, executor) = (Target::File(to.clone()), Executor::Single(Order::Tiers));
        let ran = export(source, sql, target, None, executor, BUDGET);
        ran.map(|_| {
            let columns = file_columns(&to);
            fs::remove_file(&to).unwrap();
            columns
        })
        .map_err(|error| error.to_string())
    };
    let columns = "id customer status day created_at seen_at sent_ms gift amount";
    let ordered = columns.split(' ').map(|value| (ORDERS, value));
    let decimals = [(DECIMALS, "x"), (DECIMALS, "n * 2"), (DECIMALS, "m")];
    for (file, value) in ordered.chain(decimals) {
        let source = fixture_path(file);
        let greatest = format!("(SELECT MAX({value}) FROM t WHERE id < BOUND)");
        let one = format!("(SELECT {value} FROM t WHERE id = BOUND - 1)");
        for sql in [
            format!("SELECT id, {greatest} AS v, {one} AS w FROM t"),
            format!("SELECT COUNT(*) AS n, {greatest} AS v FROM t"),
            format!("SELECT {greatest} AS v FROM t UNION ALL SELECT (SELECT MIN({value}) FROM t) FROM t"),
        ] {
            let [some, none] =
                [2, 0].map(|bound| written(&source, &sql.replace("BOUND", &bound.to_string())));
            assert_eq!(some, none, "{sql}");
            assert_eq!(some.is_err(), value == "m", "{sql}: {some:?}");
            let boolean = |columns: Vec<(String, i32, Logical)>| {
                let v = columns.iter().find(|(name, ..)| name == "v").unwrap();
                v.1 == PhysicalType::Boolean.code()
            };
            assert_eq!(some.is_ok_and(boolean), value == "gift", "{sql}");
        }
    }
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
    let planned = |sql: &str| {
        let target = Target::File(file.clone());
        let opened = File::open(&source).unwrap();
        plan(&export_request(&source, &opened, sql, &target, None, BUDGET).unwrap()).unwrap()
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
        None,
        executor,
        BUDGET,
    )
    .unwrap();
    export(
        &source,
        &one_pass,
        Target::File(whole.clone()),
        None,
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

/// A file cannot say what a DECIMAL, a TIME or a UUID is, so a query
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
        "bo, MIN(dec4 * 2) AS x",
    ] {
        let grouped = match select.starts_with("i,") {
            true => "",
            false => " GROUP BY 1",
        };
        let sql = format!("SELECT {select} FROM t{grouped}");
        let target = Target::File(folder.join("x.parquet"));
        let err = export(&source, &sql, target, None, threads(), BUDGET).unwrap_err();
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
        let err = export(&source, sql, target, None, executor, BUDGET).unwrap_err();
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
    let job = parquet_job(&named, sql, &target, None, hints);
    let read = (tables.iter().zip(&files)).map(|((_, path), file)| table_file(path, file));
    let request = PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: read.collect::<WcolResult<_>>()?,
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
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
        let groups = NonZeroU32::new(8);
        for (path, sql) in [
            (&parquet, "SELECT * FROM t"),
            (&empty, "SELECT * FROM t WHERE a < 0"),
        ] {
            let _ = fs::remove_file(path);
            export(
                &t,
                sql,
                Target::File(path.clone()),
                groups,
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
            refused.as_str().ends_with("needs numbers, and b is text"),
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
