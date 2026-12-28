//! A table of several files, or of one without its deleted rows, answers as one file.

use super::*;

/// `run` of a job of `sql` over the table `files` hold, each its bytes and footer, on at most
/// `nodes` scans.
fn over_files<T>(
    files: &[(&[u8], Arc<Plan>)],
    sql: &str,
    nodes: u32,
    run: impl FnOnce(&[Source<'_>], &PlanRequest, &JobPlan) -> T,
) -> T {
    let keys: Vec<String> = (0..files.len())
        .map(|file| format!("http://x/{file}.parquet"))
        .collect();
    let sources: Vec<Source<'_>> = files.iter().map(|file| Source::Memory(file.0)).collect();
    let body = serde_json::json!({
        "host": "native", "sources": {"t": {"keys": keys}}, "sql": sql,
        "output": {"format": "json"},
    });
    let body = body.to_string();
    let request = PlanRequest {
        files: files
            .iter()
            .map(|file| TableFile::Parquet(Arc::clone(&file.1)))
            .collect(),
        ..late_request(files[0].0, &body, nodes)
    };
    let job = plan_next(&request, &[]).unwrap();
    run(&sources, &request, &job)
}

/// The answer to `sql` over `files`, as [`over_files`] plans it, which two executors agree on.
fn files_answer(files: &[(&[u8], Arc<Plan>)], sql: &str, nodes: u32) -> String {
    let [tiers, threads] = over_files(files, sql, nodes, |sources, request, job| {
        [Order::Tiers.into(), Threads::new(3).into()].map(|executor| {
            let on = Runner::new(sources, executor);
            run_job(&on, request, job).unwrap().json
        })
    });
    assert!(same_answer(&tiers, &threads, true), "{sql}");
    tiers
}

/// Grouped by text and by number, filtered, a top-k by bounds, and wide rows read late by their
/// row ids.
const FILES_QUERIES: [&str; 6] = [
    "SELECT COUNT(*), SUM(UserID % 1000), COUNT(DISTINCT SearchPhrase) FROM t",
    "SELECT SearchPhrase, COUNT(*) AS c, MIN(URL) FROM t WHERE SearchPhrase <> '' \
     GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 20",
    "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM t GROUP BY RegionID \
     ORDER BY u DESC, RegionID LIMIT 20",
    "SELECT WatchID, Title, URL FROM t WHERE URL LIKE '%google%' ORDER BY WatchID LIMIT 10",
    "SELECT WatchID, EventTime FROM t ORDER BY EventTime DESC, WatchID LIMIT 10",
    "SELECT * FROM t WHERE Title <> '' ORDER BY EventTime, WatchID LIMIT 5",
];

/// A large file beside three small ones answers as the whole file does, whether its scans read it
/// alone or the small files too.
#[test]
fn a_large_file_beside_a_few_small_ones_answers_as_one_file() {
    let whole = hits_subset();
    let kept = |rows: &str| {
        let sql = format!("SELECT * FROM t WHERE {rows}");
        let (_, mut parts) = export_sized(&whole, Some(&sql), 1, u64::MAX);
        assert_eq!(parts.len(), 1);
        parts.remove(0)
    };
    let parts = [
        "RegionID = 2",
        "RegionID NOT IN (2, 3, 4)",
        "RegionID = 3",
        "RegionID = 4",
    ]
    .map(kept);
    let files: Vec<_> = (parts.iter())
        .map(|part| (part.as_slice(), footer(part)))
        .collect();
    for sql in FILES_QUERIES {
        let expected = files_answer(&[(&whole, footer(&whole))], sql, 1);
        for nodes in [4, 5] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// A table split into files answers as the whole file does, whether each file gets a scan or a
/// scan reads several.
#[test]
fn a_table_of_more_files_than_scans_answers_as_one_file() {
    let whole = hits_subset();
    let (_, parts) = export_sized(&whole, None, 8, 1 << 20);
    assert!(parts.len() > 3, "{} files", parts.len());
    let files: Vec<_> = (parts.iter())
        .map(|part| (part.as_slice(), footer(part)))
        .collect();
    for sql in FILES_QUERIES {
        let expected = files_answer(&[(&whole, footer(&whole))], sql, 1);
        for nodes in [1, 3, 8] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// `whole`, the footer of `bytes`, with the rows whose `column` is `gone` deleted.
fn with_deleted(bytes: &[u8], whole: &Plan, column: &str, gone: impl Fn(i64) -> bool) -> Plan {
    // One scan on one thread sends its rows in the file's order.
    let sql = format!("SELECT {column} FROM t");
    let body = for_native(&capped_json_body(&sql, 0));
    let request = late_request(bytes, &body, 1);
    let job = plan_next(&request, &[]).unwrap();
    let sources = [Source::Memory(bytes)];
    let on = Runner::new(&sources, Order::Tiers.into());
    let answer = run_job(&on, &request, &job).unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer.json).unwrap();
    let mut rows = answer["rows"].as_array().unwrap().iter();
    let deleted = whole.row_groups.iter().map(|&n| {
        let group = (0u32..).zip(rows.by_ref().take(n as usize));
        let gone = group.filter(|(_, row)| gone(row[0].as_i64().unwrap()));
        gone.map(|(at, _)| at).collect()
    });
    Plan {
        deleted: deleted.collect(),
        ..whole.clone()
    }
}

/// A file answers as one written without its deleted rows, whether few of its rows are deleted,
/// most of them, or all: from the footer or by a scan, late reads and limits included.
#[test]
fn a_file_answers_without_its_deleted_rows() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    type Gone = fn(i64) -> bool;
    let cases: [(&str, Gone); 3] = [
        ("RegionID % 9 <> 2", |region| region % 9 == 2),
        ("RegionID % 9 = 2", |region| region % 9 != 2),
        ("RegionID < 0", |_| true),
    ];
    let more = [
        "SELECT COUNT(*) FROM t",
        "SELECT MIN(RegionID), MAX(RegionID), MAX(EventTime), COUNT(*) FROM t",
        "SELECT 7 AS seven, COUNT(*) FROM t GROUP BY seven",
        "SELECT COUNT(*) FROM (SELECT 7 AS seven FROM t LIMIT 5000)",
        "SELECT COUNT(*) FROM (SELECT WatchID FROM t LIMIT 5000)",
        "SELECT COUNT(*) FROM t WHERE RegionID = 2",
    ];
    for (live, gone) in cases {
        let sql = format!("SELECT * FROM t WHERE {live}");
        let (_, parts) = export_sized(&bytes, Some(&sql), 1, u64::MAX);
        let written: Vec<_> = (parts.iter())
            .map(|part| (part.as_slice(), footer(part)))
            .collect();
        let deleted = Arc::new(with_deleted(&bytes, &whole, "RegionID", gone));
        for sql in FILES_QUERIES.into_iter().chain(more) {
            let expected = files_answer(&written, sql, 1);
            for nodes in [1, 4] {
                let answer = files_answer(&[(&bytes, Arc::clone(&deleted))], sql, nodes);
                assert!(
                    same_answer(&answer, &expected, true),
                    "{live}, {sql} on {nodes}: {answer:.300} not {expected:.300}"
                );
            }
        }
    }
}

/// Each row group of the file `bytes` as a file of its own, by a footer that names it alone.
fn row_group_files<'a>(bytes: &'a [u8], whole: &Plan) -> Vec<(&'a [u8], Arc<Plan>)> {
    (0..)
        .zip(&whole.row_groups)
        .map(|(row_group, &rows)| {
            let mut alone = whole.clone();
            alone.rows = rows;
            alone.row_groups = vec![rows];
            let deleted = whole.deleted.get(row_group as usize).cloned();
            alone.deleted = deleted.into_iter().collect();
            alone.chunks.retain(|chunk| chunk.row_group == row_group);
            for chunk in &mut alone.chunks {
                chunk.row_group = 0;
            }
            (bytes, Arc::new(alone))
        })
        .collect()
}

/// Files of one row group each: a scan of several reads row group 0 after row group 0, whose
/// dictionaries differ.
#[test]
fn files_of_one_row_group_keep_their_own_dictionaries() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let files = row_group_files(&bytes, &whole);
    assert_eq!(files.len(), 5);
    let texts = "SELECT WatchID, SearchPhrase FROM t WHERE SearchPhrase <> '' \
                 ORDER BY WatchID LIMIT 1000";
    for sql in FILES_QUERIES.into_iter().chain([texts]) {
        let expected = files_answer(&[(&bytes, Arc::clone(&whole))], sql, 1);
        for nodes in [1, 3, 5] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// The scans of a table's files take each other's units, in every order of the tasks, and answer
/// without the rows each file has deleted. In tier order the first scan to run takes nearly all of
/// them, as the one fast scan of several does.
#[test]
fn scans_of_many_files_take_each_others_units_in_every_order() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let deleted = Arc::new(with_deleted(&bytes, &whole, "RegionID", |region| {
        region % 9 == 2
    }));
    let files = row_group_files(&bytes, &deleted);
    assert!(files.iter().all(|(_, file)| !file.deleted[0].is_empty()));
    for sql in FILES_QUERIES {
        let expected = files_answer(&[(&bytes, Arc::clone(&deleted))], sql, 1);
        over_files(&files, sql, 3, |sources, request, job| {
            for executor in executors() {
                let ran = run_job(&Runner::new(sources, executor), request, job).unwrap();
                assert!(
                    same_answer(&ran.json, &expected, true),
                    "{sql}, {executor:?}"
                );
            }
        });
    }
}

/// A top-k's scans start on the row groups that may hold its best rows, the same ones and in the
/// same order whether they are in one file or in a file each.
#[test]
fn a_top_k_reads_many_files_in_the_order_it_reads_one() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let queues = |files: &[(&[u8], Arc<Plan>)], sql: &str| -> Vec<Vec<u32>> {
        over_files(files, sql, 2, |_, _, job| {
            let JobPlan::Json(_, JsonGraph { exec, .. }) = job else {
                panic!("{sql}: a JSON job");
            };
            let ExecutionPlan::Graph(graph) = exec else {
                panic!("{sql}: a graph");
            };
            let work = graph.tasks.iter().filter_map(|task| task.work.as_ref());
            work.map(|work| work.own_units.clone()).collect()
        })
    };
    for sql in [
        "SELECT * FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
        "SELECT SearchPhrase FROM t WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
        "SELECT SearchPhrase FROM t WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
        "SELECT SearchPhrase FROM t WHERE SearchPhrase <> '' \
         ORDER BY EventTime, SearchPhrase LIMIT 10",
    ] {
        let one = queues(&[(&bytes, Arc::clone(&whole))], sql);
        assert_eq!(one.len(), 2, "{sql}: two scans that claim");
        assert_eq!(queues(&row_group_files(&bytes, &whole), sql), one, "{sql}");
    }
}

/// The hits sample as an Iceberg table of five files of a row group each, the first and third
/// written before `SearchPhrase`, `RegionID` and `UserID` were added: those rows are NULL there.
#[test]
fn files_written_before_a_column_was_added_read_it_as_null() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let lacks = |row_group: u32, leaf: u32| {
        let name = whole.leaves[leaf as usize].name.as_str();
        matches!(row_group, 0 | 2) && matches!(name, "SearchPhrase" | "RegionID" | "UserID")
    };
    let mut files = row_group_files(&bytes, &whole);
    for (row_group, (_, file)) in (0..).zip(&mut files) {
        let file = Arc::make_mut(file);
        for chunk in &mut file.chunks {
            if lacks(row_group, chunk.leaf) {
                chunk.pages = wcol_parquet::footer::Chunk::ABSENT;
                (chunk.min_i64, chunk.max_i64) = (None, None);
                (chunk.null_count, chunk.distinct_count) = (Some(file.rows), Some(0));
            }
        }
    }
    let absent = files[0].1.rows + files[2].1.rows;
    let having: Vec<_> = [1, 3, 4].map(|at| files[at].clone()).into();
    for nodes in [1, 3, 5] {
        // No NULL passes a comparison, so the files that lack the column add no row.
        for sql in [
            "SELECT SearchPhrase, COUNT(*) AS c, MIN(URL) FROM t WHERE SearchPhrase <> '' \
             GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 20",
            "SELECT RegionID, SUM(UserID % 1000), COUNT(DISTINCT UserID) AS u FROM t \
             WHERE RegionID > 0 GROUP BY RegionID ORDER BY u DESC, RegionID LIMIT 20",
            "SELECT * FROM t WHERE SearchPhrase <> '' ORDER BY EventTime, WatchID LIMIT 5",
            "SELECT COUNT(SearchPhrase), MAX(RegionID), COUNT(DISTINCT SearchPhrase) FROM t",
        ] {
            let (got, want) = (
                files_answer(&files, sql, nodes),
                files_answer(&having, sql, 1),
            );
            assert!(same_answer(&got, &want, true), "{sql} on {nodes}");
        }
        let rows = |sql: &str| {
            let answer: serde_json::Value =
                serde_json::from_str(&files_answer(&files, sql, nodes)).unwrap();
            answer["rows"].clone()
        };
        let sql = "SELECT COUNT(*), COUNT(UserID) FROM t WHERE SearchPhrase IS NULL";
        assert_eq!(rows(sql), serde_json::json!([[absent, 0]]), "{nodes}");
        let sql = "SELECT COUNT(*), COUNT(RegionID) FROM t";
        assert_eq!(
            rows(sql),
            serde_json::json!([[whole.rows, whole.rows - absent]])
        );
        // Read alone, by a scan of those files alone: nothing to fetch.
        let sql = "SELECT RegionID, COUNT(*) FROM t GROUP BY RegionID ORDER BY 2 DESC LIMIT 1";
        assert_eq!(rows(sql), serde_json::json!([[null, absent]]));
    }
}

/// Row groups of an INT32 `x`, each its values and whether its footer has their statistics.
fn numbers_file(groups: &[(&[i32], Stats)]) -> Vec<u8> {
    use compact_parquet_thrift::encode::{Column, ColumnValues, UNCOMPRESSED};
    let columns: Vec<_> = (groups.iter())
        .map(|(values, _)| {
            [Column {
                name: "x",
                rows: values.len(),
                codec: UNCOMPRESSED,
                present: None,
                values: ColumnValues::I32(values),
            }]
        })
        .collect();
    let columns: Vec<&[Column<'_>]> = columns.iter().map(|group| group.as_slice()).collect();
    let stats: Vec<Stats> = groups.iter().map(|group| group.1).collect();
    groups_fixture(&columns, 1 << 10, &stats)
}

/// A row past its type's width fails the query wherever it is, also where only some of a table's
/// row groups have statistics, whose bounds alone would say that none is.
#[test]
fn a_row_group_without_statistics_may_hold_a_row_that_overflows() {
    use Stats::{Absent, Written};
    let (small, large): (&[i32], &[i32]) = (&[1, 2, 3, 4, 5], &[i32::MAX]);
    let whole = |groups: &[(&[i32], Stats)]| {
        let bytes = numbers_file(groups);
        let plan = footer(&bytes);
        (bytes, plan)
    };
    // The least of a row group says nothing of its greatest.
    let (bytes, plan) = whole(&[(small, Written), (large, Written)]);
    let mut no_greatest = Plan::clone(&plan);
    no_greatest.chunks[1].max_i64 = None;
    let tables = [
        (
            "no file has statistics",
            vec![whole(&[(small, Absent)]), whole(&[(large, Absent)])],
        ),
        (
            "the second file has none",
            vec![whole(&[(small, Written)]), whole(&[(large, Absent)])],
        ),
        (
            "the second row group has none",
            vec![whole(&[(small, Written), (large, Absent)])],
        ),
        (
            "the second row group has no greatest",
            vec![(bytes, Arc::new(no_greatest))],
        ),
    ];
    let mut answered = Vec::new();
    for (what, files) in &tables {
        let files: Vec<_> = (files.iter())
            .map(|(bytes, plan)| (bytes.as_slice(), Arc::clone(plan)))
            .collect();
        for sql in [
            "SELECT x, x + 1, COUNT(*) FROM t GROUP BY x, x + 1",
            "SELECT x, x - -1, COUNT(*) FROM t GROUP BY x, x - -1 ORDER BY x LIMIT 100",
        ] {
            let ran = over_files(&files, sql, 2, |sources, request, job| {
                run_job(&Runner::new(sources, Order::Tiers.into()), request, job)
            });
            match ran {
                Ok(answer) => answered.push((what, sql, answer.json)),
                Err(error) => assert!(
                    error.to_string().contains("overflows its type"),
                    "{what}, {sql}: {error}"
                ),
            }
        }
    }
    assert!(answered.is_empty(), "{answered:#?}");
}
