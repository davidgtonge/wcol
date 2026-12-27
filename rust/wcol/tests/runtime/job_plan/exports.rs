//! What an export writes: which files, of which rows.

use super::*;

/// Every port's bytes of a scan task run in a stream pool with `ports` outputs, as Workers and
/// `run_native` run it. Each read it offers is taken and answered from the file of `files` its
/// source names, and each slot drained, until it finishes.
fn run_pool(files: &[&[u8]], program: &[u8], own_units: &[u32], ports: u32) -> Vec<Vec<u8>> {
    let mut claims = claims::Claims::new(own_units);
    let parts = RunParts::Any;
    let mut pool = StreamPoolSession::open_graph(
        program,
        PoolPorts {
            inputs: 0,
            outputs: ports,
            slots: Slots {
                input: 64 << 10,
                output: 64 << 10,
            },
        },
        1,
        parts,
    )
    .unwrap();
    let mut out = vec![Vec::new(); ports as usize];
    loop {
        let status = pool.step(100);
        assert_eq!(status & STEP_FAILED, 0, "{:?}", pool.error());
        let mut drained = false;
        for (port, out) in out.iter_mut().enumerate() {
            let bytes = pool.output(port as u32);
            if !bytes.is_empty() {
                out.extend_from_slice(bytes);
                pool.output_release(port as u32).unwrap();
                drained = true;
            }
        }
        if let Some(ReadAt {
            ticket,
            source,
            offset,
            len: length,
        }) = pool.read_at()
        {
            pool.take_read_at();
            match claims.answer(source) {
                Some(unit) => pool.complete_read_at(ticket, unit.to_vec()).unwrap(),
                None => land_read(
                    &mut pool,
                    ticket,
                    &files[source as usize][offset as usize..][..length as usize],
                ),
            }
        } else if status & STEP_FINISHED != 0 && !drained {
            return out;
        } else {
            assert!(drained || status & STEP_PROGRESS != 0, "the scan is stuck");
        }
    }
}

fn export(file: &[u8], sql: Option<&str>, nodes: u32) -> (RootOutputKind, Vec<Vec<u8>>) {
    export_sized(file, sql, nodes, 512 << 20)
}

#[test]
fn identity_export_keeps_every_row() {
    let file = fixture();
    let (output, parts) = export(&file, None, 4);
    assert_eq!(output, RootOutputKind::Parquet);
    let rows: u64 = parts
        .iter()
        .map(|part| {
            plan_footer(footer_bytes(part), part.len() as u64)
                .unwrap()
                .rows
        })
        .sum();
    assert_eq!(rows, 10_000);
    let check = "SELECT COUNT(*), COUNT(d), SUM(p), MIN(d), MAX(p) FROM t";
    assert_eq!(query(&parts[0], check, 1), query(&file, check, 1));
}

/// A scan export fans out: each node writes its own part, and the parts union to the query.
#[test]
fn scan_export_writes_one_part_per_node() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let file = std::fs::read(&path).expect("committed hits sample");
    let file = file.as_slice();
    let body = r#"{"sources":{"hits":{"bucket":"output","key":"hits.parquet"}},"sql":"SELECT CounterID, UserID, RegionID FROM hits WHERE RegionID = 229","output":{"format":"parquet","bucket":"output","prefix":"out/","targetFileBytes":1}}"#;
    let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job(body, &[file], 4) else {
        panic!("expected parquet");
    };
    let (output, parts) = run_graph(file, &exec);
    assert_eq!(output, RootOutputKind::Parquet);
    assert!(parts.len() > 1, "{} part(s)", parts.len());
    let sum = |bytes: &[u8], sql: &str| -> (i64, String) {
        let body = format!(
            r#"{{"sources":{{"hits":{{"key":"http://x/h.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        );
        let JobPlan::Json(Stage::Last, JsonGraph { exec, columns, .. }) = job(&body, &[bytes], 1)
        else {
            panic!("json")
        };
        let json = match exec {
            ExecutionPlan::Footer(rows) => rows_json(&columns, &rows, 0).unwrap(),
            exec => result_json(&exec, &columns, run_graph(bytes, &exec).1[0].clone(), 0).unwrap(),
        };
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        (
            v["rows"][0][0].as_i64().unwrap(),
            v["rows"][0][1].to_string(),
        )
    };
    // A node whose rows were all filtered out writes a file with no row groups.
    let (rows, _) = parts
        .iter()
        .filter(|part| !footer(part).chunks.is_empty())
        .map(|part| sum(part, "SELECT COUNT(*), SUM(CounterID) FROM hits"))
        .fold((0, String::new()), |(n, _), (m, s)| (n + m, s));
    let (expected, _) = sum(
        file,
        "SELECT COUNT(*), SUM(CounterID) FROM hits WHERE RegionID = 229",
    );
    assert_eq!(rows, expected);
}

#[test]
fn ordered_export_is_one_root_file() {
    let file = fixture();
    let sql = "SELECT d, p FROM t WHERE d = 7 ORDER BY p DESC LIMIT 5";
    let (output, parts) = export(&file, Some(sql), 4);
    assert_eq!((output, parts.len()), (RootOutputKind::Parquet, 1));
    assert_eq!(
        query(&parts[0], "SELECT d, p FROM t", 1),
        query(&file, sql, 4),
        "exported rows differ from the query"
    );
}

#[test]
fn aggregate_export_is_written_by_the_finalizer() {
    let file = fixture();
    let sql = "SELECT COUNT(*) AS n, d, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d ORDER BY n DESC, d LIMIT 7";
    let (output, parts) = export(&file, Some(sql), 4);
    assert_eq!((output, parts.len()), (RootOutputKind::Parquet, 1));
    let names: Vec<String> = plan_footer(footer_bytes(&parts[0]), parts[0].len() as u64)
        .unwrap()
        .leaves
        .into_iter()
        .map(|leaf| leaf.name)
        .collect();
    assert_eq!(names, ["n", "d", "s", "a"]);
    assert_eq!(
        query(&parts[0], "SELECT n, d, s, a FROM t", 1),
        query(&file, sql, 4)
    );
}

/// An export of distinct counts beside other aggregates, and alone, writes one file of few
/// groups, whose values are spread over the partitions, and none of its rows where the filter
/// keeps none. Of many groups it writes a shard for each partition, each group whole and in one
/// shard; with a HAVING, which the finalisers apply, those each partition keeps.
#[test]
fn an_export_of_distinct_counts_writes_each_partitions_groups() {
    use serde_json::Value;
    let (nulls, hits) = (fixture(), hits_subset());
    let rows = |file: &[u8], sql: &str| -> Vec<String> {
        let answer: Value = serde_json::from_str(&query(file, sql, 1)).unwrap();
        let rows = answer["rows"].as_array().unwrap();
        rows.iter().map(Value::to_string).collect()
    };
    let hints = r#","hashReducers":4,"groupSpill":true"#;
    let every = "SELECT d, COUNT(*) AS n, COUNT(DISTINCT p) AS u, SUM(p) AS s FROM t";
    let alone = "SELECT d, COUNT(DISTINCT d) AS n, COUNT(DISTINCT p) AS u, 0 AS s FROM t";
    let users = "SELECT UserID AS d, COUNT(*) AS n, COUNT(DISTINCT URLHash) AS u, \
                   SUM(OS) AS s FROM t";
    for (file, sql, files, kept) in [
        (&nulls, format!("{every} GROUP BY d"), 1, 51),
        (&nulls, format!("{alone} GROUP BY d"), 1, 51),
        (&nulls, format!("{every} WHERE d < 0 GROUP BY d"), 1, 0),
        (
            &nulls,
            format!("{every} GROUP BY d HAVING COUNT(DISTINCT p) > 180"),
            1,
            14,
        ),
        (
            &hits,
            format!("{users} WHERE RegionID = 226 GROUP BY UserID"),
            4,
            543,
        ),
        (
            &hits,
            format!(
                "{users} GROUP BY UserID HAVING COUNT(DISTINCT URLHash) > 9 AND SUM(OS) > 9999"
            ),
            4,
            93,
        ),
    ] {
        let sql = sql.as_str();
        let exec = export_plan(file, Some(sql), 4, 1, "", hints, Some(1));
        let (output, parts) = run_graph(file, &exec);
        assert_eq!(
            (output, parts.len()),
            (RootOutputKind::Parquet, files),
            "{sql}"
        );
        let mut written: Vec<String> = parts
            .iter()
            .flat_map(|part| rows(part, "SELECT d, n, u, s FROM t"))
            .collect();
        written.sort();
        let mut asked = rows(file, sql);
        asked.sort();
        assert_eq!(written, asked, "{sql}");
        assert_eq!(asked.len(), kept, "{sql}");
    }
}

/// A DATE exports as a DATE and a TIMESTAMP as one of its unit, from a scan and from a
/// finalizer, and they concatenate; WCOL's Parquet writer annotates no other logical type, so
/// exporting any other typed column, or concatenating a file holding one, or splitting files by
/// one, is refused as it is planned.
#[test]
fn dates_and_timestamps_export_as_such_and_other_typed_columns_are_refused() {
    use wcol_data::catalog::{Logical, TimeUnit};
    let file = std::fs::read(fixture_path("types/duckdb_types.parquet")).unwrap();
    let logicals = |part: &[u8]| -> Vec<Logical> {
        footer(part)
            .leaves
            .iter()
            .map(|leaf| leaf.logical)
            .collect()
    };
    let timestamp = |unit, utc| Logical::Timestamp { unit, utc };
    let typed = "i, d, ts, ts_ms, tz";
    let sql = format!("SELECT {typed} FROM t WHERE i < 12");
    let (_, parts) = export(&file, Some(&sql), 1);
    assert_eq!(
        logicals(&parts[0]),
        [
            Logical::None,
            Logical::Date,
            timestamp(TimeUnit::Micros, false),
            timestamp(TimeUnit::Millis, false),
            timestamp(TimeUnit::Micros, true),
        ]
    );
    assert_eq!(
        query(&parts[0], &format!("SELECT {typed} FROM t ORDER BY i"), 1),
        query(&file, &format!("{sql} ORDER BY i"), 1)
    );
    assert!(concat_program_from_footers(&[(*footer(&parts[0])).clone()]).is_ok());
    let err = concat_program_from_footers(&[(*footer(&file)).clone()]).unwrap_err();
    assert_eq!(err.class(), ErrorClass::BadInput);
    assert!(
        err.as_str().contains("which page copy cannot annotate"),
        "{err}"
    );
    let sql =
        "SELECT d, MAX(d) AS hi, MIN(ts_ms) AS lo, COUNT(*) AS n FROM t GROUP BY d ORDER BY d";
    let (_, parts) = export(&file, Some(sql), 2);
    let (date, lo) = (Logical::Date, timestamp(TimeUnit::Millis, false));
    assert_eq!(logicals(&parts[0]), [date, date, lo, Logical::None]);
    assert_eq!(
        query(&parts[0], "SELECT d, hi, lo, n FROM t", 1),
        query(&file, sql, 1)
    );
    for sql in [
        "SELECT dec4 FROM t",
        "SELECT d, t FROM t WHERE i < 3",
        "SELECT d, MIN(t) AS lo FROM t GROUP BY d",
        "SELECT SUM(dec18) AS s FROM t",
        "SELECT MIN(t) AS lo FROM t WHERE i > 2",
        "SELECT uuid FROM t ORDER BY i",
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
        );
        let err = plan(&body, &[&file], 2, BATCH_ROWS)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        let message = err.as_str();
        assert_eq!(err.class(), ErrorClass::Refused, "{sql}: {message}");
        assert!(message.contains("cannot export"), "{sql}: {message}");
    }
    // A Hive path would hold a DATE's days.
    let body = r#"{"sources":{"t":{"bucket":"output","key":"t.parquet"}},"sql":"SELECT i, d FROM t","output":{"format":"parquet","bucket":"output","prefix":"out/","partitionBy":["d"]}}"#;
    let err = plan(body, &[&file], 2, BATCH_ROWS).err();
    assert!(err.is_some_and(|err| err.as_str().contains("partitionBy d is a DATE")));
}

/// A single-file export run by several scans is their shards' pages joined into one file, those
/// of a column the shards wrote with a dictionary too.
#[test]
fn a_single_file_exports_shards_join_with_their_dictionaries() {
    use wcol_plan::plan::output_plan::OutputFinalizer;
    let file = fixture();
    let single_file = r#","layout":"single_file""#;
    let sql = "SELECT d, p FROM t";
    let exec = export_plan(&file, Some(sql), 2, 1, single_file, "", Some(1));
    let ExecutionPlan::Graph(ExecutionGraph { finalizer, .. }) = &exec else {
        panic!("a graph");
    };
    let OutputFinalizer::ConcatParquet { partition_order } = finalizer else {
        panic!("{finalizer:?}");
    };
    let (_, shards) = run_graph(&file, &exec);
    assert_eq!((partition_order.len(), shards.len()), (2, 2));
    let footers: Vec<_> = shards
        .iter()
        .map(|shard| (*footer(shard)).clone())
        .collect();
    let dictionaries = |plan: &wcol_parquet::Plan| -> Vec<(u32, bool)> {
        let chunks = plan.chunks.iter();
        chunks
            .map(|chunk| (chunk.leaf, chunk.pages.dictionary.is_some()))
            .collect()
    };
    let written: Vec<_> = footers.iter().flat_map(dictionaries).collect();
    assert!(written.contains(&(0, true)) && written.contains(&(1, false)));
    let program = concat_program_from_footers(&footers).unwrap();
    let inputs: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
    let joined = run_pool(&inputs, &program, &[], 1).remove(0);
    assert_eq!(dictionaries(&footer(&joined)), written);
    let rows = "SELECT d, p, COUNT(*) AS c FROM t GROUP BY d, p ORDER BY d, p";
    assert_eq!(query(&joined, rows, 1), query(&file, rows, 1));
}

/// A hash Parquet export's shard exports each stream their reducer's groups to Parquet frame
/// by frame instead of merging them first: together they write the rows the gather's
/// finaliser writes, which are DuckDB's.
#[test]
fn shard_exports_write_the_rows_a_gather_writes() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d";
    let rows = |hints: &str| {
        let exec = export_plan(&file, Some(sql), 3, 512 << 20, "", hints, Some(1));
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a graph");
        };
        let reducers = tasks.iter().filter(|task| is_reducer(task)).count();
        let parts = native(&file, &exec, Order::Tiers);
        (reducers, parts.len(), parts_rows(&parts))
    };
    let (reducers, files, gathered) = rows("");
    assert_eq!((reducers, files), (0, 1), "a gather writes one file");
    let (reducers, files, sharded) = rows(r#","hashReducers":2"#);
    assert_eq!((reducers, files), (2, 2), "a shard export per reducer");
    assert_eq!(sharded, gathered);
    let [expected] = &duckdb_answers(&fixture_path(NULLS), "job_plan_shard_export", &[sql])[..]
    else {
        unreachable!()
    };
    assert!(same_answer(&answer_of(&gathered), expected, false));
}

/// Exports write DuckDB's rows: each scan's file, and ordered files, sorted at the root on one
/// node and by range workers on two and three, on every executor of `run_native`. Partitioned
/// exports write their frames (`tests/parquet-partition-by.test.ts` reads them back).
#[test]
fn exports_write_duckdbs_rows() {
    use wcol_exec::tasks::scan::program::RowSend;
    type Sends = fn(&RowSend) -> bool;
    let file = fixture();
    let parquet: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if partition_columns.is_empty());
    let partitioned: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if !partition_columns.is_empty());
    let cases: [(&str, &str, Option<Sends>); 5] = [
        ("SELECT * FROM t", "", Some(parquet)),
        ("SELECT p, d FROM t WHERE p > 1000000", "", Some(parquet)),
        (
            "SELECT d, p FROM t WHERE d < 10",
            r#","partitionBy":["d"]"#,
            Some(partitioned),
        ),
        // Ordered: sorted at the root on one node, else split by range.
        ("SELECT d, p FROM t ORDER BY p, d", "", None),
        (
            "SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p",
            "",
            None,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_exports",
        &cases.map(|(sql, _, _)| sql),
    );
    // A target file of one byte spreads every export over all its nodes.
    for nodes in [1, 2, 3] {
        for ((sql, output, sends), expected) in cases.into_iter().zip(&answers) {
            let ordered = sends.is_none();
            let sends = sends.unwrap_or(if nodes == 1 {
                |send| matches!(send, RowSend::Coordinator)
            } else {
                |send| matches!(send, RowSend::Ranges { .. })
            });
            let name = format!("{sql}{output} on {nodes}");
            let exec = export_plan(&file, Some(sql), nodes, 1, output, "", Some(1));
            let sent = scan_sends(&exec);
            assert_eq!(sent.len(), nodes as usize, "{name}: {sent:?}");
            assert!(sent.iter().all(sends), "{name}: {sent:?}");
            for order in executors() {
                let parts = native(&file, &exec, order);
                assert!(parts.iter().any(|bytes| !bytes.is_empty()), "{name}");
                if !output.is_empty() {
                    continue;
                }
                // Range workers write their files in range order.
                let rows: Vec<String> = match ordered {
                    true => parts.iter().flat_map(|part| every_row(part)).collect(),
                    false => parts_rows(&parts),
                };
                assert_eq!(rows, json_rows(expected, !ordered), "{name}, {order:?}");
            }
        }
    }
}

/// An ordered export writes DuckDB's rows when it sorts by a column it does not print, or skips
/// rows: on one node and on several, on every executor. A range worker sorts before it
/// projects, as one root does. An OFFSET counts from the start of the whole answer, which no
/// range worker sees, so an export with one sorts at one root.
#[test]
fn ordered_exports_sort_before_they_project_or_skip() {
    use wcol_exec::tasks::scan::program::RowSend;
    let file = fixture();
    let cases = [
        ("SELECT d FROM t ORDER BY p, d", true),
        ("SELECT d, p FROM t ORDER BY p, d OFFSET 5", false),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_ordered_exports",
        &cases.map(|(sql, _)| sql),
    );
    for nodes in [1, 2, 3] {
        for ((sql, ranges), expected) in cases.into_iter().zip(&answers) {
            let name = format!("{sql} on {nodes}");
            let exec = export_plan(&file, Some(sql), nodes, 1, "", "", Some(1));
            for order in executors() {
                // Range workers write their files in range order.
                let rows: Vec<String> = native(&file, &exec, order)
                    .iter()
                    .flat_map(|part| every_row(part))
                    .collect();
                assert_eq!(rows, json_rows(expected, false), "{name}, {order:?}");
            }
            let by_range = ranges && nodes > 1;
            let sent = scan_sends(&exec);
            assert!(
                sent.iter()
                    .all(|send| matches!(send, RowSend::Ranges { .. }) == by_range),
                "{name}: {sent:?}"
            );
        }
    }
}

/// Scans that split their rows by range send each row to one range: together the ranges hold
/// the query's rows, DuckDB's, once each, and a pool short of a port does not open.
#[test]
fn range_scans_send_each_row_to_one_range() {
    use wcol_exec::tasks::scan::program::{RowSend, ScanOutput};
    let file = fixture();
    // The last query's rows all sort before the split, so its upper range gets nothing.
    let queries = [
        ("SELECT d, p FROM t ORDER BY p, d", ["d", "p"], 2),
        (
            "SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p",
            ["p", "d"],
            2,
        ),
        (
            "SELECT p, d FROM t WHERE p < 100000000 ORDER BY p",
            ["p", "d"],
            1,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_ranges",
        &queries.map(|(sql, _, _)| sql),
    );
    for ((sql, select, reached), expected) in queries.into_iter().zip(&answers) {
        let exec = export_plan(&file, Some(sql), 3, 1, "", "", Some(1));
        let scans = scan_tasks(&exec);
        assert_eq!(scans.len(), 3, "{sql}");
        let mut sent = Vec::new();
        for (task, scan) in scans {
            let ScanOutput::Rows(rows) = &scan.output else {
                panic!("{sql}: a scan combines");
            };
            let RowSend::Ranges { splits, .. } = &rows.send else {
                panic!("{sql}: {:?}", rows.send);
            };
            let ports = splits.len() as u32 + 1;
            // The scan's columns, in the select list's order, as DuckDB prints them.
            let columns: Vec<ResultColumn> = select
                .iter()
                .map(|name| {
                    let column = rows
                        .columns
                        .iter()
                        .copied()
                        .find(|&column| scan.catalog[column as usize].name == *name)
                        .unwrap();
                    ResultColumn {
                        name: name.to_string(),
                        column,
                        print: wcol_exec::program::result_columns::Print::Plain,
                    }
                })
                .collect();
            let own_units = task
                .work
                .as_ref()
                .map_or(Vec::new(), |work| work.own_units.clone());
            let program = task.program.encode();
            // A range no row reaches sends nothing, not even its end.
            let ranges: Vec<Vec<String>> = run_pool(&[&file], &program, &own_units, ports)
                .iter()
                .map(|port| {
                    if port.is_empty() {
                        Vec::new()
                    } else {
                        json_rows(&rows_json(&columns, port, 0).unwrap(), false)
                    }
                })
                .collect();
            let ranges_reached = ranges.iter().filter(|rows| !rows.is_empty()).count();
            assert_eq!(ranges_reached, reached, "{sql}, task {}", task.id);
            sent.extend(ranges.into_iter().flatten());
            let short = StreamPoolSession::open_graph(
                &program,
                PoolPorts {
                    inputs: 0,
                    outputs: ports - 1,
                    slots: Slots {
                        input: 64 << 10,
                        output: 64 << 10,
                    },
                },
                1,
                RunParts::Any,
            );
            assert!(short.is_err(), "{sql}: a pool short of a port opened");
        }
        sent.sort();
        assert_eq!(sent, json_rows(expected, true), "{sql}");
    }
}
