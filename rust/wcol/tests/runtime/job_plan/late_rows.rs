//! Rows read late: a pick of their ids, then a read of the picked rows alone.

use super::*;

/// Each ClickBench query, by its label, as the native host's request over the full hits
/// footer on four threads, within `memory` bytes if any.
fn full_hits_requests(memory: Option<u64>) -> Vec<(String, PlanRequest)> {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let footer = Arc::new(full_hits_footer());
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let clickbench = |label: &str| {
        let number = label.strip_prefix('Q').and_then(|n| n.parse::<u32>().ok());
        number.is_some_and(|n| n < 43)
    };
    let queries = tsv.lines().filter_map(|line| line.split_once('\t'));
    let requests = queries.filter(|(label, _)| clickbench(label));
    let requests = requests.map(|(label, sql)| {
        let sql = sql.trim().trim_end_matches(';');
        let hints = PlannerHints::native(memory);
        let request = PlanRequest {
            max_nodes: 4,
            batch_rows: 32_768,
            job: native_job(&[NativeTable::one("hits")], sql, 100_000, hints),
            files: vec![TableFile::Parquet(Arc::clone(&footer))],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        (label.to_string(), request)
    });
    requests.collect()
}

/// Every ClickBench query plans within 256 MiB on four threads on the full hits footer: the
/// host's budget in the job body (`memoryBytes`) sizes the reducers and scans, so every task's
/// floor and the host's structures fit it at once. A step's next graph, Q23's read-back or a
/// fingerprint query's, is planned from ten picks.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_plans_within_256_mib() {
    use wcol::native_job::plan;
    const MEMORY: u64 = 256 << 20;
    let requests = full_hits_requests(Some(MEMORY));
    assert_eq!(requests.len(), 43);
    for (label, request) in &requests {
        let graphs = match plan(request).unwrap_or_else(|err| panic!("{label}: {err}")) {
            JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) => vec![exec],
            JobPlan::Json(Stage::Step, JsonGraph { exec, columns, .. }) => {
                let picked = ten_picks(&columns);
                let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec: read, .. })) =
                    plan_next(request, &[&picked])
                else {
                    panic!("{label}: the read-back is not the job's last graph");
                };
                vec![exec, read]
            }
            _ => panic!("{label}: not a JSON job"),
        };
        for exec in graphs
            .iter()
            .filter(|exec| matches!(exec, ExecutionPlan::Graph(_)))
        {
            check_budget(exec, Threads::new(4), MEMORY)
                .unwrap_or_else(|err| panic!("{label}: {err}"));
        }
    }
}

/// Of ClickBench's counts of a text key's most counted groups, those that read every row of
/// full hits run in steps, by fingerprint: Q12, Q33 and Q34 (Q23's step reads its rows late).
/// Q36 and Q37 read the 1.4 million rows of the row groups their filter leaves, too few to
/// repay a second graph, which cost them 4 to 11 ms.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_groups_by_fingerprint_where_it_reads_many_rows() {
    use wcol::native_job::plan;
    let requests = full_hits_requests(None);
    let steps = requests
        .iter()
        .filter(|(_, request)| matches!(plan(request), Ok(JobPlan::Json(Stage::Step, _))));
    let mut steps: Vec<&str> = steps.map(|(label, _)| label.as_str()).collect();
    steps.sort_unstable();
    assert_eq!(steps, ["Q12", "Q23", "Q33", "Q34"]);
}

/// Q23's read-back plans each of its scans as if alone in the memory, as the host runs them in
/// turns where they do not fit together: 128 MiB plans the scans that 12 GiB does, a page a
/// chunk (the sample's Title: 27 MiB) or not.
#[test]
fn a_read_back_plans_each_scan_as_if_alone() {
    let scans = |memory: u64| {
        let (_, footer) = wcol_parquet::open_plan(&hits_subset_path()).expect("hits sample");
        let exec = q23_read_back(footer, memory, |index| index % 5);
        let scans = scan_tasks(&exec);
        assert!(scans.len() > 1);
        (scans.into_iter())
            .map(|(_, program)| program.source.input.parquet().unwrap().scan)
            .collect::<Vec<_>>()
    };
    assert_eq!(scans(128 << 20), scans(12 << 30));
}

/// Within a budget that does not hold Q23's read-back scans at once, they take turns, on every
/// executor. Sharing 128 MiB out gave the group holding Referer, whose page is its 10.7 MB
/// chunk, 15 MB for two such pages, and it failed when the second came (`PageTooLarge`).
#[test]
fn a_read_back_answers_in_a_budget_its_scans_do_not_fit_together() {
    for executor in [
        Order::Tiers.into(),
        Threads::new(1).into(),
        Threads::new(4).into(),
    ] {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: LATE_BATCH_ROWS,
            nodes: 4,
            executor,
            budget: Some(128 << 20),
            hash_reducers: None,
        };
        let answer = table_answer(&hits_subset_path(), Q23, &run)
            .unwrap_or_else(|err| panic!("{executor:?}: {err}"));
        assert_q23_rows(&answer);
    }
}

/// Q23's read-back on `footer` within `memory` bytes, its ten picks in row groups
/// `row_group(index)`.
fn q23_read_back(
    footer: wcol_parquet::Plan,
    memory: u64,
    row_group: impl Fn(u32) -> u32,
) -> ExecutionPlan {
    use std::sync::Arc;
    use wcol::native_job::{json_job as native_job, plan, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let sql = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let job = native_job(
        &[NativeTable::one("hits")],
        sql,
        100_000,
        PlannerHints::native(Some(memory)),
    );
    let request = PlanRequest {
        max_nodes: 4,
        batch_rows: 32_768,
        job,
        files: vec![TableFile::Parquet(Arc::new(footer))],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { columns, .. })) = plan(&request) else {
        panic!("Q23 reads its rows late");
    };
    let picked = picks(&columns, row_group);
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan_next(&request, &[&picked])
    else {
        panic!("Q23's read-back is the job's last graph");
    };
    exec
}

/// A late row job's answer, as the coordinator gets it: `run` runs the pick graph, then the
/// read-back graph planned from its rows, whose root joins them by row id in pick order.
fn late_answer(
    file: &[u8],
    body: &str,
    nodes: u32,
    run: &dyn Fn(&ExecutionPlan) -> Vec<u8>,
) -> String {
    let body = &for_native(body);
    let request = late_request(file, body, nodes);
    let JobPlan::Json(Stage::Step, JsonGraph { exec, .. }) = plan_next(&request, &[]).unwrap()
    else {
        panic!("{body}: rows are not read late");
    };
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = plan_next(&request, &[&run(&exec)]).unwrap()
    else {
        panic!("{body}: a read-back is the job's last graph");
    };
    assert_reads_back(&exec, body);
    result_json(&exec, &columns, run(&exec), row_cap).unwrap()
}

/// `exec` is a read-back graph: its scan tasks, if any, read `READ_BACK_BATCH_ROWS`.
fn assert_reads_back(exec: &ExecutionPlan, body: &str) {
    use wcol_plan::plan::late_rows::READ_BACK_BATCH_ROWS;
    assert!(
        matches!(exec, ExecutionPlan::Graph(_)),
        "{body}: a read-back graph"
    );
    let reads: Vec<u32> = scan_tasks(exec)
        .iter()
        .map(|(_, scan)| scan.batch_rows)
        .collect();
    assert!(
        reads.iter().all(|&rows| rows == READ_BACK_BATCH_ROWS),
        "{body}: {reads:?}"
    );
}

/// Q23 reads its rows late, as the scanner must: the pick graph's scans and the read-back's
/// are scan tasks. In tier order and a seeded one its rows are the same: DuckDB's rows, with
/// its top ten event times, whichever rows tie at the tenth.
#[test]
fn q23_reads_its_rows_late() {
    let file = hits_subset();
    let body = json_body(Q23, "");
    let answers: Vec<String> = [Order::Tiers, Order::Seeded(7)]
        .into_iter()
        .map(|order| {
            let native = |exec: &ExecutionPlan| {
                assert!(scan_programs_in(exec) > 0, "no scan task picks");
                native(&file, exec, order).remove(0)
            };
            late_answer(&file, &body, 4, &native)
        })
        .collect();
    assert_eq!(answers[0], answers[1], "Tiers and Seeded(7)");
    assert_q23_rows(&answers[0]);
}

const Q23: &str = "SELECT * FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";

/// `answer` holds DuckDB's Q23 rows: its top ten event times, in order, and rows that are
/// DuckDB's whichever tie at the tenth.
fn assert_q23_rows(answer: &str) {
    let value: serde_json::Value = serde_json::from_str(answer).unwrap();
    let columns = value["columns"].as_array().unwrap();
    let at = columns
        .iter()
        .position(|column| column == "EventTime")
        .unwrap();
    let times: Vec<_> = value["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| [row[at].clone()])
        .collect();
    let times = serde_json::json!({ "rows": times }).to_string();
    let top = "SELECT EventTime FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let candidates = "SELECT * FROM t WHERE URL LIKE '%google%' AND EventTime <= (SELECT EventTime FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 1 OFFSET 9)";
    let expected = duckdb_answers(&hits_subset_path(), "job_plan_q23", &[top, candidates]);
    assert_eq!(json_rows(&times, false), json_rows(&expected[0], false));
    let candidates = json_rows(&expected[1], false);
    for row in json_rows(answer, false) {
        assert!(candidates.contains(&row), "not DuckDB's: {row:.400}");
    }
}

/// A late Parquet export: its pick graph run in `order`, then its read-back graph, whose root
/// writes the export's only file.
fn late_export(file: &[u8], sql: &str, order: Order) -> (ExecutionPlan, Vec<u8>) {
    let body = format!(
        r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/","targetRowGroupRows":4096}}}}"#
    );
    let body = for_native(&body);
    let request = late_request(file, &body, 4);
    let Ok(JobPlan::Parquet(Stage::Step, ParquetGraph { exec, to, .. })) = plan_next(&request, &[])
    else {
        panic!("{sql}: not exported late");
    };
    assert_eq!(to, under_out());
    let picked = native(file, &exec, order).remove(0);
    let Ok(JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. })) =
        plan_next(&request, &[&picked])
    else {
        panic!("{sql}: a read-back is the export's last graph");
    };
    assert_reads_back(&exec, &body);
    let (kind, mut files) = (root_output(&exec), native(file, &exec, order));
    assert_eq!(kind, RootOutputKind::Parquet);
    assert_eq!(files.len(), 1, "{sql}: one file");
    let out = files.remove(0);
    assert!(out.starts_with(b"PAR1") && out.ends_with(b"PAR1"));
    (exec, out)
}

/// A late read breaks ties at its cut by file position: its pick sorts by the query's own keys,
/// then by row id. So on one node or several, whichever scan arrives first, it keeps the first
/// tied rows of the file. Every row of the sample has the same EventDate.
#[test]
fn a_late_read_keeps_the_files_first_tied_rows() {
    let file = hits_subset();
    let body = json_body("SELECT * FROM t ORDER BY EventDate LIMIT 10", "");
    let expected = duckdb_answers(
        &hits_subset_path(),
        "job_plan_late_ties",
        &["SELECT * EXCLUDE (file_row_number) FROM t_numbered \
           ORDER BY EventDate, file_row_number LIMIT 10"],
    );
    for nodes in [1, 4] {
        for executor in executors() {
            let run = |exec: &ExecutionPlan| native(&file, exec, executor).remove(0);
            let answer = late_answer(&file, &body, nodes, &run);
            assert_eq!(
                json_rows(&answer, false),
                json_rows(&expected[0], false),
                "on {nodes}, {executor:?}"
            );
        }
    }
}

/// Q23 exported to Parquet reads its rows late, as its JSON answer does: one pass would decode
/// whole-chunk Title and URL pages. The file holds the JSON answer's rows, in its order, in
/// tier order and a seeded one.
#[test]
fn q23_exports_its_rows_late() {
    let file = hits_subset();
    let json = late_answer(&file, &json_body(Q23, ""), 4, &|exec| {
        native(&file, exec, Order::Tiers).remove(0)
    });
    for order in [Order::Tiers, Order::Seeded(7)] {
        let (exec, out) = late_export(&file, Q23, order);
        assert!(scan_programs_in(&exec) > 0, "no scan task reads back");
        let answer = query(&out, "SELECT * FROM t", 1);
        assert_eq!(
            json_rows(&answer, false),
            json_rows(&json, false),
            "{order:?}"
        );
        assert_q23_rows(&answer);
    }
}

/// A late read that picks no rows still answers: with no scans its root ends at once, and a
/// Parquet export writes one empty file of the query's columns.
#[test]
fn a_late_read_of_no_rows_answers_empty() {
    let file = hits_subset();
    let sql = "SELECT * FROM t WHERE URL LIKE '%no such url%' ORDER BY EventTime LIMIT 10";
    let json = late_answer(&file, &json_body(sql, ""), 4, &|exec| {
        native(&file, exec, Order::Tiers).remove(0)
    });
    assert!(json_rows(&json, false).is_empty(), "{json:.400}");
    let (exec, out) = late_export(&file, sql, Order::Tiers);
    assert_eq!(scan_programs_in(&exec), 0);
    let footer = plan_footer(footer_bytes(&out), out.len() as u64).unwrap();
    assert_eq!(footer.rows, 0);
    let names: Vec<String> = footer.leaves.into_iter().map(|leaf| leaf.name).collect();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(serde_json::json!(names), json["columns"]);
}
