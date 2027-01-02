use super::wire::encode_job_plan;
use super::*;
use crate::plan::execution_graph::ExecutionGraph;
use crate::plan::job::{parse_hints, PlannerHints};
use crate::plan::physical_plan::join_task_count;
use std::sync::Arc;
use wcol_data::error::ErrorClass;
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_parquet::Plan;

pub(super) fn hint(config: &mut PhysicalPlannerConfig, body: &str) -> WcolResult<()> {
    let hints = parse_hints(&serde_json::from_str(body).unwrap())?;
    apply_planner_hints(config, &hints)
}

fn hinted(body: &str) -> WcolResult<crate::plan::physical_plan::HashAggregateConfig> {
    let mut config = PhysicalPlannerConfig::default();
    hint(&mut config, body)?;
    Ok(config.hash_aggregate)
}

/// A host's request for `job` over `footers`, on at most `max_nodes` scans.
fn request(job: Job, footers: Vec<Arc<Plan>>, max_nodes: u32) -> PlanRequest {
    PlanRequest {
        max_nodes,
        batch_rows: 1024,
        job,
        files: footers.into_iter().map(TableFile::Parquet).collect(),
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// The reducers of a job with `hints` whose host asks for `count` of them.
fn reducers_of(hints: &str, count: u32) -> WcolResult<Reducers> {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT 1 FROM t","output":{"format":"json"}}"#;
    let mut job = job_sources(body).unwrap().0;
    job.hints = parse_hints(&serde_json::from_str(hints).unwrap())?;
    let host = PlanRequest {
        hash_reducers: Some(count),
        ..request(job, Vec::new(), 1)
    };
    let config = job_config(&host)?;
    Ok(config.hash_aggregate.reducers)
}

fn spill_after(body: &str) -> bool {
    hinted(body).unwrap().group_spill_enabled
}

/// Without the `kmeans` feature, CREATE MODEL is refused at planning, saying why.
#[cfg(not(feature = "kmeans"))]
#[test]
fn create_model_without_kmeans_is_refused() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t"}"#;
    let (job, _) = job_sources(body).unwrap();
    let Err(error) = plan_next(&request(job, Vec::new(), 4), &[]) else {
        panic!("CREATE MODEL planned without the kmeans feature");
    };
    assert_eq!(error.class(), ErrorClass::Refused);
    assert!(error.to_string().contains("kmeans feature"), "{error}");
}

/// A host's own files are planned by how many there are, and are never said to be anywhere.
#[test]
fn a_hosts_own_files_have_no_location() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT 1 FROM t","output":{"format":"json"}}"#;
    let (mut job, _) = job_sources(body).unwrap();
    let JobRequest::Json { sources, .. } = &mut job.request else {
        panic!("a job of JSON");
    };
    sources[0].location = TableLocation::Host { files: 2 };
    let unsaid = job_sources_json(&job).unwrap_err();
    assert_eq!(unsaid.class(), ErrorClass::Bug);
    let why = "table t is of the host's own files, which have no location";
    assert_eq!(unsaid.as_str(), why);
    let Err(short) = plan_next(&request(job, Vec::new(), 1), &[]) else {
        panic!("planned without its two files");
    };
    assert_eq!(
        short.as_str(),
        "fewer files than the job has source objects"
    );
}

/// A host's zero bytes per node is refused of a caller; on the wire a zero leaves its field out.
#[test]
fn zero_bytes_per_node_is_refused_but_of_the_wire_that_omits_it() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT 1 FROM t","output":{"format":"json"}}"#;
    let (job, _) = job_sources(body).unwrap();
    let zero = PlanRequest {
        min_bytes_per_node: Some(0),
        ..request(job, Vec::new(), 4)
    };
    let error = plan_next(&zero, &[]).map(drop).unwrap_err();
    assert_eq!(error.class(), ErrorClass::BadInput);
    assert_eq!(error.as_str(), "min_bytes_per_node must be at least 1");

    // No steps; 4 nodes, 1024 rows a batch, the job; no footers, Iceberg tables or append.
    let mut wire = [0u32, 4, 1024, body.len() as u32]
        .map(u32::to_le_bytes)
        .concat();
    wire.extend_from_slice(body.as_bytes());
    wire.extend_from_slice(&[0; 12]);
    let planned = |last: [u32; 4]| {
        let wire = [&wire[..], &last.map(u32::to_le_bytes).concat()].concat();
        plan_job_wire(&wire).map(drop).unwrap_err()
    };
    let no_files = "fewer files than the job has source objects";
    assert_eq!(planned([0, 0, 0, 0]).as_str(), no_files);
    // The last three are the reducers the host fixes, those it prefers and the most it runs.
    let odd = "hash reducer override must be a power of two";
    assert_eq!(planned([0, 3, 0, 5]).as_str(), odd);
    assert_eq!(planned([0, 0, 3, 5]).as_str(), odd);
}

#[test]
fn group_spill_defaults_on_and_job_can_turn_it_off() {
    assert!(spill_after(r#"{"sql":"SELECT 1"}"#));
    assert!(spill_after(r#"{"groupSpill":true}"#));
    assert!(!spill_after(r#"{"groupSpill":false}"#));
}

#[test]
fn a_mistyped_hint_is_refused_by_name() {
    for (field, value) in [
        ("groupSpill", r#""false""#),
        ("targetGroupBytes", "1.5"),
        ("hashReducers", r#""8""#),
        ("hashReducers", "4294967304"),
        ("memoryBytes", "-1"),
        ("fingerprintRows", r#""all""#),
    ] {
        let error = hinted(&format!(r#"{{"{field}":{value}}}"#)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{field}: {value}");
        assert!(error.as_str().contains(field), "{field}: {value}: {error}");
    }
    let unset = r#"{"groupSpill":null,"targetGroupBytes":null,"hashReducers":0}"#;
    assert_eq!(hinted(unset), hinted("{}"));
}

/// A job's reducer count is checked once, where it comes in, whether its request or its host
/// gives it, and whatever the query: no exchange refuses it later, or cuts it down.
#[test]
fn a_reducer_count_no_exchange_takes_is_bad_input_from_the_request_or_the_host() {
    let odd = "hash reducer override must be a power of two";
    let past = "hashReducers 256 exceeds host limit of 128";
    for (count, text) in [(3, odd), (96, odd), (256, past)] {
        let hinted = hinted(&format!(r#"{{"hashReducers":{count}}}"#)).unwrap_err();
        let host = reducers_of("{}", count).unwrap_err();
        for error in [hinted, host] {
            assert_eq!(
                (error.class(), error.as_str()),
                (ErrorClass::BadInput, text)
            );
        }
    }
    for count in [1, 2, 128] {
        let fixed = hinted(&format!(r#"{{"hashReducers":{count}}}"#)).unwrap();
        assert_eq!(fixed.reducers, Reducers::fixed(count).unwrap());
    }
    // The host's count is the job's, where both give one.
    let host = reducers_of(r#"{"hashReducers":2}"#, 8).unwrap();
    assert_eq!(host, Reducers::fixed(8).unwrap());
}

/// What a host prefers gives way to a count the job fixes, and is not the job's to say.
#[test]
fn a_hosts_preferred_reducers_are_no_field_of_a_job() {
    let preferred = |body: &str| {
        let hints = PlannerHints {
            preferred_reducers: Some(64),
            ..parse_hints(&serde_json::from_str(body).unwrap()).unwrap()
        };
        let mut config = PhysicalPlannerConfig::default();
        apply_planner_hints(&mut config, &hints).unwrap();
        config.hash_aggregate.reducers
    };
    assert_eq!(preferred("{}"), Reducers::preferred(64).unwrap());
    let fixed = preferred(r#"{"hashReducers":2}"#);
    assert_eq!(fixed, Reducers::fixed(2).unwrap());
    let said = hinted(r#"{"preferredReducers":64,"hostReducers":2}"#).unwrap();
    assert_eq!(
        (said.reducers, said.host_reducers),
        (Reducers::Planned, u32::MAX)
    );
}

#[test]
fn a_native_host_sizes_its_reducers_tables_unless_the_job_fixes_their_target() {
    let target = |body: &str| hinted(body).unwrap().spill_target;
    let planned = SpillTarget::Bytes(16 << 20);
    assert_eq!(target(r#"{"sql":"SELECT 1"}"#), planned);
    assert_eq!(target(r#"{"host":"native"}"#), SpillTarget::HostShare);
    let fixed = r#"{"host":"native","targetGroupBytes":2048}"#;
    assert_eq!(target(fixed), SpillTarget::Bytes(2048));
}

#[test]
fn a_native_host_gathers_fewer_groups_whatever_its_tables_hold() {
    let gathered = |body: &str| hinted(body).unwrap().gather_bytes >> 20;
    assert_eq!(gathered(r#"{"sql":"SELECT 1"}"#), 64);
    assert_eq!(gathered(r#"{"targetGroupBytes":2048}"#), 64);
    assert_eq!(gathered(r#"{"targetGroupBytes":268435456}"#), 256);
    assert_eq!(gathered(r#"{"host":"native"}"#), 8);
    let fixed = r#"{"host":"native","targetGroupBytes":268435456}"#;
    assert_eq!(gathered(fixed), 8);
}

/// One join of 16 million rows has a task for each of the threads its host says it has. Where a
/// host says nothing, it is planned as on one thread.
#[test]
fn a_join_has_tasks_for_the_threads_its_host_says_it_has() {
    let tasks = |threads| {
        let mut config = PhysicalPlannerConfig::default();
        let hints = PlannerHints {
            threads,
            ..PlannerHints::native(None)
        };
        apply_planner_hints(&mut config, &hints).unwrap();
        join_task_count(0, 16 << 20, &config.hash_aggregate)
    };
    assert_eq!([None, Some(1), Some(4), Some(8)].map(tasks), [2, 2, 4, 8]);
    // Workers and the browser plan from a job's body, which has no threads.
    assert_eq!(
        hinted(r#"{"threads":8}"#).unwrap().join_tasks_for_speed,
        None
    );
}

#[test]
fn a_native_host_reads_one_buffer_ahead() {
    let window = |body: &str| {
        let mut config = PhysicalPlannerConfig::default();
        hint(&mut config, body).unwrap();
        (config.read_window.reads, config.read_window.ahead)
    };
    assert_eq!(window(r#"{"sql":"SELECT 1"}"#), (8, None));
    assert_eq!(window(r#"{"host":"native"}"#), (2, Some(1)));
}

#[test]
fn a_hosts_memory_sizes_the_plan_to_it() {
    let config = |body: &str| {
        let mut config = PhysicalPlannerConfig::for_coordinator(4);
        hint(&mut config, body).unwrap();
        config
    };
    let mut within = PhysicalPlannerConfig::for_coordinator(4);
    within.within(256 << 20);
    assert_eq!(config(r#"{"memoryBytes":268435456}"#), within);
    let unbounded = PhysicalPlannerConfig::for_coordinator(4);
    assert_eq!(config(r#"{"sql":"SELECT 1"}"#), unbounded);
    assert_eq!(config(r#"{"memoryBytes":0}"#), unbounded);
}

#[test]
fn a_job_says_how_few_rows_a_fingerprint_query_may_read() {
    use crate::plan::physical_plan::FINGERPRINT_ROWS;
    let fewest = |body: &str| {
        let mut config = PhysicalPlannerConfig::default();
        hint(&mut config, body).unwrap();
        config.fingerprint_rows
    };
    assert_eq!(fewest(r#"{"sql":"SELECT 1"}"#), FINGERPRINT_ROWS);
    assert_eq!(fewest(r#"{"fingerprintRows":0}"#), FINGERPRINT_ROWS);
    assert_eq!(fewest(r#"{"fingerprintRows":1}"#), 1);
}

/// SQL that does not parse is refused where it stops, whether the job is planned or its
/// answer typed.
#[cfg(feature = "native")]
#[test]
fn typing_an_answer_refuses_sql_that_does_not_parse_as_planning_does() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT FROM t","output":{"format":"json"}}"#;
    let footer = Plan {
        rows: 0,
        leaves: Vec::new(),
        field_ids: Vec::new(),
        row_groups: Vec::new(),
        deleted: Vec::new(),
        constants: Default::default(),
        chunks: Vec::new(),
        split_hints: Vec::new(),
    };
    let host = request(job_sources(body).unwrap().0, vec![Arc::new(footer)], 1);
    let typed = answer_types(&host, &[]).unwrap_err();
    assert_eq!(typed.class(), ErrorClass::Refused);
    assert!(typed.as_str().ends_with(" at 7"), "{typed}");
    assert_eq!(Some(typed), plan_rows(&host, &[], Savings::default()).err());
}

/// The fetches of the limits `plan`'s root runs.
fn root_fetches(plan: &JobPlan) -> Vec<Option<u64>> {
    let JobPlan::Json(_, JsonGraph { exec, .. }) = plan else {
        panic!("not a JSON job's graph");
    };
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("a footer answer");
    };
    let root = tasks.iter().find(|task| task.id == *root_task_id).unwrap();
    let crate::plan::execution_graph::TaskProgram::Finaliser(root) = &root.program else {
        panic!("the root is no finaliser");
    };
    let fetch = |step: &CoordinatorStep| match step {
        CoordinatorStep::Limit { fetch, .. } => Some(*fetch),
        _ => None,
    };
    root.tail.steps.iter().filter_map(fetch).collect()
}

/// A capped answer's root fetches one row past the cap; a subquery's step, whose rows are not
/// the answer's, fetches every value its list may hold.
#[test]
fn a_row_cap_bounds_the_answers_root_and_no_subquerys() {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/features/tiny.parquet");
    let footer = Arc::new(wcol_parquet::open_plan(&path).unwrap().1);
    let plan = |sql: &str, cap: u32| {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json","rowCap":{cap}}}}}"#
        );
        let job = job_sources(&body).unwrap().0;
        plan_next(&request(job, vec![footer.clone()], 2), &[]).unwrap()
    };
    assert_eq!(root_fetches(&plan("SELECT n FROM t", 2)), [Some(3)]);
    assert_eq!(root_fetches(&plan("SELECT n FROM t LIMIT 2", 5)), [Some(2)]);
    assert_eq!(root_fetches(&plan("SELECT n FROM t LIMIT 9", 5)), [Some(6)]);
    assert_eq!(root_fetches(&plan("SELECT n FROM t", 0)), []);
    let grouped = "SELECT g, COUNT(*) FROM t GROUP BY g";
    assert_eq!(root_fetches(&plan(grouped, 1)), [Some(2)]);
    let listed = plan(
        "SELECT n FROM t WHERE n IN (SELECT n FROM t WHERE n > 0)",
        2,
    );
    assert!(matches!(listed, JobPlan::Json(Stage::Step, _)));
    let fetches = root_fetches(&listed);
    assert!(!fetches.is_empty() && fetches.iter().all(|&fetch| fetch > Some(3)));
}

/// A partitioned export splits its files by the output columns its `partitionBy` names, by
/// alias where one has one, and its scans are told which as they are placed.
#[test]
fn a_partitioned_export_splits_by_the_output_columns_it_names() {
    use crate::plan::execution_graph::TaskProgram;
    use wcol_exec::tasks::scan::program::{RowSend, ScanOutput};
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/features/tiny.parquet");
    let footer = Arc::new(wcol_parquet::open_plan(&path).unwrap().1);
    let plan = |by: &str| {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":"SELECT n, g AS part FROM t WHERE n > 0","output":{{"format":"parquet","bucket":"out","prefix":"p/","partitionBy":["{by}"]}}}}"#
        );
        let host = request(job_sources(&body).unwrap().0, vec![footer.clone()], 2);
        plan_next(&host, &[])
    };
    let Ok(JobPlan::Parquet(
        Stage::Last,
        ParquetGraph {
            exec: ExecutionPlan::Graph(ExecutionGraph { tasks, .. }),
            ..
        },
    )) = plan("part")
    else {
        panic!("no export's graph");
    };
    let split: Vec<&[u32]> = (tasks.iter())
        .filter_map(|task| match &task.program {
            TaskProgram::Scan(scan) => Some(&scan.output),
            _ => None,
        })
        .map(|output| match output {
            ScanOutput::Rows(rows) => match &rows.send {
                RowSend::Parquet {
                    partition_columns, ..
                } => partition_columns.as_slice(),
                other => panic!("{other:?}"),
            },
            ScanOutput::Combine(_) => panic!("a scan that combines"),
        })
        .collect();
    assert!(
        !split.is_empty() && split.iter().all(|by| *by == [1]),
        "{split:?}"
    );
    // The table's name for the column is not the output's.
    let unnamed = plan("g").err().expect("no output column g");
    assert_eq!(unnamed.class(), ErrorClass::BadInput);
    assert_eq!(
        unnamed.as_str(),
        "partitionBy g is not an output column (n, part)"
    );
}

/// One footer of 16 bytes that are no Thrift, as a host lists footers: their count, then each
/// one's file size and bytes.
#[test]
fn a_damaged_footer_is_named_once() {
    let mut request = 1u32.to_le_bytes().to_vec();
    request.extend(1024u64.to_le_bytes());
    request.extend(16u32.to_le_bytes());
    request.extend([0xff; 16]);
    let listed = take_footers(&mut &request[..]).unwrap_err();
    let concat = concat_program_wire(&request).unwrap_err();
    for why in [listed, concat] {
        assert_eq!(why.class(), ErrorClass::BadInput);
        let why = why.to_string();
        assert!(why.starts_with("Parquet footer: its Thrift"), "{why}");
        assert_eq!(why.matches("ooter: ").count(), 1, "{why}");
    }
}

/// The footer of the matrix's file `name`.
fn fixture(name: &str) -> Arc<Plan> {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/features");
    let path = std::path::Path::new(folder).join(name);
    Arc::new(wcol_parquet::open_plan(&path).unwrap().1)
}

fn tiny() -> Arc<Plan> {
    fixture("tiny.parquet")
}

/// A host that keeps a table's statistics gets the plan of one that does not, whatever types the
/// job gives its columns, and is refused where they are of other files than the job's.
#[test]
fn kept_statistics_plan_as_derived_ones_do() {
    let footer = tiny();
    let file = |footer: &Arc<Plan>| TableFile::Parquet(footer.clone());
    let files = [file(&footer), file(&footer)];
    // As many, the second not the job's.
    let others = [file(&footer), file(&fixture("people.parquet"))];
    assert_ne!(others[0].rows(), others[1].rows());
    for types in ["{}", r#"{"id":"DATE"}"#] {
        for sql in [
            "SELECT COUNT(*), MIN(n), MAX(n) FROM t",
            "SELECT g, COUNT(*) AS c, SUM(n + 1) FROM t GROUP BY g ORDER BY c DESC LIMIT 2",
            "SELECT * FROM t WHERE n > 1 ORDER BY n LIMIT 2",
        ] {
            let body = format!(
                r#"{{"sources":{{"t":{{"keys":["http://x/1.parquet","http://x/2.parquet"],"types":{types}}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
            );
            let plan = |statistics| {
                let job = job_sources(&body).unwrap().0;
                let request = request(job, vec![footer.clone(); 2], 2);
                plan_next(
                    &PlanRequest {
                        statistics,
                        ..request
                    },
                    &[],
                )
            };
            let derived = plan(Vec::new()).unwrap();
            let kept = plan(vec![table_statistics("t", &files)]).unwrap();
            assert!(
                encode_job_plan(&kept).unwrap() == encode_job_plan(&derived).unwrap(),
                "{sql}"
            );
            for other in [&files[..1], &others] {
                let refused = plan(vec![table_statistics("t", other)]);
                assert_eq!(
                    refused.map(drop).unwrap_err().as_str(),
                    "statistics of other files than table t has"
                );
            }
        }
    }
}

/// A step's result that no graph of the job reads is the host's mistake, for a join and one row as
/// for a table.
#[test]
fn a_result_of_more_steps_than_a_job_has_is_a_bug() {
    for sql in [
        "SELECT a.n FROM t a JOIN t b ON a.id = b.id",
        "SELECT (SELECT COUNT(*) FROM t) AS counted",
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        );
        let host = request(job_sources(&body).unwrap().0, vec![tiny()], 1);
        assert!(plan_next(&host, &[]).is_ok(), "{sql}");
        let error = plan_next(&host, &[&[]]).map(drop).unwrap_err();
        assert_eq!(
            (error.class(), error.as_str()),
            (ErrorClass::Bug, "more step results than the job has steps"),
            "{sql}"
        );
    }
}

/// Only a table of Parquet has several files: another's rows would be left out of the answer.
#[cfg(feature = "native")]
#[test]
fn a_table_of_several_files_is_all_parquet() {
    use crate::plan::held::HeldFile;
    let held = TableFile::Held(Arc::new(HeldFile::new(Vec::new(), vec![3])));
    let body = r#"{"sources":{"t":{"keys":["http://x/1.parquet","http://x/2.parquet"]}},"sql":"SELECT COUNT(*) FROM t","output":{"format":"json"}}"#;
    let host = PlanRequest {
        files: vec![TableFile::Parquet(tiny()), held],
        ..request(job_sources(body).unwrap().0, Vec::new(), 1)
    };
    let error = plan_next(&host, &[]).map(drop).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (
            ErrorClass::Refused,
            "table t has several files: a table in memory has one"
        )
    );
}

/// Footers count the rows an Iceberg table has deleted, so a host that keeps what they say of one
/// has made a mistake.
#[cfg(feature = "iceberg")]
#[test]
fn footers_statistics_are_none_of_an_iceberg_table() {
    use crate::plan::iceberg_table::IcebergTable;
    let body = r#"{"sources":{"t":{"iceberg":{"catalog":"c","namespace":"db","table":"t"}}},"sql":"SELECT COUNT(*) FROM t","output":{"format":"json"}}"#;
    let files = [TableFile::Parquet(tiny())];
    let host = PlanRequest {
        iceberg: vec![Arc::new(IcebergTable {
            columns: Vec::new(),
            files: 1,
            deleted: vec![vec![0]],
            partitioned: Vec::new(),
        })],
        statistics: vec![table_statistics("t", &files)],
        ..request(job_sources(body).unwrap().0, vec![tiny()], 1)
    };
    let error = plan_next(&host, &[]).map(drop).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (
            ErrorClass::Bug,
            "statistics of footers for the Iceberg table t"
        )
    );
}

/// An answer's columns are those of its one graph, whether it runs as that or as two.
#[cfg(feature = "native")]
#[test]
fn an_answers_columns_are_its_one_graphs() {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../data/hits_subset_500k.parquet");
    let footer = Arc::new(wcol_parquet::open_plan(&path).unwrap().1);
    for (sql, runs_as) in [
        (
            "SELECT URL AS u, COUNT(*) AS c FROM t GROUP BY URL",
            Stage::Last,
        ),
        (
            "SELECT * FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
            Stage::Step,
        ),
        (
            "SELECT 1, URL, COUNT(*) AS c FROM t GROUP BY URL ORDER BY c DESC LIMIT 10",
            Stage::Step,
        ),
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"fingerprintRows":1,"output":{{"format":"json","rowCap":0}}}}"#
        );
        let host = request(job_sources(&body).unwrap().0, vec![footer.clone()], 2);
        let first = plan_rows(&host, &[], Savings::default()).unwrap();
        assert!(
            matches!(first, JobPlan::Json(stage, _) if stage == runs_as),
            "{sql}"
        );

        let config = job_config(&host).unwrap();
        let mut sources = job_tables(&host).unwrap();
        let next = next_graph(
            sql.into(),
            &mut sources,
            &[],
            host.batch_rows,
            &config,
            None,
        );
        let Next::Query(planned) = next.unwrap() else {
            panic!("{sql} has no one graph");
        };
        let (_, _, whole) = planned.place(host.batch_rows, &config).unwrap();
        assert_eq!(answer_columns(&host).unwrap(), Some(whole), "{sql}");
    }
}
