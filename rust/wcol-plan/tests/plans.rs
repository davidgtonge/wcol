//! What jobs are planned as, over the files their tables have: which tasks, where, reading what.
//! What the graphs then answer is `wcol`'s to test (`wcol/tests/runtime/job_plan.rs`).

#[path = "common/plans.rs"]
#[expect(dead_code, reason = "`wcol`'s tests use the rest")]
mod plans;

use std::path::PathBuf;

use plans::{
    export_plan, fixture, full_hits_footer, is_reducer, job, request, scan_programs_in, scan_tasks,
    ten_picks, BATCH_ROWS,
};
use wcol_data::error::ErrorClass;
use wcol_plan::plan::job_plan::{plan_next, JobPlan, JsonGraph, ParquetGraph, PlanRequest, Stage};
#[cfg(feature = "kmeans")]
use wcol_plan::plan::RootOutputKind;
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan, TaskProgram};

/// An export without SQL reads its table by the name its job gives it, whatever the name.
#[test]
fn an_identity_export_reads_a_table_of_any_name() {
    let file = fixture();
    let exported = |table: &str| {
        let body = format!(
            r#"{{"sources":{{{table:?}:{{"bucket":"output","key":"t.parquet"}}}},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
        );
        let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job(&body, &[&file], 1)
        else {
            panic!("expected parquet");
        };
        exec
    };
    for table in ["my-table", "2024 hits", "order", "Select"] {
        assert_eq!(exported(table), exported("t"), "{table}");
    }
}

/// An export takes no more scans than have the host's fewest bytes each to read, as a query
/// does.
#[test]
fn an_export_gives_each_scan_the_hosts_fewest_bytes() {
    let file = fixture();
    let sql = Some("SELECT p, d FROM t WHERE p > 1000000");
    // A target file of one byte asks for every node.
    let scans = |fewest| scan_programs_in(&export_plan(&file, sql, 3, 1, "", "", fewest));
    assert_eq!(scans(Some(1)), 3);
    assert_eq!(scans(Some(1 << 30)), 1);
}

#[test]
fn distinct_group_job_plans_hash_reducers() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(DISTINCT p) AS c FROM t GROUP BY d","output":{"format":"json"},"hashReducers":2,"groupSpill":true}"#;
    let request = PlanRequest {
        min_bytes_per_node: Some(1),
        hash_reducers: Some(2),
        ..request(body, &[&file], 2, BATCH_ROWS).unwrap()
    };
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan_next(&request, &[]).unwrap()
    else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
        panic!("expected graph");
    };
    assert!(
        tasks.iter().any(is_reducer),
        "distinct job planned no hash reducers"
    );
}

#[cfg(feature = "kmeans")]
#[test]
fn create_model_plans_its_select_as_a_row_graph() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0"}"#;
    let plan = job(body, &[&file], 2);
    let JobPlan::CreateModel {
        exec,
        name,
        options,
        ..
    } = plan
    else {
        panic!("expected iterative model plan");
    };
    assert_eq!(name, "m");
    assert_eq!(options.clusters, 2);
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks, root_output, ..
    }) = exec
    else {
        panic!("model input should be a physical row graph");
    };
    assert!(!tasks.is_empty());
    assert_eq!(root_output, RootOutputKind::Rows);
}

/// Exchange keys of the one hash exchange in `sql`'s plan on the 500k hits subset.
fn hits_exchange_keys(sql: &str) -> wcol_plan::plan::HashKeys {
    use wcol_plan::plan::{
        plan_query_job, FixedReducers, PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan,
    };
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
    match plan {
        WcolPhysicalPlan::Scans(ScanPlan {
            shape: Shape::Hash { keys, .. },
            ..
        }) => keys,
        other => panic!("{sql}: no hash exchange\n{other:#?}"),
    }
}

#[test]
fn distinct_keeps_many_groups_whole_and_spreads_few() {
    use wcol_plan::plan::HashKeys;
    // Q13: SearchPhrase has no footer bound, so each phrase stays on one reducer, its count is
    // final there, and reducers rank before the finalizer.
    let q13 = "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
               WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10";
    assert_eq!(hits_exchange_keys(q13), HashKeys::Groups);
    // Q8: RegionID's range is small; one region's users must spread over the reducers.
    let q8 = "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits \
              GROUP BY RegionID ORDER BY u DESC LIMIT 10";
    assert!(matches!(
        hits_exchange_keys(q8),
        HashKeys::GroupsAndValue(_)
    ));
}

/// Each node's scan is sized at dispatch, from the node's own chunks and the planner's reads;
/// a scan over the limit is a plan error.
#[test]
fn scans_are_sized_at_dispatch_or_refused() {
    use wcol_plan::plan::{plan_query_job, PhysicalPlannerConfig};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let scans = |sql: &str| {
        let (exec, _, _) = plan_query_job(sql, &[("hits", &footer)], 32, 32_768, &config).unwrap();
        let scans = scan_tasks(&exec);
        scans
            .into_iter()
            .map(|(_, scan)| scan.clone())
            .collect::<Vec<_>>()
    };
    let q1 = "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0";
    let sized = scans(q1);
    assert!(!sized.is_empty());
    for scan in &sized {
        let scan = scan.source.input.parquet().unwrap().scan;
        assert!(scan.page_bytes > 0);
        // AdvEngineID holds numbers: the scan needs no string buffer.
        assert_eq!(scan.string_bytes, 0);
        // Within the planner's 8 reads of 2 MiB, the window holds what AdvEngineID's chunks
        // need: a read of each row group's chunk, the longest 6397 bytes.
        let reads = (scan.window, scan.read_bytes, scan.gap_bytes);
        assert_eq!(reads, (5, 6397, 128 << 10));
    }
    // The scanner's footer is built from the scan's chunks, so each carries its chunk's footer
    // fields as the file has them.
    let q = "SELECT SearchPhrase, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY SearchPhrase";
    let mut dictionaries = 0;
    for scan in scans(q) {
        for group in scan.source.input.row_groups() {
            for read in &group.chunks {
                let name = &scan.catalog[read.column as usize].name;
                let leaf = footer
                    .leaves
                    .iter()
                    .position(|leaf| &leaf.name == name)
                    .unwrap();
                let chunk = footer
                    .chunks
                    .iter()
                    .find(|c| c.row_group == group.row_group && c.leaf as usize == leaf)
                    .unwrap();
                let fields = (read.uncompressed, read.encodings, read.dictionary_bytes);
                assert_eq!(
                    fields,
                    (
                        chunk.pages.uncompressed,
                        chunk.pages.encodings,
                        chunk.pages.dictionary
                    )
                );
                dictionaries += usize::from(read.dictionary_bytes.is_some());
            }
        }
    }
    assert!(dictionaries > 0, "SearchPhrase's chunks have dictionaries");
    // A scan whose reads and batch outputs alone reach the limit is refused: every column, in
    // batches of 65,536 rows.
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let refused = plan_query_job(q23, &[("hits", &footer)], 32, 65_536, &config).unwrap_err();
    // The scanner's own message and class, led by the node it was sized for.
    let (needs, limit) = (
        "node 0: resource limit: the scanner needs ",
        " bytes for the scan before its pages and dictionaries, and the limit is 62914560",
    );
    assert!(
        refused.as_str().starts_with(needs) && refused.as_str().ends_with(limit),
        "{refused}"
    );
    assert_eq!(refused.class(), ErrorClass::Refused);
}

/// A wide row top-k is read late when one pass does not fit the scanner whole, and its rows are
/// read back in small batches.
#[test]
fn wide_rows_are_read_late_when_one_pass_does_not_fit() {
    use wcol_data::RowBatchWcsEgress;
    use wcol_exec::program::row_id::{row_id, RowPosition};
    use wcol_plan::plan::late_rows::{plan_late_pick, plan_late_read, READ_BACK_BATCH_ROWS};
    use wcol_plan::plan::{plan_sql, ExecutionPlan, PhysicalPlannerConfig};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let late = |sql| {
        let planned = plan_sql(sql, &footer).unwrap();
        plan_late_pick(&planned, &objects, 0, 32_768, &config).unwrap()
    };
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let narrow = "SELECT WatchID, EventTime FROM hits ORDER BY EventTime LIMIT 10";
    // The scanner cannot hold every column's pages and dictionaries at once.
    let (_, _, pick) = late(q23).expect("Q23 is read late");
    assert!(late(narrow).is_none(), "a narrow top-k is one pass");

    // A pick of a row in every row group: each read-back scan is in small batches.
    let mut row_groups: Vec<u32> = footer.chunks.iter().map(|c| c.row_group).collect();
    row_groups.dedup();
    let ids: Vec<i64> = row_groups
        .iter()
        .map(|&row_group| {
            row_id(RowPosition {
                source: 0,
                row_group,
                row: 0,
            })
            .unwrap()
        })
        .collect();
    let rows = ids.len();
    let ids = wcol_data::OwnedColumn::i64(pick[0].column, ids, vec![1; rows]);
    let batch = wcol_data::OwnedWcolBatch::of_columns(vec![ids]).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    let picked = egress.drain_to_vec().unwrap();
    let planned = plan_sql(q23, &footer).unwrap();
    let (
        ExecutionPlan::Graph(ExecutionGraph {
            tasks,
            root_task_id,
            ..
        }),
        _,
    ) = plan_late_read(
        &planned,
        &objects,
        0,
        &picked,
        32_768,
        &config,
        wcol_plan::plan::Sink::ROWS,
    )
    .unwrap()
    else {
        panic!("a read-back graph");
    };
    let scans: Vec<_> = tasks
        .iter()
        .filter(|task| task.id != root_task_id)
        .map(|task| match &task.program {
            TaskProgram::Scan(scan) => scan,
            other => panic!("a read-back scan: {other:?}"),
        })
        .collect();
    assert!(scans.len() > 1, "column groups");
    assert!(scans
        .iter()
        .all(|scan| scan.batch_rows == READ_BACK_BATCH_ROWS));
}

/// Distinct exchange keys on the full hits footer at the hosted shape (32 scans, 64 reducers).
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_distinct_exchange_keys() {
    use wcol_plan::plan::{
        plan_query_job, FixedReducers, HashKeys, PhysicalPlannerConfig, ScanPlan, Shape,
        WcolPhysicalPlan,
    };
    let footer = full_hits_footer();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(64).unwrap());
    let keys = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        match plan {
            WcolPhysicalPlan::Scans(ScanPlan {
                shape: Shape::Hash { keys, .. },
                ..
            }) => keys,
            other => panic!("no hash exchange: {other:?}"),
        }
    };
    // Q13: millions of phrases, each kept whole on one reducer so reducers can rank.
    assert_eq!(
        keys(
            "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::Groups
    );
    // Q10/Q11: a few hundred models (dictionary pages under 1 KB), so users spread too.
    assert!(matches!(
        keys(
            "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::GroupsAndValue(_)
    ));
    assert!(matches!(
        keys(
            "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel \
              ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::GroupsAndValue(_)
    ));
}

/// Q23 prints all 105 columns of its ten rows: on the full hits footer it picks rows from
/// URL and EventTime alone, then reads the rest back in column groups. Q24–Q26 print one
/// column and stay one pass.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_wide_topk_reads_rows_late() {
    use wcol_plan::plan::late_rows::{plan_late_pick, plan_late_read};
    use wcol_plan::plan::{plan_sql, PhysicalPlannerConfig};
    let footer = full_hits_footer();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let q24 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let planned = plan_sql(q24, &footer).unwrap();
    let (_, plan, columns) = plan_late_pick(&planned, &objects, 0, 1024, &config)
        .unwrap()
        .expect("Q23 reads its rows late");
    let row_id_column = columns[0].column;
    let names: Vec<&str> = plan
        .columns
        .iter()
        .filter(|&&column| column != row_id_column)
        .map(|&column| footer.leaves[column as usize].name.as_str())
        .collect();
    assert_eq!(names, ["EventTime", "URL"]);
    for sql in [
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' \
          ORDER BY EventTime, SearchPhrase LIMIT 10",
    ] {
        assert!(
            plan_late_pick(&plan_sql(sql, &footer).unwrap(), &objects, 0, 1024, &config)
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
    // Ten winners in the largest row groups: each read-back scan stays near its budget.
    let picked = ten_picks(&columns);
    let (ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }), columns) = plan_late_read(
        &planned,
        &objects,
        0,
        &picked,
        1024,
        &config,
        wcol_plan::plan::Sink::ROWS,
    )
    .unwrap() else {
        panic!("Q23 reads its rows back in a graph");
    };
    assert_eq!(columns.len(), footer.leaves.len());
    let scans = edges.len();
    assert!((8..=32).contains(&scans), "{scans} read-back scans");
    let slots: std::collections::BTreeSet<_> = tasks.iter().map(|task| task.slot).collect();
    assert_eq!(slots.len(), tasks.len(), "every task has its own slot");
    // Scans of one column group balance among themselves; each group's catalog is its own.
    let groups: std::collections::BTreeSet<_> = tasks
        .iter()
        .filter_map(|task| task.work.as_ref().map(|work| work.group))
        .collect();
    assert!(groups.len() > 1, "column groups share one work group");
}

/// A grouped `approx_count_distinct` charges each group a dense sketch: on the gather plan
/// every scan would ship every region's sketch to one merge (52 MB for A2 on full hits),
/// so RegionID partitions. A few OS values stay gathered.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_grouped_sketches_partition_by_size() {
    use wcol_plan::plan::{
        plan_query_job, PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan,
    };
    let footer = full_hits_footer();
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let reducers = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        match plan {
            WcolPhysicalPlan::Scans(ScanPlan {
                shape: Shape::Hash { partitions, .. },
                ..
            }) => partitions,
            _ => 1,
        }
    };
    assert!(
        reducers(
            "SELECT RegionID, approx_count_distinct(UserID) AS u FROM hits \
              GROUP BY RegionID ORDER BY u DESC LIMIT 10"
        ) > 1
    );
    assert!(
        reducers(
            "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), \
              approx_count_distinct(UserID) FROM hits GROUP BY RegionID"
        ) > 1
    );
    assert_eq!(
        reducers(
            "SELECT OS, approx_count_distinct(ClientIP), approx_count_distinct(RegionID) \
              FROM hits WHERE EventDate > '2013-07-02' GROUP BY OS"
        ),
        1
    );
    // Without a sketch RegionID's groups fit the gather plan, as before.
    assert_eq!(
        reducers(
            "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"
        ),
        1
    );
}

#[test]
fn json_job_reports_the_aggregate_memory_estimate() {
    use wcol_plan::plan::physical_plan::GroupBytes;
    let file = fixture();
    let grouped = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d","output":{"format":"json"}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { group_bytes, .. }) = job(grouped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert!(
        matches!(group_bytes, GroupBytes::Estimate(1..)),
        "a GROUP BY carries its group-state estimate: {group_bytes:?}"
    );

    let rows = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t LIMIT 3","output":{"format":"json"}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { group_bytes, .. }) = job(rows, &[&file], 4) else {
        panic!("expected json");
    };
    let none = "a plan without an aggregate has none";
    assert_eq!(group_bytes, GroupBytes::NONE, "{none}");
}

/// The tasks that write a single-file export's shards are its Parquet sinks: a gather's
/// root, a range sort's range workers or a hash export's shard exports, never a hash reducer,
/// which sends on.
#[test]
fn shard_writers_are_the_parquet_sinks() {
    use wcol_plan::plan::execution_graph::parquet_export_shard_task_ids;
    use wcol_plan::plan::output_plan::OutputFinalizer;
    let file = fixture();
    let group = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    for (sql, hints, nodes, writers) in [
        (group, "", 3, 1),
        (group, r#","hashReducers":2"#, 3, 2),
        ("SELECT d, p FROM t ORDER BY p, d", "", 2, 2),
        ("SELECT d, p FROM t ORDER BY p, d", "", 3, 2),
    ] {
        let single_file = r#","layout":"single_file""#;
        let exec = export_plan(&file, Some(sql), nodes, 1, single_file, hints, Some(1));
        let ExecutionPlan::Graph(graph) = &exec else {
            panic!("{sql}: a graph");
        };
        let shards = parquet_export_shard_task_ids(graph);
        match &graph.finalizer {
            OutputFinalizer::ConcatParquet { partition_order } if writers > 1 => {
                assert_eq!(partition_order, &shards, "{sql}{hints}: concat order")
            }
            OutputFinalizer::None if writers <= 1 => {}
            other => panic!("{sql}{hints} on {nodes}: {other:?}"),
        }
        assert_eq!(shards.len(), writers, "{sql}{hints} on {nodes}: {shards:?}");
        for id in &shards {
            assert!(
                !graph.edges.iter().any(|edge| edge.from == *id),
                "{sql}: {id} sends on"
            );
            let task = graph.tasks.iter().find(|task| task.id == *id).unwrap();
            assert!(!is_reducer(task), "{sql}: a reducer writes");
        }
        if writers == 1 {
            assert_eq!(shards, [graph.root_task_id], "{sql}: the gather's root");
        } else {
            let fed: Vec<u32> = shards
                .iter()
                .map(|id| graph.edges.iter().filter(|edge| edge.to == *id).count() as u32)
                .collect();
            assert!(fed.iter().all(|&inputs| inputs > 0), "{sql}: {fed:?}");
        }
    }
}
