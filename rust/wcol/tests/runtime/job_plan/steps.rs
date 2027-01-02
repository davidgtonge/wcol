//! Jobs whose steps write a table, or load a model, that a later graph reads.

use super::*;

/// A model's one task, loaded through the stream pool, then two rounds run on it: its moments
/// and sample, then the rounds' partials, without reads.
#[cfg(feature = "kmeans")]
#[test]
fn resident_graph_retains_rows_and_resumes_through_the_stream_pool() {
    use wcol_exec::kernels::kmeans::{standardize, wire, KMeansConfig, KMeansKernel};
    use wcol_exec::stream_pool::STEP_RESIDENT_READY;
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0"}"#;
    let JobPlan::CreateModel {
        exec: ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }),
        ..
    } = job(body, &[&file], 1)
    else {
        panic!("expected resident graph");
    };
    assert!(edges.is_empty());
    assert_eq!(tasks.len(), 1);
    assert!(matches!(tasks[0].program, TaskProgram::Scan(_)));
    let program = tasks[0].program.encode();
    let parts = RunParts::Any;
    let mut pool = StreamPoolSession::open_graph(
        &program,
        PoolPorts {
            inputs: 0,
            outputs: 1,
            slots: Slots {
                input: 64 * 1024,
                output: 128 * 1024,
            },
        },
        1,
        parts,
    )
    .unwrap();
    assert!(pool.is_resident());
    let mut reads = 0;
    for _ in 0..10_000 {
        let status = pool.step(100);
        assert_eq!(status & 8, 0, "{:?}", pool.error());
        assert_eq!(
            status & 4,
            0,
            "resident input EOF must not complete the graph"
        );
        assert_eq!(
            pool.output_len(0),
            0,
            "resident rows must not be encoded on a WCS edge"
        );
        if status & STEP_RESIDENT_READY != 0 {
            break;
        }
        if let Some(read) = pool.read_at() {
            pool.take_read_at();
            let bytes = &file[read.offset as usize..][..read.len as usize];
            land_read(&mut pool, read.ticket, bytes);
            reads += 1;
        }
    }
    assert!(reads > 0);
    assert!(pool.resident_ready());
    assert_eq!(pool.output_done(0), 1);
    let loaded = pool.resident_response().to_vec();
    let (moments, sample) = wire::decode_kmeans_moments(&loaded, 2).unwrap();
    let (means, scales) = moments.normalization();
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: 2,
            dimensions: 2,
            max_iterations: 100,
            tolerance: 1e-4,
        },
    };
    let state = kernel
        .seeded_centroids(&standardize(&sample, &means, &scales), 42)
        .unwrap();
    pool.resident_command(1, &wire::encode_kmeans_normalization(&means, &scales))
        .unwrap();
    assert!(!pool.resident_ready());
    assert_eq!(pool.step(100) & STEP_RESIDENT_READY, STEP_RESIDENT_READY);
    let encoded = kernel.encode_state(&state).unwrap();
    let mut first = Vec::new();
    for round in 0..2 {
        pool.resident_command(2, &encoded).unwrap();
        assert_eq!(pool.step(100) & STEP_RESIDENT_READY, STEP_RESIDENT_READY);
        assert_eq!(
            pool.read_at(),
            None,
            "rounds must reuse resident data without reads"
        );
        if round == 0 {
            first = pool.resident_response().to_vec();
        } else {
            assert_eq!(pool.resident_response(), first);
        }
        assert!(
            kernel
                .decode_partial(pool.resident_response())
                .unwrap()
                .counts
                .iter()
                .sum::<u64>()
                > 0
        );
    }
    assert_eq!(pool.step(100) & 1, 0, "an idle resident graph must park");
}

/// A table step's result as a host hands it back: its objects' footers, each after its size.
fn table_footers(objects: &[Vec<u8>]) -> Vec<u8> {
    let mut out = (objects.len() as u32).to_le_bytes().to_vec();
    for object in objects {
        let footer = footer_bytes(object);
        out.extend((object.len() as u64).to_le_bytes());
        out.extend((footer.len() as u32).to_le_bytes());
        out.extend(footer);
    }
    out
}

/// A grouping CTE's step writes a Parquet shard from each partition, and a host reserves each
/// shard's sink whole: within 1 GiB it takes no more partitions than their sinks fit, and gives
/// the answer it gives with no budget.
#[test]
fn a_grouping_step_plans_and_runs_within_a_hosts_memory() {
    const MEMORY: u64 = 1 << 30;
    let sql = "WITH g AS (SELECT RegionID, SearchEngineID, COUNT(DISTINCT UserID) AS u \
               FROM t GROUP BY RegionID, SearchEngineID) \
               SELECT * FROM g ORDER BY u DESC, RegionID, SearchEngineID LIMIT 10";
    let file = hits_subset();
    let body = for_native(&json_body(sql, &format!(r#","memoryBytes":{MEMORY}"#)));
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) =
        plan_next(&late_request(&file, &body, 4), &[])
    else {
        panic!("the CTE is not a step");
    };
    check_budget(&exec, Threads::new(4), MEMORY).unwrap();
    let answer = |budget| {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: LATE_BATCH_ROWS,
            nodes: 4,
            executor: Threads::new(4).into(),
            budget,
            hash_reducers: None,
        };
        table_answer(&hits_subset_path(), sql, &run).unwrap()
    };
    assert_eq!(answer(Some(MEMORY)), answer(None));
}

/// A CTE that groups its rows is a step whose graph writes Parquet; the query's graph reads
/// those objects after the job's own. One the footer could answer writes its table all the same;
/// one of no rows is refused.
#[test]
fn a_grouping_cte_is_a_step_whose_table_the_query_reads() {
    let file = hits_subset();
    let plan = |sql: &str, steps: &[&[u8]]| {
        let body = for_native(&json_body(sql, ""));
        plan_next(&late_request(&file, &body, 2), steps)
    };
    let sql = "WITH g AS (SELECT RegionID, COUNT(*) AS c FROM t GROUP BY RegionID) \
               SELECT COUNT(*), MAX(c) FROM g WHERE c > 100";
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = plan(sql, &[]) else {
        panic!("the CTE is not a step");
    };
    assert_eq!(root_output(&exec), RootOutputKind::Parquet);
    let table = table_footers(&native(&file, &exec, Order::Tiers));
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan(sql, &[&table]) else {
        panic!("the query is not the job's last graph");
    };
    let sources: Vec<u16> = scan_tasks(&exec)
        .iter()
        .flat_map(|(_, scan)| {
            scan.source
                .input
                .row_groups()
                .iter()
                .map(|group| group.source)
        })
        .collect();
    assert!(
        !sources.is_empty() && sources.iter().all(|&source| source >= 1),
        "{sources:?}"
    );

    let counted = plan("SELECT c FROM (SELECT COUNT(*) AS c FROM t)", &[]);
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = counted else {
        panic!("the counted table is not a step");
    };
    assert_eq!(root_output(&exec), RootOutputKind::Parquet);
    let empty = "SELECT MAX(c) FROM (SELECT RegionID, COUNT(*) AS c FROM t WHERE CounterID < 0 GROUP BY RegionID)";
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = plan(empty, &[]) else {
        panic!("the derived table is not a step");
    };
    let table = table_footers(&native(&file, &exec, Order::Tiers));
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan(empty, &[&table]) else {
        panic!("the query does not read its table of no rows");
    };
    let scans = scan_tasks(&exec);
    assert!(!scans.is_empty());
    assert!(scans.iter().all(|(_, scan)| {
        let groups = scan.source.input.row_groups();
        !groups.is_empty()
            && groups
                .iter()
                .all(|group| group.source >= 1 && group.rows == 0)
    }));
}

/// The rows of a JOIN that an EXISTS asks of are merged into their reader until the keys it finds
/// turn out too many to list. The reader then joins them, and reads the JOIN's rows from a step.
#[test]
fn an_exists_beside_a_join_may_find_more_keys_than_a_list_has() {
    let count = |rest: &str| {
        let sql = format!("SELECT COUNT(*) AS n FROM t AS a {rest}");
        jobs::file_answer(hits_subset_path().as_ref(), &sql, 1024)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
    };
    // `WatchID` numbers the rows.
    let found = |not: &str, some: &str| {
        count(&format!(
            "JOIN t AS b ON a.WatchID = b.WatchID WHERE {not} EXISTS \
             (SELECT 1 FROM t AS c WHERE c.WatchID = b.WatchID AND {some})"
        ))
    };
    for some in ["c.RegionID < 229", "c.RegionID = 229"] {
        let test = some.replace("c.", "a.");
        assert_eq!(found("", some), count(&format!("WHERE {test}")));
        assert_eq!(found("NOT", some), count(&format!("WHERE NOT {test}")));
    }
}

/// What reads ahead begins with each graph, a step's and the last, and ends before the next begins.
#[test]
fn each_graph_is_read_ahead_of_while_it_runs() {
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wcol::native_job::Ahead;

    /// Whoever reads ahead holds the first, and the second counts who did.
    #[derive(Default)]
    struct Reads(Arc<()>, AtomicUsize);
    impl Ahead for Reads {
        fn begin(&self, _: &ExecutionPlan) -> Box<dyn Any> {
            assert_eq!(Arc::strong_count(&self.0), 1, "the graph before this one");
            self.1.fetch_add(1, Ordering::Relaxed);
            Box::new(Arc::clone(&self.0))
        }
    }

    let file = fixture();
    let sql = "SELECT COUNT(*) FROM t WHERE d > (SELECT AVG(d) FROM t WHERE p > 0)";
    let request = request(&json_body(sql, ""), &[&file], 3, BATCH_ROWS).unwrap();
    let job = plan_next(&request, &[]).unwrap();
    for executor in executors() {
        let reads = Reads::default();
        let sources = [Source::Memory(&file)];
        let on = Runner {
            ahead: Some(&reads),
            ..Runner::new(&sources, executor)
        };
        let graphs = run_job(&on, &request, &job).unwrap().graphs.len();
        assert!(graphs > 1, "{executor:?}: a subquery is a graph");
        assert_eq!(reads.1.into_inner(), graphs, "{executor:?}");
        assert_eq!(Arc::strong_count(&reads.0), 1, "{executor:?}");
    }
}
