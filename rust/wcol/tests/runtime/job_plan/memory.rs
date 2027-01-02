//! A graph's budget: its tasks' floors, and what they are granted past them.

use super::*;

/// Reducer tables of the least target, which the hits subset's groups outgrow: a table holds
/// what its bytes hold, so the default target holds every group the subset has.
const SMALL_TABLES: &str = r#","groupSpill":true,"targetGroupBytes":2048"#;

/// Every ClickBench query whose scans combine finishes on the hits subset within the sum of its
/// tasks' floors, its reducers' tables at the least target: the pool holds only what tasks that
/// ended freed, so its reducers spill and merge with their floors' blocks, and the tables'
/// bytes once they are released. The rows are those an unbounded budget gives, and
/// `run_native` finds no task past its floor and grants.
#[test]
fn clickbench_aggregates_finish_within_their_floors() {
    let file = hits_subset();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let (mut ran, mut differ, mut spilled) = (Vec::new(), Vec::new(), 0);
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let Ok(JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        )) = jobs::plan(&json_body(&sql, SMALL_TABLES), &[&file], 4, 1024)
        else {
            continue;
        };
        if combines_in(&exec) == 0 {
            continue;
        }
        let floors = check_budget(&exec, Order::Tiers, u64::MAX).unwrap();
        let run = |budget: u64| {
            let run = run_native(
                &exec,
                &[Source::Memory(&file)],
                Order::Tiers,
                budget,
                |_| Vec::new(),
            )
            .unwrap_or_else(|err| panic!("{label} within {budget} bytes: {err}"));
            let answer = result_json(&exec, &columns, run.sinks[0].out.clone(), row_cap).unwrap();
            (answer, run.spilled_bytes)
        };
        let ((expected, _), (answer, spill)) = (run(u64::MAX), run(floors));
        if !same_answer(&answer, &expected, sql.contains("ORDER BY")) {
            differ.push(format!(
                "{label}: {sql}\n  {answer:.400}\n  {expected:.400}"
            ));
        }
        spilled += spill;
        ran.push(label);
    }
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 20 && spilled > 0, "{spilled} bytes: {ran:?}");
}

/// A page past its scan's room, a data page or a dictionary's, grows the room by a grant, up to
/// the footer's bound, and the scan answers. Where the budget has no room for it, the run fails
/// with what it lacked. Eight scans growing at once stay within the budget together, as they do
/// where the footer gives their chunks no size to bound a page by.
#[test]
fn a_page_past_its_room_grows_by_a_grant_within_the_budget() {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let rows = 1 << 20;
    let sum = |n: u64| (0..n).sum::<u64>();
    // The sum of a column of eight row groups that cycles through `n` values.
    let cycled = |n: u64| 8 * (rows / n * sum(n) + sum(rows % n));
    let one = "SELECT SUM(v) FROM t";
    let two = "SELECT SUM(d), SUM(p) FROM t";
    let cases = [
        // One page of 8 MiB, and a dictionary of as much.
        (
            big_fixture(rows as usize),
            true,
            one,
            1,
            format!("[{}]", sum(rows)),
        ),
        (
            dictionary_fixture(rows as usize),
            true,
            one,
            1,
            format!("[{}]", 3 * sum(rows)),
        ),
        // Two pages of 8 MiB in each of eight scans.
        (
            many_groups_fixture(8, rows as usize),
            true,
            two,
            8,
            format!("[{},{}]", cycled(4), cycled(7)),
        ),
        (
            many_groups_fixture(8, rows as usize),
            false,
            two,
            8,
            format!("[{},{}]", cycled(4), cycled(7)),
        ),
    ];
    for (file, sized, sql, nodes, row) in cases {
        let mut footer = footer(&file);
        if !sized {
            for chunk in &mut Arc::make_mut(&mut footer).chunks {
                chunk.pages.uncompressed = None;
            }
        }
        let plan_within = |mib: u64| {
            let job = native_job(
                &[NativeTable::one("t")],
                sql,
                100,
                PlannerHints::native(Some(mib << 20)),
            );
            wcol::native_job::plan(&PlanRequest {
                max_nodes: nodes,
                batch_rows: 32_768,
                job,
                files: vec![TableFile::Parquet(footer.clone())],
                iceberg: Vec::new(),
                append: None,
                statistics: Vec::new(),
                min_bytes_per_node: Some(1),
                hash_reducers: None,
            })
            .ok()
        };
        let run = |planned: &JobPlan, mib: u64| {
            let JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec,
                    columns,
                    row_cap,
                    ..
                },
            ) = planned
            else {
                panic!("{sql}: expected json");
            };
            assert_eq!(scan_programs_in(exec), nodes as usize);
            let threads = Threads::new(nodes as usize);
            let sources = [Source::Memory(&file)];
            let ran = run_native(exec, &sources, threads, mib << 20, |_| Vec::new())?;
            let answer = result_json(exec, columns, ran.sinks[0].out.clone(), *row_cap).unwrap();
            Ok((json_rows(&answer, false), ran.memory))
        };
        // The least memory whose plan opens gives its scans less room than their pages need.
        let (least, planned) = (4..=256)
            .step_by(4)
            .filter_map(|mib| Some((mib, plan_within(mib)?)))
            .find(|(mib, plan)| !matches!(run(plan, *mib), Err(NativeError::OverBudget { .. })))
            .expect("a plan that opens");
        let (mut grew, mut refused) = (0, 0);
        for mib in (least..least + 256).step_by(8) {
            match run(&planned, mib) {
                Ok((rows, memory)) => {
                    assert_eq!(rows, [row.as_str()], "{mib} MiB");
                    assert!(memory.peak <= mib << 20, "{mib} MiB: {memory:?}");
                    grew += usize::from(memory.grants > 0);
                }
                Err(NativeError::Task { error, .. }) => {
                    let why = error.as_str();
                    assert_eq!(error.class(), ErrorClass::Refused, "{mib} MiB: {why}");
                    assert!(
                        why.contains("memory budget refused")
                            && why.contains("column '")
                            && why.contains("page at byte"),
                        "{mib} MiB: {why}"
                    );
                    refused += 1;
                }
                Err(other) => panic!("{mib} MiB: {other:?}"),
            }
        }
        assert!(
            grew > 0 && refused > 0,
            "{nodes} scans from {least} MiB, sized: {sized}: {grew} grew, {refused} refused"
        );
    }
}

/// A source elsewhere whose first read is out for a while, and then ends the run: it sets
/// `stop`, or, `fails`, the read fails.
#[derive(Debug)]
struct EndsAtAPage<'a> {
    file: &'a [u8],
    stop: &'a std::sync::atomic::AtomicBool,
    fails: bool,
    reads: std::sync::atomic::AtomicUsize,
}

impl wcol_host::run_native::RangeRead for EndsAtAPage<'_> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> wcol_data::error::WcolResult<()> {
        use std::sync::atomic::Ordering;
        use wcol_data::error::WcolError;
        let from = offset as usize;
        let read = (self.file.get(from..from + buf.len()))
            .ok_or_else(|| WcolError::new(ErrorClass::BadInput, "out of range"))?;
        buf.copy_from_slice(read);
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(50));
            if self.fails {
                return Err(WcolError::new(
                    ErrorClass::Retryable,
                    "the source went away",
                ));
            }
            self.stop.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Eight scans that each grow for pages of 8 MiB, in the least budget their graph opens in,
/// which has room for no growth. While one scan's first read is out, the other seven ask to
/// grow and wait: no task runs, and none is refused, as the read that is out may free memory.
/// A stop then ends the run as cancelled once the read lands, and a read that fails then fails
/// it with the read's error. With neither, each growth is refused once nothing is out, on
/// either executor, where the scans run side by side.
#[test]
fn a_stop_or_a_failed_read_ends_a_run_whose_scans_wait_to_grow() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_host::run_native::run_until_stopped;
    use wcol_plan::plan::job::PlannerHints;
    const SCANS: u32 = 8;
    let file = many_groups_fixture(SCANS as usize, 1 << 20);
    let plan_within = |mib: u64| {
        let hints = PlannerHints::native(Some(mib << 20));
        let job = native_job(
            &[NativeTable::one("t")],
            "SELECT SUM(d), SUM(p) FROM t",
            100,
            hints,
        );
        wcol::native_job::plan(&PlanRequest {
            max_nodes: SCANS,
            batch_rows: 32_768,
            job,
            files: vec![TableFile::Parquet(footer(&file))],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: Some(1),
            hash_reducers: None,
        })
        .ok()
    };
    let threads = Threads::new(SCANS as usize);
    let run = |planned: &JobPlan, mib: u64, fails: Option<bool>| {
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = planned else {
            panic!("expected json");
        };
        let stop = AtomicBool::new(false);
        let source = EndsAtAPage {
            file: &file,
            stop: &stop,
            fails: fails == Some(true),
            reads: AtomicUsize::new(usize::from(fails.is_none())),
        };
        let sources = [Source::Remote(&source)];
        run_until_stopped(
            exec,
            &sources,
            threads,
            mib << 20,
            &stop,
            |_| Ok(Vec::new()),
        )
        .map(|ran| ran.memory)
    };
    let refused = |ran: Result<Memory, NativeError>| match ran {
        Err(NativeError::Task { error, .. }) => error.class() == ErrorClass::Refused,
        _ => false,
    };
    let (mib, planned) = (4..=512)
        .step_by(4)
        .filter_map(|mib| Some((mib, plan_within(mib)?)))
        .find(|(mib, plan)| !matches!(run(plan, *mib, None), Err(NativeError::OverBudget { .. })))
        .expect("a plan that opens");
    assert!(
        refused(run(&planned, mib, None)),
        "{mib} MiB has room to grow"
    );
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &planned else {
        panic!("expected json");
    };
    for order in native_orders() {
        let sources = [Source::Memory(&file)];
        let ran = run_native(exec, &sources, order, mib << 20, |_| Vec::new());
        let ran = ran.map(|ran| ran.memory);
        match order {
            // One scan claims every page before another opens, so its growths find room.
            Order::Tiers => assert!(matches!(ran, Ok(memory) if memory.refusals == 0)),
            Order::Seeded(_) => assert!(refused(ran), "{order:?}"),
        }
    }
    for _ in 0..4 {
        match run(&planned, mib, Some(false)) {
            Err(NativeError::Cancelled) => {}
            other => panic!("stopped at {mib} MiB: {other:?}"),
        }
        match run(&planned, mib, Some(true)) {
            Err(NativeError::Task { error, .. }) => {
                assert!(error.as_str().contains("the source went away"), "{error}");
                assert_eq!(error.class(), ErrorClass::Retryable, "{mib} MiB");
            }
            other => panic!("a failed read at {mib} MiB: {other:?}"),
        }
    }
}

/// An export that runs within a budget runs within the larger ones too, where more of its scans
/// run at once: each asks for room for its rows' text, and waits for what the others hold. These
/// ask for no more than half a floor where two scans fit, which is what `Pool::left_by` allows for.
#[test]
fn a_larger_budget_refuses_no_export_that_ran() {
    use compact_parquet_thrift::encode::{Column, ColumnValues, SNAPPY};
    let text = [b'x'; 3 << 10];
    let texts = [text.as_slice(); 1024];
    let column = Column {
        name: "s",
        rows: texts.len(),
        codec: SNAPPY,
        present: None,
        values: ColumnValues::Bytes(&texts),
    };
    let file = same_groups_fixture(4, &[column], texts.len() * (text.len() + 4));
    for seed in 0..4 {
        let runs = |mib: u64| {
            let body = format!(
                r#"{{"memoryBytes":{},"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":"SELECT s FROM t","output":{{"format":"parquet","bucket":"output","prefix":"out/","targetFileBytes":1}}}}"#,
                mib << 20
            );
            let job = jobs::plan(&body, &[&file], 4, 1024).unwrap();
            let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job else {
                panic!("expected parquet");
            };
            assert_eq!(scan_programs_in(&exec), 4);
            let sources = [Source::Memory(&file)];
            let ran = run_native(&exec, &sources, Order::Seeded(seed), mib << 20, |_| {
                std::io::sink()
            });
            match ran {
                Ok(_) => true,
                Err(NativeError::Task { error, .. }) if error.class() == ErrorClass::Refused => {
                    false
                }
                Err(other) => panic!("{mib} MiB: {other:?}"),
            }
        };
        // The least holds a scan but not its text, the next one scan's, and the most all four's.
        let ran: Vec<bool> = (32..=640).step_by(8).map(runs).collect();
        assert_eq!((ran[0], ran[1]), (false, true), "seed {seed}");
        assert!(ran.is_sorted(), "seed {seed}: {ran:?}");
    }
}

/// A rows scan whose pages need nearly all its memory reads ahead less rather than cut them:
/// on the 500k sample, Title's page is 28 MB, a page a chunk, so the footer's bound is what
/// the pages need, and with eight read buffers they got 130 KB less and the scan failed when
/// they came.
#[test]
fn a_wide_rows_scan_reads_ahead_less_rather_than_cut_its_pages() {
    let file = hits_subset();
    let sql = "SELECT WatchID, UserID, EventTime, URL, Title, ResolutionWidth FROM t \
               WHERE AdvEngineID = 0 LIMIT 10";
    // The coordinator's batches, whose outputs leave the pages less room than the tests'.
    let plan = jobs::plan(&json_body(sql, ""), &[&file], 1, LATE_BATCH_ROWS).unwrap();
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
        panic!("expected json");
    };
    let [(_, scan)] = scan_tasks(exec)[..] else {
        panic!("one scan");
    };
    let footer = scan.footer().unwrap();
    let columns: Vec<usize> = (0..footer.columns.len()).collect();
    let bound = wcol_parquet::footer_budgets(&footer.footer, &columns).unwrap();
    let settings = scan.source.input.parquet().unwrap().scan;
    assert_eq!(settings.page_bytes, bound.page_bytes as u64);
    assert_eq!(settings.dictionary_bytes, bound.dictionary_bytes as u64);
    // Less read ahead than R2's eight reads of 2 MiB, in however many buffers.
    let window = u64::from(settings.window) * settings.read_bytes;
    assert!(window < 8 << 21, "{settings:?}");
    let answer = native_answer(&file, &plan, Order::Tiers);
    assert_eq!(json_rows(&answer, false).len(), 10, "{answer:.400}");
}

/// The host sums each task's floor before it opens any, and refuses a graph over its budget
/// with the sum (`docs/native-host.md` section 6): a hash job's scans, reducers and finaliser.
/// Within it, each table is sized to its share, none at the floors, and holds no more.
#[test]
fn a_graph_over_the_budget_is_refused_with_its_floors() {
    let file = fixture();
    let sql = "SELECT d, COUNT(DISTINCT p) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let floors = check_budget(&exec, Order::Tiers, u64::MAX).unwrap();
    // Every task holds at least its slots: three scans of two ports, two reducers, a root.
    assert!(floors > 6 * 64 * 1024, "{floors}");
    assert!(check_budget(&exec, Order::Tiers, floors).unwrap() <= floors);
    assert!(matches!(
        check_budget(&exec, Order::Tiers, floors - 1),
        Err(NativeError::OverBudget { floors: sum, budget }) if sum == floors && budget == floors - 1
    ));
}

/// A join's large side waits for the keys that its small side sends where the budget has room for
/// them, and sends every row where it has none: a graph that runs within its floors still does, and
/// answers alike.
#[test]
fn a_join_without_room_for_the_keys_sent_runs_without_them() {
    let file = big_fixture(200_000);
    let sql = "SELECT COUNT(*) AS c FROM t JOIN (SELECT v FROM t WHERE v < 1000) AS s ON t.v = s.v";
    let mut request = request(&json_body(sql, ""), &[&file], 2, BATCH_ROWS).unwrap();
    request.job.hints.graph_rows = Some(wcol::native_job::LOCAL_GRAPH_ROWS);
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = plan_next(&request, &[]).unwrap()
    else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph(graph) = &exec else {
        panic!("expected a graph");
    };
    let keys = graph.sent_keys.expect("keys to tell the large side of");
    assert_eq!((keys.least, keys.span), (0, 200_000));
    for executor in executors() {
        let floors = check_budget(&exec, executor, u64::MAX).unwrap();
        let joined_bytes = |budget: u64| {
            let run = run_native(&exec, &[Source::Memory(&file)], executor, budget, |_| {
                Vec::new()
            })
            .unwrap();
            let root = run.sinks[0].out.clone();
            let json = result_json(&exec, &columns, root, row_cap).unwrap();
            assert_eq!(json, r#"{"columns":["c"],"rows":[[1000]]}"#, "{executor:?}");
            assert!(run.memory.peak <= budget, "{executor:?}: {:?}", run.memory);
            let joins = graph.tasks.iter().zip(&run.tasks);
            let joins = joins.filter(|(task, _)| matches!(task.program, TaskProgram::Join(_)));
            joins.map(|(_, run)| run.input_bytes).sum::<u64>()
        };
        let [every, kept] = [floors, floors + (1 << 20)].map(joined_bytes);
        assert!(kept * 20 < every, "{executor:?}: {kept} of {every}");
    }
}

/// The host sizes each reducer's table to its share of the pool, what the floors leave of the
/// budget, and a table grows from the pool up to its share, then spills (`docs/native-host.md`
/// section 6): every table grown to its share draws no refusal, the rows are the same at any
/// budget, and never more is reserved than the budget. A budget under the floors opens nothing,
/// not even a sink's writer, though tasks open on the workers that first run them.
#[test]
fn run_native_grows_each_table_to_its_share_and_spills_past_it() {
    let file = big_fixture(200_000);
    let sql = "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY v LIMIT 5 OFFSET 123456";
    let expected =
        r#"{"columns":["v","c"],"rows":[[123456,1],[123457,1],[123458,1],[123459,1],[123460,1]]}"#;
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2,"groupSpill":true}}"#
    );
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = spread_job(&body, &file, 1)
    else {
        panic!("expected json");
    };
    for executor in executors() {
        let floors = check_budget(&exec, executor, u64::MAX).unwrap();
        let run = |budget: u64| {
            let run = run_native(&exec, &[Source::Memory(&file)], executor, budget, |_| {
                Vec::new()
            })
            .unwrap();
            let [root] = run.sinks.as_slice() else {
                panic!("one root");
            };
            let json = result_json(&exec, &columns, root.out.clone(), row_cap).unwrap();
            assert_eq!(json, expected, "{executor:?}, a budget of {budget}");
            let reserved = check_budget(&exec, executor, budget).unwrap();
            assert_eq!(run.memory.floors + run.memory.host, reserved);
            assert!(reserved <= floors, "{executor:?}, a budget of {budget}");
            assert!(run.memory.peak <= budget, "{executor:?}: {:?}", run.memory);
            // A table within its share is never refused a growth.
            let spill = run.pipeline.reduce.spill;
            assert_eq!(
                spill.refused.total(),
                0,
                "{executor:?}, a budget of {budget}: {spill:?}"
            );
            run
        };
        let mut asked = false;
        // Under the floors with none of the sort's room, which the run may give up.
        let refused = run_native(&exec, &[Source::Memory(&file)], executor, 1 << 10, |_| {
            asked = true;
            Vec::new()
        });
        assert!(
            matches!(refused, Err(NativeError::OverBudget { floors: least, .. }) if least < floors),
            "{executor:?}"
        );
        assert!(!asked, "{executor:?}: a refused graph opened a sink");
        let all = run(u64::MAX);
        let memory = all.memory;
        assert!(memory.grants > 0 && memory.refusals == 0, "{memory:?}");
        assert_eq!(all.spilled_bytes, 0, "{executor:?}");
        assert!(all.spill_wait.is_zero(), "{executor:?}");
        // Half of what the growths took at most, and none: the tables spill at their shares,
        // each put and read on the I/O pool, or inline on the single-thread executor.
        for budget in [floors + (memory.peak - floors) / 2, floors] {
            let some = run(budget);
            let spill = some.pipeline.reduce.spill;
            assert!(
                spill.at_size.total() > 0,
                "{executor:?}, a budget of {budget}: {spill:?}"
            );
            assert!(some.spilled_bytes > 0, "{executor:?}, a budget of {budget}");
            assert!(
                !some.spill_wait.is_zero(),
                "{executor:?}, a budget of {budget}"
            );
        }
    }
}

/// A sort under a cap on its rows that few groups reach runs where the budget has no room for
/// all the groups the cap would keep: its floor then holds what there is, and the rest comes by
/// grants. Groups that need more than there is are refused it, and never pass the budget.
#[test]
fn a_row_cap_few_groups_reach_needs_no_room_for_all_it_would_keep() {
    const CAP: usize = 1_000_000;
    let file = big_fixture(200_000);
    let planned = |key: &str| {
        let sql = format!("SELECT {key} AS k, SUM(v) AS s FROM t GROUP BY k ORDER BY s DESC");
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json","rowCap":{CAP}}}}}"#
        );
        match job(&body, &[&file], 1) {
            JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) => exec,
            _ => panic!("expected json"),
        }
    };
    let run = |exec: &ExecutionPlan, budget| {
        run_native(exec, &[Source::Memory(&file)], Order::Tiers, budget, |_| {
            Vec::new()
        })
    };
    // Each kept row takes at least its sum, an `i128`, twice.
    let room = (2 * 2 * size_of::<i128>() * CAP) as u64;

    let few = planned("v % 5");
    let floors = check_budget(&few, Order::Tiers, u64::MAX).unwrap();
    assert!(floors > room, "{floors}");
    let budget = floors - room;
    assert!(matches!(
        check_budget(&few, Order::Tiers, budget),
        Err(NativeError::OverBudget { .. })
    ));
    let whole = run(&few, floors).unwrap();
    let cut = run(&few, budget).unwrap();
    assert_eq!(cut.sinks[0].out, whole.sinks[0].out);
    assert!(cut.memory.peak <= budget, "{:?}", cut.memory);

    // With none of the room, it is refused for what is left.
    let Err(NativeError::OverBudget { floors: least, .. }) = run(&few, 1 << 10) else {
        panic!("1 KiB holds no floors");
    };
    assert!(least < budget, "{least}");
    let many = planned("v");
    let Err(refused) = run(&many, least + (1 << 20)) else {
        panic!("200,000 groups in 1 MiB");
    };
    assert_eq!(refused.class(), ErrorClass::Refused, "{refused}");
}

/// An export's merge gives up none of the room its sort needs, which its row group is held in
/// beside: over the budget, it is refused with its own floors and opens no sink.
#[test]
fn an_export_that_sorts_under_a_limit_keeps_all_the_room_it_needs() {
    let file = big_fixture(1_000);
    let sql = "SELECT v % 5 AS k, SUM(v) AS s FROM t GROUP BY k ORDER BY s DESC LIMIT 1000000";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
    );
    let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job(&body, &[&file], 1) else {
        panic!("expected parquet");
    };
    let floors = check_budget(&exec, Order::Tiers, u64::MAX).unwrap();
    // Each row the limit keeps takes at least its sum, an `i128`, twice.
    let room = (2 * 2 * size_of::<i128>() * 1_000_000) as u64;
    assert!(floors > room, "{floors}");
    for budget in [floors - 1, floors - room] {
        let mut asked = false;
        let refused = run_native(
            &exec,
            &[Source::Memory(&file)],
            Order::Tiers,
            budget,
            |_| {
                asked = true;
                Vec::new()
            },
        );
        assert!(
            matches!(refused, Err(NativeError::OverBudget { floors: sum, .. }) if sum == floors),
            "within {budget} of {floors}"
        );
        assert!(!asked, "a refused graph opened a sink");
    }
}

/// A hash job whose reducers spill runs longer than one run read gives the right rows.
#[test]
fn run_native_reads_long_spill_runs_back() {
    let file = big_fixture(200_000);
    let sql = "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY v LIMIT 5 OFFSET 123456";
    // Every value is distinct, so each counts once. (The runtime tests' `run_task` cannot read
    // this file: it splits a read at its ring size, and the column chunk is larger.)
    let expected =
        r#"{"columns":["v","c"],"rows":[[123456,1],[123457,1],[123458,1],[123459,1],[123460,1]]}"#;
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2,"groupSpill":true,"targetGroupBytes":1048576}}"#
    );
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = spread_job(&body, &file, 1)
    else {
        panic!("expected json");
    };
    for order in [Order::Tiers, Order::Seeded(0), Order::Seeded(1)] {
        let run = run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
            Vec::new()
        })
        .unwrap();
        assert!(
            run.spilled_bytes > 1 << 20,
            "{order:?}: {}",
            run.spilled_bytes
        );
        let [root] = run.sinks.as_slice() else {
            panic!("one root");
        };
        assert_eq!(
            result_json(&exec, &columns, root.out.clone(), row_cap).unwrap(),
            expected,
            "{order:?}"
        );
    }
}

/// One row group of `rows` rows, uncompressed, in column `v`: a dictionary of `rows` distinct
/// `i64`s, `3i` each, its page `8 * rows` bytes, and each entry's id once, shuffled.
fn dictionary_fixture(rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, UNCOMPRESSED,
    };
    let dictionary: Vec<i64> = (0..rows as i64).map(|i| 3 * i).collect();
    let ids: Vec<u32> = (0..rows).map(|i| ((i * 7_919) % rows) as u32).collect();
    let column = Column {
        name: "v",
        rows,
        codec: UNCOMPRESSED,
        present: None,
        values: ColumnValues::DictI64 {
            dictionary: &dictionary,
            ids: &ids,
        },
    };
    let mut places = [ChunkPlace::default()];
    let mut scratch = vec![0u8; scratch_len(rows, rows * 8).unwrap()];
    let mut table = vec![0u32; 256];
    let mut file = vec![0u8; rows * 16 + (1 << 20)];
    let n = write_file(
        &mut file,
        rows as i64,
        std::slice::from_ref(&column),
        &mut places,
        &mut scratch,
        &mut table,
    )
    .unwrap();
    file.truncate(n);
    file
}

/// A scan reserves a dictionary what one likely needs, 2 MiB, not its footer's bound. A larger
/// one, here 4 MiB, grows the scan's room by a grant up to that bound and the scan answers;
/// where the budget leaves nothing to grant, it is refused as it was before it could grow.
#[test]
fn a_dictionary_past_its_likely_room_grows_by_a_grant() {
    let rows = 1 << 19;
    let file = dictionary_fixture(rows);
    let sum = 3 * (rows as u64) * (rows as u64 - 1) / 2;
    // An aggregate lends the scanner's dictionaries; a rows scan copies them.
    let queries = [
        (
            "SELECT COUNT(*), SUM(v) FROM t",
            vec![format!("[{rows},{sum}]")],
        ),
        (
            "SELECT v FROM t WHERE v < 9",
            vec!["[0]".into(), "[3]".into(), "[6]".into()],
        ),
    ];
    for (sql, expected) in queries {
        let JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        ) = json_job(&file, sql, 1, "")
        else {
            panic!("expected json");
        };
        for executor in [Executor::from(Order::Tiers), Threads::new(2).into()] {
            let floors = check_budget(&exec, executor, u64::MAX).unwrap();
            let run = |budget: u64| {
                run_native(&exec, &[Source::Memory(&file)], executor, budget, |_| {
                    Vec::new()
                })
            };
            let ran = run(u64::MAX).unwrap_or_else(|err| panic!("{sql} {executor:?}: {err}"));
            let answer = result_json(&exec, &columns, ran.sinks[0].out.clone(), row_cap).unwrap();
            assert_eq!(json_rows(&answer, true), expected, "{sql} {executor:?}");
            assert!(
                ran.memory.grants > 0,
                "{sql} {executor:?}: {:?}",
                ran.memory
            );
            match run(floors) {
                Err(NativeError::Task { error, .. }) => assert!(
                    error.class() == ErrorClass::Refused
                        && error.as_str().contains("the dictionary needs"),
                    "{sql} {executor:?}: {error}"
                ),
                other => panic!("{sql} {executor:?}: {:?}", other.map(|run| run.memory)),
            }
        }
    }
}
