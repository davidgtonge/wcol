//! Row queries, and a grouped step, hold no more than their tasks' floors and grants. Built with
//! the counting allocator (`alloc-track-native`), `run_native` measures each task's heap around
//! its own calls and fails one whose heap passed what it held (`NativeError::OverHeld`). Each
//! query once failed so on the hits subset: a scan copied the URLs its PLAIN pages lend with no
//! room for them, a row finaliser decoded a slot's rows to more than twice the slot and kept its
//! producers' dictionaries uncounted, a sort's order and text were not counted, and a merging
//! finaliser's Parquet sink was not counted. And no more than they need: a budget their rows fit
//! once refuses none.

#[path = "../common/jobs.rs"]
mod jobs;

use std::fs::File;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use jobs::{fixture_path, hits_subset_path, table_answer, FileRun};
use serde_json::Value;
use wcol::export::{Exported, Progress, Target, Unfinished};
use wcol::native_job::{footer, json_job, plan, run_job, JobRun, NativeTable, Runner};
use wcol::query::{Limits, Query, Table, Tables};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_host::run_native::{check_budget, Executor, NativeError, Order, Source, Threads};
use wcol_parquet::Plan;
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};
use wcol_plan::plan::TableFile;

/// The native binaries' batch rows.
const BATCH_ROWS: u32 = 32_768;
const ROW_CAP: u32 = 100_000;

/// Each query and the rows its answer holds: the subset's 500,000 rows reach every limit but
/// the offset's, and the row cap cuts the last.
const QUERIES: [(&str, usize); 5] = [
    ("SELECT URL FROM hits LIMIT 5", 5),
    (
        "SELECT URL FROM hits ORDER BY WatchID LIMIT 5 OFFSET 600000",
        0,
    ),
    ("SELECT WatchID, URL FROM hits LIMIT 100000", 100_000),
    (
        "SELECT EventTime, SearchPhrase FROM hits LIMIT 100000",
        100_000,
    ),
    (
        "SELECT CounterID, RegionID, ResolutionWidth, AdvEngineID FROM hits LIMIT 200000",
        100_000,
    ),
];

/// `sql`'s answer on the hits subset, planned for `nodes` and run on `executor`, or why a graph
/// failed.
fn run(sql: &str, nodes: u32, executor: Executor) -> Result<String, String> {
    run_batches(sql, nodes, executor, BATCH_ROWS)
}

/// [`run`], in batches of `batch_rows` rows.
fn run_batches(
    sql: &str,
    nodes: u32,
    executor: Executor,
    batch_rows: u32,
) -> Result<String, String> {
    let file = File::open(hits_subset_path()).unwrap();
    let footer = footer(&file).unwrap();
    let job = json_job(
        &[NativeTable::one("hits")],
        sql,
        ROW_CAP,
        PlannerHints::native(None),
    );
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows,
        job,
        files: vec![TableFile::Parquet(footer)],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).map_err(|e| e.to_string())?;
    let ran = run_job(
        &Runner::new(&[Source::File(&file)], executor),
        &request,
        &job,
    )
    .map_err(|err| err.as_str().to_owned())?;
    Ok(ran.json)
}

/// A scan holds its row groups' deleted rows once: decoding its program held the last row group's
/// twice, 4 bytes for each. One that reads no column has little else in its floor to hide them,
/// and needs only the footer, so its row groups may be as long as a test likes.
#[test]
fn a_scan_holds_deleted_rows_within_its_floor() {
    const ROWS: u32 = 1 << 20;
    let bytes = std::fs::read(hits_subset_path()).unwrap();
    let footer = jobs::footer(&bytes);
    let groups = footer.row_groups.len();
    let file = Plan {
        rows: u64::from(ROWS) * groups as u64,
        row_groups: vec![u64::from(ROWS); groups],
        deleted: vec![(1..ROWS).collect(); groups],
        ..(*footer).clone()
    };
    let sql = "SELECT COUNT(*) FROM (SELECT 7 AS seven FROM hits LIMIT 5000)";
    let request = PlanRequest {
        max_nodes: 1,
        batch_rows: BATCH_ROWS,
        job: json_job(
            &[NativeTable::one("hits")],
            sql,
            ROW_CAP,
            PlannerHints::native(None),
        ),
        files: vec![TableFile::Parquet(Arc::new(file))],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).unwrap();
    let sources = [Source::Memory(&bytes)];
    let on = Runner::new(&sources, Order::Tiers.into());
    let ran = run_job(&on, &request, &job).unwrap();
    let answer: Value = serde_json::from_str(&ran.json).unwrap();
    assert_eq!(answer["rows"], serde_json::json!([[groups]]));
}

/// A scan holds the list an IN subquery gives it within its floor: the list compiled, beside
/// the copy of it the scan compiles, once more than the floor held.
#[test]
fn a_scan_holds_an_in_list_within_its_floor() {
    let sql = "SELECT TraficSourceID, COUNT(*) FROM hits WHERE UserID IN \
               (SELECT UserID FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID) \
               GROUP BY TraficSourceID";
    for (nodes, executor) in [
        (1, Executor::Single(Order::Tiers)),
        (4, Executor::Threads(Threads::new(4))),
    ] {
        if let Err(why) = run(sql, nodes, executor) {
            panic!("on {nodes}: {why}");
        }
    }
}

/// A scan that sends its rows to the parts of a join holds each batch's split within its floor: the
/// rows' numbers, each part's list of its own, and their keys. One column of one key hides least of
/// them, and `IN` a subquery's whole column joins on it.
#[test]
fn a_scan_splits_rows_by_hash_within_its_floor() {
    let sql = "SELECT COUNT(*) FROM hits WHERE WatchID IN (SELECT WatchID FROM hits)";
    for batch_rows in [BATCH_ROWS / 4, BATCH_ROWS] {
        if let Err(why) = run_batches(sql, 1, Executor::Single(Order::Tiers), batch_rows) {
            panic!("in batches of {batch_rows}: {why}");
        }
    }
}

/// So does one that splits them over the ranges of an ordered export: each range's rows, and their
/// lists, which grow as they fill.
#[test]
fn a_scan_splits_rows_by_range_within_its_floor() {
    let file = std::fs::read(hits_subset_path()).unwrap();
    let body = r#"{"sources":{"t":{"bucket":"b","key":"t.parquet"}},
        "sql":"SELECT WatchID FROM t ORDER BY WatchID",
        "output":{"format":"parquet","bucket":"b","prefix":"out/"}}"#;
    for batch_rows in [BATCH_ROWS, 2 * BATCH_ROWS] {
        let JobPlan::Parquet(_, graph) = jobs::plan(body, &[&file], 2, batch_rows).unwrap() else {
            panic!("expected a parquet plan");
        };
        let files = jobs::native(&file, &graph.exec, Order::Tiers);
        assert_eq!(files.len(), 2, "a file for each range");
    }
}

/// A scan holds each column it computes within its floor, not its rows alone: each quantile here
/// is a few columns, among them a `CASE`, so eight are more than the floor has to spare.
#[test]
fn a_scan_holds_the_columns_it_computes_within_its_floor() {
    let quantile = |tenth: u32| {
        format!("QUANTILE_CONT(CAST(RegionID AS DOUBLE) / {}, 0.{tenth}) FILTER (WHERE CounterID > {tenth})", tenth + 1)
    };
    let quantiles: Vec<String> = (1..=8).map(quantile).collect();
    let sql = format!("SELECT {} FROM hits", quantiles.join(", "));
    if let Err(why) = run(&sql, 1, Executor::Single(Order::Tiers)) {
        panic!("{why}");
    }
}

/// So are the numbers it reads from a dictionary's texts, a column for each type and each way to
/// fail: twelve columns' rows are more than the floor has to spare.
#[test]
fn a_scan_holds_the_numbers_it_reads_from_text_within_its_floor() {
    let mut casts = Vec::new();
    for text in ["HitColor", "FlashMinor2"] {
        for ty in ["INTEGER", "BIGINT", "DOUBLE"] {
            casts.push(format!("MAX(CAST({text} AS {ty}))"));
            casts.push(format!("MAX(TRY_CAST({text} AS {ty}))"));
        }
    }
    let numbers = "HitColor <> 'g' AND FlashMinor2 = '700'";
    let sql = format!("SELECT {} FROM hits WHERE {numbers}", casts.join(", "));
    if let Err(why) = run(&sql, 1, Executor::Single(Order::Tiers)) {
        panic!("{why}");
    }
}

/// A join holds an input slot's rows within its floor, however small the batches they come in:
/// a slot of small batches holds many.
#[test]
fn a_join_holds_a_slot_of_small_batches_within_its_floor() {
    let sql = "SELECT a.RegionID, COUNT(*) AS c FROM hits a JOIN \
               (SELECT RegionID, COUNT(*) AS n FROM hits GROUP BY RegionID) b \
               ON a.RegionID = b.RegionID GROUP BY a.RegionID";
    for batch_rows in [1024, 8192, BATCH_ROWS] {
        if let Err(why) = run_batches(sql, 1, Executor::Single(Order::Tiers), batch_rows) {
            panic!("batches of {batch_rows}: {why}");
        }
    }
}

/// A scan that splits its rows by a text key's hash holds the keys it writes within the room
/// it asks for its text.
#[test]
fn a_scan_splits_long_text_keys_within_its_room() {
    let sql = "SELECT a.RegionID, COUNT(*) AS c FROM hits a LEFT JOIN \
               (SELECT URL, COUNT(*) AS n FROM hits GROUP BY URL) b \
               ON a.URL = b.URL GROUP BY a.RegionID";
    for batch_rows in [1024, 8192, BATCH_ROWS] {
        if let Err(why) = run_batches(sql, 1, Executor::Single(Order::Tiers), batch_rows) {
            panic!("batches of {batch_rows}: {why}");
        }
    }
}

/// A scan that ranks its rows by a text key holds the copies it ranks within the room it asks for
/// its text, whether it sends them to window tasks or, with no partition, to the root alone.
#[test]
fn a_scan_ranks_long_text_keys_within_its_room() {
    for window in [
        "PARTITION BY URL ORDER BY EventTime",
        "ORDER BY URL, Referer, Title",
    ] {
        let sql = format!(
            "SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER ({window}) AS rn FROM hits) t WHERE rn = 1"
        );
        for batch_rows in [BATCH_ROWS / 4, BATCH_ROWS] {
            if let Err(why) = run_batches(&sql, 1, Executor::Single(Order::Tiers), batch_rows) {
                panic!("{window} in batches of {batch_rows}: {why}");
            }
        }
    }
}

/// A scan of several computations, one for each COUNT(DISTINCT)'s column, holds each one's own
/// state within its floor.
#[test]
fn a_scan_holds_each_of_its_combines_within_its_floor() {
    let sql =
        "SELECT COUNT(DISTINCT UserID), COUNT(DISTINCT RegionID), COUNT(DISTINCT CounterID), \
               COUNT(DISTINCT OS), COUNT(DISTINCT Age), COUNT(DISTINCT UserAgent) FROM hits";
    if let Err(why) = run(sql, 1, Executor::Single(Order::Tiers)) {
        panic!("{why}");
    }
}

#[test]
fn row_queries_stay_within_what_their_tasks_hold() {
    let mut failed = Vec::new();
    for (sql, rows) in QUERIES {
        for (nodes, executor) in [
            (1, Executor::Single(Order::Tiers)),
            (4, Executor::Threads(Threads::new(4))),
        ] {
            let answer = run(sql, nodes, executor).and_then(|json| {
                let answer: Value = serde_json::from_str(&json).map_err(|e| e.to_string())?;
                match answer["rows"].as_array().map(Vec::len) {
                    Some(got) if got == rows => Ok(()),
                    got => Err(format!("{got:?} rows, not {rows}")),
                }
            });
            if let Err(why) = answer {
                failed.push(format!("{sql} on {nodes}: {why}"));
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// A grouped step whose HAVING only its merging finaliser applies writes its groups for the
/// next step through a Parquet sink, which holds them until a row group is full: its floor
/// counts the sink as a stream's does. Its table, small enough to spill, leaves no grants that
/// could hide the sink's rows.
#[test]
fn a_merged_step_holds_its_parquet_sink_within_its_floor() {
    let file = File::open(hits_subset_path()).unwrap();
    let hints = PlannerHints {
        hash_reducers: Some(4),
        target_group_bytes: Some(65536),
        ..PlannerHints::native(None)
    };
    let rows = |sql: &str| -> Result<Value, String> {
        let job = json_job(&[NativeTable::one("hits")], sql, ROW_CAP, hints);
        let request = PlanRequest {
            max_nodes: 1,
            batch_rows: BATCH_ROWS,
            job,
            files: vec![TableFile::Parquet(footer(&file).unwrap())],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let job = plan(&request).map_err(|e| e.to_string())?;
        let ran = run_job(
            &Runner::new(&[Source::File(&file)], Order::Tiers.into()),
            &request,
            &job,
        )
        .map_err(|e| e.to_string())?;
        let answer: Value = serde_json::from_str(&ran.json).map_err(|e| e.to_string())?;
        Ok(answer["rows"].clone())
    };
    let every_group = "SELECT COUNT(*) FROM (SELECT WatchID FROM hits GROUP BY WatchID \
                       HAVING SUM(AdvEngineID) >= 0 AND COUNT(*) > 0) x";
    assert_eq!(
        rows(every_group),
        rows("SELECT COUNT(DISTINCT WatchID) FROM hits")
    );
}

/// `sql` run on the hits subset with one scan within `budget`, on `executor`, its windows on
/// `tasks` tasks if any are fixed.
fn answer(sql: &str, budget: Option<u64>, on: (Executor, Option<u32>)) -> WcolResult<JobRun> {
    answer_of(sql, 1, budget, on)
}

/// The request for `sql` over `file`, the hits subset, as [`answer_of`] plans it.
fn request(
    file: &File,
    sql: &str,
    nodes: u32,
    budget: Option<u64>,
    tasks: Option<u32>,
) -> PlanRequest {
    let job = json_job(
        &[NativeTable::one("hits")],
        sql,
        ROW_CAP,
        PlannerHints::native(budget),
    );
    PlanRequest {
        max_nodes: nodes,
        batch_rows: BATCH_ROWS,
        job,
        files: vec![TableFile::Parquet(footer(file).unwrap())],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: tasks,
    }
}

/// [`answer`], with at most `nodes` scans.
fn answer_of(
    sql: &str,
    nodes: u32,
    budget: Option<u64>,
    (executor, tasks): (Executor, Option<u32>),
) -> WcolResult<JobRun> {
    let file = File::open(hits_subset_path()).unwrap();
    let request = request(&file, sql, nodes, budget, tasks);
    let sources = [Source::File(&file)];
    let on = Runner {
        memory: budget.unwrap_or(u64::MAX),
        ..Runner::new(&sources, executor)
    };
    run_job(&on, &request, &plan(&request)?)
}

/// The rows of [`answer`], and what its tasks spilled.
fn within(sql: &str, budget: Option<u64>, on: (Executor, Option<u32>)) -> WcolResult<(Value, u64)> {
    let ran = answer(sql, budget, on)?;
    let json: Value = serde_json::from_str(&ran.json).unwrap();
    let spilled = ran.graphs.iter().map(|graph| graph.run.spilled_bytes);
    Ok((json["rows"].clone(), spilled.sum()))
}

/// Queries that keep the first rows of each partition. Their window tasks drop the others as
/// they come, so they hold them all within a budget that makes the same window spill under a
/// filter that says as much but is no bound. Both answer as with no limit.
#[test]
fn a_bounded_rank_holds_the_rows_it_keeps() {
    const BUDGET: u64 = 160 << 20;
    for (rank, order) in [
        ("ROW_NUMBER", "EventTime DESC, WatchID"),
        ("RANK", "EventTime DESC"),
        ("DENSE_RANK", "EventTime DESC"),
    ] {
        let ranked = |filter: &str, budget| {
            let sql = format!(
                "SELECT RegionID, URL, Referer, rn FROM (SELECT RegionID, URL, Referer, \
                 {rank}() OVER (PARTITION BY RegionID ORDER BY {order}) AS rn FROM hits) t \
                 WHERE {filter} ORDER BY RegionID, rn, URL, Referer"
            );
            within(&sql, budget, (Order::Tiers.into(), None))
                .unwrap_or_else(|why| panic!("{rank} where {filter}: {why:?}"))
        };
        let (bound, no_bound) = ("rn <= 3", "(rn <= 3 OR rn <= 2)");
        let (whole, _) = ranked(no_bound, None);
        assert_eq!(ranked(bound, Some(BUDGET)), (whole.clone(), 0), "{rank}");
        let (rows, spilled) = ranked(no_bound, Some(BUDGET));
        assert_eq!(rows, whole, "{rank}");
        assert!(spilled > 0, "{rank} spilled nothing");
    }
}

/// Windows whose rows do not fit spill them by partition, on one window task and on four that
/// share the budget, on one thread and on four, and answer as they do with no limit. So does
/// one with a partition for each row or two. One partition of every row does not spill: it is
/// refused.
#[test]
fn windows_spill_the_rows_they_have_no_room_for() {
    /// What the windows and their scans may ask for past the graph's floors.
    const ROOM: u64 = 24 << 20;
    let over = |partition: &str| {
        format!(
            "SELECT COUNT(*), SUM(n), SUM(before), MAX(URL) FROM (SELECT URL, \
             ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY EventTime, WatchID) AS n, \
             LAG(EventTime) OVER (PARTITION BY {partition} ORDER BY EventTime, WatchID) AS before \
             FROM hits) t"
        )
    };
    let one = (Order::Tiers.into(), None);
    let four = (Executor::Threads(Threads::new(4)), Some(4));
    let floors = |sql: &str, budget, on| {
        let ran = answer(sql, Some(budget), on).unwrap();
        let memory = ran.graphs.iter().map(|graph| graph.run.memory);
        memory
            .map(|memory| memory.floors + memory.host)
            .max()
            .unwrap()
    };
    for partition in [
        "UserID",
        "CounterID, UserID",
        "WatchID",
        "SearchPhrase, UserID",
    ] {
        let sql = over(partition);
        let (whole, _) = within(&sql, None, one).unwrap();
        for on in [one, four] {
            // A plan for more memory has more writers, whose floors would be room for its rows.
            let budget = floors(&sql, floors(&sql, 4 << 30, on) + ROOM, on) + ROOM;
            let (rows, spilled) = within(&sql, Some(budget), on)
                .unwrap_or_else(|why| panic!("by {partition} on {on:?}: {why:?}"));
            assert_eq!(rows, whole, "by {partition} on {on:?}");
            assert!(spilled > 0, "by {partition} on {on:?} spilled nothing");
        }
    }
    let all = over("AdvEngineID * 0");
    let refused = within(&all, Some(floors(&all, 4 << 30, one) + ROOM), one).unwrap_err();
    assert_eq!(refused.class(), ErrorClass::Refused, "{refused:?}");
}

/// Joins whose build rows do not fit spill both sides by their key, with two scans a side on
/// one thread and with four, and as many join tasks, on four, and answer as they do with no
/// limit: by a key of a row each, by text, and keeping either side's rows of no match. On four
/// threads their timing decides what is held at once, so now and then one of them finds room.
#[test]
fn joins_spill_the_rows_they_have_no_room_for() {
    let sql = |from: &str| {
        format!(
            "SELECT COUNT(*), COUNT(a.WatchID), COUNT(b.WatchID), SUM(b.EventTime), MAX(a.URL), \
             MIN(b.URL) FROM {from}"
        )
    };
    let filtered = |join: &str, on: &str| {
        sql(&format!(
            "(SELECT * FROM hits WHERE RegionID <> 229) a {join} \
             (SELECT * FROM hits WHERE CounterID <> 62) b ON {on}"
        ))
    };
    let by_id = "a.WatchID = b.WatchID AND a.EventTime = b.EventTime";
    let by_text = "a.URL = b.URL AND a.WatchID = b.WatchID";
    // Scans a side, what they and the joins may ask for past the graph's floors, and the
    // executor and join tasks. A scan's own text has nowhere to spill.
    let two = (2, 32 << 20, (Order::Tiers.into(), None));
    let four = (4, 56 << 20, (Executor::Threads(Threads::new(4)), Some(4)));
    let run = |sql: &str, budget, (nodes, _, on): (u32, u64, _)| -> WcolResult<(Value, u64, u64)> {
        let ran = answer_of(sql, nodes, budget, on)?;
        let json: Value = serde_json::from_str(&ran.json).unwrap();
        let graphs = ran.graphs.iter().map(|graph| &graph.run);
        let floors = graphs
            .clone()
            .map(|run| run.memory.floors + run.memory.host);
        let spilled = graphs.map(|run| run.spilled_bytes).sum();
        Ok((json["rows"].clone(), floors.max().unwrap(), spilled))
    };
    let mut spilled_on_four = 0;
    for sql in [
        filtered("JOIN", by_id),
        filtered("JOIN", by_text),
        filtered("LEFT JOIN", by_text),
        // Of whole tables: a FULL JOIN writes a filtered one out first. Half its rows match.
        sql("hits a FULL JOIN hits b ON a.WatchID = b.WatchID + b.EventTime % 2"),
    ] {
        let (whole, ..) = run(&sql, None, two).unwrap();
        let [on_one, on_four] = [two, four].map(|at| {
            let (_, floors, _) = run(&sql, Some(4 << 30), at).unwrap();
            let (rows, _, spilled) = run(&sql, Some(floors + at.1), at)
                .unwrap_or_else(|why| panic!("{sql}, {at:?}: {why:?}"));
            assert_eq!(rows, whole, "{sql}, {at:?}");
            spilled
        });
        assert!(on_one > 0, "{sql} spilled nothing");
        spilled_on_four += on_four;
    }
    assert!(spilled_on_four > 0, "no join spilled on four threads");
}

/// Four scans a side each ask for up to 7.7 MB of text, 62 MB if all hold theirs at once, in
/// half that: a scan there is no room for waits for one that ends, whichever the order picks to
/// run, on one thread and on four, and the join answers as with no limit.
#[test]
fn a_scan_beside_a_join_waits_for_the_text_another_scan_holds() {
    const ROOM: u64 = 32 << 20;
    let sql = "SELECT COUNT(*), COUNT(a.WatchID), COUNT(b.WatchID), SUM(b.EventTime), \
               MAX(a.URL), MIN(b.URL) FROM hits a FULL JOIN hits b \
               ON a.WatchID = b.WatchID + b.EventTime % 2";
    let threads = || Executor::Threads(Threads::new(4));
    let free = answer_of(sql, 4, Some(4 << 30), (threads(), Some(4))).unwrap();
    let floors = free.graphs.iter().map(|graph| &graph.run.memory);
    let budget = floors
        .map(|memory| memory.floors + memory.host)
        .max()
        .unwrap()
        + ROOM;
    let seeded = (0..6).map(|seed| Order::Seeded(seed).into());
    for (at, executor) in seeded.chain([threads(), threads()]).enumerate() {
        let ran = answer_of(sql, 4, Some(budget), (executor, Some(4)))
            .unwrap_or_else(|why| panic!("order {at}: {why:?}"));
        assert_eq!(ran.json, free.json, "order {at}");
    }
}

/// Distinct counts beside other aggregates, and alone, of many groups. The reducers that join them
/// read scans that still run beside reducers that end only once every scan has, and take from
/// each what it sends: on one thread, two and eight, with tasks picked and reads delayed at
/// random, on one scan and on one for each row group, and with little more memory than the
/// graph's floors. Each run ends with the rows of one with no limit.
#[test]
fn reducers_join_distinct_counts_beside_running_scans() {
    /// What a scan may ask for past its floor.
    const ASKS: u64 = 12 << 20;
    let queries = [
        "SELECT UserID, COUNT(*) AS c, SUM(ResolutionWidth) AS s, COUNT(DISTINCT RegionID) AS u \
         FROM hits GROUP BY UserID ORDER BY u DESC, UserID LIMIT 20",
        "SELECT UserID, COUNT(*) AS c, MIN(SearchPhrase) AS p, COUNT(DISTINCT EventTime) AS u \
         FROM hits GROUP BY UserID HAVING COUNT(*) > 100 ORDER BY UserID",
        "SELECT UserID, COUNT(DISTINCT EventTime) AS u, COUNT(DISTINCT SearchPhrase) AS p \
         FROM hits GROUP BY UserID ORDER BY u DESC, UserID LIMIT 20",
    ];
    let executors = [
        Executor::Single(Order::Tiers),
        Executor::Single(Order::Seeded(1)),
        Executor::Single(Order::Seeded(2)),
        Executor::Threads(Threads::new(1)),
        Executor::Threads(Threads::new(2)),
        Executor::Threads(Threads::new(8)),
    ];
    let rows = |ran: &JobRun| serde_json::from_str::<Value>(&ran.json).unwrap()["rows"].clone();
    for sql in queries {
        let whole = rows(&answer(sql, None, (Order::Tiers.into(), None)).unwrap());
        assert!(!whole.as_array().unwrap().is_empty(), "{sql}");
        for (nodes, executor) in [1, 5].into_iter().flat_map(|n| executors.map(|on| (n, on))) {
            let within = |budget| {
                let ran = answer_of(sql, nodes, Some(budget), (executor, Some(4)))
                    .unwrap_or_else(|why| panic!("{sql} {nodes} {executor:?} {budget}: {why:?}"));
                assert_eq!(rows(&ran), whole, "{sql} {nodes} {executor:?} {budget}");
                ran.graphs.into_iter().next().unwrap()
            };
            let graph = within(16 << 30);
            let scans = graph.kinds.iter().filter(|kind| **kind == "scan").count();
            assert_eq!(scans, nodes as usize);
            let memory = graph.run.memory;
            within(memory.floors + memory.host + ASKS * u64::from(nodes));
        }
    }
}

/// Two randomized ClickBench queries over windows. A window task holds its partitions' rows
/// once, and only the columns it reads of them, so both run within a budget that refused them
/// while it held each row about three times, with every column its scan's filter read. They
/// answer as they do with no limit, which the feature matrix checks against DuckDB.
#[test]
fn windows_hold_their_rows_once() {
    const BUDGET: u64 = 192 << 20;
    let types = [("EventTime", "TIMESTAMP_S"), ("EventDate", "DATE")];
    let cases = include_str!("../../../../tests/fixtures/features/random-clickbench.jsonl");
    let cases = cases
        .lines()
        .map(|line| serde_json::from_str(line).unwrap());
    let windows: Vec<Value> = cases
        .filter(|case: &Value| case["id"] == "Rb037" || case["id"] == "Rb041")
        .collect();
    assert_eq!(windows.len(), 2);
    for case in windows {
        let within = |budget| {
            let run = FileRun {
                table: "hits",
                types: &types,
                batch_rows: BATCH_ROWS,
                nodes: 1,
                executor: Executor::Single(Order::Tiers),
                budget,
                hash_reducers: None,
            };
            table_answer(&hits_subset_path(), case["sql"].as_str().unwrap(), &run)
                .unwrap_or_else(|why| panic!("{} within {budget:?}: {why:?}", case["id"]))
        };
        let rows = |json: String| serde_json::from_str::<Value>(&json).unwrap()["rows"].clone();
        assert_eq!(rows(within(Some(BUDGET))), rows(within(None)));
    }
}

/// A table of several hundred tiny files is read in little more memory than one of a file a scan:
/// what each file adds to a scan is counted, and small.
#[test]
fn many_tiny_files_are_read_in_little_memory() {
    const BUDGET: u64 = 64 << 20;
    let bytes = std::fs::read(fixture_path("features/tiny.parquet")).unwrap();
    let footer = jobs::footer(&bytes);
    let sql = "SELECT s, COUNT(*) AS c, SUM(n) FROM tiny GROUP BY s ORDER BY c DESC, s LIMIT 2";
    let ran = |files: usize| {
        let table = NativeTable {
            name: "tiny",
            files,
            types: Vec::new(),
        };
        let request = PlanRequest {
            max_nodes: 4,
            batch_rows: BATCH_ROWS,
            job: json_job(&[table], sql, ROW_CAP, PlannerHints::native(Some(BUDGET))),
            files: vec![TableFile::Parquet(footer.clone()); files],
            iceberg: Vec::new(),
            append: None,
            statistics: Vec::new(),
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let sources = vec![Source::Memory(&bytes); files];
        let job = plan(&request).unwrap();
        let on = Runner {
            memory: BUDGET,
            ..Runner::new(&sources, Threads::new(4).into())
        };
        let ran =
            run_job(&on, &request, &job).unwrap_or_else(|why| panic!("{files} files: {why:?}"));
        let answer: Value = serde_json::from_str(&ran.json).unwrap();
        let expected = serde_json::json!([["apple", 2 * files, 70 * files], ["", files, null]]);
        assert_eq!(answer["rows"], expected);
        ran.graphs[0].run.memory.peak
    };
    let (four, many) = (ran(4), ran(400));
    assert!(many <= four + 400 * 1024, "{four} bytes, then {many}");
}

/// A join and a grouping whose tasks' floors do not fit are planned again with fewer tasks, and
/// answer from there as with no limit, spilling. Where one task has no room either, or the job
/// fixes how many there are, the refusal gives the least a run needs, under what the plan as it
/// first was asked for: it counts none of the room a sort under a limit may do without.
#[test]
fn a_graph_with_no_room_for_its_floors_is_planned_with_fewer_tasks() {
    let join = "SELECT a.UserID, COUNT(*) AS n, COUNT(DISTINCT b.URL) AS u FROM hits a \
                JOIN hits b ON a.WatchID = b.WatchID GROUP BY a.UserID \
                ORDER BY n DESC, a.UserID LIMIT 10";
    let group = "SELECT WatchID, COUNT(*) AS n, SUM(ResolutionWidth) AS w FROM hits \
                 GROUP BY WatchID ORDER BY n DESC, WatchID LIMIT 10";
    let one = Executor::from(Order::Tiers);
    let file = File::open(hits_subset_path()).unwrap();
    // What the first plan's floors are, where they are over `budget`.
    let first = |sql: &str, budget: u64, tasks| {
        let job = plan(&request(&file, sql, 4, Some(budget), tasks)).unwrap();
        match check_budget(job.exec(), one, budget) {
            Err(NativeError::OverBudget { floors, .. }) => floors,
            fits => panic!("{sql} within {budget}: {fits:?}"),
        }
    };
    for (sql, budget, most) in [(join, 80 << 20, 2), (group, 40 << 20, 1)] {
        first(sql, budget, None);
        let whole = answer_of(sql, 4, None, (one, None)).unwrap();
        let [graph] = whole.graphs.as_slice() else {
            panic!("{sql} has a step");
        };
        assert_eq!(graph.most_tasks, None);
        let ran = answer_of(sql, 4, Some(budget), (one, None)).unwrap();
        assert_eq!(ran.json, whole.json, "{sql}");
        assert_eq!(ran.graphs[0].most_tasks, Some(most), "{sql}");
        assert!(ran.graphs[0].run.spilled_bytes > 0, "{sql}");
    }
    for (sql, budget, tasks) in [(join, 48 << 20, None), (group, 40 << 20, Some(8))] {
        let refused = answer_of(sql, 4, Some(budget), (one, tasks)).err().unwrap();
        assert_eq!(refused.class(), ErrorClass::Refused);
        let least: u64 = refused
            .to_string()
            .split(' ')
            .find_map(|word| word.parse().ok())
            .unwrap();
        assert!(
            (budget..first(sql, budget, tasks)).contains(&least),
            "{sql}: {refused}"
        );
    }
}

/// So is a sorted export, down to one root. A range worker, or the root, holds all its rows, so one
/// of more than fit is refused as they come: this binary fails a task that holds more than it was
/// granted with an error of another class.
#[test]
fn a_sorted_export_with_no_room_for_its_floors_is_planned_with_fewer_tasks() {
    let tables = Tables::open(vec![Table::new("hits", vec![hits_subset_path()])]).unwrap();
    let tables = Arc::new(tables);
    let path = std::env::temp_dir().join(format!("wcol-sorted-{}.parquet", std::process::id()));
    // The sorted rows, and the most tasks a stage was given.
    let export = |sql: &str, budget: u64| -> WcolResult<(String, Option<u32>)> {
        let ran = Query::new(Arc::clone(&tables), sql, Limits::new(2, budget)).export(
            Target::File(path.clone()),
            None,
            Threads::new(2),
            &AtomicBool::new(false),
        );
        ran.map(|Exported { most_tasks, .. }| {
            let read = FileRun {
                table: "t",
                types: &[],
                batch_rows: BATCH_ROWS,
                nodes: 1,
                executor: Order::Tiers.into(),
                budget: None,
                hash_reducers: None,
            };
            let rows = table_answer(&path, "SELECT * FROM t", &read).unwrap();
            std::fs::remove_file(&path).unwrap();
            (rows, most_tasks)
        })
    };
    let rare = "SELECT WatchID, URL FROM hits WHERE UserID % 5000 = 0 ORDER BY WatchID";
    let every = "SELECT WatchID, URL FROM hits ORDER BY WatchID";
    let whole = |sql| {
        let (rows, most) = export(sql, 4 << 30).unwrap();
        assert_eq!(most, None);
        rows
    };
    assert_eq!(export(rare, 96 << 20).unwrap(), (whole(rare), Some(1)));
    let every_row = whole(every);
    for mib in (64..=256).step_by(16) {
        match export(every, mib << 20) {
            Ok((rows, _)) => assert!(rows == every_row, "{mib} MiB"),
            Err(why) => assert_eq!(why.class(), ErrorClass::Refused, "{mib} MiB: {why}"),
        }
    }
}

/// A LEFT JOIN that builds its left side answers in little memory whatever that side's keys: rows
/// of no key, which it sends on unheld, and many rows of one key, whose part builds the right side.
/// Held, either was refused at both budgets.
#[test]
fn a_left_join_of_skewed_keys_answers_in_little_memory() {
    let folder = std::env::temp_dir().join(format!("wcol-skewed-keys-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let write = |tables, sql: &str, name: &str, budget: u64| {
        let to = folder.join(name);
        let query = Query::new(
            Arc::new(Tables::open(tables).unwrap()),
            sql,
            Limits::new(1, budget),
        );
        let ran = query.export_from(
            Target::File(to.clone()),
            None,
            Order::Tiers.into(),
            &AtomicBool::new(false),
            |target| Unfinished::begin(target, &Progress::default()),
        );
        ran.map(|_| to)
    };
    let hits = || vec![Table::new("hits", vec![hits_subset_path()])];
    let id = "CAST(WatchID AS VARCHAR)";
    let wide = format!(
        "SELECT WatchID AS k, CONCAT({}) AS v FROM hits",
        [id; 8].join(", ")
    );
    let right = write(hits(), &wide, "right.parquet", 4 << 30).unwrap();
    for (name, others) in [("no-key.parquet", "NULL"), ("one-key.parquet", "1")] {
        let skewed = format!(
            "SELECT CASE WHEN WatchID % 10 = 0 THEN WatchID ELSE {others} END AS k, \
             CONCAT({}) AS t FROM hits",
            [id; 4].join(", ")
        );
        let left = write(hits(), &skewed, name, 4 << 30).unwrap();
        let answer = |budget| {
            let tables = [("a", &left), ("b", &right)];
            let tables = tables.map(|(name, path)| Table::new(name, vec![path.clone()]));
            let join = "SELECT COUNT(*) AS n, COUNT(b.v) AS found, MAX(a.t) AS t \
                        FROM a LEFT JOIN b ON a.k = b.k";
            let joined = write(tables.to_vec(), join, "joined.parquet", budget)
                .unwrap_or_else(|why| panic!("{name}, {} MiB: {why}", budget >> 20));
            let read = FileRun {
                table: "t",
                types: &[],
                batch_rows: BATCH_ROWS,
                nodes: 1,
                executor: Order::Tiers.into(),
                budget: None,
                hash_reducers: None,
            };
            let rows = table_answer(&joined, "SELECT * FROM t", &read).unwrap();
            std::fs::remove_file(&joined).unwrap();
            rows
        };
        let whole = answer(4 << 30);
        for mib in [96, 128] {
            assert_eq!(answer(mib << 20), whole, "{name}, {mib} MiB");
        }
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// More memory never refuses what less answered: a graph of more tasks a stage is taken only once it
/// leaves room past its floors for a page of long texts, which its scan has no other place for.
/// With floors that only fit, this was refused at 132 and 136 MiB, 160 and 164, and 208 and 212.
#[test]
fn more_memory_does_not_refuse_a_join_of_long_texts() {
    let folder = std::env::temp_dir().join(format!("wcol-long-texts-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let [long, joined] = ["long.parquet", "joined.parquet"].map(|name| folder.join(name));
    let hits = || Table::new("hits", vec![hits_subset_path()]);
    let write = |tables, sql: &str, to: &Path, budget: u64| {
        let query = Query::new(
            Arc::new(Tables::open(tables).unwrap()),
            sql,
            Limits::new(1, budget),
        );
        query.export_from(
            Target::File(to.to_path_buf()),
            None,
            Order::Tiers.into(),
            &AtomicBool::new(false),
            |target| Unfinished::begin(target, &Progress::default()),
        )
    };
    let texts = "SELECT WatchID, CONCAT(URL, URL, URL, URL, URL, URL, URL, URL) AS s FROM hits \
                 WHERE WatchID % 4 = 0";
    write(vec![hits()], texts, &long, 4 << 30).unwrap();
    // A SEMI JOIN builds its right side, so the join's tasks hold the long texts.
    let join = "SELECT a.WatchID, COUNT(*) AS n FROM hits a \
                SEMI JOIN long b ON a.WatchID = b.WatchID AND a.URL <= b.s GROUP BY a.WatchID";
    for (mib, most) in [(120, 1), (132, 1), (136, 1), (160, 2), (164, 2), (212, 4)] {
        let tables = vec![hits(), Table::new("long", vec![long.clone()])];
        let ran = write(tables, join, &joined, mib << 20)
            .unwrap_or_else(|why| panic!("{mib} MiB: {why}"));
        assert_eq!(ran.most_tasks, Some(most), "{mib} MiB");
        std::fs::remove_file(&joined).unwrap();
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// A query whose joins imply sets runs without them where there is no room for them, and answers
/// as it does with them. Without the set that is in `decimals`' own, all its keys are known to be
/// too many for one, so planning passes that set over, though its step has run: what the step
/// found was once taken for the next one's answer, the most searched engine. What there is no room
/// for is the set of `days`' ids, too far apart to be bits.
#[test]
fn a_query_that_gives_up_its_implied_sets_has_the_same_answer() {
    let folder = std::env::temp_dir().join(format!("wcol-no-sets-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let tables = Tables::open(vec![
        Table::new("hits", vec![hits_subset_path()]),
        Table::new("decimals", vec![fixture_path("features/decimals.parquet")]),
        Table::new("tiny", vec![fixture_path("features/tiny.parquet")]),
        Table::new("days", vec![fixture_path("features/days.parquet")]),
    ]);
    let tables = Arc::new(tables.unwrap());
    let sql = "SELECT COUNT(*), SUM(id) FROM decimals WHERE id IN ( \
               SELECT SearchEngineID FROM hits JOIN decimals ON SearchEngineID = decimals.id \
               JOIN tiny ON decimals.g = tiny.id JOIN days ON hits.UserID = days.UserID \
               WHERE tiny.n IN (30, 40) AND days.EventDate < '2013-07-10' \
               GROUP BY SearchEngineID ORDER BY COUNT(*) DESC LIMIT 1)";
    let threads = Threads::new(8);
    let query = |budget| Query::new(Arc::clone(&tables), sql, Limits::new(8, budget));
    let steps = |ran: &JobRun| ran.graphs.len();

    let whole = query(4 << 30).json(ROW_CAP, threads.into()).unwrap();
    let whole_steps = steps(&whole);
    let (mut refused, mut without) = (0, 0);
    for mib in (40..=70).step_by(2) {
        match query(mib << 20).json(ROW_CAP, threads.into()) {
            Ok(ran) => {
                assert_eq!(ran.json, whole.json, "{mib} MiB");
                without += usize::from(steps(&ran) < whole_steps);
            }
            Err(why) => {
                assert_eq!(why.class(), ErrorClass::Refused, "{mib} MiB: {why}");
                refused += 1;
            }
        }
        // One that runs again writes its file once, and one refused none.
        let to = folder.join(format!("{mib}.parquet"));
        let exported = query(mib << 20).export(
            Target::File(to.clone()),
            None,
            threads,
            &AtomicBool::new(false),
        );
        if let Ok(ran) = exported {
            assert_eq!(ran.written.rows, 1, "{mib} MiB");
            std::fs::remove_file(to).unwrap();
        }
    }
    assert!(refused > 0 && without > 0, "{refused}, {without}");
    std::fs::remove_dir(folder).unwrap();
}
