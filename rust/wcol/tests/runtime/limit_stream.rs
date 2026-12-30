//! A LIMIT with no ORDER BY. A GROUP BY under one streams at its merging finaliser: it keeps
//! the groups that land first within the limit and drops the rest as they land, while every
//! producer runs to its end. A row query's scans end once each has the rows the limit takes. The
//! run ends cleanly, within its budget, with as many rows as the limit asks, each of the whole
//! answer.

#[path = "../common/jobs.rs"]
mod jobs;

use std::collections::HashSet;
use std::fs::File;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use jobs::{hits_subset_path, BATCH_ROWS};
use serde_json::Value;
use wcol::native_job::{footer, json_job, plan, run_job, NativeTable, Runner};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::{check_budget, Executor, Order, RangeRead, Source, Threads, IO_PLACES};
use wcol_parquet::Plan;
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::{JobPlan, JsonGraph, PlanRequest, Stage};
use wcol_plan::plan::physical_plan::WINDOW_BUFFERS;
use wcol_plan::plan::TableFile;

/// Rows an answer may hold, so no answer is cut short.
const ROW_CAP: u32 = 100_000;

/// A hash aggregate over the sample's users: thousands of groups, sent by every reducer to one
/// finaliser.
const GROUPS: &str = "SELECT UserID, COUNT(*), SUM(ResolutionWidth) FROM hits GROUP BY UserID";

const NODES: u32 = 4;

/// The request for `sql`'s rows over the sample.
fn request(sql: &str, footer: &Arc<Plan>) -> PlanRequest {
    PlanRequest {
        max_nodes: NODES,
        batch_rows: BATCH_ROWS,
        job: json_job(
            &[NativeTable::one("hits")],
            sql,
            ROW_CAP,
            PlannerHints::native(None),
        ),
        files: vec![TableFile::Parquet(footer.clone())],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

fn threads() -> Executor {
    Executor::Threads(Threads::new(NODES as usize))
}

/// An answer's rows, each as its JSON; none cut short.
fn rows(json: &str) -> Vec<String> {
    let value: Value = serde_json::from_str(json).unwrap();
    assert!(value.get("truncated").is_none(), "{json:.300}");
    let rows = value["rows"].as_array().unwrap();
    rows.iter().map(Value::to_string).collect()
}

#[test]
fn a_limit_without_order_ends_its_producers_cleanly() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let every_request = request(GROUPS, &footer);
    let every_job = plan(&every_request).unwrap();
    let sources = [Source::File(&file)];
    let on = Runner::new(&sources, threads());
    let every = run_job(&on, &every_request, &every_job).unwrap();
    let every: HashSet<String> = rows(&every.json).into_iter().collect();
    assert!(every.len() > 1000, "{} groups", every.len());
    for (limit, want) in [(" LIMIT 5", 5), (" LIMIT 7 OFFSET 3", 7)] {
        let sql = format!("{GROUPS}{limit}");
        let request = request(&sql, &footer);
        let job = plan(&request).unwrap();
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &job else {
            panic!("{sql}: expected a JSON job");
        };
        let budget = check_budget(exec, threads(), u64::MAX).unwrap() + (64 << 20);
        let on = Runner {
            memory: budget,
            ..on
        };
        let ran = run_job(&on, &request, &job).unwrap();
        for graph in &ran.graphs {
            let memory = graph.run.memory;
            assert!(memory.peak <= memory.budget, "{sql}: {memory:?}");
        }
        let json = &ran.json;
        let rows = rows(json);
        assert_eq!(rows.len(), want, "{sql}: {json:.300}");
        let distinct: HashSet<&String> = rows.iter().collect();
        assert_eq!(distinct.len(), want, "{sql}: each group once");
        assert!(
            rows.iter().all(|row| every.contains(row)),
            "{sql}: {json:.300}"
        );
    }
}

/// The rows of `sql`'s answer over the sample, and the rows its scans decoded into batches.
fn answer(sql: &str, footer: &Arc<Plan>, file: &File, executor: Executor) -> (Vec<String>, u64) {
    answer_from(sql, footer, Source::File(file), executor)
}

/// [`answer`], the sample read from `source`.
fn answer_from(
    sql: &str,
    footer: &Arc<Plan>,
    source: Source,
    executor: Executor,
) -> (Vec<String>, u64) {
    let request = request(sql, footer);
    let job = plan(&request).unwrap();
    let ran = run_job(&Runner::new(&[source], executor), &request, &job).unwrap();
    let scanned = |run: &wcol::native_job::GraphRun| run.run.pipeline.scanner.batch_rows;
    (rows(&ran.json), ran.graphs.iter().map(scanned).sum())
}

#[test]
fn a_row_limit_without_order_scans_only_until_it_has_its_rows() {
    const TABLE: u64 = 500_000;
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    // Each query, the rows of its answer, and the most its scans may decode.
    let cases = [
        ("SELECT UserID, URL FROM hits LIMIT 10", 10, 1024),
        ("SELECT UserID FROM hits LIMIT 0", 0, 0),
        // Past the first row group.
        (
            "SELECT UserID FROM hits LIMIT 10 OFFSET 200000",
            10,
            TABLE / 2,
        ),
        ("SELECT UserID FROM hits LIMIT 10 OFFSET 499995", 5, TABLE),
        // 32 rows of the sample match, so the scans read on: to the end when they are too few.
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 20",
            20,
            TABLE,
        ),
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 40",
            32,
            TABLE,
        ),
        (
            "SELECT URL FROM hits WHERE AdvEngineID = 0 LIMIT 5",
            5,
            TABLE / 2,
        ),
    ];
    // The last two land reads late, some for scans that have ended.
    let mut late = Threads::new(NODES as usize);
    late.io_jitter = Some((7, Duration::from_millis(2)));
    let orders = [Order::Tiers, Order::Seeded(3)].map(Executor::from);
    for executor in [threads(), orders[0], orders[1], late.into()] {
        for (sql, want, most) in cases {
            let (rows, scanned) = answer(sql, &footer, &file, executor);
            assert_eq!(rows.len(), want, "{sql}");
            assert!(scanned <= most, "{sql}: {scanned} rows scanned");
        }
        let counted = [
            (
                "SELECT COUNT(*) FROM (SELECT UserID FROM hits LIMIT 1000) AS t",
                1000,
            ),
            (
                "SELECT COUNT(*) FROM (SELECT UserID FROM hits LIMIT 600000) AS t",
                TABLE,
            ),
            (
                "WITH t AS (SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 30) \
                 SELECT COUNT(*) FROM t",
                30,
            ),
        ];
        for (sql, want) in counted {
            let (rows, _) = answer(sql, &footer, &file, executor);
            assert_eq!(rows, [format!("[{want}]")], "{sql}");
        }
    }
}

/// The sample read from elsewhere, each read `late` to land: how many are out, and the most that
/// were at once.
#[derive(Debug)]
struct Elsewhere {
    bytes: Vec<u8>,
    late: Duration,
    out: AtomicUsize,
    most_out: AtomicUsize,
}

impl RangeRead for Elsewhere {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> WcolResult<()> {
        let out = self.out.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_out.fetch_max(out, Ordering::SeqCst);
        std::thread::sleep(self.late);
        let from = offset as usize;
        let read = self.bytes.get(from..from + buf.len());
        self.out.fetch_sub(1, Ordering::SeqCst);
        let read = read.ok_or_else(|| WcolError::new(ErrorClass::BadInput, "out of range"))?;
        buf.copy_from_slice(read);
        Ok(())
    }
}

/// A scan that has the rows its limit takes ends with the reads it made ahead still out. Each
/// lands for a task that has ended: on threads from a source that answers late, while the other
/// tasks run on, and on one thread in seeded orders, which delay a read's landing. The answer is
/// whole either way. A read's buffer outlives its scan until it lands, so the run holds more
/// than the scan's floor says for that long: never more than each scan's window of reads.
#[test]
fn a_scan_with_its_rows_ends_while_reads_it_made_ahead_are_out() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let sample = Elsewhere {
        bytes: std::fs::read(hits_subset_path()).expect("hits sample"),
        late: Duration::from_millis(3),
        out: AtomicUsize::new(0),
        most_out: AtomicUsize::new(0),
    };
    let cases = [
        ("SELECT UserID, URL FROM hits LIMIT 10", 10),
        ("SELECT UserID FROM hits LIMIT 10 OFFSET 200000", 10),
        ("SELECT URL FROM hits WHERE AdvEngineID = 0 LIMIT 5", 5),
        ("SELECT URL FROM hits WHERE AdvEngineID = 52 LIMIT 20", 20),
    ];
    let io = |io| {
        let mut threads = Threads::new(NODES as usize);
        threads.io = io;
        threads
    };
    // With a thread for each place, every read submitted is out at once, and is counted.
    let on_threads = [io(2), io(16), io(IO_PLACES)].map(Executor::Threads);
    let seeded = (0..12).map(|seed| Order::Seeded(seed).into());
    for executor in seeded.chain(on_threads) {
        for (sql, want) in cases {
            let (rows, _) = answer_from(sql, &footer, Source::Remote(&sample), executor);
            assert_eq!(rows.len(), want, "{sql} on {executor:?}");
            assert_eq!(
                sample.out.load(Ordering::SeqCst),
                0,
                "{sql}: a read still out"
            );
        }
    }
    let most = sample.most_out.load(Ordering::SeqCst);
    let windows = NODES as usize * WINDOW_BUFFERS;
    assert!(windows < IO_PLACES, "the places hold the reads to fewer");
    assert!(
        (NODES as usize + 1..=windows).contains(&most),
        "{most} reads out at once"
    );
}

/// The sample's pages, one a column chunk, do not all fit a scan at once: a few whole rows of it
/// are picked by the filter's columns, then read back.
#[test]
fn a_row_limit_without_order_reads_wide_rows_late() {
    let file = File::open(hits_subset_path()).expect("hits sample");
    let footer = footer(&file).unwrap();
    let few = "SELECT * FROM hits WHERE AdvEngineID = 52";
    let whole = |sql: &str| answer(sql, &footer, &file, threads()).0;
    let every: HashSet<String> = whole(&format!("{few} ORDER BY EventTime LIMIT 100"))
        .into_iter()
        .collect();
    assert_eq!(every.len(), 32);
    for (limit, want) in [
        (" LIMIT 20", 20),
        (" LIMIT 40", 32),
        (" LIMIT 5 OFFSET 30", 2),
    ] {
        let rows: HashSet<String> = whole(&format!("{few}{limit}")).into_iter().collect();
        assert_eq!(rows.len(), want, "{limit}: each row once");
        assert!(rows.is_subset(&every), "{limit}");
    }
    assert_eq!(whole("SELECT * FROM hits LIMIT 10").len(), 10);
    assert_eq!(whole("SELECT * FROM hits LIMIT 0").len(), 0);
}
