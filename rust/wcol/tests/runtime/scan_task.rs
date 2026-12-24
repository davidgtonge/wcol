//! The scan task as a stream pool hosts it, against DuckDB: each node's scan of a row query
//! sends the rows DuckDB selects, however its host answers (`docs/scan-task.md`).

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use std::path::Path;
use wcol_exec::program::compute::{ColumnExpr, Computed};

use duckdb::duckdb_answers;
use jobs::{fixture_path, json_rows, same_answer};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::row_id::{row_id, RowPosition};
use wcol_exec::program::types::{CLAIM_SOURCE, NO_UNIT};
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::tasks::scan::program::{ScanOutput, ScanProgram};
use wcol_exec::tasks::scan::task::{Action, ScanTask, Written};
use wcol_parquet::open_plan;
use wcol_plan::plan::{plan_query_job, ExecutionPlan, PhysicalPlannerConfig, TaskProgram};

const BATCH_ROWS: u32 = 1000;

/// A node's scan task: its program, as dispatch encodes it, and the units planned for it.
struct Scan {
    program: ScanProgram,
    own_units: Vec<u32>,
}

/// Each node's scan of row query `sql` over `path`.
fn scans(path: &Path, sql: &str, nodes: u32) -> Vec<Scan> {
    let (_, footer) = open_plan(path).unwrap();
    let config = PhysicalPlannerConfig::for_coordinator(nodes);
    let (exec, _, _) = plan_query_job(sql, &[("t", &footer)], nodes, BATCH_ROWS, &config)
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        panic!("{sql}: a graph");
    };
    tasks
        .into_iter()
        .filter_map(|task| match task.program {
            TaskProgram::Scan(program) => Some(Scan {
                program,
                own_units: task.work.map_or(Vec::new(), |work| work.own_units),
            }),
            _ => None,
        })
        .collect()
}

/// The columns `scan` sends, named as its catalog names them: `row_id` for its row id.
fn sent_columns(scan: &ScanProgram) -> Vec<ResultColumn> {
    let ScanOutput::Rows(rows) = &scan.output else {
        panic!("a scan of rows");
    };
    rows.columns
        .iter()
        .map(|&column| ResultColumn {
            name: scan
                .catalog
                .get(column as usize)
                .map_or("row_id".into(), |entry| entry.name.clone()),
            column,
            print: wcol_exec::program::result_columns::Print::Plain,
        })
        .collect()
}

/// How the test host answers the task.
struct Host {
    /// Give up on the first claim, which the scan asks again.
    cancel_a_claim: bool,
    /// Give up on the first read, which fails the scan.
    cancel_a_read: bool,
    /// Each read's bytes go in parts of this size.
    part: usize,
    /// The port's slot, which the task's frames are written into.
    slot: usize,
}

const PLAIN: Host = Host {
    cancel_a_claim: false,
    cancel_a_read: false,
    part: usize::MAX,
    slot: 64 << 10,
};

/// The units a scan claims: its own, in order, then none, as its coordinator answers with no
/// other scan to steal from.
fn units(scan: &Scan) -> std::collections::VecDeque<u32> {
    scan.own_units.iter().copied().collect()
}

/// What a scan task sent: its frames, their bytes, and the most it wrote without a step
/// between.
struct Sent {
    frames: Vec<u8>,
    bytes: usize,
    longest_write: usize,
    counters: wcol_parquet::Counters,
}

/// The rows `scan`'s task sends, each a JSON array as a job prints it, sorted.
fn task_rows(file: &[u8], scan: &Scan, host: Host) -> Result<Vec<String>, String> {
    let sent = run_task(file, scan, host)?;
    Ok(json_rows(
        &rows_json(&sent_columns(&scan.program), &sent.frames, 0).map_err(|why| why.to_string())?,
        true,
    ))
}

/// Run `scan`'s task to its end: reads wait until the task can do nothing else, then finish
/// newest first; frames go through the port's slot.
fn run_task(file: &[u8], scan: &Scan, mut host: Host) -> Result<Sent, String> {
    let mut task = ScanTask::open(&scan.program, host.slot).map_err(|err| err.to_string())?;
    let mut units = units(scan);
    let mut reads: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut slot = vec![0; host.slot];
    let mut frames = Vec::new();
    let (mut bytes, mut run, mut longest_write) = (0, 0, 0);
    loop {
        let action = task.step().map_err(|err| err.to_string())?;
        if !matches!(action, Action::Write { .. }) {
            run = 0;
        }
        match action {
            Action::Read {
                ticket,
                source,
                offset,
                length,
            } if source == CLAIM_SOURCE => {
                assert_eq!((offset, length), (0, 4));
                if std::mem::take(&mut host.cancel_a_claim) {
                    task.cancel_read(ticket).map_err(|err| err.to_string())?;
                    continue;
                }
                let unit = units.pop_front().unwrap_or(NO_UNIT);
                task.answer_claim(ticket, &unit.to_le_bytes())
                    .map_err(|err| err.to_string())?;
            }
            Action::Read {
                ticket,
                offset,
                length,
                ..
            } => {
                if std::mem::take(&mut host.cancel_a_read) {
                    task.cancel_read(ticket).map_err(|err| err.to_string())?;
                    continue;
                }
                let at = offset as usize;
                reads.push((ticket, file[at..at + length as usize].to_vec()));
            }
            Action::Write { port } => {
                // Frames not yet taken hold the scan: one batch's frames at most.
                assert_eq!(task.step(), Ok(Action::Write { port }));
                let written = task.write(port, &mut slot).map_err(|err| err.to_string())?;
                let Written::Bytes(n) = written else {
                    panic!("rows go whole, never held")
                };
                assert!(n > 0, "a write with nothing to write");
                bytes += n;
                run += n;
                longest_write = longest_write.max(run);
                frames.extend_from_slice(&slot[..n]);
            }
            Action::Progress => {}
            Action::Wait => {
                let (ticket, bytes) = reads.pop().ok_or("waits with no read")?;
                for part in bytes.chunks(host.part) {
                    let room = task.read_room(ticket).map_err(|err| err.to_string())?;
                    room[..part.len()].copy_from_slice(part);
                    task.read_landed(ticket, part.len())
                        .map_err(|err| err.to_string())?;
                }
            }
            // Granted, as Workers' stream pool grants every growth.
            Action::Grow => task.grown(true).map_err(|err| err.to_string())?,
            Action::Finished => break,
        }
    }
    assert!(reads.is_empty());
    Ok(Sent {
        frames,
        bytes,
        longest_write,
        counters: task.counters(),
    })
}

/// Row queries with no top-k, each with its filter, by fixture: one scan or three that claim
/// their units send DuckDB's rows between them.
const QUERIES: [(&str, &[(&str, &str)]); 3] = [
    (
        "duckdb_nulls.parquet",
        &[
            ("SELECT * FROM t", ""),
            ("SELECT p, d FROM t WHERE d > 30", "WHERE d > 30"),
        ],
    ),
    (
        "duckdb_rle_padding.parquet",
        &[("SELECT d FROM t WHERE p < 5000000", "WHERE p < 5000000")],
    ),
    (
        "flat.parquet",
        &[
            ("SELECT a, b, c, e, big FROM t", ""),
            ("SELECT b, big, c FROM t WHERE e > 0", "WHERE e > 0"),
        ],
    ),
];

#[test]
fn scan_tasks_send_duckdbs_rows() {
    for (name, queries) in QUERIES {
        let path = fixture_path(name);
        let file = std::fs::read(&path).unwrap();
        // DuckDB selects the columns a scan sends, in its order.
        let oracle: Vec<String> = queries
            .iter()
            .map(|(sql, filter)| {
                let names: Vec<String> = sent_columns(&scans(&path, sql, 1)[0].program)
                    .into_iter()
                    .map(|column| column.name)
                    .collect();
                format!("SELECT {} FROM t {filter}", names.join(", "))
            })
            .collect();
        let oracle: Vec<&str> = oracle.iter().map(String::as_str).collect();
        let stem = name.trim_end_matches(".parquet");
        let answers = duckdb_answers(&path, &format!("scan_task_{stem}"), &oracle);
        for ((sql, _), expected) in queries.iter().zip(&answers) {
            for count in [1, 3] {
                let rows: Vec<String> = scans(&path, sql, count)
                    .iter()
                    .flat_map(|scan| task_rows(&file, scan, PLAIN).unwrap())
                    .collect();
                let answer = format!("{{\"rows\":[{}]}}", rows.join(","));
                assert!(
                    same_answer(&answer, expected, false),
                    "{name}: {sql} on {count} nodes"
                );
            }
        }
    }
}

/// Reads finished newest first and in parts, frames cut to a slot of a few rows, and a claim the
/// host gives up on, which is asked again.
#[test]
fn however_the_host_answers_the_rows_are_the_same() {
    let path = fixture_path("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let scans = scans(&path, "SELECT p, d FROM t WHERE d > 30", 3);
    assert!(scans
        .iter()
        .any(|scan| !scan.program.source.claim_units.is_empty()));
    for scan in scans {
        let expected = task_rows(&file, &scan, PLAIN).unwrap();
        for (part, slot) in [(1000, 64 << 10), (7, 256)] {
            let host = Host {
                cancel_a_claim: !scan.program.source.claim_units.is_empty(),
                part,
                slot,
                ..PLAIN
            };
            assert_eq!(task_rows(&file, &scan, host).unwrap(), expected);
        }
    }
}

#[test]
fn a_read_the_host_gives_up_on_fails_the_task() {
    let path = fixture_path("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let scan = scans(&path, "SELECT * FROM t", 1).remove(0);
    let host = Host {
        cancel_a_read: true,
        ..PLAIN
    };
    let err = task_rows(&file, &scan, host).unwrap_err();
    assert!(err.contains("scanner: Read("), "{err}");
}

/// The scanner fills each row's id with its source, its row group in the file, and its row in
/// that group, through every batch of every row group: DuckDB's row numbers in the file.
#[test]
fn row_ids_are_positions_in_the_file() {
    let path = fixture_path("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let mut scan = scans(&path, "SELECT d, p FROM t WHERE p > 1000", 1).remove(0);
    let id = scan.program.catalog.len() as u32;
    scan.program.computed.push(Computed {
        id,
        expr: ColumnExpr::RowId,
    });
    scan.program.source.shift(3).unwrap();
    let ScanOutput::Rows(rows) = &mut scan.program.output else {
        panic!("a scan of rows");
    };
    rows.columns.push(id);
    let got = task_rows(&file, &scan, PLAIN).unwrap();
    assert!(got.len() > 5000, "{} rows", got.len());

    // Each row group's first row in the file.
    let (_, footer) = open_plan(&path).unwrap();
    let mut starts: Vec<(u32, u64)> = Vec::new();
    let mut next = 0;
    for chunk in &footer.chunks {
        if starts.last().map(|&(group, _)| group) != Some(chunk.row_group) {
            starts.push((chunk.row_group, next));
            next += footer.row_groups[chunk.row_group as usize];
        }
    }
    let numbered = "SELECT d, p, file_row_number FROM t_numbered WHERE p > 1000";
    let answer = &duckdb_answers(&path, "scan_task_row_ids", &[numbered])[0];
    let answer: serde_json::Value = serde_json::from_str(answer).unwrap();
    let mut expected: Vec<String> = answer["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let number = row[2].as_u64().unwrap();
            let &(row_group, start) = starts
                .iter()
                .rev()
                .find(|&&(_, start)| start <= number)
                .unwrap();
            let position = RowPosition {
                source: 3,
                row_group,
                row: number - start,
            };
            serde_json::json!([row[0], row[1], row_id(position).unwrap()]).to_string()
        })
        .collect();
    expected.sort();
    assert_eq!(got, expected);
}

/// A batch's frames go out before the scan steps on, so the task holds one batch's frames,
/// not the scan's: no run of writes carries most of the output.
#[test]
fn frames_go_out_as_the_scan_goes() {
    let path = fixture_path("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let scan = scans(&path, "SELECT * FROM t", 1).remove(0);
    let host = Host {
        part: 1000,
        ..PLAIN
    };
    let sent = run_task(&file, &scan, host).unwrap();
    assert!(
        sent.longest_write * 2 < sent.bytes,
        "{} of {} bytes",
        sent.longest_write,
        sent.bytes
    );
}

/// A row top-k's scan drops the rows its bound fails (`TopKOp::bound`) from its second row
/// group on, so it decodes its other columns only where the order key can still win, and it
/// keeps DuckDB's rows: ten rows tie at the smallest key across all three row groups, four at
/// the largest, and two keys are NULL. The key mostly rises with the row, so a descending
/// top-k finds better rows in every row group, and its bound drops none.
#[test]
fn a_topk_scan_decodes_only_rows_its_bound_keeps() {
    let path = fixture_path("ties/duckdb_ties.parquet");
    let file = std::fs::read(&path).unwrap();
    // Each query, its printed columns, and DuckDB's query with its ties broken by every result
    // column, as the planner breaks them (`tests/runtime/limit_ties.rs`).
    let queries: [(&str, &[&str], &str); 4] = [
        (
            "SELECT s, n FROM t ORDER BY e LIMIT 5",
            &["s", "n"],
            "SELECT s, n FROM t ORDER BY e, 1, 2 LIMIT 5",
        ),
        (
            "SELECT s FROM t ORDER BY e LIMIT 9",
            &["s"],
            "SELECT s FROM t ORDER BY e, 1 LIMIT 9",
        ),
        (
            "SELECT n, s FROM t ORDER BY e LIMIT 3",
            &["n", "s"],
            "SELECT n, s FROM t ORDER BY e, 1, 2 LIMIT 3",
        ),
        (
            "SELECT s, n FROM t ORDER BY e DESC LIMIT 3",
            &["s", "n"],
            "SELECT s, n FROM t ORDER BY e DESC, 1, 2 LIMIT 3",
        ),
    ];
    let duck: Vec<&str> = queries.iter().map(|(_, _, duck)| *duck).collect();
    let answers = duckdb_answers(&path, "limit_ties_rows", &duck);
    let (_, footer) = open_plan(&path).unwrap();
    for ((sql, names, _), expected) in queries.iter().zip(&answers) {
        let scan = scans(&path, sql, 1).remove(0);
        let sent = run_task(&file, &scan, PLAIN).unwrap();
        // The printed columns of the rows the scan keeps: the whole answer, on one node.
        let columns = sent_columns(&scan.program);
        let printed: Vec<ResultColumn> = names
            .iter()
            .map(|name| columns.iter().find(|c| c.name == *name).unwrap().clone())
            .collect();
        let rows = json_rows(&rows_json(&printed, &sent.frames, 0).unwrap(), true);
        assert_eq!(rows, json_rows(expected, true), "{sql}");
        if sql.contains("DESC") {
            continue;
        }
        // `e` is read whole; the others in the first row group, and in the others where `e`
        // can still win, here at most a fifth of the rows. Unbounded, they read every row.
        let others = printed.len() as u64;
        let most = footer.rows + others * (footer.row_groups[0] + footer.rows / 5);
        assert!(
            sent.counters.rows_decoded <= most,
            "{sql}: {} rows decoded, at most {most} of {}",
            sent.counters.rows_decoded,
            (others + 1) * footer.rows
        );
    }
}

/// A row top-k's scan passes over unread each row group its bound leaves no row of, by the
/// footer bounds of its first key (`ParquetScan::bound`), and keeps DuckDB's rows. The key's
/// row groups hold 1000..=1999, 0..=999 and 2000..=2999, ten NULLs each; written by DuckDB:
///
/// ```sql
/// COPY (SELECT CASE WHEN i % 211 = 17 THEN NULL
///                   ELSE [1000, 0, 2000][i // 2048 + 1] + (i * 37) % 1000 END AS e,
///              's' || ((i * 7919) % 613) AS s, i AS n
///       FROM range(6144) r(i) ORDER BY i)
/// TO 'duckdb_ranges.parquet' (FORMAT parquet, ROW_GROUP_SIZE 2048, COMPRESSION snappy)
/// ```
///
/// The scan queues one row group until its first bound, which then passes over the third
/// ascending and the second descending, though the scanner's window holds all three: the scan
/// decodes two of the three.
#[test]
fn a_topk_scan_passes_over_the_row_groups_its_bound_excludes() {
    let path = fixture_path("ranges/duckdb_ranges.parquet");
    let file = std::fs::read(&path).unwrap();
    let queries: [(&str, &[&str], &str); 3] = [
        (
            "SELECT s, n FROM t ORDER BY e LIMIT 5",
            &["s", "n"],
            "SELECT s, n FROM t ORDER BY e, 1, 2 LIMIT 5",
        ),
        (
            "SELECT s, e FROM t ORDER BY e DESC LIMIT 4",
            &["s", "e"],
            "SELECT s, e FROM t ORDER BY e DESC, 1, 2 LIMIT 4",
        ),
        (
            "SELECT n FROM t WHERE s <> 's1' ORDER BY e LIMIT 3",
            &["n"],
            "SELECT n FROM t WHERE s <> 's1' ORDER BY e, 1 LIMIT 3",
        ),
    ];
    let duck: Vec<&str> = queries.iter().map(|(_, _, duck)| *duck).collect();
    let answers = duckdb_answers(&path, "scan_task_ranges", &duck);
    let (_, footer) = open_plan(&path).unwrap();
    for ((sql, names, _), expected) in queries.iter().zip(&answers) {
        let scan = scans(&path, sql, 1).remove(0);
        assert!(
            scan.program.source.input.parquet().unwrap().scan.window >= 3,
            "a window of every row group"
        );
        let sent = run_task(&file, &scan, PLAIN).unwrap();
        let columns = sent_columns(&scan.program);
        let printed: Vec<ResultColumn> = names
            .iter()
            .map(|name| columns.iter().find(|c| c.name == *name).unwrap().clone())
            .collect();
        let rows = json_rows(&rows_json(&printed, &sent.frames, 0).unwrap(), true);
        assert_eq!(rows, json_rows(expected, true), "{sql}");
        let read = footer.rows - footer.row_groups[2];
        assert!(
            sent.counters.rows_decoded
                <= read * scan.program.source.input.row_groups()[0].chunks.len() as u64,
            "{sql}: {} rows decoded, of two row groups' {read}",
            sent.counters.rows_decoded,
        );
    }
}
