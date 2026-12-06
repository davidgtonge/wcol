//! The scan task against the old host: each node fragment of a row query, sized for scanner
//! v2, sends the rows that GraphHost's graph gets from the engine's scanner, however its host
//! answers (`docs/scan-task.md`, step 2).

use std::collections::VecDeque;
use std::path::{Path, PathBuf};

use wcol::exec::colocated_plan::open_fragment_graph;
use wcol::exec::operators::RowBatchWcsIngress;
use wcol::exec::GraphPump;
use wcol::formats::parquet::open_plan;
use wcol::ops::parquet_source::{CLAIM_SOURCE, NO_UNIT};
use wcol::plan::{plan_query_job, PhysicalPlannerConfig, QueryDispatch};
use wcol::program::{decode_node_fragment_program, NodeFragment, ParquetScanner, Scan};
use wcol::stream::{DictEntries, OwnedWcolBatch, WcolColumn};
use wcol::CatalogColumn;
use wcol_engine_v2::scan_task::program::{
    decode_scan_program, encode_scan_program, scan_program, ScanProgram,
};
use wcol_engine_v2::scan_task::task::{Action, ScanTask};

const BATCH_ROWS: u32 = 1000;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

/// One node fragment of `sql` over `path`, sized for scanner v2, with its catalog.
struct Node {
    catalog: Vec<CatalogColumn>,
    fragment: NodeFragment,
}

fn nodes(path: &Path, sql: &str, nodes: u32) -> Vec<Node> {
    let (_, footer) = open_plan(path).unwrap();
    let config = PhysicalPlannerConfig {
        parquet_scanner: ParquetScanner::V2,
        ..PhysicalPlannerConfig::for_coordinator(nodes)
    };
    let (dispatch, _, _) = plan_query_job(sql, &[("t", &footer)], nodes, BATCH_ROWS, &config)
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    let QueryDispatch::Rows { nodes, .. } = dispatch else {
        panic!("{sql}: a row query");
    };
    nodes
        .iter()
        .map(|node| {
            let (_, catalog, fragment) = decode_node_fragment_program(&node.program).unwrap();
            Node { catalog, fragment }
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

/// The units a node claims: its fragment's, in order, then none.
fn units(fragment: &NodeFragment) -> VecDeque<u32> {
    fragment.claim_units.iter().map(|unit| unit.id).collect()
}

/// The program the planner's fragment becomes, through its wire.
fn program(node: &Node) -> ScanProgram {
    let program = scan_program(BATCH_ROWS, &node.catalog, &node.fragment, 0).unwrap();
    let bytes = encode_scan_program(&program);
    let mut cur = wcol::program::PlanCursor::new(&bytes[6..]);
    decode_scan_program(&mut cur).unwrap()
}

/// What a scan task sent: its rows, its bytes, and the most it wrote without a step between.
struct Sent {
    rows: Vec<String>,
    bytes: usize,
    longest_write: usize,
}

fn task_rows(file: &[u8], node: &Node, host: Host) -> Result<Vec<String>, String> {
    run_task(file, node, host).map(|sent| sent.rows)
}

/// Run `node`'s scan task to its end: reads wait until the task can do nothing else, then
/// finish newest first; frames go through the port's slot to the coordinator's ingress.
fn run_task(file: &[u8], node: &Node, mut host: Host) -> Result<Sent, String> {
    let mut task = ScanTask::open(&program(node), host.slot).map_err(|err| err.to_string())?;
    let mut units = units(&node.fragment);
    let mut reads: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut slot = vec![0; host.slot];
    let mut sent = Vec::new();
    let mut ingress = RowBatchWcsIngress::new();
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
                task.complete_read(ticket, &unit.to_le_bytes())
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
                let n = task.write(port, &mut slot).map_err(|err| err.to_string())?;
                assert!(n > 0, "a write with nothing to write");
                bytes += n;
                run += n;
                longest_write = longest_write.max(run);
                sent.extend_from_slice(&slot[..n]);
                let used = ingress.feed(&sent).map_err(|err| err.to_string())?;
                sent.drain(..used);
            }
            Action::Progress => {}
            Action::Wait => {
                let (ticket, bytes) = reads.pop().ok_or("waits with no read")?;
                for part in bytes.chunks(host.part) {
                    task.complete_read(ticket, part)
                        .map_err(|err| err.to_string())?;
                }
            }
            Action::Finished => break,
        }
    }
    assert!(sent.is_empty() && reads.is_empty());
    ingress.finish_feed().map_err(|err| err.to_string())?;
    Ok(Sent {
        rows: rows(&ingress.take_batches()),
        bytes,
        longest_write,
    })
}

/// The rows GraphHost's graph gives for `node` with the engine's scanner.
fn old_host_rows(file: &[u8], node: &Node) -> Vec<String> {
    let fragment = NodeFragment {
        scan: Scan::Engine,
        ..node.fragment.clone()
    };
    let mut graph = open_fragment_graph(
        BATCH_ROWS as usize,
        node.catalog.clone(),
        &fragment,
        Default::default(),
    )
    .unwrap();
    let mut units = units(&fragment);
    let mut batches = Vec::new();
    loop {
        match graph.pump().unwrap() {
            GraphPump::ReadAt { ticket, source, .. } if source == CLAIM_SOURCE => {
                let unit = units.pop_front().unwrap_or(NO_UNIT);
                graph
                    .complete_ingest_read(ticket, unit.to_le_bytes().to_vec())
                    .unwrap();
            }
            GraphPump::ReadAt {
                ticket,
                offset,
                length,
                ..
            } => {
                let at = offset as usize;
                graph
                    .complete_ingest_read(ticket, file[at..at + length as usize].to_vec())
                    .unwrap();
            }
            GraphPump::Progress | GraphPump::RowsReady => {}
            GraphPump::AwaitHost => panic!("every read is answered at once"),
            GraphPump::Done => break,
        }
        batches.extend(std::iter::from_fn(|| graph.pop_row_batch()));
    }
    graph.flush_row_ops().unwrap();
    batches.extend(std::iter::from_fn(|| graph.pop_row_batch()));
    rows(&batches)
}

/// Each selected row as text: every column's id and value.
fn rows(batches: &[OwnedWcolBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        for row in 0..view.row_count {
            if batch
                .selection_mask()
                .is_some_and(|mask| !mask.is_selected(row))
            {
                continue;
            }
            let values: Vec<String> = view.columns.iter().map(|c| value(c, row)).collect();
            out.push(values.join(" "));
        }
    }
    out
}

fn value(column: &WcolColumn<'_>, row: usize) -> String {
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    match *column {
        WcolColumn::I64 {
            column,
            values,
            nulls,
        } => format!(
            "{column}={}",
            present(nulls, row, || values[row].to_string())
        ),
        WcolColumn::F64 {
            column,
            values,
            nulls,
        } => format!(
            "{column}={}",
            present(nulls, row, || values[row].to_string())
        ),
        WcolColumn::Utf8 {
            column,
            offsets,
            bytes,
            nulls,
        } => format!(
            "{column}={}",
            present(nulls, row, || text(
                &bytes[offsets[row] as usize..offsets[row + 1] as usize]
            ))
        ),
        WcolColumn::DictId {
            column,
            ids,
            nulls,
            dictionary,
        } => format!(
            "{column}={}",
            present(nulls, row, || {
                let id = ids[row] as usize;
                match &dictionary.entries {
                    DictEntries::Int(values) => values[id].to_string(),
                    DictEntries::Float(values) => values[id].to_string(),
                    DictEntries::Bytes { offsets, bytes } => {
                        text(&bytes[offsets[id] as usize..offsets[id + 1] as usize])
                    }
                }
            })
        ),
    }
}

fn present(nulls: &[u8], row: usize, value: impl FnOnce() -> String) -> String {
    if nulls.get(row).is_some_and(|&present| present == 0) {
        "NULL".into()
    } else {
        value()
    }
}

const QUERIES: [(&str, &str); 6] = [
    ("duckdb_nulls.parquet", "SELECT * FROM t"),
    ("duckdb_nulls.parquet", "SELECT p, d FROM t WHERE d > 30"),
    (
        "duckdb_nulls.parquet",
        "SELECT * FROM t WHERE p > 1000000 ORDER BY p DESC LIMIT 7 OFFSET 2",
    ),
    (
        "duckdb_rle_padding.parquet",
        "SELECT d FROM t WHERE p < 5000000",
    ),
    ("flat.parquet", "SELECT * FROM t ORDER BY a DESC LIMIT 3"),
    (
        "flat.parquet",
        "SELECT b, big, c FROM t WHERE e > 0 ORDER BY e LIMIT 10",
    ),
];

/// Through a filter, the engine's columns and a top-k, on one node and on three that claim
/// their units.
#[test]
fn a_scan_task_sends_the_rows_the_old_host_gives() {
    for (name, sql) in QUERIES {
        let path = fixture(name);
        let file = std::fs::read(&path).unwrap();
        for count in [1, 3] {
            let mut sent = 0;
            for node in nodes(&path, sql, count) {
                let expected = old_host_rows(&file, &node);
                sent += expected.len();
                let rows = task_rows(&file, &node, PLAIN).unwrap();
                assert_eq!(rows, expected, "{name}: {sql} on {count} nodes");
            }
            assert!(sent > 0, "{name}: {sql} on {count} nodes sends no rows");
        }
    }
}

/// Reads finished newest first and in parts, frames through a small slot, and a claim the
/// host gives up on, which is asked again.
#[test]
fn however_the_host_answers_the_rows_are_the_same() {
    let path = fixture("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let nodes = nodes(&path, "SELECT p, d FROM t WHERE d > 30", 3);
    assert!(nodes
        .iter()
        .any(|node| !node.fragment.claim_units.is_empty()));
    for node in nodes {
        let expected = old_host_rows(&file, &node);
        for (part, slot) in [(1000, 64 << 10), (7, 100)] {
            let host = Host {
                cancel_a_claim: !node.fragment.claim_units.is_empty(),
                part,
                slot,
                ..PLAIN
            };
            assert_eq!(task_rows(&file, &node, host).unwrap(), expected);
        }
    }
}

#[test]
fn a_read_the_host_gives_up_on_fails_the_task() {
    let path = fixture("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let node = nodes(&path, "SELECT * FROM t", 1).remove(0);
    let host = Host {
        cancel_a_read: true,
        ..PLAIN
    };
    let err = task_rows(&file, &node, host).unwrap_err();
    assert!(err.contains("scanner v2: Read("), "{err}");
}

/// Scanner v2 fills each row's id as the engine's scanner does: its source, its row group in
/// the file, and its row in that group, through every batch of every row group.
#[test]
fn row_ids_are_the_engines() {
    let path = fixture("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let mut node = nodes(&path, "SELECT d, p FROM t WHERE p > 1000", 1).remove(0);
    let id = node.catalog.len() as u32;
    node.fragment.row_id = Some(id);
    node.fragment.source = 3;
    let expected = old_host_rows(&file, &node);
    assert!(expected.len() > 5000, "{} rows", expected.len());
    assert!(expected[0].contains(&format!(" {id}=")), "{}", expected[0]);
    assert_eq!(task_rows(&file, &node, PLAIN).unwrap(), expected);
}

/// A batch's frames go out before the scan steps on, so the task holds one batch's frames,
/// not the scan's: no run of writes carries most of the output.
#[test]
fn frames_go_out_as_the_scan_goes() {
    let path = fixture("duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let node = nodes(&path, "SELECT * FROM t", 1).remove(0);
    let host = Host {
        part: 1000,
        ..PLAIN
    };
    let sent = run_task(&file, &node, host).unwrap();
    assert!(
        sent.longest_write * 2 < sent.bytes,
        "{} of {} bytes",
        sent.longest_write,
        sent.bytes
    );
}
