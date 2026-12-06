//! Scanner v2 as a fragment graph's source, driven as a host drives it: claims answered in
//! any order, reads finished out of order and in parts, and reads or claims given up on.
//! The groups are the engine scanner's.

use std::collections::VecDeque;
use std::path::PathBuf;

use wcol::exec::colocated_plan::open_fragment_graph;
use wcol::exec::{GraphPump, LinearColocatedGraph};
use wcol::formats::parquet::open_plan;
use wcol::ops::parquet_source::{CLAIM_SOURCE, NO_UNIT};
use wcol::plan::sql_parser::{Column, ColumnKind};
use wcol::plan::{
    catalog_from_footer, lower_sql_v0_to_logical, lower_to_physical, node_fragments, NodeFragment,
    NodeId, ParquetMetadataCatalog, PhysicalPlannerConfig,
};
use wcol::program::scan_v2::{Scan, ScanV2};
use wcol::program::{ClaimUnit, FragmentStep};
use wcol::stream::partial_wcs::partial_state_to_wcs_payload;
use wcol::stream::partials::partial_snapshot_from_wire;
use wcol::stream::WcolColumn;
use wcol::CatalogColumn;

const BATCH_ROWS: usize = 1000;

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet")
}

/// The one-node fragment of `sql` over the fixture (three row groups), and its catalog.
fn fragment(sql: &str) -> (NodeFragment, Vec<CatalogColumn>) {
    let (_file, footer) = open_plan(&fixture()).unwrap();
    let columns: Vec<Column<'static>> = footer
        .leaves
        .iter()
        .map(|leaf| Column {
            name: Box::leak(leaf.name.clone().into_boxed_str()),
            kind: ColumnKind::Number,
        })
        .collect();
    let metadata = ParquetMetadataCatalog::from_footer("t", "t.parquet", &footer);
    let config = PhysicalPlannerConfig::default();
    let logical = lower_sql_v0_to_logical(sql, &columns, "t").unwrap();
    let plan = lower_to_physical(&logical, &metadata, &[NodeId(0)], &config).unwrap();
    let mut fragments = node_fragments(&plan, config.fetch_depth).unwrap();
    let (_, fragment) = fragments.pop_first().unwrap();
    assert_eq!(fragment.decode.len(), 3);
    (fragment, catalog_from_footer(&footer))
}

/// Scanner v2's settings for the fixture: room for every page and dictionary, and `window`
/// reads and row groups.
fn v2(window: u32) -> Scan {
    Scan::V2(ScanV2 {
        page_bytes: 1 << 20,
        dictionary_bytes: 1 << 20,
        string_bytes: 1 << 20,
        window,
        read_bytes: 4 << 10,
        gap_bytes: 1 << 10,
    })
}

/// How the test host answers.
struct Host {
    /// The units to give, in order, then none.
    units: VecDeque<u32>,
    /// Give up on the first claim, which the scan then asks again.
    cancel_a_claim: bool,
    /// Give up on the first read, which fails the scan.
    cancel_a_read: bool,
    /// Each read's bytes go in parts of this size.
    part: usize,
}

/// Drive `graph` to the end of its scan. Reads wait until the scan can do nothing else, and
/// then finish newest first.
fn drive(graph: &mut LinearColocatedGraph, mut host: Host) -> Result<(), String> {
    let file = std::fs::read(fixture()).unwrap();
    let mut reads: Vec<(u32, Vec<u8>)> = Vec::new();
    loop {
        match graph.pump()? {
            GraphPump::ReadAt {
                ticket,
                source,
                offset,
                length,
            } if source == CLAIM_SOURCE => {
                assert_eq!((offset, length), (0, 4));
                if std::mem::take(&mut host.cancel_a_claim) {
                    graph.cancel_ingest_read(ticket)?;
                    continue;
                }
                let unit = host.units.pop_front().unwrap_or(NO_UNIT);
                graph.complete_ingest_read(ticket, unit.to_le_bytes().to_vec())?;
            }
            GraphPump::ReadAt {
                ticket,
                offset,
                length,
                ..
            } => {
                if std::mem::take(&mut host.cancel_a_read) {
                    graph.cancel_ingest_read(ticket)?;
                    continue;
                }
                let at = offset as usize;
                reads.push((ticket, file[at..at + length as usize].to_vec()));
            }
            GraphPump::AwaitHost => {
                let (ticket, bytes) = reads.pop().ok_or("awaits the host with no read")?;
                for part in bytes.chunks(host.part) {
                    graph.complete_ingest_read(ticket, part.to_vec())?;
                }
            }
            GraphPump::Progress => {}
            GraphPump::RowsReady => return Err("an aggregate graph queued rows".into()),
            GraphPump::Done => return Ok(()),
        }
    }
}

/// The groups `fragment` gives, as text.
fn groups(fragment: &NodeFragment, catalog: &[CatalogColumn], host: Host) -> Vec<String> {
    let mut graph =
        open_fragment_graph(BATCH_ROWS, catalog.to_vec(), fragment, Default::default()).unwrap();
    drive(&mut graph, host).unwrap();
    let wire = partial_state_to_wcs_payload(&graph.finish_partial_state().unwrap()).unwrap();
    let snap = partial_snapshot_from_wire(&wire).unwrap();
    wcol::ops::query::finalize_groups(&snap)
        .unwrap()
        .iter()
        .map(|group| format!("{group:?}"))
        .collect()
}

const SQL: &str = "SELECT d, COUNT(*), SUM(p) FROM t WHERE p > 1000 GROUP BY d";

fn plain_host() -> Host {
    Host {
        units: VecDeque::new(),
        cancel_a_claim: false,
        cancel_a_read: false,
        part: usize::MAX,
    }
}

#[test]
fn reads_finished_out_of_order_and_in_parts_give_the_engines_groups() {
    let (engine, catalog) = fragment(SQL);
    let expected = groups(&engine, &catalog, plain_host());
    assert!(expected.len() > 10);
    let mut scan = engine.clone();
    scan.scan = v2(4);
    for part in [usize::MAX, 1000, 7] {
        let host = Host {
            part,
            ..plain_host()
        };
        assert_eq!(groups(&scan, &catalog, host), expected, "parts of {part}");
    }
}

#[test]
fn claimed_units_are_scanned_in_the_order_given_even_when_larger_than_the_room() {
    let (engine, catalog) = fragment(SQL);
    let expected = groups(&engine, &catalog, plain_host());
    let mut scan = engine.clone();
    let rows = |at: usize| engine.decode[at].row_group;
    scan.claim_units = vec![
        ClaimUnit {
            id: 1,
            row_groups: vec![rows(0), rows(2)],
        },
        ClaimUnit {
            id: 2,
            row_groups: vec![rows(1)],
        },
    ];
    // One row group at a time: the two-group unit is given across two asks.
    scan.scan = v2(1);
    let host = Host {
        units: VecDeque::from([2, 1]),
        cancel_a_claim: true,
        ..plain_host()
    };
    assert_eq!(groups(&scan, &catalog, host), expected);
    // A scan given no unit reads nothing.
    let mut graph =
        open_fragment_graph(BATCH_ROWS, catalog.clone(), &scan, Default::default()).unwrap();
    drive(&mut graph, plain_host()).unwrap();
    assert!(graph.aggregate_passed_rows() == Some(0));
}

#[test]
fn a_read_the_host_gives_up_on_fails_the_scan() {
    let (mut scan, catalog) = fragment(SQL);
    scan.scan = v2(4);
    let mut graph = open_fragment_graph(BATCH_ROWS, catalog, &scan, Default::default()).unwrap();
    let host = Host {
        cancel_a_read: true,
        ..plain_host()
    };
    let err = drive(&mut graph, host).unwrap_err();
    assert!(err.contains("scanner v2: Read("), "{err}");
}

/// Each row's id, by row: a scan's ids, read with its rows, from a fragment that keeps every
/// row `p > 1000` passes.
fn row_ids(fragment: &NodeFragment, catalog: &[CatalogColumn], id: u32) -> Vec<i64> {
    let mut graph =
        open_fragment_graph(BATCH_ROWS, catalog.to_vec(), fragment, Default::default()).unwrap();
    drive(&mut graph, plain_host()).unwrap();
    graph.flush_row_ops().unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = graph.pop_row_batch() {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let values = view
            .columns
            .iter()
            .find_map(|column| match column {
                WcolColumn::I64 { column, values, .. } if *column == id => Some(*values),
                _ => None,
            })
            .expect("a row-id column");
        ids.extend_from_slice(&values[..view.row_count]);
    }
    ids
}

/// Scanner v2 fills each row's id as the engine's scanner does: its source, its row group in
/// the file, and its row in that group, through every batch of every row group.
#[test]
fn row_ids_are_the_engines() {
    let (mut engine, catalog) = fragment("SELECT d, p FROM t WHERE p > 1000");
    engine
        .steps
        .retain(|step| matches!(step, FragmentStep::Filter(_)));
    let id = catalog.len() as u32;
    engine.row_id = Some(id);
    engine.source = 3;
    let expected = row_ids(&engine, &catalog, id);
    assert!(expected.len() > 5000, "{} rows", expected.len());
    let mut scan = engine.clone();
    scan.scan = v2(4);
    assert_eq!(row_ids(&scan, &catalog, id), expected);
}
