//! How each ClickBench query's node scans fit scanner v2's memory limit, from a footer alone:
//! it plans, and reads no data.
//!
//! `scan_v2_sizes <file.parquet | file.footer.bin> [nodes]` plans every query in
//! `scripts/clickbench-queries.tsv` over `nodes` slots (32, the hosted shape, by default) with
//! the engine's scanner, and sizes each node's scan as dispatch does ([`size_scan`]). For the
//! node with least room for pages it prints what the scan needs before its pages, the room the
//! limit leaves them, the footer's bound on them, and the columns. A scan "fits" when the room
//! holds the bound, is "page-limited" when a page larger than the room would fail it, and is
//! "over" when nothing is left for pages. It plans again with scanner v2 to show dispatch
//! refusing what is over.

use std::path::Path;

use wcol::formats::parquet::{open_plan, plan_footer, Plan};
use wcol::plan::{plan_query_job, PhysicalPlannerConfig};
use wcol::plan::{NodeProgram, QueryDispatch};
use wcol::program::{
    decode_node_fragment_program, fragment_footer, scan_bytes, size_scan, ParquetScanner, Reads,
    SCAN_BYTES_LIMIT,
};

/// The coordinator's batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
const MIB: f64 = (1 << 20) as f64;

fn footer(path: &Path) -> Plan {
    if path.extension().is_some_and(|ext| ext == "bin") {
        plan_footer(&std::fs::read(path).expect("read the footer")).expect("a Parquet footer")
    } else {
        open_plan(path).expect("open the Parquet file").1
    }
}

fn programs(dispatch: &QueryDispatch) -> &[NodeProgram] {
    match dispatch {
        QueryDispatch::Nodes(programs) | QueryDispatch::Parquet(programs) => programs,
        QueryDispatch::Rows { nodes, .. } => nodes,
        QueryDispatch::Partial(_) => &[],
    }
}

/// A node's scan with no limit on its pages.
struct NodeScan {
    columns: Vec<String>,
    /// What it needs before its pages.
    before_pages: usize,
    /// The footer's bound on its pages.
    pages: usize,
}

fn node_scan(program: &[u8], reads: Reads) -> Result<NodeScan, String> {
    let (batch_rows, catalog, fragment) = decode_node_fragment_program(program)?;
    let footer = fragment_footer(&fragment, &catalog).map_err(|err| err.to_string())?;
    let batch_rows = batch_rows as usize;
    let scan = size_scan(&footer, reads, batch_rows, usize::MAX).map_err(|err| err.to_string())?;
    let bytes = scan_bytes(&footer, &scan, batch_rows).map_err(|err| err.to_string())?;
    let pages = scan.page_bytes as usize;
    let name = |&id: &u32| catalog[id as usize].name.clone();
    Ok(NodeScan {
        columns: footer.columns.iter().map(name).collect(),
        before_pages: bytes - pages,
        pages,
    })
}

fn main() {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .expect("usage: scan_v2_sizes <file.parquet | file.footer.bin> [nodes]");
    let nodes: u32 = args.next().map_or(32, |n| n.parse().expect("a node count"));
    let footer = footer(Path::new(&path));
    let engine = PhysicalPlannerConfig::for_coordinator(nodes);
    let v2 = PhysicalPlannerConfig {
        parquet_scanner: ParquetScanner::V2,
        ..engine.clone()
    };
    let reads = Reads {
        window: engine.fetch_depth as u32,
        read_bytes: engine.max_request_bytes,
        gap_bytes: engine.max_gap_bytes,
    };
    let limit = SCAN_BYTES_LIMIT as f64 / MIB;
    println!(
        "query\tnodes\tcolumns\tbefore pages MiB\tpage room MiB\tpage bound MiB\t\
         limit {limit} MiB\tv2 plan\tcolumn names"
    );
    let queries = include_str!("../../../../scripts/clickbench-queries.tsv");
    for (label, sql) in queries.lines().filter_map(|line| line.split_once('\t')) {
        let plan = |config| plan_query_job(sql, &[("hits", &footer)], nodes, BATCH_ROWS, config);
        let (dispatch, _, _) = match plan(&engine) {
            Ok(planned) => planned,
            Err(err) => {
                println!("{label}\t-\t-\t-\tdoes not plan: {err}");
                continue;
            }
        };
        let scans: Result<Vec<_>, String> = programs(&dispatch)
            .iter()
            .map(|program| node_scan(&program.program, reads))
            .collect();
        let v2_plan = match plan(&v2) {
            Ok(_) => "ok".to_string(),
            Err(err) => err,
        };
        match scans {
            Ok(scans) if scans.is_empty() => {
                println!("{label}\t0\t-\t-\t-\t-\tno scan\t{v2_plan}\t-");
            }
            Ok(scans) => {
                let room = |scan: &NodeScan| SCAN_BYTES_LIMIT.saturating_sub(scan.before_pages);
                let tightest = scans.iter().min_by_key(|scan| room(scan)).unwrap();
                let verdict = match room(tightest) {
                    0 => "over",
                    room if room < tightest.pages => "page-limited",
                    _ => "fits",
                };
                let mib = |bytes: usize| bytes as f64 / MIB;
                println!(
                    "{label}\t{}\t{}\t{:.1}\t{:.1}\t{:.1}\t{verdict}\t{v2_plan}\t{}",
                    scans.len(),
                    tightest.columns.len(),
                    mib(tightest.before_pages),
                    mib(room(tightest)),
                    mib(tightest.pages),
                    tightest.columns.join(","),
                );
            }
            Err(err) => println!("{label}\t-\t-\t-\t-\t-\t{err}\t{v2_plan}\t-"),
        }
    }
}
