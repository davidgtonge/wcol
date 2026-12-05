//! How each ClickBench query's node scans fit scanner v2's memory limit, from a footer alone:
//! it plans, and reads no data.
//!
//! `scan_v2_sizes <file.parquet | file.footer.bin> [nodes]` plans every query in
//! `scripts/clickbench-queries.tsv` over `nodes` slots (32, the hosted shape, by default) with
//! scanner v2, as a JSON job plans it. A row top-k over wide rows is read late
//! ([`plan_late_pick`]): its scans are its pick's and its read-back's, the read-back sized for
//! a pick in every row group, the most any pick can make it read. For the scan with least room
//! it prints what it needs before its pages and dictionaries, and the page and dictionary
//! budgets dispatch gave it ([`size_scan`]) against the footer's bounds. A query "fits" when
//! every scan has both bounds, and is "limited" when one has less: a page or dictionary over
//! its budget would fail it. Where scanner v2 refuses a plan, the engine's plan is sized to show by how
//! much.

use std::path::Path;

use wcol::exec::operators::RowBatchWcsEgress;
use wcol::formats::parquet::{open_plan, plan_footer, Plan};
use wcol::plan::late_rows::{plan_late_pick, plan_late_read, LateRead};
use wcol::plan::{plan_query_job, ExecutionPlan, PhysicalPlannerConfig};
use wcol::plan::{NodeProgram, QueryDispatch};
use wcol::program::row_id::{row_id, RowPosition};
use wcol::program::{
    decode_node_fragment_program, fragment_footer, scan_bytes, size_scan, ParquetScanner, Reads,
    Scan, ScanV2, SCAN_BYTES_LIMIT,
};
use wcol::OwnedWcolBatch;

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

fn programs(dispatch: &QueryDispatch) -> Vec<Vec<u8>> {
    let programs: &[NodeProgram] = match dispatch {
        QueryDispatch::Nodes(programs) | QueryDispatch::Parquet(programs) => programs,
        QueryDispatch::Rows { nodes, .. } => nodes,
        QueryDispatch::Partial(_) => &[],
    };
    programs.iter().map(|p| p.program.clone()).collect()
}

/// Row frames of one row id column, `column`, naming row 0 of each of `footer`'s row groups.
fn pick_every_row_group(footer: &Plan, column: u32) -> Vec<u8> {
    let mut row_groups: Vec<u32> = footer.chunks.iter().map(|c| c.row_group).collect();
    row_groups.dedup();
    let ids: Vec<i64> = row_groups
        .iter()
        .map(|&row_group| {
            let position = RowPosition {
                source: 0,
                row_group,
                row: 0,
            };
            row_id(position).expect("a row id")
        })
        .collect();
    let mut batch = OwnedWcolBatch::empty();
    let rows = ids.len();
    batch.push_i64_column(column, ids, vec![1; rows]);
    batch.set_row_count(rows).expect("a batch");
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).expect("a frame");
    egress.push_end().expect("the end");
    let (mut frames, mut buf) = (Vec::new(), vec![0u8; 64 << 10]);
    while egress.has_pending_output() {
        let n = egress.poll_write(&mut buf).expect("frames");
        frames.extend_from_slice(&buf[..n]);
    }
    frames
}

/// The node programs `sql` runs as a JSON job (`plan_job`): a wide row top-k's pick and
/// read-back scans, or its one-pass plan's. `true` when it is read late.
fn node_programs(
    sql: &str,
    footer: &Plan,
    nodes: u32,
    config: &PhysicalPlannerConfig,
) -> Result<(Vec<Vec<u8>>, bool), String> {
    let objects = [("hits", footer)];
    let Some((pick, _, columns)) = plan_late_pick(sql, &objects, BATCH_ROWS, config)? else {
        let (dispatch, _, _) = plan_query_job(sql, &objects, nodes, BATCH_ROWS, config)?;
        return Ok((programs(&dispatch), false));
    };
    let mut scans = programs(&pick);
    let picked = pick_every_row_group(footer, columns[0].column);
    if let LateRead::Graph(
        ExecutionPlan::Graph {
            tasks,
            root_task_id,
            ..
        },
        _,
    ) = plan_late_read(sql, &objects, &picked, BATCH_ROWS, config)?
    {
        let read_back = tasks.into_iter().filter(|task| task.id != root_task_id);
        scans.extend(read_back.map(|task| task.program));
    }
    Ok((scans, true))
}

/// A node's scan: its bounds, and its budgets where scanner v2 planned it.
struct NodeScan {
    columns: Vec<String>,
    /// What it needs before its pages and dictionaries.
    fixed: usize,
    /// The footer's bounds on its pages and dictionaries.
    bounds: ScanV2,
    sized: Option<ScanV2>,
}

fn node_scan(program: &[u8], reads: Reads) -> Result<NodeScan, String> {
    let (batch_rows, catalog, fragment) = decode_node_fragment_program(program)?;
    let footer = fragment_footer(&fragment, &catalog).map_err(|err| err.to_string())?;
    let batch_rows = batch_rows as usize;
    let bounds = size_scan(&footer, reads, batch_rows, usize::MAX).map_err(|e| e.to_string())?;
    let nothing = ScanV2 {
        page_bytes: 0,
        dictionary_bytes: 0,
        ..bounds
    };
    let fixed = scan_bytes(&footer, &nothing, batch_rows).map_err(|err| err.to_string())?;
    let name = |&id: &u32| catalog[id as usize].name.clone();
    Ok(NodeScan {
        columns: footer.columns.iter().map(name).collect(),
        fixed,
        bounds,
        sized: match fragment.scan {
            Scan::V2(scan) => Some(scan),
            Scan::Engine => None,
        },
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
        "query\tscans\tcolumns\tfixed MiB\tpages MiB (budget / bound)\t\
         dictionaries MiB (budget / bound)\tlimit {limit} MiB\tcolumn names"
    );
    let mib = |bytes: u64| bytes as f64 / MIB;
    let queries = include_str!("../../../../scripts/clickbench-queries.tsv");
    for (label, sql) in queries.lines().filter_map(|line| line.split_once('\t')) {
        let plan = |config| node_programs(sql, &footer, nodes, config);
        let (planned, refused) = match plan(&v2) {
            Ok(planned) => (Ok(planned), None),
            Err(refused) => (plan(&engine), Some(refused)),
        };
        let (programs, late) = match planned {
            Ok(planned) => planned,
            Err(err) => {
                println!("{label}\t-\t-\t-\t-\t-\tdoes not plan: {err}\t-");
                continue;
            }
        };
        let label = if late {
            format!("{label} (late)")
        } else {
            label.to_string()
        };
        let scans: Vec<NodeScan> = match programs.iter().map(|p| node_scan(p, reads)).collect() {
            Ok(scans) => scans,
            Err(err) => {
                println!("{label}\t-\t-\t-\t-\t-\t{err}\t-");
                continue;
            }
        };
        let Some(tightest) = scans.iter().max_by_key(|scan| scan.fixed) else {
            println!("{label}\t0\t-\t-\t-\t-\tno scan\t-");
            continue;
        };
        let budget = |sized: Option<u64>, bound: u64| match sized {
            Some(sized) => format!("{:.1} / {:.1}", mib(sized), mib(bound)),
            None => format!("- / {:.1}", mib(bound)),
        };
        let (sized, bounds) = (tightest.sized, tightest.bounds);
        let whole = scans.iter().all(|scan| scan.sized == Some(scan.bounds));
        let verdict = match refused {
            Some(refused) => format!("over: {refused}"),
            None if whole => "fits".to_string(),
            None => "limited".to_string(),
        };
        println!(
            "{label}\t{}\t{}\t{:.1}\t{}\t{}\t{verdict}\t{}",
            scans.len(),
            tightest.columns.len(),
            mib(tightest.fixed as u64),
            budget(sized.map(|s| s.page_bytes), bounds.page_bytes),
            budget(sized.map(|s| s.dictionary_bytes), bounds.dictionary_bytes),
            tightest.columns.join(","),
        );
    }
}
