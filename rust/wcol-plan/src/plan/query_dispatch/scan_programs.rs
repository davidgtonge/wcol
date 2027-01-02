//! Each node's scan program, its scanner sized to the planner's reads and the memory its host
//! gives a scan.

use super::{computed_catalog_column, lower_rows, row_id_catalog_column, NodeProgram, Table};
use crate::plan::execution_graph::{TaskWork, WorkGroup};
use crate::plan::logical::WcolLogicalPlan;
use crate::plan::physical_plan::{
    may_be_infinite, row_id_column, rows_kept, PhysicalPlannerConfig, ReadWindow, ScanPlan, Shape,
    MAX_GAP_BYTES, MAX_REQUEST_BYTES, WINDOW_BUFFERS,
};
use crate::plan::refusal::Refusal;
use crate::plan::scans::{best_first, node_scans, scan_output, sharing, top_k_ranges};
use crate::plan::table_files::TableFiles;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::types::NodeId;
#[cfg(feature = "csv")]
use wcol_exec::tasks::scan::program::csv;
use wcol_exec::tasks::scan::program::ingest::IngestGroup;
use wcol_exec::tasks::scan::program::scanner::{
    chunk_columns, groups_footer, size_scan, Dictionaries, Reads, ScannerSettings, Unscannable,
    SCAN_BYTES_LIMIT,
};
#[cfg(feature = "vortex")]
use wcol_exec::tasks::scan::program::vortex;
use wcol_exec::tasks::scan::program::{
    groups_bytes, lent_columns, Keep, RowGroups, ScanInput, ScanOutput, ScanProgram, ScanSource,
};
use wcol_exec::tasks::scan::task::{listed_bytes, task_bytes};
use wcol_exec::transport::port_budget::Slots;

/// The planner's fetch settings for a scan of `groups`, as the scanner takes them: its window,
/// split into a buffer for each column it reads and the reads ahead where the host reads
/// ahead so ([`ReadWindow::ahead`]), at most [`WINDOW_BUFFERS`].
fn scan_reads(config: &PhysicalPlannerConfig, groups: &[IngestGroup]) -> Reads {
    let ReadWindow { reads, ahead } = config.read_window;
    // One buffer asks for no split: the window's own reads.
    let buffers = ahead.map_or(1, |ahead| chunk_columns(groups).len().saturating_add(ahead));
    Reads {
        window: reads,
        read_bytes: MAX_REQUEST_BYTES,
        gap_bytes: MAX_GAP_BYTES,
        buffers: buffers.min(WINDOW_BUFFERS) as u32,
    }
}

/// The scan of `groups`, holding its dictionaries as `held`, sized from their chunks in at
/// most `limit` bytes.
fn size_groups(
    groups: &[IngestGroup],
    row_id: Option<u32>,
    catalog: &[CatalogColumn],
    reads: Reads,
    batch_rows: u32,
    held: Dictionaries,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    let footer = groups_footer(groups, row_id, catalog)?;
    size_scan(&footer, reads, batch_rows as usize, held, limit)
}

/// Whether the scanner scans `logical`, a row query, in one pass with room for each page and
/// dictionary bound: whether one node scanning every row group it reads gets the footer's bounds
/// within the limit. A plan over more nodes needs no more on any node, and the node holding the row
/// group that needs the most needs as much. `false` too when the scanner cannot be sized for it,
/// which planning the scan reports.
pub(crate) fn scans_whole(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<bool> {
    let one_node = PhysicalPlannerConfig {
        max_nodes: 1,
        ..config.clone()
    };
    let plan = lower_rows(logical, table, &one_node)?;
    // One pass returns rows, and a rows scan copies its dictionaries.
    let held = Dictionaries::Copied;
    let batch_rows = batch_kept(&plan, batch_rows);
    Ok(plan.scans.values().all(|scan| {
        let groups = &scan.groups;
        let reads = scan_reads(config, groups);
        let sized =
            |limit| size_groups(groups, None, &table.catalog, reads, batch_rows, held, limit);
        matches!((sized(SCAN_BYTES_LIMIT), sized(usize::MAX)), (Ok(scan), Ok(bounds)) if scan == bounds)
    }))
}

/// The bytes a scan's combiner holds before it sends its groups on. Linear memory never
/// shrinks, so a flush's peak is the scan's: at 16 MiB, scans combining URLs ran out of memory
/// beside their pipes.
pub(crate) const COMBINER_BYTES: u64 = 4 * 1024 * 1024;

/// Rows in the batches of `plan`'s scans, at most `most`: few where a scan ends after a few rows,
/// all of which pass, as it holds a batch of every column it reads.
fn batch_kept(plan: &ScanPlan, most: u32) -> u32 {
    const FEWEST: u64 = 1024;
    let keep = match &plan.shape {
        Shape::Rows {
            windows,
            sort,
            limit,
            ..
        } if plan.filter.is_empty() => rows_kept(windows, sort, *limit),
        _ => Keep::All,
    };
    match keep {
        Keep::Any(n) => u32::try_from(n.max(FEWEST)).map_or(most, |rows| rows.min(most)),
        Keep::All | Keep::Top(_) | Keep::First(_) | Keep::Bits(_) => most,
    }
}

/// What sizes a scan: the rows a batch may hold, the planner's reads, and the memory its floor
/// must fit, if its host has a budget.
#[derive(Clone, Copy)]
struct Sizing<'a> {
    batch_rows: u32,
    config: &'a PhysicalPlannerConfig,
    memory: Option<usize>,
}

/// The scan task program for `source`, `node`'s scan of `plan`, or why the task cannot run it.
/// A job it cannot run fails here, before its graph is built. A scanner is sized here
/// ([`size_scanner`]): its output says how it holds its dictionaries, and the output reads the
/// source's columns.
fn scan_program(
    plan: &ScanPlan,
    node: NodeId,
    source: ScanSource,
    computed: &[Computed],
    catalog: &[CatalogColumn],
    sizing: Sizing<'_>,
    results: &[ResultColumn],
) -> WcolResult<ScanProgram> {
    let lent = lent_columns(source.input.columns(), computed);
    let output = scan_output(
        &plan.shape,
        &lent,
        computed,
        catalog,
        COMBINER_BYTES,
        results,
    )?;
    let batch_rows = batch_kept(plan, sizing.batch_rows);
    let mut program = ScanProgram {
        batch_rows,
        catalog: catalog.to_vec(),
        source,
        computed: computed.to_vec(),
        filter: plan.filter.clone(),
        output,
    };
    wcol_exec::tasks::scan::task::check(&program).map_err(Refusal::ScanTask)?;
    let scan = match &program.source.input {
        ScanInput::Parquet(parquet) => size_scanner(&program, &parquet.groups, sizing),
        #[cfg(feature = "csv")]
        ScanInput::Csv(input) => {
            program.batch_rows = csv::batch_rows(input.columns.len(), batch_rows);
            Ok(ScannerSettings::default())
        }
        #[cfg(feature = "native")]
        ScanInput::Held(_) => Ok(ScannerSettings::default()),
        #[cfg(feature = "vortex")]
        ScanInput::Vortex(input) => {
            program.batch_rows = vortex::batch_rows(input.file.columns.len(), batch_rows);
            size_vortex(&mut program, sizing.memory).map(|()| ScannerSettings::default())
        }
    };
    // The planner sized the scan from footers it checked: what is left is what the scanner
    // cannot scan.
    let scan = scan.map_err(|err| err.context(format_args!("node {}", node.0)))?;
    if let Some(parquet) = program.source.input.parquet_mut() {
        parquet.scan = scan;
    }
    Ok(program)
}

/// The settings of `program`'s scanner of `groups`: it holds at most [`SCAN_BYTES_LIMIT`], or
/// less if the scan's floor must fit `memory` ([`fit_scan`]), its read window shrinking with its
/// limit.
fn size_scanner(
    program: &ScanProgram,
    groups: &[IngestGroup],
    sizing: Sizing<'_>,
) -> WcolResult<ScannerSettings> {
    let reads = scan_reads(sizing.config, groups);
    let size = |limit: usize| {
        // At most the window given, so it fits in a u32.
        let window = (reads.window as usize * limit / SCAN_BYTES_LIMIT).max(1) as u32;
        size_groups(
            groups,
            program.row_id(),
            &program.catalog,
            Reads { window, ..reads },
            program.batch_rows,
            program.output.dictionaries(),
            limit,
        )
    };
    let limit = match sizing.memory {
        Some(memory) => fit_scan(memory, |limit| {
            let mut sized = program.clone();
            let (Some(parquet), Ok(scan)) = (sized.source.input.parquet_mut(), size(limit)) else {
                return Ok(None);
            };
            parquet.scan = scan;
            scan_floor(&sized).map(Some)
        })?,
        None => SCAN_BYTES_LIMIT,
    };
    Ok(size(limit)?)
}

#[cfg(feature = "vortex")]
/// Say what `program`'s scanner of a Vortex file may hold: its segments, a batch and room for text
/// and dictionaries, or as much of that as its floor has in `memory`. An error says which column's
/// segment does not fit, as the host would know of the whole floor alone.
fn size_vortex(program: &mut ScanProgram, memory: Option<usize>) -> WcolResult<()> {
    let beside = scan_floor(program)?;
    let batch_rows = program.batch_rows as usize;
    let ScanInput::Vortex(input) = &mut program.source.input else {
        return Err("a Vortex scanner for another input".into());
    };
    let has = memory.map_or(usize::MAX, |memory| memory.saturating_sub(beside));
    let least = input.file.least_bytes(batch_rows, has)?;
    let bytes = least
        .saturating_add(vortex::values_room(&input.file))
        .min(has);
    input.memory_bytes = bytes as u64;
    Ok(())
}

/// The floor a host reserves for `program` ([`task_bytes`]), or `usize::MAX` if that is past
/// counting, which is a limit of WCOL's. A program that has none is the planner's bug.
fn scan_floor(program: &ScanProgram) -> WcolResult<usize> {
    // A host reserves a slot for each of the scan's outputs.
    let outputs = match &program.output {
        ScanOutput::Combine(combines) => combines.iter().map(|c| c.partitions as usize).sum(),
        ScanOutput::Rows(_) => 1,
    };
    let floor = task_bytes(program, Slots::for_ports(0, outputs), outputs);
    match floor.map_err(WcolError::from) {
        Err(why) if why.class() == ErrorClass::Refused => Ok(usize::MAX),
        floor => floor,
    }
}

/// The largest scanner limit, in whole MiB up to [`SCAN_BYTES_LIMIT`], at which a scan's
/// `floor` is within `memory`. A limit the scanner cannot scan within (`None`) counts as
/// fitting, as a floor only grows with its limit. If none fits, the scanner keeps its own
/// limit, and the host refuses the floors.
fn fit_scan(
    memory: usize,
    floor: impl Fn(usize) -> WcolResult<Option<usize>>,
) -> WcolResult<usize> {
    const MIB: usize = 1 << 20;
    let fits = |mib: usize| -> WcolResult<bool> {
        Ok(floor(mib * MIB)?.is_none_or(|floor| floor <= memory))
    };
    let most = SCAN_BYTES_LIMIT / MIB;
    if fits(most)? {
        return Ok(SCAN_BYTES_LIMIT);
    }
    // `fits(low)` (a limit of nothing scans nothing) and not `fits(high)`.
    let (mut low, mut high) = (0, most);
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if fits(mid)? {
            low = mid;
        } else {
            high = mid;
        }
    }
    Ok(match low {
        0 => SCAN_BYTES_LIMIT,
        mib => mib * MIB,
    })
}

/// The scan program of each node of `plan` over `table`, sized for the scanner. `results` are
/// the plan's result columns, which scans that write their rows as Parquet write.
pub(crate) fn node_programs(
    plan: &ScanPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    results: &[ResultColumn],
) -> WcolResult<Vec<NodeProgram>> {
    let objects = table.files.objects();
    let mut catalog = table.catalog.clone();
    let row_id = row_id_column(catalog.len()).filter(|column| plan.columns.contains(column));
    // Computed columns are numbered after the row id, which keeps its place without them.
    if row_id.is_some() || !plan.computed.is_empty() {
        catalog.push(row_id_catalog_column());
    }
    let range = |id| table.metadata.leaf(id)?.int_range;
    let infinite = |id, ticks| may_be_infinite(id, ticks, &plan.computed, &range);
    for column in &plan.computed {
        let entry = computed_catalog_column(column, &catalog, infinite)?;
        catalog.push(entry);
    }
    let computed: Vec<Computed> = row_id
        .map(|id| Computed {
            id,
            expr: ColumnExpr::RowId,
        })
        .into_iter()
        .chain(plan.computed.iter().cloned())
        .collect();
    // Uncompressed bytes are the decode work; compressed sizes hide dense string columns, so they
    // weigh only a chunk whose footer gives no other. Found
    // by search, as a footer's chunks are in row group and leaf order: only the scanned chunks
    // are looked up, where a map of every chunk took most of a small query's plan.
    let cost = |source: u16, row_group, leaf| {
        let Some((_, footer)) = objects.get(usize::from(source)) else {
            return 0;
        };
        footer
            .chunks
            .binary_search_by_key(&(row_group, leaf), |chunk| (chunk.row_group, chunk.leaf))
            .map_or(0, |at| footer.chunks[at].pages.weight())
    };
    let columns = plan.columns.len();
    let list = (plan.scans.values())
        .map(|scan| listed_bytes(&scan.groups, columns) + groups_bytes(&scan.groups))
        .sum();
    let sharing = sharing(config, plan.scans.len(), list);
    let scans = node_scans(&plan.scans, &cost, sharing)?;
    let memory = config.memory.map(|memory| match plan.shape {
        Shape::Parts { .. } => memory.row_scan(),
        _ => memory.scans / scans.len().max(1),
    });
    scans
        .into_iter()
        .map(|scan| {
            let node = scan.node;
            let mut own_units = scan.own_units;
            let source = ScanSource {
                input: match &table.files {
                    // Unsized until `scan_program` decides the scan's output.
                    TableFiles::Parquet(_) => ScanInput::Parquet(RowGroups {
                        groups: scan.groups,
                        scan: ScannerSettings::default(),
                    }),
                    #[cfg(feature = "csv")]
                    TableFiles::Csv(csv) => ScanInput::Csv(csv.input(&plan.columns)),
                    #[cfg(feature = "native")]
                    TableFiles::Held(held) => ScanInput::Held(held.input(&plan.columns)?),
                    #[cfg(feature = "vortex")]
                    TableFiles::Vortex(vortex) => ScanInput::Vortex(vortex.input(&plan.columns)),
                },
                claim_units: scan.claim_units,
            };
            let sizing = Sizing {
                batch_rows,
                config,
                memory,
            };
            let mut program =
                scan_program(plan, node, source, &computed, &catalog, sizing, results)?;
            top_k_ranges(&mut program, &table.metadata.objects);
            best_first(&mut own_units, &mut program);
            // Planned over its table's objects alone, it reads them where they stand in the job.
            program.source.shift(table.first_source)?;
            // The first object of those whose scans share units, which no other such scans read.
            let source = program.source.input.source();
            let work = source
                .filter(|_| !own_units.is_empty())
                .map(|source| TaskWork {
                    group: WorkGroup::of(source),
                    own_units,
                });
            Ok(NodeProgram {
                node,
                program,
                request_count: scan.request_count,
                fetched_bytes: scan.fetched_bytes,
                work,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_aggregate::combine::Route;
    use wcol_exec::program::types::{AggExpr, AggKind};
    use wcol_exec::tasks::scan::program::ingest::IngestGroupChunk;
    use wcol_exec::tasks::scan::program::Combine;
    use wcol_parquet::footer::PageRanges;

    const MIB: usize = 1 << 20;

    /// A row group of one row of `columns` columns.
    fn group(columns: u32) -> IngestGroup {
        let chunk = |column| IngestGroupChunk {
            column,
            // After the file's magic.
            offset: 4,
            codec: 0,
            length: 1,
            uncompressed: std::num::NonZeroU64::new(1),
            encodings: None,
            page_ranges: PageRanges::Believed,
            dictionary_bytes: None,
            int_range: None,
        };
        IngestGroup {
            source: 0,
            row_group: 0,
            rows: 1,
            chunks: (0..columns).map(chunk).collect(),
            deleted: Default::default(),
            constants: Default::default(),
        }
    }

    #[test]
    fn a_scan_keeps_the_largest_limit_whose_floor_fits() {
        let fit_scan = |memory, floor: &dyn Fn(usize) -> Option<usize>| {
            super::fit_scan(memory, |limit| Ok(floor(limit))).unwrap()
        };
        // A floor of its limit and 10 MiB besides fits 40 MiB at 30.
        assert_eq!(
            fit_scan(40 * MIB, &|limit| Some(limit + 10 * MIB)),
            30 * MIB
        );
        // Its own limit, when that fits.
        assert_eq!(fit_scan(usize::MAX, &Some), SCAN_BYTES_LIMIT);
        // Limits the scanner cannot scan within fit: 20 MiB is the largest of twice its limit.
        let floor = |limit: usize| (limit >= 5 * MIB).then_some(2 * limit);
        assert_eq!(fit_scan(40 * MIB, &floor), 20 * MIB);
        // None fits: its own limit, for the host to refuse.
        assert_eq!(fit_scan(MIB, &|limit| Some(limit + MIB)), SCAN_BYTES_LIMIT);
    }

    /// A program that no scan runs has no floor: its error is told, not taken for a floor that
    /// fits no memory.
    #[test]
    fn a_scan_without_a_floor_is_not_too_large() {
        let sum = AggExpr::of(AggKind::Sum, 9);
        let combine = Combine {
            group_by: Vec::new(),
            aggregates: vec![sum],
            partitions: 1,
            route: Route::Key,
            table_bytes: COMBINER_BYTES,
            smallest: None,
        };
        let (groups, catalog) = ([group(1)], vec![row_id_catalog_column()]);
        let reads = scan_reads(&PhysicalPlannerConfig::default(), &groups);
        let held = Dictionaries::Lent;
        let scan = size_groups(&groups, None, &catalog, reads, 1, held, SCAN_BYTES_LIMIT);
        let program = ScanProgram {
            batch_rows: 1,
            catalog,
            source: ScanSource {
                input: ScanInput::Parquet(RowGroups {
                    groups: groups.into(),
                    scan: scan.unwrap(),
                }),
                claim_units: Vec::new(),
            },
            computed: Vec::new(),
            filter: Vec::new(),
            output: ScanOutput::Combine(vec![combine]),
        };
        let why = scan_floor(&program).unwrap_err();
        assert_eq!(why.class(), ErrorClass::Bug);
        assert!(why.to_string().contains("NoSuchColumn(9)"), "{why}");
    }

    /// A scan's window holds its reads' bytes, split into a buffer for each column it
    /// reads and the reads ahead: on the native host two reads, on R2 eight.
    #[test]
    fn a_scan_splits_its_window_into_a_buffer_a_column_and_its_reads_ahead() {
        let window = |columns: u32, read_window| {
            let groups = [group(columns)];
            let config = PhysicalPlannerConfig {
                read_window,
                ..PhysicalPlannerConfig::default()
            };
            let reads = scan_reads(&config, &groups);
            (reads.window, reads.buffers)
        };
        // Native: two reads' bytes, in a buffer a column and one ahead.
        let native = ReadWindow::NATIVE;
        assert_eq!(window(1, native), (2, 2));
        assert_eq!(window(3, native), (2, 4));
        assert_eq!(window(105, native), (2, 8));
        // R2, and a read-back: the window's own reads, unsplit.
        let r2 = ReadWindow::R2;
        assert_eq!((window(1, r2), window(105, r2)), ((8, 1), (8, 1)));
        let read_back = ReadWindow {
            ahead: None,
            ..native
        };
        assert_eq!(window(105, read_back), (2, 1));
    }
}
