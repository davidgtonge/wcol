//! The scans of a physical plan: what each node's scan reads, how scans share
//! their work, and what every scan makes of the rows it keeps. The planner builds the scan
//! programs from them.

use crate::plan::refusal::bad_input;
use std::collections::{BTreeMap, BTreeSet};

use wcol_exec::tasks::scan::program::{
    scan_computations, Combine, Keep, RowSend, Rows, ScanOutput, ScanProgram,
};

use crate::plan::logical::Having;
use crate::plan::physical_plan::{
    rows_kept, smallest_groups, CrossSlot, GraphMemory, HashKeys, Merge, ParquetObject,
    PhysicalPlannerConfig, Scan, Shape,
};
use crate::plan::result::row_export;
use wcol_aggregate::combine::Route;
use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::WcolResult;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::types::{
    AggExpr, ClaimUnit, KeyOrder, NodeId, SortKey, SortTarget, Window,
};
use wcol_exec::tasks::scan::program::ingest::IngestGroup;

/// What one node's scan reads, before the job sizes it.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeScan {
    pub node: NodeId,
    /// Its row groups' chunks: its own, in the order it reads them; or, where it shares its units,
    /// all of those of the scans it shares them with, by object and number.
    pub groups: Vec<IngestGroup>,
    /// Empty: it scans every group. Otherwise every unit it may claim, by places in `groups`.
    pub claim_units: Vec<ClaimUnit>,
    /// The ids of the units planned for it, in order: its queue on the coordinator.
    pub own_units: Vec<u32>,
    /// The ranged GETs the planner expects of its own row groups, and their bytes.
    pub request_count: u32,
    pub fetched_bytes: u64,
}

/// What decoding one column chunk costs, for ordering scan work: `(source, row group, leaf)`.
pub type ChunkCost<'a> = dyn Fn(u16, u32, u32) -> u64 + 'a;

/// How units are dealt to the queues of the scans that share them.
#[derive(Clone, Copy)]
pub enum Deal<'a> {
    /// The dearest first, back and forth across the scans.
    ByCost(&'a ChunkCost<'a>),
    /// Each scan those planned for it, in order: where neighbours lie partly in the same bytes.
    #[cfg(feature = "vortex")]
    AsPlanned,
}

/// The scans of a table that share their units, so that one that runs out takes another's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sharing {
    /// All of them.
    Table,
    /// Those that read one object alone, the same one.
    Object,
}

/// The most bytes a scan holds of the list of row groups it shares with a table's other scans, as
/// each of them holds all of it: about 1,400 row groups of 5 columns, or 90 of 105. Past this the
/// scans of a table of many files would hold more of its footers than of its data.
const SHARED_LIST_BYTES: usize = 1 << 20;
/// The least of the memory for scans' floors ([`GraphMemory::scans`]) that each scan has where a
/// table's scans share: 64 times the most a list may be. No query should need so much a scan to run
/// at all, so the lists never raise the least memory one runs in: of ClickBench's, the most is 35 MiB
/// a scan, for all 105 columns.
const SHARING_SCAN_BYTES: usize = 64 << 20;

/// How `scans` scans share a table's units, each holding `list` bytes of its row groups if they
/// share them all. On Workers, where each claim is a request to the coordinator, only the scans of
/// one object do.
pub fn sharing(config: &PhysicalPlannerConfig, scans: usize, list: usize) -> Sharing {
    let fits = |memory: GraphMemory| memory.scans / scans.max(1) >= SHARING_SCAN_BYTES;
    match config.cross_slot == CrossSlot::Thread
        && list <= SHARED_LIST_BYTES
        && config.memory.is_none_or(fits)
    {
        true => Sharing::Table,
        false => Sharing::Object,
    }
}

/// Each node's scan, as `planned`, in node order. A table of no row
/// groups has no planned scan: one scan on the first slot, 0, reads nothing, and the query
/// answers from no rows.
///
/// The scans that share their units, by `sharing`, balance at run time, whatever they feed
/// (hash or range reducers, the coordinator, Parquet output). Each can run any of those units
/// (its groups hold them all, in one order) and names the units planned for it; the coordinator
/// queues those per scan and hands each claim the front of the fullest queue. A unit is the row
/// groups one scan's fetches join.
///
/// Queues are dealt by `deal`. By cost, the most expensive unit goes first, snaking across the
/// scans, so queue fronts are the heaviest work left: heavy units start early on whichever scan
/// asks, and the last units handed out are the cheapest. No scan starts a long unit once the
/// others are idle, and a slow scan does not keep the heavy units its plan held.
pub fn node_scans(
    planned: &BTreeMap<NodeId, Scan>,
    deal: Deal<'_>,
    sharing: Sharing,
) -> WcolResult<Vec<NodeScan>> {
    if planned.is_empty() {
        return Ok(vec![NodeScan {
            node: NodeId(0),
            groups: Vec::new(),
            claim_units: Vec::new(),
            own_units: Vec::new(),
            request_count: 0,
            fetched_bytes: 0,
        }]);
    }
    let mut scans = planned
        .iter()
        .map(|(&node, scan)| {
            let fetched_bytes = scan
                .fetches
                .iter()
                .try_fold(0u64, |sum, fetch| sum.checked_add(fetch.length))
                // Lengths a footer gives, as `PlaceError::Overflow` is.
                .ok_or_else(|| {
                    let why = format!("node {}: fetched bytes overflow", node.0);
                    bad_input(why)
                })?;
            Ok(NodeScan {
                node,
                groups: scan.groups.clone(),
                claim_units: Vec::new(),
                own_units: Vec::new(),
                request_count: scan.fetches.len() as u32,
                fetched_bytes,
            })
        })
        .collect::<WcolResult<Vec<_>>>()?;
    let planned: Vec<&Scan> = planned.values().collect();
    for members in sharers(&planned, sharing) {
        let shared: Vec<&Scan> = members.iter().map(|&at| planned[at]).collect();
        let mut groups: Vec<IngestGroup> = (shared.iter())
            .flat_map(|scan| scan.groups.iter().cloned())
            .collect();
        groups.sort_by_key(|group| (group.source, group.row_group));
        let units = claim_units_of(&shared, &groups);
        let queues = match deal {
            Deal::ByCost(cost) => deal_by_cost(&units, &groups, members.len(), cost),
            #[cfg(feature = "vortex")]
            Deal::AsPlanned => deal_as_planned(&units, &groups, &shared),
        };
        for (at, queue) in members.into_iter().zip(queues) {
            let scan = &mut scans[at];
            scan.groups.clone_from(&groups);
            scan.claim_units.clone_from(&units);
            scan.own_units = queue;
        }
    }
    Ok(scans)
}

/// The places among `planned` of the scans of each group that shares its units, by `sharing`: a
/// scan alone claims nothing.
fn sharers(planned: &[&Scan], sharing: Sharing) -> Vec<Vec<usize>> {
    let groups: Vec<Vec<usize>> = match sharing {
        Sharing::Table => vec![(0..planned.len()).collect()],
        Sharing::Object => {
            let mut by_object: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
            for (at, scan) in planned.iter().enumerate() {
                if let Some(source) = only_source(scan) {
                    by_object.entry(source).or_default().push(at);
                }
            }
            by_object.into_values().collect()
        }
    };
    (groups.into_iter())
        .filter(|members| members.len() > 1)
        .collect()
}

/// The object every row group of `scan` is in, if one.
fn only_source(scan: &Scan) -> Option<u16> {
    let source = scan.groups.first()?.source;
    (scan.groups.iter().all(|group| group.source == source)).then_some(source)
}

/// `units` of `groups`, by descending decode cost of their reads (ties by id), dealt to one queue
/// for each of `scans` scans in snake order: 0, 1, .., n-1, n-1, .., 0, 0, 1, ..
fn deal_by_cost(
    units: &[ClaimUnit],
    groups: &[IngestGroup],
    scans: usize,
    chunk_cost: &ChunkCost,
) -> Vec<Vec<u32>> {
    let cost = |&member: &u32| -> u64 {
        let group = &groups[member as usize];
        let chunks = group.chunks.iter();
        chunks
            .map(|chunk| chunk_cost(group.source, group.row_group, chunk.column))
            .sum()
    };
    let mut costed: Vec<(u64, u32)> = (units.iter())
        .map(|unit| (unit.members.iter().map(cost).sum(), unit.id))
        .collect();
    costed.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let mut queues = vec![Vec::new(); scans];
    for (turn, (_, id)) in costed.into_iter().enumerate() {
        let (round, at) = (turn / scans, turn % scans);
        queues[if round % 2 == 0 { at } else { scans - 1 - at }].push(id);
    }
    queues
}

/// `units` of `groups`, in order, each to the queue of the one of `scans` that it was planned for.
#[cfg(feature = "vortex")]
fn deal_as_planned(units: &[ClaimUnit], groups: &[IngestGroup], scans: &[&Scan]) -> Vec<Vec<u32>> {
    let place = |group: &IngestGroup| (group.source, group.row_group);
    let owners: BTreeMap<(u16, u32), usize> = (scans.iter().enumerate())
        .flat_map(|(at, scan)| scan.groups.iter().map(move |group| (place(group), at)))
        .collect();
    let mut queues = vec![Vec::new(); scans.len()];
    for unit in units {
        queues[owners[&place(&groups[unit.id as usize])]].push(unit.id);
    }
    queues
}

/// The units of `scans`, by their members' places in `groups`, all the scans' in order: a row group
/// each, but for those that a fetch of one scan's serves together. Each has its first member's
/// place for an id.
fn claim_units_of(scans: &[&Scan], groups: &[IngestGroup]) -> Vec<ClaimUnit> {
    let places: BTreeMap<(u16, u32), u32> = (groups.iter())
        .zip(0u32..)
        .map(|(group, place)| ((group.source, group.row_group), place))
        .collect();
    let mut units: Vec<Vec<u32>> = Vec::new();
    for scan in scans {
        let mut own: Vec<Vec<u32>> = (scan.groups.iter())
            .map(|group| vec![places[&(group.source, group.row_group)]])
            .collect();
        for fetch in &scan.fetches {
            let served: Vec<u32> = (fetch.row_groups.iter())
                .map(|&group| places[&(fetch.source, group)])
                .collect();
            let mut joined: Vec<u32> = Vec::new();
            own.retain(|unit| {
                let joins = unit.iter().any(|member| served.contains(member));
                if joins {
                    joined.extend(unit);
                }
                !joins
            });
            if !joined.is_empty() {
                own.push(joined);
            }
        }
        units.extend(own);
    }
    let mut units: Vec<ClaimUnit> = (units.into_iter())
        .map(|mut members| {
            members.sort_unstable();
            ClaimUnit {
                id: members[0],
                members,
            }
        })
        .collect();
    units.sort_by_key(|unit| unit.id);
    units
}

/// The footer bounds of a top-k scan's first key, on each of its chunks of that column, by
/// which its bound passes over row groups unread (`ParquetScan::bound`): `objects` are its
/// table's, by source. Other scans carry none.
pub fn top_k_ranges(program: &mut ScanProgram, objects: &[ParquetObject]) {
    let Some((column, _)) = first_key(program) else {
        return;
    };
    let sources: BTreeSet<u16> = (program.source.input.row_groups().iter())
        .map(|g| g.source)
        .collect();
    let ranges: BTreeMap<(u16, u32), (i64, i64)> = sources
        .into_iter()
        .filter_map(|source| Some((source, objects.get(usize::from(source))?)))
        .flat_map(|(source, object)| object.chunks.iter().map(move |chunk| (source, chunk)))
        .filter(|(_, chunk)| chunk.column == column)
        .filter_map(|(source, chunk)| Some(((source, chunk.row_group), chunk.int_range?)))
        .collect();
    let groups = program
        .source
        .input
        .parquet_mut()
        .map(|parquet| &mut parquet.groups);
    for group in groups.into_iter().flatten() {
        let range = ranges.get(&(group.source, group.row_group)).copied();
        for chunk in group
            .chunks
            .iter_mut()
            .filter(|chunk| chunk.column == column)
        {
            chunk.int_range = range;
        }
    }
}

/// Puts first what a top-k scan reads that may hold its best rows, by its first key's footer
/// bounds ([`top_k_ranges`]): the least key any of its row groups may hold, or the greatest
/// descending; without bounds last, and ties in their order. Its bound then tightens on what it
/// reads first and passes over the rest unread. That is `units`, its queue, where it claims, and
/// else its row groups. Another scan's stay as they are.
pub fn best_first(units: &mut [u32], program: &mut ScanProgram) {
    let Some((column, descending)) = first_key(program) else {
        return;
    };
    let source = &mut program.source;
    if source.claim_units.is_empty() {
        if let Some(parquet) = source.input.parquet_mut() {
            (parquet.groups).sort_by_cached_key(|group| rank(best_key(group, column, descending)));
        }
        return;
    }
    let groups = source.input.row_groups();
    let best: BTreeMap<u32, Option<i128>> = (source.claim_units.iter())
        .map(|unit| {
            // A CSV file's splits and a table in memory's parts have no bounds, nor row groups.
            let groups = unit.members.iter().map(|&place| groups.get(place as usize));
            let keys = groups.map(|group| best_key(group?, column, descending));
            let keys = keys.collect::<Option<Vec<i128>>>();
            (unit.id, keys.and_then(|keys| keys.into_iter().min()))
        })
        .collect();
    units.sort_by_key(|id| rank(best.get(id).copied().flatten()));
}

/// The best key `group` may hold by its footer bounds of `column`, as one that sorts best first:
/// negated `descending`, in i128 so that no key overflows.
fn best_key(group: &IngestGroup, column: u32, descending: bool) -> Option<i128> {
    let chunk = group.chunks.iter().find(|chunk| chunk.column == column)?;
    let (min, max) = chunk.int_range?;
    Some(match descending {
        true => -i128::from(max),
        false => i128::from(min),
    })
}

/// The order of a best key, none last.
fn rank(key: Option<i128>) -> (bool, Option<i128>) {
    (key.is_none(), key)
}

/// The column of a top-k scan's first key, and whether it descends; `None` where the key
/// sorts NULLs first, since no bound comes then (`TopKOp::bound`).
fn first_key(program: &ScanProgram) -> Option<(u32, bool)> {
    let key = match &program.output {
        ScanOutput::Rows(Rows {
            keep: Keep::Top(top),
            ..
        }) => top.keys.first()?,
        // Only the smallest groups by key: the least first key part is best.
        ScanOutput::Combine(combines) => {
            let [Combine {
                group_by,
                smallest: Some(_),
                ..
            }] = combines.as_slice()
            else {
                return None;
            };
            return Some((*group_by.first()?, false));
        }
        ScanOutput::Rows(_) => return None,
    };
    match key.target {
        SortTarget::Column(column) if !key.order.nulls_first => {
            Some((column, key.order.descending))
        }
        _ => None,
    }
}

/// What picks a COUNT(DISTINCT) pair's reducer, as the hash exchange on `keys` partitions: by
/// its group alone when the keys are the GROUP BY (each reducer then holds whole groups and can
/// rank their counts), else by the whole (group, value) pair, so one large group's values
/// spread over the reducers. A computation without pairs goes to the same reducer either way.
fn route(keys: HashKeys) -> Route {
    match keys {
        HashKeys::Groups => Route::Group,
        HashKeys::GroupsAndValue(_) => Route::Key,
    }
}

/// What a scan, or a join's task, of a plan of `shape` makes of the rows it keeps. `lent` is the
/// columns of them, among `catalog`'s, `computed` those of these it computes; its combiners, if it
/// aggregates, hold `table_bytes` between them. One that writes its rows as Parquet writes the
/// plan's result columns, `results`, as a root does ([`row_export`]); no other reads them. A
/// column that WCOL cannot write as Parquet is refused where the task writes it.
pub fn scan_output(
    shape: &Shape,
    lent: &[u32],
    computed: &[Computed],
    catalog: &[CatalogColumn],
    table_bytes: u64,
    results: &[ResultColumn],
) -> WcolResult<ScanOutput> {
    let rows = |project: &Option<Vec<u32>>, keep, send| {
        ScanOutput::Rows(Rows {
            columns: project.clone().unwrap_or_else(|| lent.to_vec()),
            keep,
            send,
        })
    };
    // What the tasks after the scan read of its rows before they project them: not the columns
    // only its filter or its computed columns read, which a sort or window would hold too.
    // Rows of no column cannot be sent: where nothing is read, they go whole.
    let read = |project: &Option<Vec<u32>>, sort: &[SortKey], windows: &[Window]| {
        let project = project.as_ref()?;
        let mut columns = lent.to_vec();
        columns.retain(|column| {
            project.contains(column)
                || sort
                    .iter()
                    .any(|key| key.target == SortTarget::Column(*column))
                || windows
                    .iter()
                    .any(|w| w.inputs().any(|input| input == *column))
        });
        (!columns.is_empty()).then_some(columns)
    };
    Ok(match shape {
        Shape::Parts {
            format,
            partition_columns,
        } => {
            let send = RowSend::Parquet {
                format: *format,
                columns: row_export(catalog, &[], results)?,
                partition_columns: partition_columns.clone(),
            };
            let written = results.iter().map(|result| result.column).collect();
            rows(&Some(written), Keep::All, send)
        }
        Shape::Rows {
            windows,
            sort,
            limit,
            project,
            ..
        } => {
            let keep = rows_kept(windows, sort, *limit);
            rows(&read(project, sort, windows), keep, RowSend::Coordinator)
        }
        Shape::HashWindows {
            partitioning,
            windows,
            sort,
            limit,
            project,
            ..
        } => rows(
            &read(project, sort, windows),
            rows_kept(windows, sort, *limit),
            partitioning.row_send(),
        ),
        Shape::RangeSort {
            sort,
            splits,
            project,
            ..
        } => rows(
            &read(project, sort, &[]),
            Keep::All,
            RowSend::Ranges {
                // Those the splits have a value of: rows alike in them go to one worker.
                keys: sort[..splits.first().map_or(0, Vec::len)].to_vec(),
                splits: splits.clone(),
            },
        ),
        // A gather scan has one port to the finaliser, so it keeps a single combine.
        Shape::Gather(merge) => {
            let aggregate = &merge.aggregate;
            let parts = vec![(aggregate.group_by.clone(), aggregate.aggregates.clone())];
            let smallest = smallest(merge, catalog, computed);
            combines(parts, 1, Route::Key, table_bytes, smallest)
        }
        // Several computations need several output ports.
        Shape::Hash {
            keys,
            partitions,
            merge,
        } => {
            let group_by = &merge.aggregate.group_by;
            let parts = scan_computations(group_by, &merge.aggregate.aggregates);
            let smallest = smallest(merge, catalog, computed).filter(|_| parts.len() == 1);
            combines(parts, *partitions, route(*keys), table_bytes, smallest)
        }
    })
}

/// The groups a grouped scan keeps when only the smallest by key are wanted
/// ([`Combine::smallest`]): the LIMIT's `skip + fetch`, if few enough
/// ([`smallest_groups`]), when the first sort key is the first
/// group key, ascending with NULLs last, and no HAVING drops a group first. Groups tied on it
/// are all kept, so later sort keys may order them any way.
///
/// The key must be an integer column the scan reads, whose bound the scanner applies as it
/// decodes and checks against row groups' statistics. A key it computes gains no such skip,
/// and finding its bound row by row cost Q42 more than grouping its few minutes saved.
fn smallest(merge: &Merge, catalog: &[CatalogColumn], computed: &[Computed]) -> Option<u64> {
    let n = smallest_groups(merge.limit?)?;
    let first = merge.sort.first()?;
    let (key, aggregate) = (*merge.aggregate.group_by.first()?, &merge.aggregate);
    let ascending = first.order == KeyOrder::ASCENDING;
    let every = aggregate.having == Having::Every;
    let read = !computed.iter().any(|column| column.id == key);
    let int = catalog
        .get(key as usize)
        .is_some_and(|column| matches!(column.physical, PhysicalType::Int32 | PhysicalType::Int64));
    (ascending && first.target == SortTarget::Column(key) && every && read && int).then_some(n)
}

/// A combine of each of `parts` into `partitions`, sharing `table_bytes`.
fn combines(
    parts: Vec<(Vec<u32>, Vec<AggExpr>)>,
    partitions: u32,
    route: Route,
    table_bytes: u64,
    smallest: Option<u64>,
) -> ScanOutput {
    let each = (table_bytes / parts.len() as u64).max(1);
    ScanOutput::Combine(
        parts
            .into_iter()
            .map(|(group_by, aggregates)| Combine {
                group_by,
                aggregates,
                partitions,
                route,
                table_bytes: each,
                smallest,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests;
