//! The scans of a physical plan: what each node's scan reads, how the scans of one object share
//! their work, and what every scan makes of the rows it keeps. The planner builds the scan
//! programs from them.

use std::collections::BTreeMap;

use wcol_exec::tasks::scan::program::{
    lent_columns, scan_computations, Combine, RowSend, Rows, ScanOutput, ScanProgram, ScanSource,
    TopK,
};

use crate::plan::logical::Limit;
use crate::plan::physical_plan::{smallest_groups, ChunkMeta, HashKeys, Merge, Scan, Shape};
use crate::plan::result::export_columns_of;
use wcol_aggregate::combine::Route;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::types::{AggExpr, ClaimUnit, NodeId, SortKey, SortTarget, Window};
use wcol_exec::tasks::scan::program::ingest::IngestGroup;
use wcol_parquet::physical_type::{INT32, INT64};

/// What one node's scan reads, before the job sizes it.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeScan {
    pub node: NodeId,
    /// The index of the one object it reads in the job's objects: its ReadAt source.
    pub source: u16,
    /// Its row groups' chunks in decode order: its own, then those of the other scans of its
    /// object, which it may claim.
    pub groups: Vec<IngestGroup>,
    /// Empty: it scans every group. Otherwise every unit of its object it may claim.
    pub claim_units: Vec<ClaimUnit>,
    /// The ids of the units planned for it, in order: its queue on the coordinator.
    pub own_units: Vec<u32>,
    /// The ranged GETs the planner expects of its own row groups, and their bytes.
    pub request_count: u32,
    pub fetched_bytes: u64,
}

/// What decoding one column chunk costs, for ordering scan work: `(object, row group, leaf)`.
pub type ChunkCost<'a> = dyn Fn(&str, u32, u32) -> u64 + 'a;

/// Each node's scan, as `planned`, which reads `objects`, in node order. A table of no row
/// groups has no planned scan: one scan on the first slot, 0, reads nothing, and the query
/// answers from no rows.
///
/// The scans of one object balance at run time, whatever they feed (hash or range reducers,
/// the coordinator, Parquet output). Each can run any unit of that object (its groups hold them
/// all) and names the units planned for it; the coordinator queues those per scan and hands
/// each claim the front of the fullest queue. A unit is the row groups one scan's fetches join.
///
/// Queues are dealt by cost (`chunk_cost`), most expensive first and snaking across the scans,
/// so queue fronts are the heaviest work left: heavy units start early on whichever scan asks,
/// and the last units handed out are the cheapest. No scan starts a long unit once the others
/// are idle, and a slow scan does not keep the heavy units its plan held.
pub fn node_scans(
    planned: &BTreeMap<NodeId, Scan>,
    objects: &[&str],
    chunk_cost: &ChunkCost,
) -> Result<Vec<NodeScan>, String> {
    if planned.is_empty() {
        return Ok(vec![NodeScan {
            node: NodeId(0),
            source: 0,
            groups: Vec::new(),
            claim_units: Vec::new(),
            own_units: Vec::new(),
            request_count: 0,
            fetched_bytes: 0,
        }]);
    }
    let planned: Vec<(NodeId, &Scan)> = planned.iter().map(|(&node, scan)| (node, scan)).collect();
    let sources = planned
        .iter()
        .map(|(node, scan)| source_of(*node, scan, objects))
        .collect::<Result<Vec<_>, _>>()?;
    let mut scans = planned
        .iter()
        .zip(&sources)
        .map(|((node, scan), &source)| {
            let fetched_bytes = scan
                .fetches
                .iter()
                .try_fold(0u64, |sum, fetch| sum.checked_add(fetch.length))
                .ok_or_else(|| format!("node {}: fetched bytes overflow", node.0))?;
            Ok(NodeScan {
                node: *node,
                source,
                groups: scan.groups.clone(),
                claim_units: Vec::new(),
                own_units: Vec::new(),
                request_count: scan.fetches.len() as u32,
                fetched_bytes,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut by_object: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    for (index, &source) in sources.iter().enumerate() {
        by_object.entry(source).or_default().push(index);
    }
    for (source, members) in by_object
        .into_iter()
        .filter(|(_, members)| members.len() > 1)
    {
        let units: Vec<Vec<ClaimUnit>> = members
            .iter()
            .map(|&index| claim_units_of(planned[index].1))
            .collect();
        let object = objects[usize::from(source)];
        let queues = deal_by_cost(object, &members, &planned, &units, chunk_cost);
        let catalog = units.concat();
        for (&index, queue) in members.iter().zip(queues) {
            let scan = &mut scans[index];
            for &other in members.iter().filter(|&&other| other != index) {
                scan.groups.extend(planned[other].1.groups.iter().cloned());
            }
            scan.claim_units = catalog.clone();
            scan.own_units = queue;
        }
    }
    Ok(scans)
}

/// The index in `objects` of the object `node`'s `scan` reads.
fn source_of(node: NodeId, scan: &Scan, objects: &[&str]) -> Result<u16, String> {
    let id = &scan.object_id;
    let index = objects
        .iter()
        .position(|object| object == id)
        .ok_or_else(|| format!("node {} reads unknown object {id}", node.0))?;
    u16::try_from(index).map_err(|_| "more than 65536 source objects".to_string())
}

/// Every unit of `members`, the scans of `object`, by descending decode cost of its reads (ties
/// by id), dealt to one queue per scan in snake order: 0, 1, .., n-1, n-1, .., 0, 0, 1, ..
fn deal_by_cost(
    object: &str,
    members: &[usize],
    planned: &[(NodeId, &Scan)],
    units: &[Vec<ClaimUnit>],
    chunk_cost: &ChunkCost,
) -> Vec<Vec<u32>> {
    let mut costed: Vec<(u64, u32)> = Vec::new();
    for (&index, units) in members.iter().zip(units) {
        let mut group_cost: BTreeMap<u32, u64> = BTreeMap::new();
        for group in &planned[index].1.groups {
            for chunk in &group.chunks {
                *group_cost.entry(group.row_group).or_default() +=
                    chunk_cost(object, group.row_group, chunk.column);
            }
        }
        costed.extend(units.iter().map(|unit| {
            let cost = unit
                .row_groups
                .iter()
                .map(|group| group_cost.get(group).copied().unwrap_or(0))
                .sum();
            (cost, unit.id)
        }));
    }
    costed.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let scans = members.len();
    let mut queues = vec![Vec::new(); scans];
    for (turn, (_, id)) in costed.into_iter().enumerate() {
        let (round, at) = (turn / scans, turn % scans);
        queues[if round % 2 == 0 { at } else { scans - 1 - at }].push(id);
    }
    queues
}

/// A scan's row groups, joined where a fetch serves several, in row-group order.
fn claim_units_of(scan: &Scan) -> Vec<ClaimUnit> {
    let mut units: Vec<Vec<u32>> = scan
        .groups
        .iter()
        .map(|group| vec![group.row_group])
        .collect();
    for fetch in &scan.fetches {
        let mut joined: Vec<u32> = Vec::new();
        units.retain(|unit| {
            if unit.iter().any(|group| fetch.row_groups.contains(group)) {
                joined.extend(unit);
                false
            } else {
                true
            }
        });
        if !joined.is_empty() {
            units.push(joined);
        }
    }
    let mut units: Vec<ClaimUnit> = units
        .into_iter()
        .map(|mut row_groups| {
            row_groups.sort_unstable();
            row_groups.dedup();
            ClaimUnit {
                id: row_groups[0],
                row_groups,
            }
        })
        .collect();
    units.sort_by_key(|unit| unit.id);
    units
}

/// The footer bounds of a top-k scan's first key, on each of its chunks of that column, by
/// which its bound passes over row groups unread (`ParquetScan::bound`): `chunks` are those of
/// the object it reads. Other scans carry none.
pub fn top_k_ranges(program: &mut ScanProgram, chunks: &[ChunkMeta]) {
    let Some((column, _)) = first_key(program) else {
        return;
    };
    let ranges: BTreeMap<u32, (i64, i64)> = chunks
        .iter()
        .filter(|chunk| chunk.column == column)
        .filter_map(|chunk| Some((chunk.row_group, chunk.int_range?)))
        .collect();
    for group in &mut program.source.groups {
        let range = ranges.get(&group.row_group).copied();
        for chunk in group
            .chunks
            .iter_mut()
            .filter(|chunk| chunk.column == column)
        {
            chunk.int_range = range;
        }
    }
}

/// A top-k scan's `units` in the order they may hold its best rows, by its first key's footer
/// bounds ([`top_k_ranges`]): the least key any of a unit's row groups may hold first, or the
/// greatest descending; a unit with a row group of no bounds last, and ties in their order.
/// Its bound then tightens on its first units and passes over those after them unread. Other
/// scans' units keep their order.
pub fn best_units_first(units: &mut [u32], program: &ScanProgram) {
    let Some((column, descending)) = first_key(program) else {
        return;
    };
    let ranges: BTreeMap<u32, Option<(i64, i64)>> = program
        .source
        .groups
        .iter()
        .map(|group| {
            let chunk = group.chunks.iter().find(|chunk| chunk.column == column);
            (group.row_group, chunk.and_then(|chunk| chunk.int_range))
        })
        .collect();
    // A unit's best key, as a key that sorts best first: negated descending, in i128 so that
    // no key overflows.
    let best: BTreeMap<u32, Option<i128>> = program
        .source
        .claim_units
        .iter()
        .map(|unit| {
            let keys = unit.row_groups.iter().map(|group| {
                let (min, max) = ranges.get(group).copied().flatten()?;
                Some(match descending {
                    true => -i128::from(max),
                    false => i128::from(min),
                })
            });
            let least = keys
                .collect::<Option<Vec<i128>>>()
                .and_then(|keys| keys.into_iter().min());
            (unit.id, least)
        })
        .collect();
    units.sort_by_key(|id| {
        let key = best.get(id).copied().flatten();
        (key.is_none(), key)
    });
}

/// The column of a top-k scan's first key, and whether it descends; `None` where the key
/// sorts NULLs first, since no bound comes then (`TopKOp::bound`).
fn first_key(program: &ScanProgram) -> Option<(u32, bool)> {
    let key = match &program.output {
        ScanOutput::Rows(Rows {
            top_k: Some(top), ..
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
        SortTarget::Column(column) if !key.nulls_first => Some((column, key.descending)),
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

/// What a scan of a plan of `shape` makes of the rows it keeps. `source` is what it reads, of
/// `catalog`'s columns, and it computes `computed`; its combiners, if it aggregates, hold
/// `table_bytes` between them. A column that WCOL cannot write as Parquet is refused where the scan
/// writes it.
pub fn scan_output(
    shape: &Shape,
    source: &ScanSource,
    computed: &[Computed],
    catalog: &[CatalogColumn],
    table_bytes: u64,
) -> WcolResult<ScanOutput> {
    let all = || lent_columns(&source.groups, computed);
    let rows = |project: &Option<Vec<u32>>, top_k, send| {
        ScanOutput::Rows(Rows {
            columns: project.clone().unwrap_or_else(all),
            top_k,
            send,
        })
    };
    // What the tasks after the scan read of its rows before they project them: not the columns
    // only its filter or its computed columns read, which a sort or window would hold too.
    // Rows of no column cannot be sent: where nothing is read, they go whole.
    let read = |project: &Option<Vec<u32>>, sort: &[SortKey], windows: &[Window]| {
        let project = project.as_ref()?;
        let mut columns = all();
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
            project,
            row_group_rows,
            partition_columns,
        } => {
            let ids = project.clone().unwrap_or_else(all);
            let send = RowSend::Parquet {
                row_group_rows: *row_group_rows,
                columns: export_columns_of(&ids, catalog)?,
                partition_columns: partition_columns.clone(),
            };
            rows(&Some(ids), None, send)
        }
        // A window reads every row.
        Shape::Rows {
            windows,
            sort,
            limit,
            project,
            ..
        } => {
            let top_k = top_k(sort, *limit).filter(|_| windows.is_empty());
            rows(&read(project, sort, windows), top_k, RowSend::Coordinator)
        }
        // A window task holds whole partitions: no scan may cut them to a top-k.
        Shape::HashWindows {
            partitioning,
            windows,
            sort,
            project,
            ..
        } => rows(&read(project, sort, windows), None, partitioning.row_send()),
        Shape::RangeSort {
            sort,
            splits,
            project,
            ..
        } => rows(
            &read(project, sort, &[]),
            None,
            RowSend::Ranges {
                keys: sort.clone(),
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
            partitioning,
            merge,
        } => {
            let group_by = &merge.aggregate.group_by;
            let parts = scan_computations(group_by, &merge.aggregate.aggregates);
            let smallest = smallest(merge, catalog, computed).filter(|_| parts.len() == 1);
            let route = route(partitioning.partial_keys(group_by));
            combines(parts, partitioning.partitions, route, table_bytes, smallest)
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
    let ascending = !first.descending && !first.nulls_first;
    let having = aggregate.having.is_some() || aggregate.keep.is_some();
    let read = !computed.iter().any(|column| column.id == key);
    let int = catalog
        .get(key as usize)
        .is_some_and(|column| matches!(column.physical, INT32 | INT64));
    (ascending && first.target == SortTarget::Column(key) && !having && read && int).then_some(n)
}

/// The first `skip + fetch` rows by `sort` that a row query keeps, when it keeps a sorted prefix
/// of its rows: each scan's top-k is then all the root needs of it.
fn top_k(sort: &[SortKey], limit: Option<Limit>) -> Option<TopK> {
    let Limit {
        skip,
        fetch: Some(fetch),
    } = limit?
    else {
        return None;
    };
    (!sort.is_empty()).then(|| TopK {
        keys: sort.to_vec(),
        n: skip.saturating_add(fetch),
    })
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
