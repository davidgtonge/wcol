//! The scans of a physical plan: what each node's scan reads, how the scans of one object share
//! their work, and what every scan makes of the rows it keeps. The planner builds the scan
//! programs from them.

use std::collections::BTreeMap;

use wcol_exec::tasks::scan::program::{
    lent_columns, scan_computations, Combine, RowSend, Rows, ScanOutput, ScanProgram, ScanSource,
    TopK,
};

use crate::plan::physical_plan::{ChunkMeta, OpKind, Operator, SinkKind, WcolPhysicalPlan};
use crate::plan::refusal::Refusal;
use wcol_aggregate::combine::Route;
use wcol_exec::program::compute::Computed;
use wcol_exec::program::types::{
    ClaimUnit, DecodeGroup, FetchRequest, LogicalRead, NodeId, SortKey, SortTarget,
};
use wcol_exec::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use wcol_predicate::{Literal, Predicate};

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
}

/// What decoding one column chunk costs, for ordering scan work: `(object, row group, leaf)`.
pub type ChunkCost<'a> = dyn Fn(&str, u32, u32) -> u64 + 'a;

/// One node's part of a plan's scan, as the plan places it.
struct Part<'p> {
    node: NodeId,
    decode: Vec<&'p DecodeGroup>,
    reads: Vec<&'p LogicalRead>,
    fetches: Vec<&'p FetchRequest>,
}

/// Each node's scan of `plan`, which reads `objects`, in node order.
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
    plan: &WcolPhysicalPlan,
    objects: &[&str],
    chunk_cost: &ChunkCost,
) -> Result<Vec<NodeScan>, String> {
    scans_of(&parts(plan)?, objects, chunk_cost)
}

/// Each node's own row groups' chunks, in node order, whatever objects it reads.
pub fn node_groups(plan: &WcolPhysicalPlan) -> Result<Vec<Vec<IngestGroup>>, String> {
    parts(plan)?
        .iter()
        .map(|part| ingest_groups(&part.decode, &part.reads))
        .collect()
}

/// Each node's decode groups, reads and fetches, in node order.
fn parts(plan: &WcolPhysicalPlan) -> Result<Vec<Part<'_>>, String> {
    let mut decode: BTreeMap<NodeId, Vec<&DecodeGroup>> = BTreeMap::new();
    for op in &plan.operators {
        let Some(node) = op.node else {
            continue;
        };
        let groups = decode.entry(node).or_default();
        if let OpKind::Decode { groups: decoded } = &op.kind {
            groups.extend(decoded);
        }
    }
    if decode.is_empty() {
        return Err("plan has no node work".to_string());
    }
    Ok(decode
        .into_iter()
        .map(|(node, decode)| Part {
            node,
            decode,
            reads: plan
                .logical_reads
                .iter()
                .filter(|read| read.node == node)
                .collect(),
            fetches: plan
                .fetches
                .iter()
                .filter(|fetch| fetch.node == node)
                .collect(),
        })
        .collect())
}

fn scans_of(
    parts: &[Part<'_>],
    objects: &[&str],
    chunk_cost: &ChunkCost,
) -> Result<Vec<NodeScan>, String> {
    let own = parts
        .iter()
        .map(|part| ingest_groups(&part.decode, &part.reads))
        .collect::<Result<Vec<_>, _>>()?;
    let sources = parts
        .iter()
        .map(|part| source_of(part, objects))
        .collect::<Result<Vec<_>, _>>()?;
    let mut scans: Vec<NodeScan> = parts
        .iter()
        .zip(&own)
        .zip(&sources)
        .map(|((part, groups), source)| NodeScan {
            node: part.node,
            source: source.unwrap_or(0),
            groups: groups.clone(),
            claim_units: Vec::new(),
            own_units: Vec::new(),
        })
        .collect();
    let mut by_object: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    for (index, source) in sources.iter().enumerate() {
        if let Some(source) = source {
            by_object.entry(*source).or_default().push(index);
        }
    }
    for members in by_object.into_values().filter(|members| members.len() > 1) {
        let units: Vec<Vec<ClaimUnit>> = members
            .iter()
            .map(|&index| claim_units_of(&parts[index]))
            .collect();
        let queues = deal_by_cost(&members, parts, &units, chunk_cost);
        let catalog = units.concat();
        for (&index, queue) in members.iter().zip(queues) {
            let scan = &mut scans[index];
            for &other in members.iter().filter(|&&other| other != index) {
                scan.groups.extend(own[other].iter().cloned());
            }
            scan.claim_units = catalog.clone();
            scan.own_units = queue;
        }
    }
    Ok(scans)
}

/// The index in `objects` of the object every group of `part` reads; a node reads one object.
/// `None` when it reads no row group.
fn source_of(part: &Part<'_>, objects: &[&str]) -> Result<Option<u16>, String> {
    let mut ids = part.decode.iter().map(|group| group.object_id.as_str());
    let Some(first) = ids.next() else {
        return Ok(None);
    };
    let node = part.node.0;
    if ids.any(|id| id != first) {
        return Err(format!("node {node} reads more than one object"));
    }
    let index = objects
        .iter()
        .position(|id| *id == first)
        .ok_or_else(|| format!("node {node} reads unknown object {first}"))?;
    u16::try_from(index)
        .map(Some)
        .map_err(|_| "more than 65536 source objects".to_string())
}

/// The scan's [`IngestGroup`]s, one chunk per column per row group. A dictionary page planned
/// as its own read is folded into its column's chunk.
fn ingest_groups(
    decode: &[&DecodeGroup],
    reads: &[&LogicalRead],
) -> Result<Vec<IngestGroup>, String> {
    // A `SELECT *` late read lowers every column of every row group: some 24K reads.
    let mut by_id = reads.to_vec();
    by_id.sort_by_key(|read| read.id);
    let mut out = Vec::with_capacity(decode.len());
    for group in decode {
        let mut chunks: Vec<IngestGroupChunk> = Vec::with_capacity(group.reads.len());
        for read_id in &group.reads {
            let at = by_id.partition_point(|read| read.id < *read_id);
            let read = by_id
                .get(at)
                .filter(|read| read.id == *read_id)
                .ok_or_else(|| format!("the scan does not carry logical read {read_id}"))?;
            let length = u32::try_from(read.length).unwrap_or(u32::MAX);
            if let Some(chunk) = chunks.iter_mut().find(|chunk| chunk.column == read.column) {
                // Dictionary page and data pages of one column chunk: one contiguous span.
                let same_chunk = (
                    chunk.codec,
                    chunk.uncompressed,
                    chunk.encodings,
                    chunk.dictionary_bytes,
                ) == (
                    read.codec,
                    read.uncompressed,
                    read.encodings,
                    read.dictionary_bytes,
                );
                if !same_chunk {
                    return Err(format!(
                        "logical read {} disagrees with its chunk's other read",
                        read.id
                    ));
                }
                let start = chunk.offset.min(read.offset);
                let end = (chunk.offset + u64::from(chunk.length)).max(read.offset + read.length);
                chunk.offset = start;
                chunk.length = u32::try_from(end - start).unwrap_or(u32::MAX);
                chunk.dict_encoded |= read.dictionary;
                continue;
            }
            chunks.push(IngestGroupChunk {
                column: read.column,
                offset: read.offset,
                codec: read.codec,
                length,
                dict_encoded: read.dictionary,
                uncompressed: read.uncompressed,
                encodings: read.encodings,
                dictionary_bytes: read.dictionary_bytes,
                int_range: None,
            });
        }
        out.push(IngestGroup {
            row_group: group.row_group,
            rows: group.rows,
            chunks,
        });
    }
    Ok(out)
}

/// Every unit of `members` by descending decode cost of its reads (ties by id), dealt to one
/// queue per scan in snake order: 0, 1, .., n-1, n-1, .., 0, 0, 1, ..
fn deal_by_cost(
    members: &[usize],
    parts: &[Part<'_>],
    units: &[Vec<ClaimUnit>],
    chunk_cost: &ChunkCost,
) -> Vec<Vec<u32>> {
    let mut costed: Vec<(u64, u32)> = Vec::new();
    for (&index, units) in members.iter().zip(units) {
        let mut group_cost: BTreeMap<u32, u64> = BTreeMap::new();
        for read in &parts[index].reads {
            *group_cost.entry(read.row_group).or_default() +=
                chunk_cost(&read.object_id, read.row_group, read.column);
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

/// One part's row groups, joined where a fetch serves several, in row-group order.
fn claim_units_of(part: &Part<'_>) -> Vec<ClaimUnit> {
    let mut units: Vec<Vec<u32>> = part
        .decode
        .iter()
        .map(|group| vec![group.row_group])
        .collect();
    let group_of = |read: u32| {
        part.reads
            .iter()
            .find(|r| r.id == read)
            .map(|r| r.row_group)
    };
    for fetch in &part.fetches {
        let groups: Vec<u32> = fetch
            .logical_reads
            .iter()
            .filter_map(|read| group_of(*read))
            .collect();
        let mut joined: Vec<u32> = Vec::new();
        units.retain(|unit| {
            if unit.iter().any(|group| groups.contains(group)) {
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
    let ScanOutput::Rows(Rows {
        top_k: Some(top), ..
    }) = &program.output
    else {
        return None;
    };
    let key = top.keys.first()?;
    match key.target {
        SortTarget::Column(column) if !key.nulls_first => Some((column, key.descending)),
        _ => None,
    }
}

/// What picks a COUNT(DISTINCT) pair's reducer, as the hash exchange on `keys` partitions: by
/// its group alone when the keys are the GROUP BY (each reducer then holds whole groups and can
/// rank their counts), else by the whole (group, value) pair, so one large group's values
/// spread over the reducers. A computation without pairs goes to the same reducer either way.
fn route(keys: &[u32], group_by: &[u32]) -> Route {
    match !group_by.is_empty() && keys == group_by {
        true => Route::Group,
        false => Route::Key,
    }
}

/// Where a plan's exchange sends the scans' output.
enum Exchange<'p> {
    Hash {
        keys: &'p [u32],
        partitions: u32,
    },
    Range {
        keys: &'p [SortKey],
        partitions: u32,
        splits: &'p [Vec<Literal>],
    },
}

/// What `node`'s scan makes of the rows it keeps, from the plan's `operators`: the predicates
/// they pass, and its output. `source` is what it reads; its combiners, if it aggregates, hold
/// `table_bytes` between them.
pub fn scan_output(
    operators: &[Operator],
    node: NodeId,
    source: &ScanSource,
    computed: &[Computed],
    table_bytes: u64,
) -> Result<(Vec<Predicate>, ScanOutput), Refusal> {
    fn once<T>(slot: &mut Option<T>, value: T) -> Result<(), Refusal> {
        match slot.replace(value) {
            Some(_) => Err(Refusal::ScanShape("a step repeated")),
            None => Ok(()),
        }
    }
    let mut filter = Vec::new();
    let (mut project, mut aggregate, mut top_k, mut parquet) = (None, None, None, None);
    for op in operators.iter().filter(|op| op.node == Some(node)) {
        match &op.kind {
            OpKind::Filter { predicates } => filter.extend(predicates.iter().cloned()),
            OpKind::Project { columns } => once(&mut project, columns)?,
            OpKind::PartialAggregate {
                group_by,
                aggregates,
            } => once(&mut aggregate, (group_by, aggregates))?,
            OpKind::TopK { keys, n } => once(
                &mut top_k,
                TopK {
                    keys: keys.clone(),
                    n: *n,
                },
            )?,
            OpKind::Sink {
                kind:
                    SinkKind::Parquet {
                        target_row_group_rows,
                        partition_columns,
                    },
            } => once(
                &mut parquet,
                RowSend::Parquet {
                    row_group_rows: *target_row_group_rows,
                    partition_columns: partition_columns.clone(),
                },
            )?,
            _ => {}
        }
    }
    let exchange = operators.iter().find_map(|op| match &op.kind {
        OpKind::HashExchange { keys, partitions } => Some(Exchange::Hash {
            keys,
            partitions: *partitions,
        }),
        OpKind::RangeExchange {
            keys,
            partitions,
            splits,
        } => Some(Exchange::Range {
            keys,
            partitions: *partitions,
            splits,
        }),
        _ => None,
    });
    let refuse = |why| Err(Refusal::ScanShape(why));
    let ranges = matches!(exchange, Some(Exchange::Range { .. }));
    let output = match (aggregate, exchange) {
        (Some(_), _) if project.is_some() || top_k.is_some() || parquet.is_some() || ranges => {
            return refuse("a partial aggregate with a row step");
        }
        (Some((group_by, aggregates)), hash) => {
            let (partitions, route) = match hash {
                Some(Exchange::Hash { keys, partitions }) => (partitions, route(keys, group_by)),
                _ => (1, Route::Key),
            };
            // Several computations need several output ports. A gather scan has one port to
            // the finaliser, so it keeps a single combine.
            let parts = if partitions > 1 {
                scan_computations(group_by, aggregates)
            } else {
                vec![(group_by.clone(), aggregates.clone())]
            };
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
                    })
                    .collect(),
            )
        }
        (None, Some(Exchange::Hash { .. })) => {
            return refuse("raw rows hashed to reducers; scans combine");
        }
        (None, ranges) => {
            let send = match (parquet, ranges) {
                (Some(_), Some(_)) => {
                    return refuse("rows sent both to Parquet and to range workers");
                }
                (Some(parquet), None) => parquet,
                (
                    None,
                    Some(Exchange::Range {
                        keys,
                        partitions,
                        splits,
                    }),
                ) => {
                    if splits.len().checked_add(1) != Some(partitions as usize) {
                        return refuse("a range partition's splits do not match its partitions");
                    }
                    RowSend::Ranges {
                        keys: keys.to_vec(),
                        splits: splits.to_vec(),
                    }
                }
                (None, _) => RowSend::Coordinator,
            };
            ScanOutput::Rows(Rows {
                columns: project
                    .cloned()
                    .unwrap_or_else(|| lent_columns(&source.groups, computed)),
                top_k,
                send,
            })
        }
    };
    Ok((filter, output))
}

#[cfg(test)]
mod tests;
