//! Row-group units: pruning, request costs and placement on nodes.

use super::*;
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use wcol_exec::program::types::CLAIM_SOURCE;
use wcol_exec::tasks::scan::program::Keep;

/// A row group the plan reads, and the node it is placed on.
pub(super) struct Unit {
    pub(super) node: NodeId,
    /// Its object's place among the table's.
    pub(super) source: u16,
    pub(super) row_group: u32,
    pub(super) rows: u64,
    /// Of them, those its table has deleted.
    pub(super) deleted: Arc<[u32]>,
    /// A read of each column chunk it decodes, as its scan reads them.
    pub(super) chunks: Vec<IngestGroupChunk>,
    pub(super) origin: u64,
    pub(super) weight: u64,
}

pub(super) fn resolve(
    plan: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
) -> Result<Vec<Unit>, PlanError> {
    let table = find_table(metadata, &plan.table)?;
    let objects = &table.objects;
    let mut ids = BTreeSet::new();
    if let Some(twice) = objects.iter().find(|object| !ids.insert(&object.object_id)) {
        return Err(PlanError::DuplicateObject(twice.object_id.clone()));
    }
    // The last source is the claims' own.
    if objects.len() > usize::from(CLAIM_SOURCE) {
        return Err(PlanError::Unsupported("more than 65535 source objects"));
    }
    // Each object's chunks by row group, a row group's in the footer's order. A footer lists
    // them so already, which a stable sort passes over once: over full hits' 23,730 chunks
    // that is 0.35 ms sooner than a map of a list for each row group, of a 1.8 ms plan.
    let by_row_group: Vec<Vec<&ChunkMeta>> = objects
        .iter()
        .map(|object| {
            let mut chunks: Vec<&ChunkMeta> = object.chunks.iter().collect();
            chunks.sort_by_key(|chunk| chunk.row_group);
            chunks
        })
        .collect();
    let groups: Vec<(Object<'_>, u32, &[&ChunkMeta])> = (0u16..)
        .zip(objects)
        .zip(&by_row_group)
        .flat_map(|(object, chunks)| {
            chunks
                .chunk_by(|one, next| one.row_group == next.row_group)
                .map(move |chunks| (object, chunks[0].row_group, chunks))
        })
        .collect();
    let mut kept: Vec<_> = groups
        .iter()
        .filter(|(_, _, chunks)| {
            let ruled_out = |test: &Predicate| {
                let mut chunks = chunks.iter();
                let chunk = chunks.find(|chunk| chunk.column == test.column());
                chunk
                    .and_then(|chunk| chunk.int_range)
                    .is_some_and(|(min, max)| !test.may_pass_int_range(min, max))
            };
            !no_row_can_pass(&plan.filter, &ruled_out)
        })
        .collect();
    if kept.is_empty() {
        // Every row group was pruned. Keep one so the plan still has a scan, and the query
        // answers from an input that filters to nothing, as any other empty match does.
        kept.extend(groups.first());
    }
    if kept.is_empty() {
        let read = !objects.is_empty() && !plan.columns.is_empty();
        return Ok(read.then(|| no_rows(plan, metadata)).into_iter().collect());
    }
    kept.into_iter()
        .map(|(object, row_group, chunks)| {
            row_group_unit(plan, metadata, *object, *row_group, chunks)
        })
        .collect()
}

/// The rows of `units`, their deleted rows among them.
pub(super) fn rows_of(units: &[Unit]) -> u64 {
    let rows = units.iter().map(|unit| unit.rows);
    rows.fold(0, u64::saturating_add)
}

/// The rows of the row groups `plan` reads: those its filter does not rule out by their
/// footer bounds ([`resolve`]).
pub(crate) fn rows_read(
    plan: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
) -> Result<u64, PlanError> {
    resolve(plan, metadata).map(|units| rows_of(&units))
}

/// The first object of a table without a row group, read as one of no rows: its scan reads
/// none of the file's bytes, and answers as one that keeps no row.
fn no_rows(plan: &WcolLogicalPlan, metadata: &ParquetMetadataCatalog) -> Unit {
    let read = (plan.columns.iter()).filter(|&&column| Some(column) != metadata.row_id);
    let chunks = read.map(|&column| IngestGroupChunk::absent(column));
    Unit {
        node: NodeId(0),
        source: 0,
        row_group: 0,
        rows: 0,
        deleted: Arc::default(),
        chunks: chunks.collect(),
        origin: 0,
        weight: 1,
    }
}

/// How many of `units`, from the first, the plan reads: those that hold the rows an unordered
/// LIMIT takes when every row passes; else all of them, for a filter's rows may lie anywhere.
pub(super) fn units_read(plan: &WcolLogicalPlan, units: &[Unit]) -> usize {
    let kept = match &plan.body {
        Body::Rows { windows, .. } if plan.filter.is_empty() => {
            rows_kept(windows, &plan.sort, plan.limit)
        }
        Body::Rows { .. } | Body::Aggregate(_) => Keep::All,
    };
    let Keep::Any(n) = kept else {
        return units.len();
    };
    let held = units.iter().scan(0u64, |rows, unit| {
        *rows = rows.saturating_add(unit.rows - unit.deleted.len() as u64);
        Some(*rows)
    });
    let short = held.take_while(|&rows| rows < n).count();
    units.len().min(short + 1)
}

/// No row can pass every predicate, where `ruled_out` says of a test of one column that no row
/// passes it, as statistics do ([`Predicate::may_pass_int_range`]): an OR, none of its branches.
pub(crate) fn no_row_can_pass(
    predicates: &[Predicate],
    ruled_out: &dyn Fn(&Predicate) -> bool,
) -> bool {
    predicates.iter().any(|predicate| {
        if let Predicate::Or(branches) = predicate {
            return branches
                .iter()
                .all(|branch| no_row_can_pass(branch, ruled_out));
        }
        ruled_out(predicate)
    })
}

/// An object of a table, and its place among the table's.
type Object<'a> = (u16, &'a ParquetObject);

pub(super) fn row_group_unit(
    plan: &WcolLogicalPlan,
    metadata: &ParquetMetadataCatalog,
    (source, object): Object<'_>,
    row_group: u32,
    chunks: &[&ChunkMeta],
) -> Result<Unit, PlanError> {
    let rows = chunks[0].rows;
    if chunks.iter().any(|chunk| chunk.rows != rows) {
        return Err(PlanError::InconsistentRows {
            object: object.object_id.clone(),
            row_group,
        });
    }
    let mut origin = chunks.iter().map(|chunk| chunk.offset).min().unwrap_or(0);
    let mut reads = Vec::new();
    // The row id is decoded from the row's position: it has no chunk to read.
    let read = plan
        .columns
        .iter()
        .filter(|&&column| Some(column) != metadata.row_id);
    for &column in read {
        let mut matches = chunks.iter().filter(|chunk| chunk.column == column);
        let Some(chunk) = matches.next() else {
            return Err(PlanError::MissingColumn {
                table: plan.table.clone(),
                object: object.object_id.clone(),
                row_group,
                column,
            });
        };
        if matches.next().is_some() {
            return Err(PlanError::DuplicateColumn {
                object: object.object_id.clone(),
                row_group,
                column,
            });
        }
        range_end(chunk.offset, chunk.length)?;
        reads.push(IngestGroupChunk {
            column,
            offset: chunk.offset,
            codec: chunk.codec,
            length: u32::try_from(chunk.length).map_err(|_| PlanError::Overflow)?,
            dict_encoded: chunk.dictionary_in_span,
            uncompressed: chunk.uncompressed,
            encodings: chunk.encodings,
            dictionary_bytes: chunk.dictionary_bytes,
            int_range: None,
        });
    }
    reads.sort_by(|left, right| {
        left.column
            .cmp(&right.column)
            .then(left.offset.cmp(&right.offset))
            .then(u8::from(left.dict_encoded).cmp(&u8::from(right.dict_encoded)))
    });
    let held = reads.iter().filter(|read| !read.is_absent());
    if let Some(first) = held.map(|read| read.offset).min() {
        origin = first;
    }
    let mut bytes = 0u64;
    for read in &reads {
        bytes = bytes
            .checked_add(u64::from(read.length))
            .ok_or(PlanError::Overflow)?;
    }
    Ok(Unit {
        node: NodeId(0),
        source,
        row_group,
        rows,
        deleted: object.deleted(row_group),
        chunks: reads,
        origin,
        weight: bytes.max(1),
    })
}

pub(super) fn find_table<'a>(
    metadata: &'a ParquetMetadataCatalog,
    name: &str,
) -> Result<&'a TableMeta, PlanError> {
    let mut found = None;
    for table in &metadata.tables {
        if table.table == name {
            if found.is_some() {
                return Err(PlanError::DuplicateTable(name.to_string()));
            }
            found = Some(table);
        }
    }
    found.ok_or_else(|| PlanError::UnknownTable(name.to_string()))
}

pub(super) fn range_end(offset: u64, length: u64) -> Result<u64, PlanError> {
    offset.checked_add(length).ok_or(PlanError::Overflow)
}

/// What one host fetch costs in byte terms when sizing and balancing scan nodes.
/// A ranged R2 GET measured ~170ms on hits; at that latency a node is bound by how many
/// requests it makes, not how many bytes. Weighting each request as 1 MiB keeps row groups
/// with many tiny chunks from piling onto one node.
pub const REQUEST_COST_BYTES: u64 = 1024 * 1024;

/// Fetches one unit will need: its reads merged the way `coalesce` merges them
/// (gap at most `max_gap_bytes`, size at most `max_request_bytes`), then split at that cap.
pub(super) fn estimated_requests(
    chunks: &[IngestGroupChunk],
    config: &PhysicalPlannerConfig,
) -> u64 {
    let mut spans: Vec<(u64, u64)> = chunks
        .iter()
        .filter(|chunk| !chunk.is_absent())
        .map(|chunk| (chunk.offset, u64::from(chunk.length)))
        .collect();
    spans.sort_unstable();
    let cap = config.max_request_bytes.max(1);
    let mut requests = 0u64;
    let mut current: Option<(u64, u64)> = None;
    for (offset, length) in spans {
        let end = offset.saturating_add(length);
        current = match current {
            Some((start, cur_end))
                if offset <= cur_end.saturating_add(config.max_gap_bytes)
                    && end.max(cur_end) - start <= cap =>
            {
                Some((start, end.max(cur_end)))
            }
            Some((start, cur_end)) => {
                requests = requests.saturating_add((cur_end - start).div_ceil(cap).max(1));
                Some((offset, end))
            }
            None => Some((offset, end)),
        };
    }
    if let Some((start, end)) = current {
        requests = requests.saturating_add((end - start).div_ceil(cap).max(1));
    }
    requests
}

/// Scan cost of one unit: its bytes plus its requests at [`REQUEST_COST_BYTES`] each.
pub(super) fn unit_cost(chunks: &[IngestGroupChunk], config: &PhysicalPlannerConfig) -> u64 {
    let bytes = chunks.iter().fold(0u64, |sum, chunk| {
        sum.saturating_add(u64::from(chunk.length))
    });
    bytes
        .saturating_add(estimated_requests(chunks, config).saturating_mul(REQUEST_COST_BYTES))
        .max(1)
}

pub(super) fn object_count(units: &[Unit]) -> usize {
    let objects: BTreeSet<u16> = units.iter().map(|unit| unit.source).collect();
    objects.len()
}

/// Each object gets its own nodes, and its units are split across them ([`object_shares`]); or the
/// table is split as if it were one object, and a node's units may then be of several.
pub(super) fn place(units: &mut [Unit], nodes: &[NodeId]) {
    units.sort_by(|left, right| {
        left.source
            .cmp(&right.source)
            .then(left.origin.cmp(&right.origin))
            .then(left.row_group.cmp(&right.row_group))
    });
    let mut objects: Vec<Range<usize>> = Vec::new();
    for (index, unit) in units.iter().enumerate() {
        match objects.last_mut() {
            Some(run) if units[run.start].source == unit.source => run.end = index + 1,
            _ => objects.push(index..index + 1),
        }
    }
    let weights: Vec<u64> = units.iter().map(|unit| unit.weight).collect();
    let runs = match object_shares(&weights, &objects, nodes.len()) {
        Some(shares) => objects.into_iter().zip(shares).collect(),
        None => vec![(0..units.len(), nodes.len())],
    };
    let mut base = 0;
    for (run, share) in runs {
        let slots = assign(&weights[run.clone()], share);
        for (unit, slot) in units[run].iter_mut().zip(slots) {
            unit.node = nodes[base + slot];
        }
        base += share;
    }
}

/// How many of `nodes` each of `objects`, runs of the units' `weights`, has to itself. None where
/// there are more objects than nodes, or where one node would read far more than if the table were
/// split as one object: a large object beside a few small ones.
pub(super) fn object_shares(
    weights: &[u64],
    objects: &[Range<usize>],
    nodes: usize,
) -> Option<Vec<usize>> {
    if objects.len() > nodes {
        return None;
    }
    let totals: Vec<u64> = (objects.iter())
        .map(|run| {
            weights[run.clone()]
                .iter()
                .copied()
                .fold(0, u64::saturating_add)
        })
        .collect();
    let shares = node_shares(&totals, nodes);
    let per_node = totals.iter().zip(&shares);
    let largest = per_node.map(|(&total, &share)| total.div_ceil(share as u64));
    // Under three quarters, as objects of about one size keep their nodes: scans of one object take
    // units from each other as they run, and those of several cannot.
    let split = u128::from(smallest_cap(weights, nodes)) * 4;
    (split >= u128::from(largest.max().unwrap_or(0)) * 3).then_some(shares)
}

/// `nodes` split across objects of these weights: one each, the rest by largest remainder.
/// Needs `nodes >= weights.len()`.
pub(super) fn node_shares(weights: &[u64], nodes: usize) -> Vec<usize> {
    let spare = nodes.saturating_sub(weights.len()) as u128;
    let total = weights
        .iter()
        .map(|&weight| u128::from(weight))
        .sum::<u128>()
        .max(1);
    let ideal: Vec<u128> = weights
        .iter()
        .map(|&weight| spare * u128::from(weight))
        .collect();
    let mut shares: Vec<usize> = ideal
        .iter()
        .map(|share| 1 + (share / total) as usize)
        .collect();
    let mut left = nodes.saturating_sub(shares.iter().sum());
    let mut order: Vec<usize> = (0..weights.len()).collect();
    order.sort_by_key(|&index| std::cmp::Reverse(ideal[index] % total));
    for index in order {
        if left == 0 {
            break;
        }
        shares[index] += 1;
        left -= 1;
    }
    shares
}

/// Contiguous partition that minimises the largest node load.
///
/// Units stay in canonical order (object, origin offset, row group). Tie-break: among
/// splits with the same max load, binary search picks the smallest feasible cap, and
/// greedy fill yields the earliest cut points.
pub(super) fn assign(weights: &[u64], node_count: usize) -> Vec<usize> {
    if weights.is_empty() {
        return Vec::new();
    }
    if node_count <= 1 {
        return vec![0; weights.len()];
    }
    greedy_slots(weights, smallest_cap(weights, node_count), node_count)
}

/// The largest node load of the contiguous partition that minimises it.
fn smallest_cap(weights: &[u64], node_count: usize) -> u64 {
    let total: u64 = weights
        .iter()
        .fold(0, |sum, weight| sum.saturating_add(*weight));
    let mut lo = weights.iter().copied().max().unwrap_or(1).max(1);
    let mut hi = total.max(lo);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if nodes_for_cap(weights, mid) <= node_count {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

pub(super) fn nodes_for_cap(weights: &[u64], cap: u64) -> usize {
    let mut nodes = 1usize;
    let mut used = 0u64;
    for &weight in weights {
        if used > 0 && used.saturating_add(weight) > cap {
            nodes += 1;
            used = 0;
        }
        used = used.saturating_add(weight);
    }
    nodes
}

pub(super) fn greedy_slots(weights: &[u64], cap: u64, node_count: usize) -> Vec<usize> {
    let mut out = Vec::with_capacity(weights.len());
    let mut node = 0usize;
    let mut used = 0u64;
    for &weight in weights {
        if node + 1 < node_count && used > 0 && used.saturating_add(weight) > cap {
            node += 1;
            used = 0;
        }
        out.push(node);
        used = used.saturating_add(weight);
    }
    out
}
