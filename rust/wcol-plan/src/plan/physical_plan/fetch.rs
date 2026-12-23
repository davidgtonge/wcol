//! Each node's scan: the chunks of the row groups placed on it, and the planner's model of the
//! fetches that read them.

use std::collections::BTreeSet;

use super::*;

/// The scan of each node `units` are placed on, in node order.
pub(super) fn scans_by_node(
    units: Vec<Unit>,
    config: &PhysicalPlannerConfig,
) -> Result<BTreeMap<NodeId, Scan>, PlanError> {
    let mut placed: BTreeMap<NodeId, Vec<Unit>> = BTreeMap::new();
    for unit in units {
        placed.entry(unit.node).or_default().push(unit);
    }
    placed
        .into_iter()
        .map(|(node, units)| Ok((node, scan_of(units, config)?)))
        .collect()
}

/// The scan of `units`, all placed on one node.
fn scan_of(units: Vec<Unit>, config: &PhysicalPlannerConfig) -> Result<Scan, PlanError> {
    let fetches = coalesce(&units, config)?;
    let groups = units
        .into_iter()
        .map(|unit| IngestGroup {
            source: unit.source,
            row_group: unit.row_group,
            rows: unit.rows,
            chunks: unit.chunks,
            deleted: unit.deleted,
        })
        .collect();
    Ok(Scan { groups, fetches })
}

/// Bytes `start..end` of an object, and the row groups they serve.
type Span = (u64, u64, BTreeSet<u32>);

/// `units`' reads cut into pieces of at most `max_request_bytes`, each object's merged in offset
/// order while the gap to the next is at most `max_gap_bytes` and the fetch stays within
/// `max_request_bytes`, or the next overlaps it.
fn coalesce(units: &[Unit], config: &PhysicalPlannerConfig) -> Result<Vec<Fetch>, PlanError> {
    let cap = config.max_request_bytes.max(1);
    // ((source, offset), (row group, read, offset in read), length): pieces at one offset go in
    // the order of their row group's reads.
    let mut pieces = Vec::new();
    for unit in units {
        for (read, chunk) in unit.chunks.iter().enumerate() {
            let length = u64::from(chunk.length);
            let mut at = 0;
            while at < length {
                let piece = (length - at).min(cap);
                let place = (unit.source, chunk.offset + at);
                pieces.push((place, (unit.row_group, read, at), piece));
                at += piece;
            }
        }
    }
    pieces.sort_unstable();
    let mut fetches = Vec::new();
    let mut open: Option<(u16, Span)> = None;
    for ((source, offset), (row_group, _, _), length) in pieces {
        // Within its chunk, whose end `row_group_unit` checked.
        let end = offset + length;
        match &mut open {
            Some((of, (start, open_end, row_groups)))
                if *of == source
                    && offset.saturating_sub(*open_end) <= config.max_gap_bytes
                    && (end.max(*open_end) - *start <= config.max_request_bytes
                        || offset < *open_end) =>
            {
                *open_end = end.max(*open_end);
                row_groups.insert(row_group);
            }
            _ => {
                fetches.extend(
                    open.take()
                        .map(|(_, open)| fetch(open, config))
                        .transpose()?,
                );
                open = Some((source, (offset, end, BTreeSet::from([row_group]))));
            }
        }
    }
    fetches.extend(open.map(|(_, open)| fetch(open, config)).transpose()?);
    Ok(fetches)
}

/// The fetch of bytes `start..end`, which serves `row_groups`. Overlapping chunks can stretch
/// one past `max_request_bytes`, which no host fetch may.
fn fetch(
    (start, end, row_groups): Span,
    config: &PhysicalPlannerConfig,
) -> Result<Fetch, PlanError> {
    let length = end - start;
    if length > config.max_request_bytes {
        return Err(PlanError::OverlappingChunks);
    }
    Ok(Fetch {
        length,
        row_groups: row_groups.into_iter().collect(),
    })
}
