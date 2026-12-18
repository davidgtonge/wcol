//! Each node's scan: the chunks of the row groups placed on it, coalesced into bounded fetches.

use std::collections::BTreeSet;

use super::*;

/// The scan of each node `units` are placed on, in node order. A table of no row groups is
/// scanned once, on the first of `nodes`, to answer from no rows.
pub(super) fn scans_by_node(
    plan: &WcolLogicalPlan,
    units: &[Unit],
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<BTreeMap<NodeId, Scan>, PlanError> {
    let mut placed: BTreeMap<NodeId, Vec<&Unit>> = BTreeMap::new();
    for unit in units {
        placed.entry(unit.node).or_default().push(unit);
    }
    if placed.is_empty() {
        if !plan.columns.is_empty() {
            return Err(PlanError::Inconsistent);
        }
        let scan = Scan {
            object_id: None,
            groups: Vec::new(),
            fetches: Vec::new(),
        };
        return Ok(BTreeMap::from([(nodes[0], scan)]));
    }
    placed
        .into_iter()
        .map(|(node, units)| Ok((node, scan_of(&units, config)?)))
        .collect()
}

/// The scan of `units`, all placed on one node: every object has nodes of its own.
fn scan_of(units: &[&Unit], config: &PhysicalPlannerConfig) -> Result<Scan, PlanError> {
    let object_id = &units[0].object_id;
    if units.iter().any(|unit| unit.object_id != *object_id) {
        return Err(PlanError::Inconsistent);
    }
    let groups = units
        .iter()
        .map(|unit| IngestGroup {
            row_group: unit.row_group,
            rows: unit.rows,
            chunks: unit.drafts.iter().map(DraftRead::chunk).collect(),
        })
        .collect();
    Ok(Scan {
        object_id: Some(object_id.clone()),
        groups,
        fetches: coalesce(units, config)?,
    })
}

/// `units`' reads cut into pieces of at most `max_request_bytes`, merged in offset order while
/// the gap to the next is at most `max_gap_bytes` and the fetch stays within
/// `max_request_bytes`, or the next overlaps it.
fn coalesce(units: &[&Unit], config: &PhysicalPlannerConfig) -> Result<Vec<Fetch>, PlanError> {
    let cap = config.max_request_bytes.max(1);
    // (offset, (row group, read, offset in read), length): pieces at one offset go in the
    // order of their row group's reads.
    let mut pieces = Vec::new();
    for unit in units {
        for (read, draft) in unit.drafts.iter().enumerate() {
            if draft.length == 0 {
                return Err(PlanError::EmptyRange);
            }
            let mut at = 0;
            while at < draft.length {
                let length = (draft.length - at).min(cap);
                pieces.push((draft.offset + at, (unit.row_group, read, at), length));
                at += length;
            }
        }
    }
    pieces.sort_unstable();
    let mut fetches = Vec::new();
    let mut open: Option<(u64, u64, BTreeSet<u32>)> = None;
    for (offset, (row_group, _, _), length) in pieces {
        let end = range_end(offset, length)?;
        match &mut open {
            Some((start, open_end, row_groups))
                if offset.saturating_sub(*open_end) <= config.max_gap_bytes
                    && (end.max(*open_end) - *start <= config.max_request_bytes
                        || offset < *open_end) =>
            {
                *open_end = end.max(*open_end);
                row_groups.insert(row_group);
            }
            _ => {
                fetches.extend(open.take().map(|open| fetch(open, config)).transpose()?);
                open = Some((offset, end, BTreeSet::from([row_group])));
            }
        }
    }
    fetches.extend(open.map(|open| fetch(open, config)).transpose()?);
    Ok(fetches)
}

/// The fetch of bytes `start..end`, which serves `row_groups`. Overlapping reads can stretch
/// one past `max_request_bytes`, which no host fetch may.
fn fetch(
    (start, end, row_groups): (u64, u64, BTreeSet<u32>),
    config: &PhysicalPlannerConfig,
) -> Result<Fetch, PlanError> {
    let length = end - start;
    if length > config.max_request_bytes {
        return Err(PlanError::Inconsistent);
    }
    Ok(Fetch {
        offset: start,
        length,
        row_groups: row_groups.into_iter().collect(),
    })
}
