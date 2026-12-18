//! Coalesce each node's reads into bounded fetch requests.

use super::*;

/// A piece of a read, its object's id borrowed from the read.
pub(super) struct PieceUnit<'a> {
    pub(super) node: NodeId,
    pub(super) object_id: &'a str,
    pub(super) abs_offset: u64,
    pub(super) length: u64,
    pub(super) read_id: u32,
    pub(super) read_offset: u64,
}

pub(super) struct OpenFetch {
    pub(super) node: NodeId,
    pub(super) object_id: String,
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) read_ids: BTreeMap<u32, ()>,
}

/// `read` cut into pieces of at most `max` bytes, to `out`.
pub(super) fn split_read_pieces<'a>(
    read: &'a LogicalRead,
    max: u64,
    out: &mut Vec<PieceUnit<'a>>,
) -> Result<(), PlanError> {
    if read.length == 0 {
        return Err(PlanError::EmptyRange);
    }
    let cap = max.max(1);
    let mut read_offset = 0u64;
    let mut abs = read.offset;
    while read_offset < read.length {
        let take = (read.length - read_offset).min(cap);
        out.push(PieceUnit {
            node: read.node,
            object_id: &read.object_id,
            abs_offset: abs,
            length: take,
            read_id: read.id,
            read_offset,
        });
        read_offset += take;
        abs += take;
    }
    Ok(())
}

pub(super) fn coalesce(
    reads: &[LogicalRead],
    nodes: &[NodeId],
    config: &PhysicalPlannerConfig,
) -> Result<Vec<FetchRequest>, PlanError> {
    let mut units = Vec::new();
    for read in reads {
        split_read_pieces(read, config.max_request_bytes, &mut units)?;
    }
    let mut fetches = Vec::new();
    for node in nodes {
        let mut mine: Vec<&PieceUnit> = units.iter().filter(|unit| unit.node == *node).collect();
        mine.sort_by(|left, right| {
            left.object_id
                .cmp(right.object_id)
                .then(left.abs_offset.cmp(&right.abs_offset))
                .then(left.read_id.cmp(&right.read_id))
                .then(left.read_offset.cmp(&right.read_offset))
        });
        let mut open: Option<OpenFetch> = None;
        for unit in mine {
            let end = range_end(unit.abs_offset, unit.length)?;
            let can_merge = match &open {
                Some(group)
                    if group.object_id == unit.object_id && unit.abs_offset >= group.start =>
                {
                    let gap = unit.abs_offset.saturating_sub(group.end);
                    let new_end = group.end.max(end);
                    let new_len = new_end - group.start;
                    let overlaps = unit.abs_offset < group.end;
                    gap <= config.max_gap_bytes && (new_len <= config.max_request_bytes || overlaps)
                }
                _ => false,
            };
            if can_merge {
                let group = open.as_mut().ok_or(PlanError::Inconsistent)?;
                group.end = group.end.max(end);
                group.read_ids.insert(unit.read_id, ());
            } else {
                if let Some(group) = open.take() {
                    fetches.push(finish_fetch(fetches.len() as u32, group)?);
                }
                let mut read_ids = BTreeMap::new();
                read_ids.insert(unit.read_id, ());
                open = Some(OpenFetch {
                    node: *node,
                    object_id: unit.object_id.to_string(),
                    start: unit.abs_offset,
                    end,
                    read_ids,
                });
            }
        }
        if let Some(group) = open.take() {
            fetches.push(finish_fetch(fetches.len() as u32, group)?);
        }
    }
    Ok(fetches)
}

pub(super) fn finish_fetch(id: u32, group: OpenFetch) -> Result<FetchRequest, PlanError> {
    let logical_reads = group.read_ids.keys().copied().collect::<Vec<_>>();
    Ok(FetchRequest {
        id,
        node: group.node,
        object_id: group.object_id,
        offset: group.start,
        length: group
            .end
            .checked_sub(group.start)
            .ok_or(PlanError::Overflow)?,
        logical_reads,
    })
}

pub(super) fn metrics_of(
    fetches: &[FetchRequest],
    nodes: &[NodeId],
) -> Result<PlannerMetrics, PlanError> {
    let mut node_metrics = Vec::new();
    for node in nodes {
        let mine: Vec<_> = fetches.iter().filter(|fetch| fetch.node == *node).collect();
        if mine.is_empty() {
            continue;
        }
        let fetched_bytes = mine
            .iter()
            .try_fold(0u64, |sum, fetch| sum.checked_add(fetch.length))
            .ok_or(PlanError::Overflow)?;
        node_metrics.push(NodeMetrics {
            node: *node,
            fetched_bytes,
            request_count: mine.len() as u32,
        });
    }
    Ok(PlannerMetrics {
        nodes: node_metrics,
        hash_reducers: 1,
        estimated_distinct_groups: 0,
        estimated_group_bytes: 0,
    })
}
