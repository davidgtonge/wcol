//! Each node's scan: the chunks of the row groups placed on it, and the planner's model of the
//! fetches that read them.

use std::collections::BTreeSet;

use super::*;

/// The scan of each node `units` are placed on, in node order.
pub(super) fn scans_by_node(units: Vec<Unit>) -> Result<BTreeMap<NodeId, Scan>, PlaceError> {
    let mut placed: BTreeMap<NodeId, Vec<Unit>> = BTreeMap::new();
    for unit in units {
        placed.entry(unit.node).or_default().push(unit);
    }
    placed
        .into_iter()
        .map(|(node, units)| Ok((node, scan_of(units)?)))
        .collect()
}

/// The scan of `units`, all placed on one node.
fn scan_of(units: Vec<Unit>) -> Result<Scan, PlaceError> {
    let fetches = coalesce(&units)?;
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

/// `units`' reads cut into pieces of at most [`MAX_REQUEST_BYTES`], each object's merged in offset
/// order while the gap to the next is at most [`MAX_GAP_BYTES`] and the fetch stays within
/// [`MAX_REQUEST_BYTES`], or the next overlaps it.
fn coalesce(units: &[Unit]) -> Result<Vec<Fetch>, PlaceError> {
    // ((source, offset), (row group, read, offset in read), length): pieces at one offset go in
    // the order of their row group's reads.
    let mut pieces = Vec::new();
    for unit in units {
        for (read, chunk) in unit.chunks.iter().enumerate() {
            let length = u64::from(chunk.length);
            let mut at = 0;
            while at < length {
                let piece = (length - at).min(MAX_REQUEST_BYTES);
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
                    && offset.saturating_sub(*open_end) <= MAX_GAP_BYTES
                    && (end.max(*open_end) - *start <= MAX_REQUEST_BYTES || offset < *open_end) =>
            {
                *open_end = end.max(*open_end);
                row_groups.insert(row_group);
            }
            _ => {
                fetches.extend(open.take().map(|(_, open)| fetch(open)).transpose()?);
                open = Some((source, (offset, end, BTreeSet::from([row_group]))));
            }
        }
    }
    fetches.extend(open.map(|(_, open)| fetch(open)).transpose()?);
    Ok(fetches)
}

/// The fetch of bytes `start..end`, which serves `row_groups`. Overlapping chunks can stretch
/// one past [`MAX_REQUEST_BYTES`], which no host fetch may.
fn fetch((start, end, row_groups): Span) -> Result<Fetch, PlaceError> {
    let length = end - start;
    if length > MAX_REQUEST_BYTES {
        return Err(PlaceError::OverlappingChunks);
    }
    Ok(Fetch {
        length,
        row_groups: row_groups.into_iter().collect(),
    })
}
