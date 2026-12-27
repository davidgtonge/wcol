//! Each node's scan: the chunks of the row groups placed on it, and the planner's model of the
//! fetches that read them.

use std::collections::BTreeSet;
use std::ops::Range;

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

/// At most [`MAX_REQUEST_BYTES`] of a row group's read, in the order of their object, their
/// offset, and then their row group's reads.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Piece {
    source: u16,
    offset: u64,
    row_group: u32,
    read: usize,
    length: u64,
}

/// Bytes `start..end` of an object, and the pieces that lie in them.
struct Span {
    start: u64,
    end: u64,
    pieces: Range<usize>,
}

/// `chunks`, the reads of `row_group` of object `source`, cut into pieces.
fn cut(
    source: u16,
    row_group: u32,
    chunks: &[IngestGroupChunk],
) -> impl Iterator<Item = Piece> + '_ {
    chunks.iter().enumerate().flat_map(move |(read, chunk)| {
        let length = u64::from(chunk.length);
        let starts = (0..length).step_by(MAX_REQUEST_BYTES as usize);
        starts.map(move |at| Piece {
            source,
            offset: chunk.offset + at,
            row_group,
            read,
            length: (length - at).min(MAX_REQUEST_BYTES),
        })
    })
}

/// `pieces`, sorted, merged into one span while they are of one object, the gap to the next is at
/// most [`MAX_GAP_BYTES`] and the span stays within [`MAX_REQUEST_BYTES`], or the next overlaps
/// it.
fn merge(pieces: &[Piece]) -> Vec<Span> {
    let mut spans: Vec<Span> = Vec::new();
    for (at, piece) in pieces.iter().enumerate() {
        // Within its chunk, whose end `row_group_unit` checked.
        let end = piece.offset + piece.length;
        match spans.last_mut() {
            Some(open)
                if pieces[open.pieces.start].source == piece.source
                    && piece.offset.saturating_sub(open.end) <= MAX_GAP_BYTES
                    && (end.max(open.end) - open.start <= MAX_REQUEST_BYTES
                        || piece.offset < open.end) =>
            {
                open.end = end.max(open.end);
                open.pieces.end = at + 1;
            }
            _ => spans.push(Span {
                start: piece.offset,
                end,
                pieces: at..at + 1,
            }),
        }
    }
    spans
}

/// The fetches of `units`' reads.
fn coalesce(units: &[Unit]) -> Result<Vec<Fetch>, PlaceError> {
    let mut pieces: Vec<Piece> = (units.iter())
        .flat_map(|unit| cut(unit.source, unit.row_group, &unit.chunks))
        .collect();
    pieces.sort_unstable();
    let fetches = merge(&pieces).into_iter().map(|span| fetch(span, &pieces));
    fetches.collect()
}

/// How many fetches one row group's `chunks` take when no other's are beside them.
pub(super) fn estimated_requests(chunks: &[IngestGroupChunk]) -> u64 {
    let mut pieces: Vec<Piece> = cut(0, 0, chunks).collect();
    pieces.sort_unstable();
    merge(&pieces).len() as u64
}

/// The fetch of `span`, for the row groups of its pieces. Overlapping chunks can stretch one past
/// [`MAX_REQUEST_BYTES`], which no host fetch may.
fn fetch(span: Span, pieces: &[Piece]) -> Result<Fetch, PlaceError> {
    let length = span.end - span.start;
    if length > MAX_REQUEST_BYTES {
        return Err(PlaceError::OverlappingChunks);
    }
    let row_groups: BTreeSet<u32> = pieces[span.pieces]
        .iter()
        .map(|piece| piece.row_group)
        .collect();
    Ok(Fetch {
        length,
        row_groups: row_groups.into_iter().collect(),
    })
}
