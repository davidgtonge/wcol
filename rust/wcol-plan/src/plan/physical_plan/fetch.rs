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
            constants: unit.constants,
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

/// `reads`, each the chunks of a row group of an object, cut into pieces, in order.
fn cut<'a>(reads: impl Iterator<Item = (u16, u32, &'a [IngestGroupChunk])> + Clone) -> Vec<Piece> {
    let chunks = reads.clone().flat_map(|(.., chunks)| chunks);
    let count = chunks.map(|chunk| u64::from(chunk.length).div_ceil(MAX_REQUEST_BYTES) as usize);
    let mut pieces = Vec::with_capacity(count.sum());
    for (source, row_group, chunks) in reads {
        for (read, chunk) in chunks.iter().enumerate() {
            let length = u64::from(chunk.length);
            let starts = (0..length).step_by(MAX_REQUEST_BYTES as usize);
            pieces.extend(starts.map(|at| Piece {
                source,
                offset: chunk.offset + at,
                row_group,
                read,
                length: (length - at).min(MAX_REQUEST_BYTES),
            }));
        }
    }
    pieces.sort_unstable();
    pieces
}

/// `pieces`, in order, merged into one span while they are of one object, the gap to the next is
/// at most [`MAX_GAP_BYTES`] and the span stays within [`MAX_REQUEST_BYTES`], or the next overlaps
/// it.
fn merge(pieces: &[Piece]) -> impl Iterator<Item = Span> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let first = pieces.get(at)?;
        let mut span = Span {
            start: first.offset,
            end: first.offset,
            pieces: at..at,
        };
        for piece in &pieces[at..] {
            // Within its chunk, whose end `row_group_unit` checked.
            let end = span.end.max(piece.offset + piece.length);
            let joins = piece.source == first.source
                && piece.offset.saturating_sub(span.end) <= MAX_GAP_BYTES
                && (end - span.start <= MAX_REQUEST_BYTES || piece.offset < span.end);
            if !joins {
                break;
            }
            span.end = end;
            span.pieces.end += 1;
        }
        at = span.pieces.end;
        Some(span)
    })
}

/// The fetches of `units`' reads.
fn coalesce(units: &[Unit]) -> Result<Vec<Fetch>, PlaceError> {
    let reads = units.iter();
    let pieces = cut(reads.map(|unit| (unit.source, unit.row_group, &unit.chunks[..])));
    merge(&pieces).map(|span| fetch(span, &pieces)).collect()
}

/// How many fetches one row group's `chunks` take when no other's are beside them.
pub(super) fn estimated_requests(chunks: &[IngestGroupChunk]) -> u64 {
    merge(&cut(std::iter::once((0, 0, chunks)))).count() as u64
}

/// The fetch of `span`, for the row groups of its pieces. Overlapping chunks can stretch one past
/// [`MAX_REQUEST_BYTES`], which no host fetch may.
fn fetch(span: Span, pieces: &[Piece]) -> Result<Fetch, PlaceError> {
    let length = span.end - span.start;
    if length > MAX_REQUEST_BYTES {
        return Err(PlaceError::OverlappingChunks);
    }
    let source = pieces[span.pieces.start].source;
    let row_groups: BTreeSet<u32> = pieces[span.pieces]
        .iter()
        .map(|piece| piece.row_group)
        .collect();
    Ok(Fetch {
        source,
        length,
        row_groups: row_groups.into_iter().collect(),
    })
}
