//! Scans' streams for tests: batches through the combiner, as a scan task sends them to one
//! reducer.

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::AggExpr;
use wcol_engine::for_v2::query::SelectionMask;
use wcol_engine::for_v2::stream::{OwnedWcolBatch, WcolBatch};
use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::stream::MAX_FRAME;

use super::{config, CombineOutput};
use crate::scan_task::program::Combine;

/// A scan's combiner: enough for a batch's groups, a small part of a stream's.
const TABLE_BYTES: u64 = 1 << 20;

/// One scan's stream of `batches`, combined as a scan combines them, then End; and the schema
/// of its frames.
pub(crate) fn scan_stream(
    group_by: &[u32],
    aggregates: &[AggExpr],
    catalog: &[CatalogColumn],
    batches: impl IntoIterator<Item = OwnedWcolBatch>,
) -> (Schema, Vec<u8>) {
    let combine = Combine {
        group_by: group_by.to_vec(),
        aggregates: aggregates.to_vec(),
        partitions: 1,
        table_bytes: TABLE_BYTES,
    };
    let batches: Vec<_> = batches.into_iter().collect();
    let rows = batches.iter().map(OwnedWcolBatch::row_count).max();
    let schema = config(&combine, catalog, MAX_FRAME).unwrap().schema;
    let mut output =
        CombineOutput::open(&combine, catalog, MAX_FRAME, rows.unwrap_or(0).max(1)).unwrap();
    let (mut stream, mut slot) = (Vec::new(), vec![0; MAX_FRAME]);
    // A scan hands its combiner no batch of no rows.
    for batch in batches.iter().filter(|b| b.row_count() > 0) {
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let selection = SelectionMask::all(batch.row_count());
        output
            .take_words(&view, selection.words(), selection.selected_count())
            .unwrap();
        drain(&mut output, Some(&view), &mut slot, &mut stream);
        while output.resuming() {
            output.resume(&view).unwrap();
            drain(&mut output, Some(&view), &mut slot, &mut stream);
        }
    }
    output.end();
    drain(&mut output, None, &mut slot, &mut stream);
    while let Some(port) = output.pending_port() {
        let n = output.write(port, &mut slot, None).unwrap();
        stream.extend_from_slice(&slot[..n]);
    }
    (schema, stream)
}

/// Every frame the combiner has flushed, onto `stream`.
fn drain(
    output: &mut CombineOutput,
    lent: Option<&WcolBatch<'_>>,
    slot: &mut [u8],
    stream: &mut Vec<u8>,
) {
    while let Some(port) = output.combiner.next_partition() {
        let n = output.write(port, slot, lent).unwrap();
        stream.extend_from_slice(&slot[..n]);
    }
}
