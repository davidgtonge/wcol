//! Scans' streams for tests: batches through the combiner, as a scan task sends them to one
//! reducer.

use crate::program::types::AggExpr;
use wcol_aggregate::combine::Route;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::MAX_FRAME;
use wcol_data::catalog::CatalogColumn;
use wcol_data::SelectionMask;
use wcol_data::{OwnedWcolBatch, WcolBatch};

use super::{config, CombineOutput};
use crate::tasks::output::Written;
use crate::tasks::scan::program::Combine;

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
        route: Route::Key,
        table_bytes: TABLE_BYTES,
        smallest: None,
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
    output.end().unwrap();
    drain(&mut output, None, &mut slot, &mut stream);
    while let Some(port) = output.pending_port() {
        send(&mut output, port, None, &mut slot, &mut stream);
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
        send(output, port, lent, slot, stream);
    }
}

/// Write `port`'s next frame into `slot`, the one port's, onto `stream` once it closes.
fn send(
    output: &mut CombineOutput,
    port: u32,
    lent: Option<&WcolBatch<'_>>,
    slot: &mut [u8],
    stream: &mut Vec<u8>,
) {
    match output.write(port, slot, lent).unwrap() {
        Written::Bytes(n) => stream.extend_from_slice(&slot[..n]),
        Written::Held => {}
    }
}
