//! Colocated multi-operator driver (owned batches + selection masks, no WCS1).

use crate::exec::operator::{Operator, OperatorIo, StreamProgress, WcolStreamItem};
use crate::stream::OwnedWcolBatch;

/// Push row batches through `op`; returns downstream items (usually one partial after EOF).
pub fn drive_operator<'r>(
    op: &mut dyn Operator,
    inputs: Vec<WcolStreamItem<'r>>,
    finish_with_eof: bool,
) -> Result<Vec<WcolStreamItem<'r>>, String> {
    let mut outputs = Vec::new();
    for item in inputs {
        pump_once(op, Some(item), false, &mut outputs)?;
    }
    if finish_with_eof {
        pump_once(op, None, true, &mut outputs)?;
    }
    Ok(outputs)
}

fn pump_once<'r>(
    op: &mut dyn Operator,
    mut input: Option<WcolStreamItem<'r>>,
    input_eof: bool,
    outputs: &mut Vec<WcolStreamItem<'r>>,
) -> Result<(), String> {
    let mut out_slot = None;
    let mut io = OperatorIo {
        input: None,
        input_slot: Some(&mut input),
        input_eof,
        output: &mut out_slot,
        host_bytes: None,
        output_port: None,
        bytes_written: &mut 0,
    };
    match op.poll(&mut io)? {
        StreamProgress::NeedInput | StreamProgress::Finished => Ok(()),
        StreamProgress::HaveOutput => {
            if let Some(item) = out_slot.take() {
                outputs.push(item);
            }
            Ok(())
        }
        StreamProgress::Blocked => Err("colocated driver hit backpressure".to_string()),
        StreamProgress::NeedHostRead { .. } => {
            Err("host read not supported in drive_operator".to_string())
        }
    }
}

pub fn row_batches(items: &[OwnedWcolBatch]) -> Vec<WcolStreamItem<'static>> {
    items
        .iter()
        .map(|b| WcolStreamItem::from_row_batch(clone_row_batch(b)))
        .collect()
}

pub(crate) fn clone_row_batch(batch: &OwnedWcolBatch) -> OwnedWcolBatch {
    let mut col_view = Vec::new();
    let mut out = OwnedWcolBatch::from_view(&batch.view_with(&mut col_view), None)
        .expect("a batch's own columns fit a batch");
    out.copy_stream_meta_from(batch);
    out
}
