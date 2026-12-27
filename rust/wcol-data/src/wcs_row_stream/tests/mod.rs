use super::*;
use crate::wcs::{WCS_HEADER_BYTES, WCS_MAX_PAYLOAD};
use crate::{utf8_span, DictEntries, Entry, OwnedColumn, OwnedWcolBatch, WcolColumn};

mod codec;
mod frames;
mod limits;

/// Decode one partition stream the way a reducer port does.
pub(super) fn decode_partition(wire: &[u8]) -> Vec<OwnedWcolBatch> {
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(wire).unwrap();
    ingress.finish_feed().unwrap();
    ingress.take_batches()
}

/// The egress of partition `partition`, its frames as long as they come.
pub(super) fn partition_egress(partition: u32) -> RowBatchWcsEgress {
    let frame_bytes = WCS_HEADER_BYTES + WCS_MAX_PAYLOAD;
    RowBatchWcsEgress::of_partition(partition, frame_bytes, SendDictionaries::Referenced)
}

/// Each row's dictionary value, `None` for a null row.
pub(super) fn dict_values(batch: &OwnedWcolBatch) -> Vec<Option<Vec<u8>>> {
    let mut cols = Vec::new();
    let view = batch.view_with(&mut cols);
    let WcolColumn::DictId {
        ids,
        nulls,
        dictionary,
        ..
    } = &view.columns[0]
    else {
        panic!("expected a dictionary column");
    };
    let entries = dictionary.as_entries();
    ids.iter()
        .zip(nulls.iter())
        .map(|(id, valid)| {
            (*valid != 0).then(|| {
                let entry = entries.bytes(*id as usize).expect("byte entries");
                entry.to_vec()
            })
        })
        .collect()
}

pub(super) fn round_trip(batches: &[OwnedWcolBatch]) -> Vec<OwnedWcolBatch> {
    let mut egress = RowBatchWcsEgress::new();
    for batch in batches {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let mut ingress = RowBatchWcsIngress::new();
    for byte in wire.chunks(1) {
        ingress.feed(byte).unwrap();
    }
    ingress.finish_feed().unwrap();
    ingress.take_batches()
}

pub(super) fn dict_bytes(values: &[&[u8]]) -> DictEntries {
    DictEntries::byte_arrays(values)
}

/// Each column's cells as bytes (`None` for null): a dictionary column and its plain
/// values compare equal, since the egress may send either.
pub(super) fn cells(batch: &OwnedWcolBatch) -> Vec<(u32, Vec<Option<Vec<u8>>>)> {
    let mut cols = Vec::new();
    let view = batch.view_with(&mut cols);
    let rows = view.row_count;
    view.columns
        .iter()
        .map(|col| {
            let cell =
                |row: usize| -> Option<Vec<u8>> {
                    match col {
                        WcolColumn::I64 { values, nulls, .. } => {
                            (nulls[row] != 0).then(|| values.get(row).to_le_bytes().to_vec())
                        }
                        WcolColumn::F64 { values, nulls, .. } => (nulls[row] != 0)
                            .then(|| values.get(row).to_bits().to_le_bytes().to_vec()),
                        WcolColumn::Utf8 {
                            offsets,
                            lengths,
                            bytes,
                            nulls,
                            ..
                        } => (nulls[row] != 0)
                            .then(|| utf8_span(offsets, *lengths, bytes, row).to_vec()),
                        WcolColumn::DictId {
                            ids,
                            nulls,
                            dictionary,
                            ..
                        } => (nulls[row] != 0).then(|| {
                            let id = ids[row] as usize;
                            match dictionary.as_entries().get(id).expect("an entry") {
                                Entry::Int(value) => value.to_le_bytes().to_vec(),
                                Entry::Float(value) => value.to_bits().to_le_bytes().to_vec(),
                                Entry::Bytes(bytes) => bytes.to_vec(),
                            }
                        }),
                    }
                };
            let column = match col {
                WcolColumn::I64 { column, .. }
                | WcolColumn::F64 { column, .. }
                | WcolColumn::Utf8 { column, .. }
                | WcolColumn::DictId { column, .. } => *column,
            };
            (column, (0..rows).map(cell).collect())
        })
        .collect()
}

pub(super) fn assert_same_batch(left: &OwnedWcolBatch, right: &OwnedWcolBatch) {
    assert_eq!(left.row_count(), right.row_count());
    assert_eq!(left.dict_scope(), right.dict_scope());
    assert_eq!(cells(left), cells(right));
}
