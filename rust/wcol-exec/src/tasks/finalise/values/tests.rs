use wcol_aggregate::stream::FrameKind;
use wcol_data::{utf8_span, OwnedWcolBatch, RowBatchWcsEgress, WcolColumn};

use super::FinalValues;
use crate::tasks::reduce::schema;
use crate::testutil::{catalog, scan, wcs_frames, GROUPS};

/// The final values of `payloads`, partial frames of GROUPS, pushed in that order.
fn values_of<'a>(payloads: impl Iterator<Item = &'a [u8]>) -> OwnedWcolBatch {
    let schema = schema(GROUPS.group_by, &(GROUPS.aggregates)(), &catalog()).unwrap();
    let mut values = FinalValues::new(schema, super::GroupOrder::KEYS).unwrap();
    for payload in payloads {
        values.push(payload).unwrap();
    }
    let batch = values.take().unwrap();
    assert_eq!(values.take().unwrap().row_count(), 0, "take starts again");
    batch
}

fn frames(batch: &OwnedWcolBatch) -> Vec<u8> {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    egress.drain_to_vec().unwrap()
}

#[test]
fn rows_are_in_key_order_however_the_groups_were_split_across_frames() {
    // 2,000 rows of distinct values, so about as many groups, each in one frame.
    let stream = scan(GROUPS, 0, 1, 2000);
    let partials: Vec<&[u8]> = wcs_frames(&stream)
        .filter(|(kind, _)| *kind == FrameKind::Partial)
        .map(|(_, payload)| payload)
        .collect();
    assert!(partials.len() > 1, "the groups span several frames");
    let forward = values_of(partials.iter().copied());
    assert!(forward.row_count() > 1000);
    let backward = values_of(partials.iter().rev().copied());
    assert_eq!(frames(&backward), frames(&forward));
    // The first key part, URL: NULL first, then by value.
    let mut storage = Vec::new();
    let view = forward.view_with(&mut storage);
    let WcolColumn::Utf8 {
        offsets,
        lengths,
        bytes,
        nulls,
        ..
    } = &view.columns[0]
    else {
        panic!("URL is text");
    };
    let urls: Vec<Option<&[u8]>> = (0..view.row_count)
        .map(|row| (nulls[row] != 0).then(|| utf8_span(offsets, *lengths, bytes, row)))
        .collect();
    assert!(urls[0].is_none());
    assert!(urls.windows(2).all(|pair| pair[0] <= pair[1]));
}
