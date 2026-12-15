use wcol_aggregate::frame;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{FrameKind, MAX_PAYLOAD};
use wcol_aggregate::table::Batch;
use wcol_data::{utf8_span, OwnedWcolBatch, RowBatchWcsEgress, WcolColumn};

use super::{frame_bytes, ColData, FinalValues, GroupOrder, PlainCol};
use crate::program::types::AggKind;
use crate::tasks::reduce::schema;
use crate::testutil::{agg, catalog, scan, wcs_frames, Query, GROUPS, REGION, URL};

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

/// One frame's final values, held and then taken, stay within [`frame_bytes`] at both of its
/// edges: the most groups a frame holds, each with the shortest key, and one group whose text
/// fills the frame.
#[test]
fn a_frames_final_values_stay_within_their_bound() {
    let count = || vec![agg(AggKind::CountStar, None)];
    let queries = [
        GROUPS,
        Query {
            group_by: &[REGION],
            aggregates: count,
        },
        Query {
            group_by: &[URL],
            aggregates: count,
        },
    ];
    for query in queries {
        let schema = schema(query.group_by, &(query.aggregates)(), &catalog()).unwrap();
        let schema = schema.output().clone();
        let most = frame::max_rows(&schema, MAX_PAYLOAD);
        let longest = MAX_PAYLOAD - frame::bytes(&schema, 1, schema.min_stored_key_bytes(), 0);
        let texts = schema.string_keys() != 0;
        for (rows, text) in [(most, 0)].into_iter().chain(texts.then_some((1, longest))) {
            let (offsets, keys, words) = groups(&schema, rows, text);
            assert!(frame::fits(&schema, MAX_PAYLOAD, rows, keys.len(), 0));
            let mut values = FinalValues::new(schema.clone(), GroupOrder::KEYS).unwrap();
            assert!(values.streams());
            let hashes = vec![0; rows];
            let groups = Batch {
                key_offsets: &offsets,
                keys: &keys,
                hashes: &hashes,
                rows: &words,
                sketches: &[],
            };
            values.push_groups(groups).unwrap();
            let held: usize = values.columns.iter().map(capacity_bytes).sum();
            let batch = values.take().unwrap();
            assert_eq!(batch.row_count(), rows);
            let taken = rows * size_of::<usize>() + batch_bytes(&batch);
            let bound = frame_bytes(&schema);
            assert!(
                held + taken <= bound,
                "{rows} rows of {text} text bytes: {held} held and {taken} taken, past {bound}"
            );
        }
    }
}

/// `rows` groups of `schema`, every number part 0, the first string part `text` bytes long and
/// any other empty, their states empty: a frame's keys, as the schema's tables store them, its
/// key offsets and its rows.
fn groups(schema: &Schema, rows: usize, text: usize) -> (Vec<u32>, Vec<u8>, Vec<u64>) {
    let strings = schema.string_keys().count_ones() as usize;
    let numbers = schema.key_parts() - strings;
    let mut key = vec![0; 4 + 8 * numbers];
    for part in 0..strings {
        let len = if part == 0 { text } else { 0 };
        key.extend_from_slice(&(len as u32).to_be_bytes());
        key.resize(key.len() + len, b'a');
    }
    let canonical = std::mem::take(&mut key);
    key.resize(schema.packing().stored_len(&CANONICAL, &canonical), 0);
    schema.packing().store(&CANONICAL, &canonical, &mut key);
    let mut offsets = vec![0];
    let mut keys = Vec::with_capacity(rows * key.len());
    for _ in 0..rows {
        keys.extend_from_slice(&key);
        offsets.push(keys.len() as u32);
    }
    (offsets, keys, vec![0; rows * schema.row_words()])
}

/// What a column of final values holds: its vectors' capacities.
fn capacity_bytes(column: &PlainCol) -> usize {
    column.nulls.capacity()
        + match &column.data {
            ColData::I64(values) => values.capacity() * size_of::<i64>(),
            ColData::F64(values) => values.capacity() * size_of::<f64>(),
            ColData::Wide(values) => values.capacity() * size_of::<i128>(),
            ColData::Bytes { offsets, bytes } => {
                offsets.capacity() * size_of::<u32>() + bytes.capacity()
            }
        }
}

/// What a batch of final values' rows holds, each of its vectors sized to them.
fn batch_bytes(batch: &OwnedWcolBatch) -> usize {
    let mut storage = Vec::new();
    let view = batch.view_with(&mut storage);
    let bytes = |column: &WcolColumn| match column {
        WcolColumn::I64 { values, nulls, .. } => values.len() * size_of::<i64>() + nulls.len(),
        WcolColumn::F64 { values, nulls, .. } => values.len() * size_of::<f64>() + nulls.len(),
        WcolColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => size_of_val(*offsets) + bytes.len() + nulls.len(),
        _ => panic!("final values write no dictionaries"),
    };
    view.columns.iter().map(bytes).sum()
}
