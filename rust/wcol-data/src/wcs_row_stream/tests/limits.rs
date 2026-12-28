use super::egress::{Sent, SentDictionaries};
use super::*;
use crate::wcs::{DATA_BATCH_PREFIX, FRAME_DATA_BATCH};
use std::collections::HashMap;

#[test]
fn large_batch_splits_on_row_boundaries_and_round_trips() {
    const ROWS: usize = 1500;
    let mut bytes = Vec::new();
    let mut offsets = vec![0u32];
    for row in 0..ROWS {
        let text = format!("row-{row:04}-{}", "x".repeat(48));
        bytes.extend(text.into_bytes());
        offsets.push(bytes.len() as u32);
    }
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(0, offsets, bytes, vec![1; ROWS])])
            .unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let mut off = 0;
    let mut data_frames = 0usize;
    while off + crate::wcs::WCS_HEADER_BYTES <= wire.len() {
        let payload = u32::from_le_bytes(wire[off + 8..off + 12].try_into().unwrap()) as usize;
        assert!(
            payload <= WCS_MAX_PAYLOAD,
            "payload {payload} exceeds {WCS_MAX_PAYLOAD}"
        );
        if wire[off + 5] == FRAME_DATA_BATCH {
            data_frames += 1;
        }
        off += crate::wcs::WCS_HEADER_BYTES + payload;
    }
    assert_eq!(off, wire.len());
    assert!(
        data_frames > 1,
        "expected several data frames, got {data_frames}"
    );
    let mut ingress = RowBatchWcsIngress::new();
    let mut at = 0;
    let mut width = 1usize;
    while at < wire.len() {
        let end = (at + width).min(wire.len());
        ingress.feed(&wire[at..end]).unwrap();
        at = end;
        width = width % 13 + 1;
    }
    ingress.finish_feed().unwrap();
    let rows: usize = ingress
        .take_batches()
        .iter()
        .map(|item| item.row_count())
        .sum();
    assert_eq!(rows, ROWS);
}

#[test]
fn large_string_dictionary_installs_in_multiple_frames() {
    let strings: Vec<Vec<u8>> = (0..2_000)
        .map(|index| format!("phrase-{index:05}").into_bytes())
        .collect();
    let refs: Vec<&[u8]> = strings.iter().map(Vec::as_slice).collect();
    let dict = dict_bytes(&refs);
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        2,
        (0..2_000).collect(),
        vec![1; 2_000],
        dict,
    )])
    .unwrap();
    let back = round_trip(std::slice::from_ref(&batch));
    assert_eq!(back.len(), 1);
    assert_same_batch(&batch, &back[0]);
}

#[test]
fn composite_key_columns_round_trip() {
    let dict = dict_bytes(&[b"engine-a", b"engine-b"]);
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::dict_id(0, vec![0, 1, 0], vec![1; 3], dict),
        OwnedColumn::i64(1, vec![10, 20, 30], vec![1; 3]),
    ])
    .unwrap();
    let back = round_trip(std::slice::from_ref(&batch));
    assert_same_batch(&batch, &back[0]);
}

#[test]
fn single_row_over_the_frame_limit_is_rejected() {
    let bytes = vec![b'a'; WCS_MAX_PAYLOAD];
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
        0,
        vec![0, bytes.len() as u32],
        bytes,
        vec![1],
    )])
    .unwrap();
    let err = RowBatchWcsEgress::new()
        .push_batch(batch.clone())
        .unwrap_err();
    let budget = WCS_MAX_PAYLOAD - DATA_BATCH_PREFIX;
    let limit = format!("more than the {budget} WCOL can send in one frame");
    assert!(err.as_str().contains(&limit), "{}", err.as_str());
}

#[test]
fn a_dictionary_goes_as_frames_each_written_into_its_slot() {
    let strings: Vec<Vec<u8>> = (0..20_000)
        .map(|index| format!("k{index:06}").into_bytes())
        .collect();
    let refs: Vec<&[u8]> = strings.iter().map(Vec::as_slice).collect();
    let dict = dict_bytes(&refs);
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        1,
        (0..20_000).collect(),
        vec![1; 20_000],
        dict,
    )])
    .unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    let header = crate::wcs::WCS_HEADER_BYTES;
    assert!(egress.has_pending_output());
    let mut slot = vec![0u8; header + WCS_MAX_PAYLOAD];
    let first = egress.poll_write(&mut slot).unwrap();
    assert!(first > header, "first frame {first} bytes");
    let rest = egress.drain_to_vec().unwrap();
    assert!(first + rest.len() > slot.len());
    assert!(!egress.has_pending_output());
}

/// The text no frame holds, as an entry of a dictionary.
fn too_long() -> Vec<u8> {
    vec![b'x'; WCS_MAX_PAYLOAD]
}

/// A dictionary with an entry no frame holds goes as its rows' values, from where the entry
/// comes: rows without it arrive, in frames that name no dictionary, or the one sent before.
#[test]
fn a_dictionary_no_frames_hold_goes_as_its_rows_values() {
    let long = too_long();
    let ids = |ids: &[u32], entries: &[&[u8]]| {
        let present = vec![1; ids.len()];
        let column = OwnedColumn::dict_id(1, ids.to_vec(), present, dict_bytes(entries));
        OwnedWcolBatch::of_columns(vec![column]).unwrap()
    };
    let batches = [
        ids(&[0, 1], &[b"a", b"b"]),
        ids(&[1, 3, 1, 0], &[b"a", b"b", &long, b"d"]),
        ids(&[3, 0], &[b"a", b"b", &long, b"d"]),
    ];
    let mut egress = RowBatchWcsEgress::new();
    for (batch, sent) in
        batches
            .iter()
            .zip([Sent::Entries(2), Sent::NoMoreEntries, Sent::NoMoreEntries])
    {
        egress.push_batch(batch.clone()).unwrap();
        let sent = SentDictionaries::Whole(HashMap::from([(1, sent)]));
        assert_eq!(egress.dictionaries, sent);
    }
    egress.push_end().unwrap();
    let back = decode_partition(&egress.drain_to_vec().unwrap());
    assert_eq!(back.len(), batches.len());
    for (batch, back) in batches.iter().zip(&back) {
        assert_eq!(cells(batch), cells(back));
    }
    // Another scope's dictionary is asked for itself.
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batches[1].clone()).unwrap();
    let mut other = batches[0].clone();
    other.set_scope(9);
    egress.push_batch(other).unwrap();
    let sent = SentDictionaries::Whole(HashMap::from([(1, Sent::Entries(2))]));
    assert_eq!(egress.dictionaries, sent);
}

/// A row that has the text no frame holds is refused, however its stream sends dictionaries: it
/// is WCOL's limit on valid data.
#[test]
fn a_row_of_a_text_no_frame_holds_is_refused() {
    let dict = dict_bytes(&[b"ok", &too_long()]);
    let column = OwnedColumn::dict_id(1, vec![1, 0], vec![1, 1], dict);
    let batch = OwnedWcolBatch::of_columns(vec![column]).unwrap();
    for (mut egress, said) in [
        (
            RowBatchWcsEgress::new(),
            "a row takes 65580 bytes, more than the 65523 WCOL can send in one frame",
        ),
        (
            partition_egress(0),
            "a value of column 1 takes 65557 bytes, more than the 65536 WCOL can send in one frame",
        ),
    ] {
        let refused = egress.push_batch(batch.clone()).unwrap_err();
        assert_eq!(refused.class(), crate::error::ErrorClass::Refused);
        assert_eq!(refused.as_str(), said);
        assert!(!matches!(egress.poll_write(&mut [0; 64]), Ok(1..)));
    }
}

/// 100 streams each keep their dictionary. No egress holds an encoded frame: each is written
/// into the slot it goes in.
#[test]
fn high_cardinality_streams_bound_frames_and_retain_dictionaries() {
    const STREAMS: usize = 100;
    const ENTRIES: usize = 2_500;
    let header = crate::wcs::WCS_HEADER_BYTES;
    let frame_cap = header + WCS_MAX_PAYLOAD;
    let mut egresses = Vec::with_capacity(STREAMS);
    let mut peak_frame = 0usize;
    for stream in 0..STREAMS {
        let values: Vec<Vec<u8>> = (0..ENTRIES)
            .map(|index| format!("s{stream:03}-e{index:04}-{}", "u".repeat(32)).into_bytes())
            .collect();
        let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
        let dict = dict_bytes(&refs);
        let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            1,
            vec![0; ENTRIES],
            vec![1; ENTRIES],
            dict,
        )])
        .unwrap();
        let mut egress = RowBatchWcsEgress::new();
        egress.push_batch(batch.clone()).unwrap();
        egress.push_end().unwrap();
        egresses.push(egress);
    }
    let mut ingresses = Vec::with_capacity(STREAMS);
    for egress in &mut egresses {
        let mut ingress = RowBatchWcsIngress::new();
        let mut chunk = vec![0u8; frame_cap];
        while egress.has_pending_output() {
            let n = egress.poll_write(&mut chunk).unwrap();
            assert!(n > 0, "a frame fits an empty slot");
            peak_frame = peak_frame.max(n);
            ingress.feed(&chunk[..n]).unwrap();
        }
        ingress.finish_feed().unwrap();
        ingresses.push(ingress);
    }
    drop(egresses);
    let per_stream: Vec<usize> = ingresses
        .iter()
        .map(RowBatchWcsIngress::dictionary_bytes)
        .collect();
    let total: usize = per_stream.iter().sum();
    eprintln!(
        "dict_streams={STREAMS} entries={ENTRIES} dict_bytes_per_stream={} dict_bytes_total={total} peak_frame_bytes={peak_frame} frame_cap={frame_cap}",
        per_stream[0],
    );
    assert!(per_stream.iter().all(|bytes| *bytes > 80_000));
    assert_eq!(per_stream.iter().min(), per_stream.iter().max());
}

/// The frames of `batch`, at most `frame` bytes each, and its rows decoded from them: the
/// heap the decoder allocated for them.
fn decoded_from(batch: OwnedWcolBatch, frame: usize) -> (usize, usize) {
    let mut egress = RowBatchWcsEgress::with_frame_bytes(frame);
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(&wire).unwrap();
    let heap = ingress
        .take_batches()
        .iter()
        .map(OwnedWcolBatch::heap_bytes)
        .sum();
    (wire.len(), heap)
}

/// What a reader of row frames allocates for their rows is at most
/// [`DECODED_PER_FRAME_BYTE`] times the frames' bytes, at the widest they decode: one-byte
/// integers, a row of many columns, empty strings, and one-byte dictionary ids.
#[test]
fn row_frames_decode_to_at_most_nine_times_their_bytes() {
    const ROWS: usize = 4096;
    let small = || (0..ROWS as i64).map(|row| row % 100).collect::<Vec<_>>();
    let wide = (0..105).map(|column| OwnedColumn::i64(column, vec![1], vec![1]));
    let empty = OwnedColumn::utf8(0, vec![0; ROWS + 1], Vec::new(), vec![1; ROWS]);
    let entries = vec![&b"a"[..]; 200];
    let ids = (0..ROWS as u32).map(|row| row % 200).collect();
    let ids = OwnedColumn::dict_id(0, ids, vec![1; ROWS], dict_bytes(&entries));
    for (name, columns, _rows) in [
        (
            "integers",
            vec![OwnedColumn::i64(0, small(), vec![1; ROWS])],
            ROWS,
        ),
        ("a wide row", wide.collect(), 1),
        ("empty strings", vec![empty], ROWS),
        ("dictionary ids", vec![ids], ROWS),
    ] {
        let batch = OwnedWcolBatch::of_columns(columns).unwrap();
        let (wire, heap) = decoded_from(batch, 16 << 10);
        assert!(
            heap <= DECODED_PER_FRAME_BYTE * wire,
            "{name}: {heap} bytes decoded from {wire}"
        );
    }
    // The bound is tight: one-byte integers decode to nearly nine times their frames.
    let ints =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, small(), vec![1; ROWS])]).unwrap();
    let (wire, heap) = decoded_from(ints, 16 << 10);
    assert!(
        heap > (DECODED_PER_FRAME_BYTE - 1) * wire,
        "{heap} from {wire}"
    );
}

/// A dictionary sent in many chunks grows its reader's table to at most twice its entries,
/// whatever the chunks, so a reader holding room for twice what it keeps needs only twice a
/// slot's chunks more as they arrive.
#[test]
fn a_dictionary_s_table_holds_at_most_twice_its_entries() {
    const ENTRIES: usize = 3000;
    let values: Vec<Vec<u8>> = (0..ENTRIES)
        .map(|entry| format!("entry-{entry}").into_bytes())
        .collect();
    let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
    // As many rows as entries: the dictionary pays, and goes whole, a chunk a frame.
    let ids = (0..ENTRIES as u32).collect();
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        0,
        ids,
        vec![1; ENTRIES],
        dict_bytes(&values),
    )])
    .unwrap();
    let mut egress = RowBatchWcsEgress::with_frame_bytes(1 << 10);
    egress.push_batch(batch).unwrap();
    let mut ingress = RowBatchWcsIngress::new();
    let mut slot = vec![0u8; 1 << 10];
    let mut chunks = 0;
    while egress.has_pending_output() {
        let n = egress.poll_write(&mut slot).unwrap();
        ingress.feed(&slot[..n]).unwrap();
        chunks += 1;
        for table in ingress.dicts.values() {
            let DictEntries::Bytes { ends, bytes } = table else {
                panic!("byte entries");
            };
            assert!(bytes.capacity() <= 2 * bytes.len().max(1));
            assert!(ends.capacity() <= 2 * ends.len().max(1));
        }
    }
    assert!(chunks > 10, "{chunks} frames");
    assert!(
        ingress.dictionary_bytes() > 0,
        "the table is kept for rows to come"
    );
}
