use std::collections::HashMap;

use super::egress::{Sent, SentDictionaries};
use super::*;
use crate::dictionary_frame::ScopedColumn;
use crate::error::ErrorClass;
use crate::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_DICTIONARY};

#[test]
fn a_partition_stream_sends_only_the_entries_its_rows_reference() {
    let scan_dict = dict_bytes(&[b"a", b"bb", b"ccc", b"dddd", b"eeeee", b"ffffff"]);
    let batch = |scope: u32, ids: Vec<u32>, present: Vec<u8>| {
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            3,
            ids,
            present,
            scan_dict.clone(),
        )])
        .unwrap();
        batch.set_scope(scope);
        batch
    };
    let sent = vec![
        batch(4, vec![4, 1, 4], vec![1, 1, 1]),
        // Row 2 is null; entry 2 is new, entry 1 was already sent.
        batch(4, vec![2, 1, 5], vec![1, 1, 0]),
        // The next row group starts its own local numbering.
        batch(5, vec![0, 0], vec![0, 1]),
    ];
    let mut egress = partition_egress(1);
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();

    let back = decode_partition(&wire);
    assert_eq!(back.len(), sent.len());
    for (sent, back) in sent.iter().zip(&back) {
        assert_eq!(dict_values(back), dict_values(sent));
    }
    // Scope 4 installed entries 4, 1, then 2: three of six, never the whole dictionary.
    let installed = |batch: &OwnedWcolBatch| {
        let mut cols = Vec::new();
        let view = batch.view_with(&mut cols);
        match &view.columns[0] {
            WcolColumn::DictId { dictionary, .. } => dictionary.entry_count(),
            _ => unreachable!(),
        }
    };
    assert_eq!(installed(&back[1]), 3);
    assert_eq!(installed(&back[2]), 1);
}

#[test]
fn typed_batches_round_trip_one_byte_at_a_time() {
    let mut columns = vec![
        OwnedColumn::i64(0, vec![i64::MIN, 0, 42, 7], vec![1, 0, 1, 1]),
        OwnedColumn::f64(
            1,
            vec![
                0.0,
                -0.0,
                f64::from_bits(0x7ff0_0000_0000_0001),
                f64::INFINITY,
            ],
            vec![1, 1, 1, 0],
        ),
    ];
    let mut bytes = Vec::new();
    let mut offsets = vec![0u32];
    for value in [b"".as_slice(), "héllo 你好".as_bytes(), b"a", b"x"] {
        bytes.extend_from_slice(value);
        offsets.push(bytes.len() as u32);
    }
    columns.push(OwnedColumn::utf8(2, offsets, bytes, vec![1, 1, 0, 1]));
    columns.push(OwnedColumn::dict_id(
        3,
        vec![0, 1, 2, 1],
        vec![1, 1, 1, 0],
        dict_bytes(&[b"aa", "héllo".as_bytes(), b""]),
    ));
    let mut batch = OwnedWcolBatch::of_columns(columns).unwrap();
    batch.set_scope(7);

    let back = round_trip(&[batch.clone()]);
    assert_eq!(back.len(), 1);
    assert_same_batch(&batch, &back[0]);
}

#[test]
fn dictionary_is_sent_once_and_scopes_do_not_mix() {
    let mut first = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        0,
        vec![0, 1],
        vec![1, 1],
        dict_bytes(&[b"a", b"b"]),
    )])
    .unwrap();
    first.set_scope(1);
    let mut second = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        0,
        vec![1],
        vec![1],
        dict_bytes(&[b"a", b"b"]),
    )])
    .unwrap();
    second.set_scope(1);
    let mut other = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
        0,
        vec![0, 1],
        vec![1, 1],
        DictEntries::int64(&[9, 8]),
    )])
    .unwrap();
    other.set_scope(2);

    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(first.clone()).unwrap();
    egress.push_batch(second.clone()).unwrap();
    egress.push_batch(other.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let mut dict_frames = 0usize;
    let mut at = 0usize;
    while at + crate::wcs::WCS_HEADER_BYTES <= wire.len() {
        let kind = wire[at + 5];
        let len = u32::from_le_bytes(wire[at + 8..at + 12].try_into().unwrap()) as usize;
        if kind == FRAME_DICTIONARY {
            dict_frames += 1;
        }
        at += crate::wcs::WCS_HEADER_BYTES + len;
    }
    assert_eq!(
        dict_frames, 2,
        "one dictionary per scope, reused across frames"
    );

    let back = round_trip(&[first.clone(), second.clone(), other.clone()]);
    assert_same_batch(&first, &back[0]);
    assert_same_batch(&second, &back[1]);
    assert_same_batch(&other, &back[2]);
    let mut first_cols = Vec::new();
    let first_view = back[0].view_with(&mut first_cols);
    match first_view.columns[0] {
        WcolColumn::DictId { dictionary, .. } => {
            assert_eq!(dictionary.as_entries().bytes(0), Some(&b"a"[..]));
        }
        _ => panic!("dict"),
    }
    let mut other_cols = Vec::new();
    let other_view = back[2].view_with(&mut other_cols);
    match other_view.columns[0] {
        WcolColumn::DictId { dictionary, .. } => {
            let entries = dictionary.as_entries();
            assert_eq!([entries.int(0), entries.int(1)], [Some(9), Some(8)]);
        }
        _ => panic!("int dict"),
    }
}

/// A scope the stream leaves is forgotten at both ends: the egress keeps only the current
/// scope's bookkeeping and the ingress only its dictionaries. The next row group decodes, and
/// so does a scope that returns, as a finaliser forwarding several producers' rows makes one:
/// its dictionary goes again, on a single stream and on a partition's.
#[test]
fn a_scope_left_is_forgotten_at_both_ends_and_may_return() {
    let batch = |scope: u32, entries: &[&[u8]], ids: Vec<u32>| {
        let rows = ids.len();
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            0,
            ids,
            vec![1; rows],
            dict_bytes(entries),
        )])
        .unwrap();
        batch.set_scope(scope);
        batch
    };
    // As many rows as entries, so each run of a scope sends its dictionary.
    let sent = [
        batch(1, &[b"a", b"bb"], vec![1, 0]),
        batch(2, &[b"ccc", b"d"], vec![0, 1]),
        batch(1, &[b"a", b"bb"], vec![1, 1]),
    ];
    let mut egress = RowBatchWcsEgress::new();
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    assert_eq!(egress.scope, Some(1));
    let sent_entries = HashMap::from([(0, Sent::Entries(2))]);
    assert_eq!(egress.dictionaries, SentDictionaries::Whole(sent_entries));
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let mut dictionaries = 0;
    crate::wcs_frame::feed(&mut Default::default(), &wire, |header, _| {
        dictionaries += usize::from(header.frame_type == FRAME_DICTIONARY);
        Ok(())
    })
    .unwrap();
    assert_eq!(dictionaries, 3, "scope 1's again when it returns");
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(&wire).unwrap();
    ingress.finish_feed().unwrap();
    let left = ScopedColumn {
        scope: 1,
        column: 0,
    };
    assert_eq!(ingress.dicts.keys().collect::<Vec<_>>(), [&left]);
    for (sent, back) in sent.iter().zip(&ingress.take_batches()) {
        assert_same_batch(sent, back);
    }

    let mut egress = partition_egress(0);
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let back = decode_partition(&egress.drain_to_vec().unwrap());
    for (sent, back) in sent.iter().zip(&back) {
        assert_eq!(dict_values(back), dict_values(sent));
    }
}

/// A column chunk NULL in every row may come with an empty dictionary, against which the
/// receiver decodes its ids: it goes once a run of its scope, as a frame of no entries, on a
/// single stream and on a partition's, beside a scope whose dictionary has entries.
#[test]
fn an_empty_dictionary_goes_as_a_frame_of_no_entries() {
    let batch = |scope: u32, entries: &[&[u8]], present: Vec<u8>| {
        let rows = present.len();
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            0,
            vec![0; rows],
            present,
            dict_bytes(entries),
        )])
        .unwrap();
        batch.set_scope(scope);
        batch
    };
    let sent = [
        batch(1, &[], vec![0, 0]),
        batch(1, &[], vec![0]),
        batch(2, &[b"a"], vec![1, 0]),
        batch(3, &[], vec![0]),
    ];
    let mut egress = RowBatchWcsEgress::new();
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let mut dictionaries = 0;
    let wire = egress.drain_to_vec().unwrap();
    crate::wcs_frame::feed(&mut Default::default(), &wire, |header, _| {
        dictionaries += usize::from(header.frame_type == FRAME_DICTIONARY);
        Ok(())
    })
    .unwrap();
    assert_eq!(dictionaries, 3, "one a scope");
    for (sent, back) in sent.iter().zip(&round_trip(&sent)) {
        assert_same_batch(sent, back);
    }

    let mut egress = partition_egress(0);
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let back = decode_partition(&egress.drain_to_vec().unwrap());
    assert_eq!(back.len(), sent.len());
    for (sent, back) in sent.iter().zip(&back) {
        assert_eq!(dict_values(back), dict_values(sent));
    }
}

/// Rows go as plain values until they would number as many as the dictionary's
/// entries; then the dictionary goes once and later rows send ids.
#[test]
fn a_dictionary_is_sent_once_its_rows_would_cost_as_much() {
    let dict = dict_bytes(&[b"a", b"b", b"c", b"d", b"e"]);
    let batch = |ids: Vec<u32>| {
        let rows = ids.len();
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            0,
            ids,
            vec![1; rows],
            dict.clone(),
        )])
        .unwrap();
        batch.set_scope(1);
        batch
    };
    let batches = [batch(vec![4, 0]), batch(vec![1, 1]), batch(vec![2, 3])];
    let back = round_trip(&batches);
    let kinds: Vec<bool> = back
        .iter()
        .map(|batch| {
            let mut cols = Vec::new();
            matches!(
                batch.view_with(&mut cols).columns[0],
                WcolColumn::DictId { .. }
            )
        })
        .collect();
    assert_eq!(kinds, [false, false, true]);
    for (sent, got) in batches.iter().zip(&back) {
        assert_same_batch(sent, got);
    }
}

#[test]
fn random_mixed_batches_round_trip() {
    let samples: &[&[u8]] = &[b"", b"a", "héllo".as_bytes(), "你好".as_bytes(), b"\0x"];
    let mut state = 0x1234_5678_9abc_def0u64;
    let mut next = || {
        state = state
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(0x6a09_e667_f3bc_c909);
        state
    };
    for _ in 0..24 {
        let rows = (next() % 6) as usize;
        let mut columns = Vec::new();
        let scope = (next() % 3) as u32 + 1;
        let mut i64s = Vec::with_capacity(rows);
        let mut i_present = Vec::with_capacity(rows);
        let mut f64s = Vec::with_capacity(rows);
        let mut f_present = Vec::with_capacity(rows);
        let mut offsets = vec![0u32];
        let mut bytes = Vec::new();
        let mut u_present = Vec::with_capacity(rows);
        let mut ids = Vec::with_capacity(rows);
        let mut d_present = Vec::with_capacity(rows);
        for _ in 0..rows {
            i64s.push(next() as i64);
            i_present.push(if next() % 5 == 0 { 0 } else { 1 });
            let bits = match next() % 5 {
                0 => 0.0f64.to_bits(),
                1 => (-0.0f64).to_bits(),
                2 => f64::INFINITY.to_bits(),
                3 => 0x7ff0_0000_0000_0001,
                _ => next(),
            };
            f64s.push(f64::from_bits(bits));
            f_present.push(if next() % 4 == 0 { 0 } else { 1 });
            let sample = samples[(next() as usize) % samples.len()];
            bytes.extend_from_slice(sample);
            offsets.push(bytes.len() as u32);
            u_present.push(if next() % 3 == 0 { 0 } else { 1 });
            ids.push((next() % 3) as u32);
            d_present.push(if next() % 6 == 0 { 0 } else { 1 });
        }
        columns.push(OwnedColumn::i64(0, i64s, i_present));
        columns.push(OwnedColumn::f64(1, f64s, f_present));
        columns.push(OwnedColumn::utf8(2, offsets, bytes, u_present));
        columns.push(OwnedColumn::dict_id(
            3,
            ids,
            d_present,
            dict_bytes(&[b"a", "é".as_bytes(), b""]),
        ));
        let mut batch = OwnedWcolBatch::of_columns(columns).unwrap();
        batch.set_scope(scope);
        let back = round_trip(&[batch.clone()]);
        assert_eq!(back.len(), 1);
        assert_same_batch(&batch, &back[0]);
    }
}

/// Two producers of the same scopes, their frames interleaved as they are passed on: each
/// batch comes back with its own producer's entries, and the reader keeps one scope's
/// dictionaries a source, none of a source that ended.
#[test]
fn interleaved_frames_passed_on_keep_each_source_s_dictionaries() {
    let batch = |scope: u32, entries: &[&[u8]]| {
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            0,
            vec![1, 0],
            vec![1; 2],
            dict_bytes(entries),
        )])
        .unwrap();
        batch.set_scope(scope);
        batch
    };
    let sent = [
        [
            batch(0, &[b"a", b"b"]),
            batch(0, &[b"a", b"b"]),
            batch(1, &[b"c", b"d"]),
        ],
        [
            batch(0, &[b"w", b"x"]),
            batch(0, &[b"w", b"x"]),
            batch(1, &[b"y", b"z"]),
        ],
    ];
    let mut egresses = [RowBatchWcsEgress::new(), RowBatchWcsEgress::new()];
    let mut forwards = [RowFrameForward::default(), RowFrameForward::default()];
    let mut out = RowBatchWcsEgress::new();
    let mut ingress = RowBatchWcsIngress::new();
    let mut next_scope = 0;
    let mut pass = |source: usize, wire: &[u8], out: &mut RowBatchWcsEgress| {
        // Cut anywhere, as a slot may cut a frame.
        for part in wire.chunks(37) {
            let mut frames = Vec::new();
            forwards[source]
                .feed(part, source as u32, &mut next_scope, &mut frames)
                .unwrap();
            out.push_frames(frames).unwrap();
        }
        forwards[source].dictionary_bytes()
    };
    for (at, source) in (0..3).flat_map(|at| [(at, 0), (at, 1)]) {
        let batch = &sent[source][at];
        egresses[source].push_batch(batch.clone()).unwrap();
        let wire = egresses[source].drain_to_vec().unwrap();
        assert!(pass(source, &wire, &mut out) > 0);
        ingress.feed(&out.drain_to_vec().unwrap()).unwrap();
        let back = ingress.take_batches();
        assert_eq!(back.len(), 1);
        assert_eq!(dict_values(&back[0]), dict_values(batch));
        assert!(ingress.dicts.len() <= 2, "one scope's a source");
    }
    for (source, left) in [(0, 1), (1, 0)] {
        egresses[source].push_end().unwrap();
        let wire = egresses[source].drain_to_vec().unwrap();
        pass(source, &wire, &mut out);
        ingress.feed(&out.drain_to_vec().unwrap()).unwrap();
        assert_eq!(ingress.dicts.len(), left);
        assert!(ingress.finish_feed().is_err(), "no END yet");
    }
    out.push_end().unwrap();
    ingress.feed(&out.drain_to_vec().unwrap()).unwrap();
    ingress.finish_feed().unwrap();
}

/// A producer lost before its END, or that goes on after it, fails where its frames pass on.
#[test]
fn frames_passed_on_must_end_whole() {
    let mut egress = RowBatchWcsEgress::new();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    let feed =
        |forward: &mut RowFrameForward, wire: &[u8]| forward.feed(wire, 0, &mut 0, &mut Vec::new());
    let mut forward = RowFrameForward::default();
    let lost = forward.finish_feed().unwrap_err();
    assert_eq!(lost.class(), ErrorClass::Retryable);
    feed(&mut forward, &wire).unwrap();
    forward.finish_feed().unwrap();
    assert!(feed(&mut forward, &wire).is_err());
}

/// Two scopes' dictionaries of one column number and length, and one renumbered onto that
/// number, each go and decode as themselves, on a single stream and on a partition's.
#[test]
fn dictionaries_of_one_column_number_stay_apart_on_a_stream() {
    let batch = |scope: u32, column: u32, entries: &[&[u8]]| {
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            column,
            vec![1, 0, 1],
            vec![1; 3],
            dict_bytes(entries),
        )])
        .unwrap();
        batch.renumber(scope, |_| Some(0)).unwrap();
        batch
    };
    let sent = [
        batch(1, 0, &[b"a", b"b"]),
        batch(2, 0, &[b"c", b"d"]),
        batch(3, 5, &[b"e", b"f"]),
        batch(1, 0, &[b"a", b"b"]),
    ];
    for (sent, back) in sent.iter().zip(&round_trip(&sent)) {
        assert_same_batch(sent, back);
    }
    let mut egress = partition_egress(0);
    for batch in &sent {
        egress.push_batch(batch.clone()).unwrap();
    }
    egress.push_end().unwrap();
    let back = decode_partition(&egress.drain_to_vec().unwrap());
    assert_eq!(back.len(), sent.len());
    for (sent, back) in sent.iter().zip(&back) {
        assert_eq!(dict_values(back), dict_values(sent));
    }
}

/// A data batch's payload is its prefix and its projection body, whole and no more: a frame of
/// another length was not written by an egress.
#[test]
fn a_data_batch_is_all_of_its_frames_payload() {
    let rows = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![1, 2], vec![1; 2])]);
    let mut egress = partition_egress(0);
    egress.push_batch(rows.unwrap()).unwrap();
    let mut frame = vec![0; WCS_HEADER_BYTES + WCS_MAX_PAYLOAD];
    let len = egress.poll_write(&mut frame).unwrap();
    let payload = &frame[WCS_HEADER_BYTES..len];
    let decode = |payload: &[u8]| {
        let mut wire = vec![0; WCS_HEADER_BYTES + payload.len()];
        encode_frame(FRAME_DATA_BATCH, 0, payload, &mut wire).unwrap();
        let mut ingress = RowBatchWcsIngress::new();
        ingress.feed(&wire).map(|()| ingress.take_batches().len())
    };
    assert_eq!(decode(payload), Ok(1));
    for (payload, said) in [
        (
            &[payload, &[0]].concat()[..],
            "a data batch past its projection body",
        ),
        (&payload[..payload.len() - 1], "truncated projection body"),
    ] {
        let err = decode(payload).unwrap_err();
        assert_eq!((err.class(), err.as_str()), (ErrorClass::Bug, said));
    }
}
