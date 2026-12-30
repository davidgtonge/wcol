use super::*;
use crate::wcs::FRAME_END;

/// Frames are cut to the slot and written whole, straight into it: a slot short of the next
/// frame takes none of it.
#[test]
fn wcs_egress_writes_whole_frames_of_at_most_a_slot() {
    const PARTITIONS: usize = 16;
    const BATCHES: usize = 12;
    const ROWS: usize = 64;
    const SLOT: usize = 200;
    let mut egresses: Vec<RowBatchWcsEgress> = (0..PARTITIONS as u32)
        .map(|part| RowBatchWcsEgress::of_partition(part, SLOT, SendDictionaries::Referenced))
        .collect();
    let mut wires = vec![Vec::new(); PARTITIONS];
    let mut frames = 0usize;
    let mut slot = [0u8; SLOT];
    let mut drain = |egress: &mut RowBatchWcsEgress, wire: &mut Vec<u8>| {
        while egress.has_pending_output() {
            // The shortest slot that takes the next frame is exactly that frame long.
            let mut written = 0;
            let frame = (0..=SLOT)
                .find(|&len| {
                    written = egress.poll_write(&mut slot[..len]).unwrap();
                    written > 0
                })
                .expect("every frame fits the slot");
            assert_eq!(written, frame);
            wire.extend_from_slice(&slot[..frame]);
            frames += 1;
        }
    };
    for batch in 0..BATCHES {
        for (part, egress) in egresses.iter_mut().enumerate() {
            let mut rows = Vec::with_capacity(ROWS);
            for row in 0..ROWS {
                rows.push((batch * PARTITIONS * ROWS + part * ROWS + row) as i64);
            }
            let owned =
                OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, rows, vec![1; ROWS])]).unwrap();
            egress.push_batch(owned).unwrap();
            drain(egress, &mut wires[part]);
        }
    }
    for (part, egress) in egresses.iter_mut().enumerate() {
        egress.push_end().unwrap();
        drain(egress, &mut wires[part]);
    }
    assert!(frames > 4 * PARTITIONS, "{frames} frames");
    for wire in &wires {
        let mut at = 0usize;
        let mut sequence = 0u32;
        let mut saw_end = false;
        while at < wire.len() {
            assert!(wire.len() - at >= 32, "truncated header");
            let payload = u32::from_le_bytes(wire[at + 8..at + 12].try_into().unwrap()) as usize;
            let got = u32::from_le_bytes(wire[at + 24..at + 28].try_into().unwrap());
            assert_eq!(got, sequence);
            sequence += 1;
            let frame_type = wire[at + 5];
            at += 32 + payload;
            if frame_type == FRAME_END {
                saw_end = true;
                break;
            }
        }
        assert!(saw_end);
        assert_eq!(at, wire.len());
    }
}

/// Every frame's column views are built in the egress's one room for them, allocated once.
#[test]
fn frames_build_their_column_views_in_one_room() {
    const ROWS: usize = 4096;
    const SLOT: usize = 1024;
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::i64(0, (0..ROWS as i64).collect(), vec![1; ROWS]),
        OwnedColumn::i64(
            1,
            (0..ROWS as i64).map(|v| v << 20).collect(),
            vec![1; ROWS],
        ),
    ])
    .unwrap();
    let mut egress = RowBatchWcsEgress::with_frame_bytes(SLOT);
    egress.push_batch(batch).unwrap();
    let room = (egress.views.as_ptr(), egress.views.capacity());
    assert!(room.1 >= 2, "the push built two views there");
    let mut slot = [0u8; SLOT];
    let mut frames = 0;
    while egress.poll_write(&mut slot).unwrap() > 0 {
        assert_eq!((egress.views.as_ptr(), egress.views.capacity()), room);
        frames += 1;
    }
    assert!(frames > 8, "{frames} frames");
}

#[test]
fn direct_feed_includes_end() {
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![9], vec![1])]).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    assert!(wire.len() >= crate::wcs::WCS_HEADER_BYTES * 2);

    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(&wire).unwrap();
    ingress.finish_feed().unwrap();
    assert_eq!(ingress.take_batches()[0].row_count(), 1);
    assert_eq!(ingress.copied(), 0, "whole frames are read where they lie");
}

#[test]
fn a_frame_no_row_stream_has_fails_the_reader() {
    for frame_type in [0, crate::wcs::FRAME_PARTIAL, 9] {
        let mut wire = [0; crate::wcs::WCS_HEADER_BYTES];
        let header = crate::wcs_frame::Header {
            frame_type,
            partition: 0,
            payload: 0,
            sequence: 0,
        };
        crate::wcs::write_header(&mut wire, header);
        let error = RowBatchWcsIngress::new().feed(&wire).unwrap_err();
        let type_of = format!("type {frame_type}");
        assert!(error.as_str().contains(&type_of), "{error}");
    }
}

#[test]
fn fragmented_chunks_round_trip_one_batch() {
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![1, 2, 3], vec![1; 3])]).unwrap();

    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();

    let mut ingress = RowBatchWcsIngress::new();
    let mut off = 0usize;
    let mut width = 1usize;
    while off < wire.len() {
        let end = (off + width).min(wire.len());
        ingress.feed(&wire[off..end]).unwrap();
        off = end;
        width = (width % 13) + 1;
    }
    ingress.finish_feed().unwrap();
    assert_eq!(ingress.take_batches()[0].row_count(), 3);
}

/// A frame lost, sent twice or out of its place fails the stream where it is missed, whether
/// its rows are read or passed on; the stream as it was sent does not.
#[test]
fn a_row_streams_frames_come_each_once_in_order() {
    let mut egress = RowBatchWcsEgress::new();
    let mut sent: Vec<Vec<u8>> = (0..3)
        .map(|value| {
            let rows = OwnedColumn::i64(0, vec![value], vec![1]);
            let batch = OwnedWcolBatch::of_columns(vec![rows]).unwrap();
            egress.push_batch(batch).unwrap();
            egress.drain_to_vec().unwrap()
        })
        .collect();
    egress.push_end().unwrap();
    sent.push(egress.drain_to_vec().unwrap());
    let fed = |frames: &[usize]| {
        let (mut read, mut passed) = (RowBatchWcsIngress::new(), RowFrameForward::default());
        let wire: Vec<u8> = frames.iter().flat_map(|&at| sent[at].clone()).collect();
        let read = read.feed(&wire).and_then(|()| read.finish_feed());
        let passed =
            (passed.feed(&wire, 0, &mut 0, &mut Vec::new())).and_then(|()| passed.finish_feed());
        assert_eq!(read, passed, "{frames:?}");
        read
    };
    assert_eq!(fed(&[0, 1, 2, 3]), Ok(()));
    for (frames, came, next) in [
        (&[1, 2, 3][..], 1, 0),
        (&[0, 2, 3], 2, 1),
        (&[0, 1, 3], 3, 2),
        (&[0, 1, 1, 2, 3], 1, 2),
        (&[0, 2, 1, 3], 2, 1),
    ] {
        let error = fed(frames).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug, "{frames:?}");
        let why = format!("WCS frame {came} came where frame {next} was due");
        assert_eq!(error.as_str(), why, "{frames:?}");
    }
    let after = fed(&[0, 1, 2, 3, 3]).unwrap_err();
    assert_eq!(after.as_str(), "WCS frame after END");
}
