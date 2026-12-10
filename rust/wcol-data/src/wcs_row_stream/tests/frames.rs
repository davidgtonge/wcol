use super::*;

/// Frames are cut to the slot and written whole: a slot short of the next frame takes none of
/// it. The egress holds that one frame, not the batches still to send.
#[test]
fn wcs_egress_writes_whole_frames_of_at_most_a_slot() {
    const PARTITIONS: usize = 16;
    const BATCHES: usize = 12;
    const ROWS: usize = 64;
    const SLOT: usize = 200;
    let mut egresses: Vec<RowBatchWcsEgress> = (0..PARTITIONS)
        .map(|_| RowBatchWcsEgress::with_frame_bytes(SLOT))
        .collect();
    let mut wires = vec![Vec::new(); PARTITIONS];
    let mut peak_pending = 0usize;
    let mut delivered = 0usize;
    let mut slot = [0u8; SLOT];
    let mut drain = |egress: &mut RowBatchWcsEgress, wire: &mut Vec<u8>| {
        while egress.has_pending_output() {
            assert_eq!(egress.poll_write(&mut []).unwrap(), 0);
            let frame = egress.pending_bytes();
            assert!(frame > 0 && frame <= SLOT, "a frame of {frame} bytes");
            peak_pending = peak_pending.max(frame);
            assert_eq!(egress.poll_write(&mut slot[..frame - 1]).unwrap(), 0);
            assert_eq!(egress.poll_write(&mut slot).unwrap(), frame);
            assert_eq!(egress.pending_bytes(), 0);
            wire.extend_from_slice(&slot[..frame]);
            delivered += frame;
        }
    };
    for batch in 0..BATCHES {
        for (part, egress) in egresses.iter_mut().enumerate() {
            let mut rows = Vec::with_capacity(ROWS);
            for row in 0..ROWS {
                rows.push((batch * PARTITIONS * ROWS + part * ROWS + row) as i64);
            }
            let mut owned = OwnedWcolBatch::empty();
            owned.push_i64_column(0, rows, vec![1; ROWS]);
            owned.set_row_count(ROWS).unwrap();
            egress.push_batch_partition(owned, part as u32).unwrap();
            drain(egress, &mut wires[part]);
        }
    }
    for (part, egress) in egresses.iter_mut().enumerate() {
        egress.push_end_partition(part as u32).unwrap();
        drain(egress, &mut wires[part]);
    }
    assert!(
        delivered > peak_pending * 4 * PARTITIONS,
        "peak pending {peak_pending} tracked one frame, delivered {delivered}"
    );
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

#[test]
fn direct_feed_includes_end() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![9], vec![1]);
    batch.set_row_count(1).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();
    assert!(wire.len() >= crate::wcs::WCS_HEADER_BYTES * 2);

    let mut ingress = RowBatchWcsIngress::new();
    let mut off = 0usize;
    while off < wire.len() {
        off += ingress.feed(&wire[off..]).unwrap();
    }
    ingress.finish_feed().unwrap();
    assert_eq!(ingress.rows_received, 1);
}

#[test]
fn fragmented_chunks_round_trip_one_batch() {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![1, 2, 3], vec![1; 3]);
    batch.set_row_count(3).unwrap();

    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let wire = egress.drain_to_vec().unwrap();

    let mut ingress = RowBatchWcsIngress::new();
    let mut off = 0usize;
    let mut width = 1usize;
    while off < wire.len() {
        let end = (off + width).min(wire.len());
        let n = ingress.feed(&wire[off..end]).unwrap();
        assert!(n > 0, "ingress stalled at {off}");
        off += n;
        width = (width % 13) + 1;
    }
    ingress.finish_feed().unwrap();
    assert_eq!(ingress.rows_received, 3);
    assert!(ingress.stream_complete());
}
