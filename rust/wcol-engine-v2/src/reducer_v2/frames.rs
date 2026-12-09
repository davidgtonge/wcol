//! Reading reducer v2's frames (`wcol-reducer-v2/docs/native-frames.md`): a frame's groups
//! decoded, and frames projected onto another schema's aggregates.

use wcol_reducer_v2::agg::spans;
use wcol_reducer_v2::frame::{self, decode_rows, DecodeError, Header, Label};
use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::stream::{HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_reducer_v2::table::Batch;

/// A v2 frame, opened and its rows decoded: the one way a task reads a frame's groups.
pub(crate) struct Decoded<'p> {
    payload: &'p [u8],
    pub(crate) header: Header,
    row_words: usize,
    offsets: Vec<u32>,
    rows: Vec<u64>,
}

/// `payload`, a v2 frame of `schema`, checked whole and decoded.
pub(crate) fn decode<'p>(schema: &Schema, payload: &'p [u8]) -> Result<Decoded<'p>, DecodeError> {
    let header = frame::open(payload, schema)?;
    let (n, row_words) = (header.rows, schema.row_words());
    let (mut offsets, mut rows) = (vec![0; n + 1], vec![0; n * row_words]);
    frame::decode_rows(payload, schema, &header, 0..n, &mut offsets, &mut rows);
    Ok(Decoded {
        payload,
        header,
        row_words,
        offsets,
        rows,
    })
}

impl<'p> Decoded<'p> {
    pub(crate) fn len(&self) -> usize {
        self.header.rows
    }

    /// Row `i`'s encoded key.
    pub(crate) fn key(&self, i: usize) -> &'p [u8] {
        let keys = self.header.keys(self.payload);
        &keys[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    /// Row `i`'s state words.
    pub(crate) fn row(&self, i: usize) -> &[u64] {
        &self.rows[i * self.row_words..][..self.row_words]
    }

    /// The frame's sketch bytes, which rows' sketch spans index.
    pub(crate) fn sketches(&self) -> &'p [u8] {
        self.header.sketches(self.payload)
    }
}

/// Project `src` frames onto `dst`: matching aggregates by wire kind and column, empty
/// (count 0) for the rest. `merge_row` treats empty as identity, so complementary streams
/// of the same grouping key can feed one finaliser. End and non-partial frames pass through.
pub fn project_frames(src: &Schema, dst: &Schema, frames: &[u8]) -> Result<Vec<u8>, String> {
    let src = src.output();
    if src.specs() == dst.specs() && src.key_parts() == dst.key_parts() {
        return Ok(frames.to_vec());
    }
    let dst_spans: Vec<_> = spans(dst.aggs()).map(|(_, span)| span).collect();
    let src_spans: Vec<_> = spans(src.aggs()).map(|(_, span)| span).collect();
    let map: Vec<Option<std::ops::Range<usize>>> = dst
        .specs()
        .iter()
        .map(|want| {
            src.specs()
                .iter()
                .position(|have| have.kind == want.kind && have.column == want.column)
                .map(|i| src_spans[i].clone())
        })
        .collect();
    let src_rw = src.row_words();
    let dst_rw = dst.row_words();
    let mut out = Vec::new();
    let mut pending_off = vec![0u32];
    let mut pending_keys = Vec::new();
    let mut pending_rows = Vec::new();
    let mut frame_buf = vec![0u8; MAX_FRAME];
    let flush = |off: &mut Vec<u32>,
                 keys: &mut Vec<u8>,
                 rows: &mut Vec<u64>,
                 out: &mut Vec<u8>,
                 buf: &mut [u8]| {
        if off.len() <= 1 {
            return;
        }
        let batch = Batch {
            key_offsets: off,
            keys,
            rows,
            sketches: &[],
        };
        let n = frame::encode(buf, dst, Label::NONE, 0, batch);
        out.extend_from_slice(&buf[..n]);
        off.clear();
        off.push(0);
        keys.clear();
        rows.clear();
    };
    let mut at = 0;
    while at + HEADER_BYTES <= frames.len() {
        let len = u32::from_le_bytes(frames[at + 8..at + 12].try_into().unwrap()) as usize;
        let kind = frames[at + 5];
        let start = at;
        at += HEADER_BYTES + len;
        if kind != 4 {
            flush(
                &mut pending_off,
                &mut pending_keys,
                &mut pending_rows,
                &mut out,
                &mut frame_buf,
            );
            out.extend_from_slice(&frames[start..at]);
            continue;
        }
        let payload = &frames[start + HEADER_BYTES..at];
        let header = frame::open(payload, src).map_err(|e| format!("{e:?}"))?;
        let mut offsets = vec![0u32; header.rows + 1];
        let mut words = vec![0u64; header.rows * src_rw];
        decode_rows(
            payload,
            src,
            &header,
            0..header.rows,
            &mut offsets,
            &mut words,
        );
        let keys = header.keys(payload);
        for i in 0..header.rows {
            let key = &keys[offsets[i] as usize..offsets[i + 1] as usize];
            let src_row = &words[i * src_rw..(i + 1) * src_rw];
            let next_keys = pending_keys.len() + key.len();
            let next_rows = pending_off.len();
            if next_rows > 1 && !frame::fits(dst, MAX_PAYLOAD, next_rows, next_keys, 0) {
                flush(
                    &mut pending_off,
                    &mut pending_keys,
                    &mut pending_rows,
                    &mut out,
                    &mut frame_buf,
                );
            }
            let mut dst_row = vec![0u64; dst_rw];
            for (span, src_span) in dst_spans.iter().zip(&map) {
                if let Some(from) = src_span {
                    dst_row[span.clone()].copy_from_slice(&src_row[from.clone()]);
                }
            }
            pending_keys.extend_from_slice(key);
            pending_off.push(pending_keys.len() as u32);
            pending_rows.extend_from_slice(&dst_row);
        }
    }
    flush(
        &mut pending_off,
        &mut pending_keys,
        &mut pending_rows,
        &mut out,
        &mut frame_buf,
    );
    Ok(out)
}
