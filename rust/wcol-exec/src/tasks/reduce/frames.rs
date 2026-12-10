//! Reading the reducer's frames (`wcol-aggregate/docs/native-frames.md`): a frame's groups
//! decoded, and frames projected onto another schema's aggregates.

use wcol_aggregate::agg::spans;
use wcol_aggregate::frame;
use wcol_aggregate::frame::{DecodeError, Header, Label};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream;
use wcol_aggregate::stream::{FrameKind, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_aggregate::table::Batch;

/// A partial frame, opened and its rows decoded: the one way a task reads a frame's groups.
pub(crate) struct Decoded<'p> {
    payload: &'p [u8],
    pub(crate) header: Header,
    row_words: usize,
    offsets: Vec<u32>,
    rows: Vec<u64>,
}

/// `payload`, a partial frame of `schema`, checked whole and decoded.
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
    let rw = dst.row_words();
    let mut out = Vec::new();
    // A run of Partial frames' groups, projected: written as full frames before any other frame.
    let (mut offsets, mut keys, mut rows) = (vec![0u32], Vec::new(), Vec::new());
    for frame in stream::split(frames) {
        let (frame, whole) = frame.map_err(|e| format!("{e:?}"))?;
        if frame.kind != FrameKind::Partial {
            write_frames(dst, &mut offsets, &mut keys, &mut rows, &mut out)?;
            out.extend_from_slice(whole);
            continue;
        }
        let groups = decode(src, &whole[HEADER_BYTES..]).map_err(|e| format!("{e:?}"))?;
        for i in 0..groups.len() {
            keys.extend_from_slice(groups.key(i));
            offsets.push(keys.len() as u32);
            let at = rows.len();
            rows.resize(at + rw, 0);
            for (span, from) in dst_spans.iter().zip(&map) {
                if let Some(from) = from {
                    rows[at..][span.clone()].copy_from_slice(&groups.row(i)[from.clone()]);
                }
            }
        }
    }
    write_frames(dst, &mut offsets, &mut keys, &mut rows, &mut out)?;
    Ok(out)
}

/// Write the groups in `offsets`, `keys` and `rows` to `out` as frames of `schema`, each as
/// full as it fits, and empty them.
fn write_frames(
    schema: &Schema,
    offsets: &mut Vec<u32>,
    keys: &mut Vec<u8>,
    rows: &mut Vec<u64>,
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let (rw, groups) = (schema.row_words(), offsets.len() - 1);
    let mut from = 0;
    while from < groups {
        let batch = |to: usize| Batch {
            key_offsets: &offsets[from..=to],
            keys: keys.as_slice(),
            rows: &rows[from * rw..to * rw],
            sketches: &[],
        };
        let n = frame::fitting(schema, MAX_PAYLOAD, &mut batch(groups));
        if n == 0 {
            return Err("a projected group does not fit a frame".into());
        }
        let at = out.len();
        out.resize(at + MAX_FRAME, 0);
        let len = frame::encode(&mut out[at..], schema, Label::NONE, 0, batch(from + n));
        out.truncate(at + len);
        from += n;
    }
    offsets.truncate(1);
    keys.clear();
    rows.clear();
    Ok(())
}
