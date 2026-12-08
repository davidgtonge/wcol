//! The engine's partial snapshots as reducer v2's frames, and back
//! (`wcol-reducer-v2/docs/native-frames.md`): what the engine sends a v2 reducer, and what it
//! reads from one.

use wcol_reducer_v2::agg::{self, spans, Agg, State};
use wcol_reducer_v2::frame::{self, decode_rows, DecodeError, Header, Label};
use wcol_reducer_v2::schema::{put_key, read_key, Part, Schema};
use wcol_reducer_v2::sketch::{self, Slot};
use wcol_reducer_v2::stream::{HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_reducer_v2::table::Batch;

use wcol_engine::for_v2::query::Hll;
use wcol_engine::for_v2::query::{
    PartialAggSpec, PartialGroup, PartialKeyPart, PartialSnapshot, PartialStat,
};

/// How the engine flags an integer stat.
const INT_FLAGS: u8 = 1 | 4;

/// `snapshot`'s groups as the payloads of v2 frames of `schema`, each as full as it fits. The
/// first carries the snapshot's passed rows; a snapshot of no groups is one empty frame.
pub fn frames_of(schema: &Schema, snapshot: &PartialSnapshot) -> Result<Vec<Vec<u8>>, String> {
    let label = Label {
        limit: snapshot.limit,
        offset: snapshot.offset,
        ranked: snapshot.order_groups_by_count,
    };
    let mut key = vec![0; schema.max_key_bytes()];
    let mut pending = Pending::default();
    let (mut payloads, mut frame) = (Vec::new(), vec![0; MAX_FRAME]);
    let mut encode = |pending: &mut Pending, payloads: &mut Vec<Vec<u8>>| {
        let passed = if payloads.is_empty() {
            snapshot.passed_rows
        } else {
            0
        };
        let len = frame::encode(&mut frame, schema, label, passed, pending.batch());
        payloads.push(frame[HEADER_BYTES..len].to_vec());
        *pending = Pending::default();
    };
    for group in &snapshot.groups {
        let parts = group
            .key
            .iter()
            .map(key_part)
            .collect::<Result<Vec<_>, _>>()?;
        let len = put_key(schema, &parts, &mut key)
            .map_err(|e| format!("a key v2 cannot hold: {e:?}"))?;
        let (mut row, sketches) = row_of(schema, group)?;
        let rows = pending.offsets.len() - 1;
        let (keys, all) = (
            pending.keys.len() + len,
            pending.sketches.len() + sketches.len(),
        );
        if rows > 0 && !frame::fits(schema, MAX_PAYLOAD, rows + 1, keys, all) {
            encode(&mut pending, &mut payloads);
        }
        // Point the row's sketches at where they will lie.
        let mut at = pending.sketches.len();
        for (g, span) in agg::spans(schema.aggs()) {
            if g == Agg::Sketch && row[span.start] != 0 {
                let len = sketch::len(&sketches[at - pending.sketches.len()..]);
                row[span.start + 1] = Slot::of(at..at + len).word();
                at += len;
            }
        }
        pending.keys.extend_from_slice(&key[..len]);
        pending.offsets.push(pending.keys.len() as u32);
        pending.rows.extend_from_slice(&row);
        pending.sketches.extend_from_slice(&sketches);
    }
    if pending.offsets.len() > 1 || payloads.is_empty() {
        encode(&mut pending, &mut payloads);
    }
    Ok(payloads)
}

/// The rows of the next frame, laid out as a [`Batch`].
struct Pending {
    offsets: Vec<u32>,
    keys: Vec<u8>,
    rows: Vec<u64>,
    sketches: Vec<u8>,
}

impl Default for Pending {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            keys: Vec::new(),
            rows: Vec::new(),
            sketches: Vec::new(),
        }
    }
}

impl Pending {
    fn batch(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets,
            keys: &self.keys,
            rows: &self.rows,
            sketches: &self.sketches,
        }
    }
}

/// A v2 frame, opened and its rows decoded: the one way the engine reads a frame's groups.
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

/// The v2 frame `payload` of `schema` as the snapshot the engine's partial decoder gives for
/// the same groups: each stat's count, integer flag and own field, and approx distinct's sketch.
pub fn snapshot_of(schema: &Schema, payload: &[u8]) -> Result<PartialSnapshot, String> {
    let frame = decode(schema, payload).map_err(|e| format!("a malformed v2 frame: {e:?}"))?;
    let groups = (0..frame.len())
        .map(|i| {
            let stats = agg::spans(schema.aggs())
                .map(|(g, span)| stat_of(g, &frame.row(i)[span], frame.sketches()))
                .collect::<Result<_, _>>()?;
            Ok(PartialGroup {
                key: read_key(schema, frame.key(i))
                    .map(partial_key_part)
                    .collect(),
                stats,
            })
        })
        .collect::<Result<_, String>>()?;
    let header = &frame.header;
    Ok(PartialSnapshot {
        grouped: schema.grouped(),
        order_groups_by_count: header.label.ranked,
        limit: header.label.limit,
        offset: header.label.offset,
        passed_rows: header.passed_rows,
        aggs: schema
            .specs()
            .iter()
            .map(|s| PartialAggSpec {
                kind: s.kind,
                column: s.column,
            })
            .collect(),
        groups,
        key_len: schema.key_parts() as u8,
        key_float_mask: schema.float_keys(),
        key_string_mask: schema.string_keys(),
    })
}

fn key_part(part: &PartialKeyPart) -> Result<Part<'_>, String> {
    Ok(match part {
        PartialKeyPart::Null => Part::Null,
        PartialKeyPart::Int(v) => {
            Part::Int(i64::try_from(*v).map_err(|_| "a key integer past i64")?)
        }
        PartialKeyPart::Float(bits) => Part::Float(f64::from_bits(*bits)),
        PartialKeyPart::Bytes(b) => Part::Bytes(b.as_slice()),
    })
}

fn partial_key_part(part: Part) -> PartialKeyPart {
    match part {
        Part::Null => PartialKeyPart::Null,
        Part::Int(v) => PartialKeyPart::Int(v.into()),
        Part::Float(v) => PartialKeyPart::Float(v.to_bits()),
        Part::Bytes(b) => PartialKeyPart::Bytes(b.to_vec()),
    }
}

/// `group`'s row of `schema`'s states, and its non-empty sketches end to end; the row's sketch
/// slots are left for the caller to point.
fn row_of(schema: &Schema, group: &PartialGroup) -> Result<(Vec<u64>, Vec<u8>), String> {
    if group.stats.len() != schema.aggs().len() {
        return Err("a group's stats are not the schema's aggregates".into());
    }
    let mut row = vec![0; schema.row_words()];
    let mut sketches = Vec::new();
    for ((g, span), stat) in agg::spans(schema.aggs()).zip(&group.stats) {
        let (count, int) = (stat.count, stat.flags & 1 != 0);
        let state = match g {
            Agg::Count | Agg::Sketch => State::Count(count),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt if int || count == 0 => {
                let value = match g {
                    Agg::SumInt => stat.sum_i,
                    Agg::MinInt => stat.min_i,
                    _ => stat.max_i,
                };
                State::Int { count, value }
            }
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat if !int || count == 0 => {
                let value = match g {
                    Agg::SumFloat => stat.sum_f,
                    Agg::MinFloat => stat.min_f,
                    _ => stat.max_f,
                };
                State::Float { count, value }
            }
            _ => return Err(format!("a stat that is not a {g:?}")),
        };
        agg::write(g, &mut row[span], state)
            .map_err(|e| format!("a stat v2 cannot hold: {e:?}"))?;
        if g == Agg::Sketch && count > 0 {
            stat.sketch
                .as_ref()
                .ok_or("an approx distinct without a sketch")?
                .encode(&mut sketches);
        }
    }
    Ok((row, sketches))
}

/// One aggregate's state `w` as the engine's stat, its sketch in `sketches`.
fn stat_of(g: Agg, w: &[u64], sketches: &[u8]) -> Result<PartialStat, String> {
    let mut stat = PartialStat {
        count: 0,
        flags: 0,
        sum_i: 0,
        sum_f: 0.0,
        min_i: 0,
        max_i: 0,
        min_f: 0.0,
        max_f: 0.0,
        sketch: None,
    };
    match agg::read(g, w) {
        State::Count(count) => {
            stat.count = count;
            stat.flags = if count > 0 { INT_FLAGS } else { 0 };
        }
        State::Int { count, value } => {
            stat.count = count;
            if count > 0 {
                stat.flags = INT_FLAGS;
                match g {
                    Agg::SumInt => stat.sum_i = value,
                    Agg::MinInt => stat.min_i = value,
                    _ => stat.max_i = value,
                }
            }
        }
        State::Float { count, value } => {
            stat.count = count;
            if count > 0 {
                match g {
                    Agg::SumFloat => stat.sum_f = value,
                    Agg::MinFloat => stat.min_f = value,
                    _ => stat.max_f = value,
                }
            }
        }
    }
    if g == Agg::Sketch {
        let (hll, _) = Hll::decode(agg::sketch_in(w, sketches))?;
        stat.sketch = Some(hll);
    }
    Ok(stat)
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

#[cfg(test)]
mod tests;
