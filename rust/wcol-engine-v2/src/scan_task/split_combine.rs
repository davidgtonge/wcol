//! Reducer test helpers for scans that combine: reduce concatenated frame streams as a
//! hash reducer task does, and read back the groups it sends.

use std::collections::HashMap;
use std::time::Instant;

use wcol_reducer_v2::frame::{self, decode_rows};
use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::stream::{write_header, FrameKind, HEADER_BYTES};
use wcol_reducer_v2::{input_spare, step, Action, Event, Limit, ReduceStats, Reducer};

use crate::reducer_v2;

/// Reducer output of one concatenated scan stream.
pub struct Reduced {
    pub bytes: Vec<u8>,
    pub stats: ReduceStats,
    pub ns: u64,
}

/// Reduce `streams` of the same schema with production table sizing. `rank` is an aggregate
/// index of a COUNT, as Q9's ORDER BY c LIMIT 10.
pub fn reduce(
    schema: Schema,
    streams: &[&[u8]],
    spill_target: u64,
    skip: u64,
    fetch: Option<u64>,
    rank: Option<usize>,
) -> Result<Reduced, String> {
    if streams.is_empty() {
        return Err("a reducer needs a stream".into());
    }
    let limit = Limit { skip, fetch, rank };
    let config = reducer_v2::sized_config(schema, streams.len(), limit, spill_target, 1)
        .map_err(|e| format!("{e:?}"))?;
    let mut r = Reducer::new(config).map_err(|e| format!("{e:?}"))?;
    let mut runs: HashMap<u64, Vec<u8>> = HashMap::new();
    let mut fed = vec![0usize; streams.len()];
    let mut ended = vec![false; streams.len()];
    let mut next = 0;
    let mut out = Vec::new();
    let mut event = Event::Poll;
    let started = Instant::now();
    loop {
        event = match step(&mut r, event) {
            Action::NeedInput => {
                let i = next;
                next = (next + 1) % streams.len();
                if ended[i] {
                    Event::Poll
                } else if fed[i] == streams[i].len() {
                    ended[i] = true;
                    Event::InputEnded { stream: i }
                } else {
                    let spare = input_spare(&mut r, i);
                    let len = spare.len().min(streams[i].len() - fed[i]);
                    spare[..len].copy_from_slice(&streams[i][fed[i]..fed[i] + len]);
                    fed[i] += len;
                    Event::Input { stream: i, len }
                }
            }
            Action::Write { op, run, bytes } => {
                runs.entry(run).or_default().extend_from_slice(bytes);
                Event::Done(op)
            }
            Action::Seal { op, .. } => Event::Done(op),
            Action::Read {
                op,
                run,
                offset,
                buf,
            } => {
                let at = offset as usize;
                buf.copy_from_slice(&runs[&run][at..at + buf.len()]);
                Event::Done(op)
            }
            Action::Discard { op, run } => {
                runs.remove(&run);
                Event::Done(op)
            }
            Action::Output { op, bytes } => {
                out.extend_from_slice(bytes);
                Event::Done(op)
            }
            Action::Finished => {
                return Ok(Reduced {
                    bytes: out,
                    stats: r.stats(),
                    ns: started.elapsed().as_nanos() as u64,
                });
            }
            Action::Failed(error) => return Err(format!("reducer: {error:?}")),
        };
    }
}

/// Groups in reducer output frames, keyed by the output schema (folded, for pairs).
pub fn group_rows(schema: &Schema, frames: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u64>)>, String> {
    let schema = schema.output();
    let rw = schema.row_words();
    let mut groups = Vec::new();
    let mut at = 0;
    while at + HEADER_BYTES <= frames.len() {
        let len = u32::from_le_bytes(frames[at + 8..at + 12].try_into().unwrap()) as usize;
        let kind = frames[at + 5];
        let payload = &frames[at + HEADER_BYTES..at + HEADER_BYTES + len];
        at += HEADER_BYTES + len;
        if kind != 4 {
            continue;
        }
        let header = frame::open(payload, schema).map_err(|e| format!("{e:?}"))?;
        let mut offsets = vec![0u32; header.rows + 1];
        let mut words = vec![0u64; header.rows * rw];
        decode_rows(
            payload,
            schema,
            &header,
            0..header.rows,
            &mut offsets,
            &mut words,
        );
        let keys = header.keys(payload);
        for i in 0..header.rows {
            let key = keys[offsets[i] as usize..offsets[i + 1] as usize].to_vec();
            let row = words[i * rw..(i + 1) * rw].to_vec();
            groups.push((key, row));
        }
    }
    groups.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(groups)
}

/// One End frame, after concatenating every scan's data frames.
pub fn end_stream(frames: &mut Vec<u8>) {
    let mut end = vec![0; HEADER_BYTES];
    write_header(&mut end, FrameKind::End, 0);
    frames.extend_from_slice(&end);
}
