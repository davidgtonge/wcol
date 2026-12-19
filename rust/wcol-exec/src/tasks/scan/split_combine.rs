//! Reducer test helpers for scans that combine: reduce concatenated frame streams as a
//! hash reducer task does, and read back the groups it sends.

use std::collections::HashMap;
use std::time::Instant;

use wcol_aggregate::frame::{open, Groups, Rows};
use wcol_aggregate::pack::MAX_FIXED;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream;
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};
use wcol_aggregate::{
    input_lend, input_reclaim, step, Action, Cut, Event, Limit, ReduceStats, Reducer,
};

use crate::tasks::reduce;

/// Reducer output of one concatenated scan stream.
pub struct Reduced {
    pub bytes: Vec<u8>,
    pub stats: ReduceStats,
    pub ns: u64,
}

/// Reduce `streams` of the same schema with production table sizing, writing whole frames
/// of `emit` when given (a union schema the output pads to). `rank` is an aggregate index of a
/// COUNT, as Q9's ORDER BY c LIMIT 10.
pub fn reduce(
    schema: Schema,
    emit: Option<Schema>,
    streams: &[&[u8]],
    spill_target: u64,
    skip: u64,
    fetch: Option<u64>,
    rank: Option<usize>,
) -> Result<Reduced, String> {
    if streams.is_empty() {
        return Err("a reducer needs a stream".into());
    }
    let limit = Limit {
        skip,
        fetch,
        cut: rank.map_or(Cut::None, Cut::Rank),
        ties: Vec::new(),
        having: None,
    };
    let output = reduce::Output {
        emit,
        ..reduce::Output::WHOLE
    };
    let target = reduce::program::SpillTarget::Bytes(spill_target);
    let config = reduce::sized_config(schema, streams.len(), limit, target, 1, output)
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
                    // The buffer the stream gives back, refilled, as a port's slot is.
                    let mut buf = input_reclaim(&mut r, i)
                        .unwrap_or_else(|| vec![0; MAX_FRAME].into_boxed_slice());
                    let len = buf.len().min(streams[i].len() - fed[i]);
                    buf[..len].copy_from_slice(&streams[i][fed[i]..fed[i] + len]);
                    input_lend(&mut r, i, buf, len).map_err(|e| format!("{e:?}"))?;
                    fed[i] += len;
                    Event::Poll
                }
            }
            Action::Write { op, run, bytes } => {
                runs.entry(run).or_default().extend_from_slice(bytes);
                Event::Done(op)
            }
            Action::Seal { op, .. } => Event::Done(op),
            // Its memory is not budgeted: every growth up to the config's size goes ahead.
            Action::Grow { op, .. } => Event::Done(op),
            Action::Read {
                op,
                run,
                offset,
                buf,
                ..
            } => {
                let at = offset as usize;
                buf.copy_from_slice(&runs[&run][at..at + buf.len()]);
                Event::Done(op)
            }
            Action::Output { op, mut frame } => {
                let at = out.len();
                out.resize(at + frame.bytes(), 0);
                frame.write(&mut out[at..]);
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

/// A group's canonical key and its row's words.
pub type GroupRow = (Vec<u8>, Vec<u64>);

/// Groups in reducer output frames, keyed by the output schema (folded, for pairs).
pub fn group_rows(schema: &Schema, frames: &[u8]) -> Result<Vec<GroupRow>, String> {
    let schema = schema.output();
    let (mut groups, rw) = (Vec::new(), schema.row_words());
    let (mut row, mut canonical) = (vec![0; rw], [0; MAX_FIXED]);
    for frame in stream::split(frames) {
        let (frame, whole) = frame.map_err(|e| format!("{e:?}"))?;
        if frame.kind != FrameKind::Partial {
            continue;
        }
        let payload = &whole[HEADER_BYTES..];
        let header = open(payload, schema).map_err(|e| format!("{e:?}"))?;
        let mut batch = Groups::new(payload, schema, header, &mut row)
            .ok_or("a Raw frame in a reducer's output")?;
        for i in 0..header.rows {
            let key = schema.packing().unpack(batch.key(i), &mut canonical);
            groups.push((key.to_vec(), batch.row(i, rw).0.to_vec()));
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
