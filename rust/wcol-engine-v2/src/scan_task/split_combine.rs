//! Experimental split of mixed COUNT(DISTINCT) queries.
//!
//! One scanner lends each decoded batch to more than one computation. Each computation
//! keys at the minimum cardinality it needs. After the distinct reducer has globally
//! deduplicated pairs, it emits group-keyed counts; both streams then share a grouping
//! key and converge through an existing reducer (`merge_row`), not a HashMap join.
//! Distinct counts are additive only after that fold. A group whose distinct values
//! were all NULL still arrives from the ordinary stream (empty distinct state merges
//! as identity).

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use wcol_engine::for_v2::program::AggKind;
use wcol_engine::for_v2::scan::{CLAIM_SOURCE, NO_UNIT};
use wcol_engine::for_v2::stream::WcolBatch;
use wcol_reducer_v2::agg::spans;
use wcol_reducer_v2::frame::{self, decode_rows, Label};
use wcol_reducer_v2::schema::Schema;
use wcol_reducer_v2::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_reducer_v2::table::Batch;
use wcol_reducer_v2::{
    input_spare, step, Action, CombineStats, Event, Limit, ReduceStats, Reducer,
};

use super::combine::CombineOutput;
use super::program::{Combine, ScanOutput, ScanProgram};
use super::source::{Next, ParquetScanV2};
use super::task::ScanTask;
use super::timings::{since, tick, Timings};
use super::KeyingStats;
use crate::port_budget::{port_bytes, OUTPUT_SLOTS};
use crate::reducer_v2;

/// One combiner's frames and exclusive clocks.
#[derive(Clone, Debug, Default)]
pub struct ScanOut {
    pub timings: Timings,
    pub combine: CombineStats,
    pub keying: KeyingStats,
    /// Concatenated data frames plus one End.
    pub frames: Vec<u8>,
}

/// Reducer output of one concatenated scan stream.
pub struct Reduced {
    pub bytes: Vec<u8>,
    pub stats: ReduceStats,
    pub ns: u64,
}

/// Q9's combine as RegionID-keyed ordinary aggregates and a COUNT(DISTINCT) pair stream.
pub fn split_q9(combine: &Combine) -> Result<(Combine, Combine), String> {
    let ordinary: Vec<_> = combine
        .aggregates
        .iter()
        .filter(|agg| agg.kind != AggKind::CountDistinct)
        .cloned()
        .collect();
    let distinct: Vec<_> = combine
        .aggregates
        .iter()
        .filter(|agg| agg.kind == AggKind::CountDistinct)
        .cloned()
        .collect();
    if ordinary.is_empty() || distinct.is_empty() {
        return Err("split Q9 needs ordinary aggregates and COUNT(DISTINCT)".into());
    }
    Ok((
        Combine {
            aggregates: ordinary,
            ..combine.clone()
        },
        Combine {
            aggregates: distinct,
            ..combine.clone()
        },
    ))
}

/// Production pair-keyed combine of `program`, collecting frames for a reducer.
pub fn pair_scan(program: &ScanProgram, file: &[u8], units: &[u32]) -> Result<ScanOut, String> {
    let ports = match &program.output {
        ScanOutput::Combine(combines) => combines.iter().map(|c| c.partitions as usize).sum(),
        ScanOutput::Rows(_) => 1,
    };
    let slot_bytes = port_bytes(OUTPUT_SLOTS, ports);
    let mut task = ScanTask::open(program, slot_bytes).map_err(|e| e.to_string())?;
    let mut units: VecDeque<u32> = units.iter().copied().collect();
    let mut slot = vec![0; slot_bytes];
    let mut frames = Vec::new();
    loop {
        match task.step().map_err(|e| e.to_string())? {
            super::task::Action::Read {
                ticket,
                source,
                offset,
                length,
            } => {
                let bytes = read_at(file, &mut units, source, offset, length);
                task.complete_read(ticket, &bytes)
                    .map_err(|e| e.to_string())?;
            }
            super::task::Action::Write { port } => {
                let n = task.write(port, &mut slot).map_err(|e| e.to_string())?;
                keep_data(&mut frames, &slot[..n])?;
            }
            super::task::Action::Progress => {}
            super::task::Action::Wait => {
                return Err("the scan waits, but every read was answered".into())
            }
            super::task::Action::Finished => break,
        }
    }
    Ok(ScanOut {
        timings: task.timings(),
        combine: task.combine_stats(),
        keying: task.keying_stats(),
        frames,
    })
}

/// One decode of `program`'s source; `ordinary` and `distinct` both take each lent batch.
pub fn split_scan(
    program: &ScanProgram,
    ordinary: &Combine,
    distinct: &Combine,
    file: &[u8],
    units: &[u32],
) -> Result<(ScanOut, ScanOut), String> {
    if !program.filter.is_empty() {
        return Err("split Q9 expects no filter".into());
    }
    let batch_rows = program.batch_rows as usize;
    let slot_bytes = port_bytes(
        OUTPUT_SLOTS,
        ordinary.partitions.max(distinct.partitions) as usize,
    );
    let mut source = ParquetScanV2::open(&program.source, &program.catalog, batch_rows)?;
    let mut ordinary = CombineOutput::open(ordinary, &program.catalog, slot_bytes, batch_rows)
        .map_err(|e| format!("{e:?}"))?;
    let mut distinct = CombineOutput::open(distinct, &program.catalog, slot_bytes, batch_rows)
        .map_err(|e| format!("{e:?}"))?;
    let mut units: VecDeque<u32> = units.iter().copied().collect();
    let mut slot = vec![0; slot_bytes];
    let mut ordinary_frames = Vec::new();
    let mut distinct_frames = Vec::new();
    let mut source_ns = 0;
    let mut ordinary_write_ns = 0;
    let mut distinct_write_ns = 0;
    loop {
        let started = tick();
        let mut views = Vec::new();
        let next = source.next(&mut views)?;
        source_ns += since(started);
        match next {
            Next::Read {
                ticket,
                source: src,
                offset,
                length,
            } => {
                let bytes = read_at(file, &mut units, src, offset, length);
                source.complete_read(ticket, &bytes)?;
            }
            Next::Rows(batch, fused) => {
                if fused.is_some() {
                    return Err("split Q9 expects no fused filter".into());
                }
                feed(
                    &mut ordinary,
                    &batch,
                    &mut slot,
                    &mut ordinary_frames,
                    &mut ordinary_write_ns,
                )?;
                feed(
                    &mut distinct,
                    &batch,
                    &mut slot,
                    &mut distinct_frames,
                    &mut distinct_write_ns,
                )?;
            }
            Next::Stepped => {}
            Next::Wait => return Err("the scan waits, but every read was answered".into()),
            Next::Done => break,
        }
    }
    ordinary.end();
    distinct.end();
    drain(
        &mut ordinary,
        None,
        &mut slot,
        &mut ordinary_frames,
        &mut ordinary_write_ns,
    )?;
    drain(
        &mut distinct,
        None,
        &mut slot,
        &mut distinct_frames,
        &mut distinct_write_ns,
    )?;
    let ns = source.source_ns();
    let mut ordinary_out = scan_out(ordinary, source_ns, ordinary_write_ns, ordinary_frames);
    ordinary_out.timings.decompress = ns.decompress;
    ordinary_out.timings.decode = ns.decode;
    Ok((
        ordinary_out,
        scan_out(distinct, 0, distinct_write_ns, distinct_frames),
    ))
}

/// Project `src` frames onto `dst`: matching aggregates by wire kind and column, empty
/// (count 0) for the rest. `merge_row` treats empty as identity, so complementary streams
/// of the same grouping key can feed one reducer.
pub fn project_frames(src: &Schema, dst: &Schema, frames: &[u8]) -> Result<Vec<u8>, String> {
    let src = src.output();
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
        let payload = &frames[at + HEADER_BYTES..at + HEADER_BYTES + len];
        at += HEADER_BYTES + len;
        if kind != 4 {
            continue;
        }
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

fn feed(
    combine: &mut CombineOutput,
    batch: &WcolBatch<'_>,
    slot: &mut [u8],
    frames: &mut Vec<u8>,
    write_ns: &mut u64,
) -> Result<(), String> {
    combine.take(batch, None)?;
    loop {
        drain(combine, Some(batch), slot, frames, write_ns)?;
        if !combine.resuming() {
            return Ok(());
        }
        combine.resume(batch)?;
    }
}

fn drain(
    combine: &mut CombineOutput,
    batch: Option<&WcolBatch<'_>>,
    slot: &mut [u8],
    frames: &mut Vec<u8>,
    write_ns: &mut u64,
) -> Result<(), String> {
    while combine.pending_port().is_some() {
        let started = tick();
        let n = combine.write(combine.pending_port().expect("pending"), slot, batch)?;
        *write_ns += since(started);
        keep_data(frames, &slot[..n])?;
    }
    Ok(())
}

fn scan_out(combine: CombineOutput, source_ns: u64, write_ns: u64, frames: Vec<u8>) -> ScanOut {
    let mut timings = combine.timings();
    timings.source = source_ns;
    timings.write = write_ns;
    ScanOut {
        timings,
        combine: combine.stats(),
        keying: combine.keying_stats(),
        frames,
    }
}

fn keep_data(frames: &mut Vec<u8>, frame: &[u8]) -> Result<(), String> {
    if frame.is_empty() {
        return Err("a write to an empty slot took nothing".into());
    }
    if frame.len() > HEADER_BYTES {
        frames.extend_from_slice(frame);
    }
    Ok(())
}

/// One End frame, after concatenating every scan's data frames.
pub fn end_stream(frames: &mut Vec<u8>) {
    let mut end = vec![0; HEADER_BYTES];
    write_header(&mut end, FrameKind::End, 0);
    frames.extend_from_slice(&end);
}

fn read_at(
    file: &[u8],
    units: &mut VecDeque<u32>,
    source: u16,
    offset: u64,
    length: u32,
) -> Vec<u8> {
    match source == CLAIM_SOURCE {
        true => units.pop_front().unwrap_or(NO_UNIT).to_le_bytes().to_vec(),
        false => file[offset as usize..][..length as usize].to_vec(),
    }
}
