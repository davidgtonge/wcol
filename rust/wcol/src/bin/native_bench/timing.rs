//! A timed run's report: its time, memory and spill, and where the time went, from what the
//! host and its tasks counted.

use std::time::Duration;

use serde_json::{json, Map, Value};
use wcol::native_job::GraphRun;
use wcol_exec::stream_pool::PipelineStats;
use wcol_host::run_native::Memory;

/// Group tables' bytes at their fullest, summed over the tables: groups, and each part's
/// allocated and live bytes (`wcol_aggregate::table::TableMemory`). A macro, as this crate does
/// not depend on `wcol-aggregate` to name the type.
macro_rules! table_memory {
    ($m:expr) => {{
        let m = &$m;
        let part = |allocated: u64, live: u64| json!({ "allocated": allocated, "live": live });
        let (total, s) = (m.total(), &m.states);
        json!({
            "tables": m.tables,
            "groups": m.groups,
            "capacity": m.capacity,
            "total": part(total.allocated, total.live),
            "index": part(m.index.allocated, m.index.live),
            "index_least": m.index_least,
            "hashes": part(m.hashes.allocated, m.hashes.live),
            "offsets": part(m.offsets.allocated, m.offsets.live),
            "keys": part(m.keys.allocated, m.keys.live),
            "key_fixed": m.key_fixed,
            "rows": part(m.rows.allocated, m.rows.live),
            "states": {
                "count": s.count,
                "sum_int": s.sum_int,
                "sum_float": s.sum_float,
                "min_max_int": s.min_max_int,
                "min_max_float": s.min_max_float,
                "sketch": s.sketch,
                "min_max_text": s.min_max_text,
            },
            "sketches": part(m.sketches.allocated, m.sketches.live),
            "order": part(m.order.allocated, m.order.live),
        })
    }};
}

/// A reducer's spill counters, or their sum across reducers, as JSON: a macro, since this binary
/// reaches `wcol_aggregate::SpillStats` only through the stats that hold it.
macro_rules! spill {
    ($s:expr) => {{
        let s = $s;
        let volume = |runs: u64, records: u64, bytes: u64| {
            json!({ "runs": runs, "records": records, "bytes": bytes })
        };
        let triggers = |t: [u64; 4]| {
            json!({ "groups": t[0], "keys": t[1], "sketches": t[2], "widen": t[3] })
        };
        json!({
            "spilled": volume(s.spilled.runs, s.spilled.records, s.spilled.bytes),
            "read": volume(s.read.runs, s.read.records, s.read.bytes),
            "refused": triggers([s.refused.groups, s.refused.keys, s.refused.sketches, s.refused.widen]),
            "at_size": triggers([s.at_size.groups, s.at_size.keys, s.at_size.sketches, s.at_size.widen]),
            "in_memory": s.in_memory,
            "rebuilt": s.rebuilt,
            "split": s.split,
            "peak_run_bytes": s.peak_run_bytes,
        })
    }};
}

/// Where a run's wall time went: taking the footer and planning (`planned`), opening the
/// sessions, each task kind's steps, the host's copies on edges, and the rest.
fn split(wall: Duration, planned: Duration, graphs: &[GraphRun]) -> Map<String, Value> {
    let mut split = Map::new();
    let mut counted = Duration::ZERO;
    let mut add = |name: String, time: Duration| {
        counted += time;
        let at = split.entry(name).or_insert(json!(0.0));
        *at = json!(at.as_f64().unwrap_or(0.0) + ms(time));
    };
    add("plan".into(), planned);
    for graph in graphs {
        for (op, time) in graph.kinds.iter().zip(&graph.run.step_time) {
            add(op.to_string(), *time);
        }
        add("open".into(), graph.run.open_time);
        add("edges".into(), graph.run.edge_time);
    }
    split.insert("other".into(), json!(ms(wall.saturating_sub(counted))));
    split
}

/// What the reducers did over a run, with their `spill` and their tables' memory.
fn reduce(pipeline: &PipelineStats, spill: Value, table: Value) -> Value {
    let taken = pipeline.reduce.taken;
    json!({
        "frames": taken.frames,
        "rows": taken.rows,
        "bytes": taken.bytes,
        "frame_bytes_min": taken.bytes_min,
        "frame_bytes_max": taken.bytes_max,
        "frame_bytes_avg": avg(taken.bytes, taken.frames),
        "new_groups": pipeline.reduce.new_groups,
        "old_groups": pipeline.reduce.old_groups,
        "appended": pipeline.reduce.appended,
        "apply_ms": ns(pipeline.reduce.apply_ns),
        "inspect_ms": ns(pipeline.reduce.inspect_ns),
        "open_ms": ns(pipeline.reduce.open_ns),
        "decode_ms": ns(pipeline.reduce.decode_ns),
        "upsert_ms": ns(pipeline.reduce.upsert_ns),
        "grow_ms": ns(pipeline.reduce.grow_ns),
        "grow_reserve_ms": ns(pipeline.reduce.grow_reserve_ns),
        "grow_slots_ms": ns(pipeline.reduce.grow_slots_ns),
        "grow_reindex_ms": ns(pipeline.reduce.grow_reindex_ns),
        "widenings": pipeline.reduce.widenings,
        "widen_ms": ns(pipeline.reduce.widen_ns),
        "refits": pipeline.reduce.refits,
        "release_ms": ns(pipeline.reduce.release_ns),
        "output_ms": ns(pipeline.reduce.output_ns),
        "finalize_ms": ns(pipeline.reduce.finalize_ns),
        "other_ms": ns(pipeline.reduce.other_ns),
        "accounted_ms": ns(pipeline.reduce.accounted_ns()),
        "step_ms": ns(pipeline.reduce.step_ns),
        "clocks": pipeline.reduce.clocks,
        "wait_polls": pipeline.reduce_wait_polls,
        "wait_ms": ns(pipeline.reduce_wait_ns),
        "input_ms": ns(pipeline.reduce_input_ns),
        "port_output_ms": ns(pipeline.reduce_output_ns),
        "spill": spill,
        "table": table,
    })
}

/// A run's time, spill, and split: taking the footer and planning (`planned`), opening the
/// sessions, each task kind's steps, the host's copies on edges, and the rest of the wall time.
pub fn timing(wall: Duration, planned: Duration, graphs: &[GraphRun]) -> Value {
    let split = split(wall, planned, graphs);
    let tasks: usize = graphs.iter().map(|graph| graph.kinds.len()).sum();
    let spilled: u64 = graphs.iter().map(|graph| graph.run.spilled_bytes).sum();
    let idle: Duration = graphs.iter().map(|graph| graph.run.idle_time).sum();
    let spill_wait: Duration = graphs.iter().map(|graph| graph.run.spill_wait).sum();
    let lock_wait: Duration = graphs.iter().map(|graph| graph.run.lock_wait).sum();
    let most = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).max();
    let sum = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).sum::<u64>();
    let floor_bytes = most(|memory| memory.floors).unwrap_or(0);
    let host_bytes = most(|memory| memory.host).unwrap_or(0);
    let reserved_peak = most(|memory| memory.peak).unwrap_or(0);
    let mut pipeline = PipelineStats::default();
    let mut task_combine_bytes = Vec::new();
    let mut task_reduce_bytes = Vec::new();
    let mut task_table_groups = Vec::new();
    let mut task_table_bytes = Vec::new();
    let mut task_grow_ms = Vec::new();
    let mut task_kind = Vec::new();
    let mut task_input_bytes: Vec<u64> = Vec::new();
    let mut task_output_bytes: Vec<u64> = Vec::new();
    let mut spilled_reducers = Vec::new();
    for graph in graphs {
        pipeline.absorb(graph.run.pipeline);
        task_kind.extend(graph.kinds.iter().map(|op| op.to_string()));
        task_input_bytes.extend(&graph.run.task_input_bytes);
        task_output_bytes.extend(&graph.run.task_output_bytes);
        for stats in &graph.run.task_pipeline {
            if stats.reduce.spill.spilled.runs > 0 {
                let mut reducer = spill!(stats.reduce.spill);
                reducer["task"] = json!(task_combine_bytes.len());
                spilled_reducers.push(reducer);
            }
            task_combine_bytes.push(stats.combine.sent.bytes);
            task_reduce_bytes.push(stats.reduce.taken.bytes);
            task_table_groups.push(stats.reduce.table.groups);
            task_table_bytes.push(stats.reduce.table.total().allocated);
            task_grow_ms.push(ns(stats.reduce.grow_ns));
        }
    }
    let (scanner, sent) = (&pipeline.scanner, pipeline.combine.sent);
    let batch_avg = avg(scanner.batch_rows, scanner.batches);
    let combine_table = table_memory!(pipeline.combine.table);
    let reduce_table = table_memory!(pipeline.reduce.table);
    let mut spill = spill!(pipeline.reduce.spill);
    spill["reducers"] = json!(spilled_reducers);
    let reduce = reduce(&pipeline, spill, reduce_table);
    let mut out = json!({
        "ms": ms(wall),
        "floor_bytes": floor_bytes,
        "host_bytes": host_bytes,
        "spilled_bytes": spilled,
        "idle_ms": ms(idle),
        "spill_wait_ms": ms(spill_wait),
        "lock_wait_ms": ms(lock_wait),
        "tasks": tasks,
        "split_ms": split,
        "pipeline": {
            "combine": {
                "rows": pipeline.combine.rows,
                "inserted": pipeline.combine.inserted,
                "updated": pipeline.combine.updated,
                "frames": sent.frames,
                "frame_rows": sent.rows,
                "bytes": sent.bytes,
                "frame_bytes_min": sent.bytes_min,
                "frame_bytes_max": sent.bytes_max,
                "frame_bytes_avg": avg(sent.bytes, sent.frames),
                "flushes": pipeline.combine.flushes,
                "table": combine_table,
            },
            "keying": {
                "keys_built": pipeline.keying.keys_built,
                "keys_hashed": pipeline.keying.keys_hashed,
                "rows": pipeline.keying.rows,
            },
            "scan": {
                "source_ms": ns(pipeline.scan.source),
                "decompress_ms": ns(pipeline.scan.decompress),
                "decode_ms": ns(pipeline.scan.decode),
                "filter_ms": ns(pipeline.scan.filter),
                "key_ms": ns(pipeline.scan.key),
                "lookup_ms": ns(pipeline.scan.lookup),
                "update_ms": ns(pipeline.scan.update),
                "flush_ms": ns(pipeline.scan.flush),
                "write_ms": ns(pipeline.scan.write),
                "resume_ms": ns(pipeline.scan.resume),
            },
            "reduce": reduce,
            "copy": {
                "edge_moves": graphs.iter().map(|graph| graph.run.edge_moves).sum::<u64>(),
                "read_bytes": pipeline.read_copy_bytes,
                "input_bytes": pipeline.input_copy_bytes,
                "decompressed_bytes": scanner.decompressed_bytes,
                "rows_decoded": scanner.rows_decoded,
                "materialized_bytes": scanner.materialized_bytes,
                "value_bytes": scanner.value_bytes,
                "key_bytes_constructed": pipeline.keying.key_bytes_constructed,
                "frame_bytes_emitted": sent.bytes,
                "batches": scanner.batches,
                "batch_rows": scanner.batch_rows,
                "batch_rows_avg": batch_avg,
            },
            "scan_memory": scan_memory(&pipeline.scan_memory, scanner),
        },
    });
    out["reserved_peak_bytes"] = json!(reserved_peak);
    out["grants"] = json!(sum(|memory| memory.grants));
    out["refusals"] = json!(sum(|memory| memory.refusals));
    out["granted_bytes"] = json!(sum(|memory| memory.granted_bytes));
    out["task_kind"] = json!(task_kind);
    out["task_input_bytes"] = json!(task_input_bytes);
    out["task_output_bytes"] = json!(task_output_bytes);
    out["task_combine_bytes"] = json!(task_combine_bytes);
    out["task_reduce_bytes"] = json!(task_reduce_bytes);
    out["task_table_groups"] = json!(task_table_groups);
    out["task_table_bytes"] = json!(task_table_bytes);
    out["task_grow_ms"] = json!(task_grow_ms);
    out
}

/// Each scan memory part's reservation beside the most of it a scan held (`null` where use
/// is not measured: those parts are used whole).
fn scan_memory(m: &wcol_exec::tasks::scan::ScanMemory, scanner: &wcol_parquet::Counters) -> Value {
    let r = m.reserved;
    let part = |reserved: usize, peak: Option<u64>| json!({ "reserved": reserved, "peak": peak });
    json!({
        "pages": part(r.pages, Some(scanner.page_arena_peak)),
        "dictionaries": part(r.dictionaries, Some(scanner.dictionary_peak)),
        "dictionary_copy": part(m.dictionary_copy_reserved, Some(m.dictionary_copy_peak)),
        "strings": part(r.strings, Some(scanner.string_peak)),
        "outputs": part(r.outputs, None),
        "reads": part(r.reads, Some(scanner.read_peak)),
        "header": part(r.header, None),
        "row_ids": part(m.row_ids_reserved, None),
        "bookkeeping": part(r.bookkeeping, None),
        "decompressor": part(r.decompressor, None),
    })
}

/// Nanoseconds as milliseconds.
fn ns(n: u64) -> f64 {
    n as f64 / 1e6
}

/// The mean of `bytes` over `n`, 0 of none.
fn avg(bytes: u64, n: u64) -> f64 {
    if n == 0 {
        0.0
    } else {
        bytes as f64 / n as f64
    }
}

pub fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}
