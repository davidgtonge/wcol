//! Split COUNT(DISTINCT) from ordinary aggregates, then merge through an existing reducer.
//!
//! One scan lends decoded columns to two combiners. Distinct pairs are globally deduplicated
//! before their counts become additive group-level partials. Both streams then share a
//! RegionID key and feed `merge_row`. Not wired into the planner.
//!
//! ```text
//! cargo run --release -p wcol --features native,alloc-track-native --example split_q9 -- \
//!     /path/hits_subset_2m.parquet [runs] [nodes]
//! ```

use std::sync::Arc;
use std::thread;
use std::time::Instant;

use wcol::formats::parquet::alloc_track;
use wcol::plan::job_plan::{job_sources, plan_job, JobFooter, JobPlan};
use wcol::plan::result::rows_json;
use wcol::plan::{run_native, ExecutionPlan, ExecutionTask, Order};
use wcol::program::stream_program::{PlanCursor, OP_HASH_REDUCER_V2, OP_SCAN_V2};
use wcol::program::{decode_hash_reducer_program, HashReducerProgram};
use wcol_engine_v2::reducer_v2;
use wcol_engine_v2::scan_task::program::{decode_scan_program, Combine, ScanOutput};
use wcol_engine_v2::scan_task::split_combine::{
    end_stream, group_rows, pair_scan, project_frames, reduce, split_q9, split_scan, ScanOut,
};
use wcol_engine_v2::scan_task::timings::Timings;
use wcol_engine_v2::scan_task::KeyingStats;
use wcol_engine_v2::{CombineStats, ReduceStats};

const Q9: &str = "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM t GROUP BY RegionID ORDER BY c DESC LIMIT 10";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (path, runs, nodes) = match args.as_slice() {
        [path] => (path.as_str(), 3usize, 1u32),
        [path, runs] => (path.as_str(), runs.parse().expect("runs"), 1),
        [path, runs, nodes] => (
            path.as_str(),
            runs.parse().expect("runs"),
            nodes.parse().expect("nodes"),
        ),
        _ => panic!("usage: split_q9 <file.parquet> [runs] [nodes]"),
    };
    let file = std::fs::read(path).unwrap();
    let footers = [footer(&file)];
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{Q9:?},"output":{{"format":"json"}},"host":"v2"}}"#
    );
    let request = job_sources(&body).expect("job").0;
    let (exec, columns, row_cap) =
        match plan_job(&request, &footers, nodes, 1024, None, None, &body) {
            Ok(JobPlan::Json {
                exec,
                columns,
                row_cap,
                ..
            }) => (exec, columns, row_cap),
            _ => panic!("not a rows plan"),
        };
    let ExecutionPlan::Graph { ref tasks, .. } = exec else {
        panic!("answered without a graph");
    };
    let scans: Vec<&ExecutionTask> = tasks
        .iter()
        .filter(|task| task.program[5] == OP_SCAN_V2)
        .collect();
    let reducer = tasks
        .iter()
        .find(|task| task.program[5] == OP_HASH_REDUCER_V2)
        .expect("Q9 reducer");
    let reducer_prog =
        decode_hash_reducer_program(&mut PlanCursor::new(&reducer.program[6..])).unwrap();
    let spill = reducer_prog.spill.expect("spill on").0;
    let first = decode_scan_program(&mut PlanCursor::new(&scans[0].program[6..])).unwrap();
    let ScanOutput::Combine(combines) = &first.output else {
        panic!("Q9 is not a combine");
    };
    let (ordinary, distinct) = if combines.len() == 2 {
        (combines[0].clone(), combines[1].clone())
    } else {
        split_q9(&combines[0]).unwrap()
    };
    let combine = Combine {
        group_by: ordinary.group_by.clone(),
        aggregates: ordinary
            .aggregates
            .iter()
            .chain(&distinct.aggregates)
            .cloned()
            .collect(),
        partitions: ordinary.partitions,
        table_bytes: ordinary.table_bytes.saturating_add(distinct.table_bytes),
    };
    println!(
        "Q9 split: {} scans, {} nodes, {} runs (fastest shown); reducer rank {:?} fetch {:?}",
        scans.len(),
        nodes,
        runs,
        reducer_prog.rank,
        reducer_prog.fetch
    );

    let mut best_native: Option<(u64, usize, String)> = None;
    for _ in 0..runs {
        alloc_track::reset_peak();
        let live = alloc_track::snapshot().live_bytes;
        let started = Instant::now();
        let ran = run_native(&exec, &[&file], Order::Tiers).expect("native Q9");
        let ns = started.elapsed().as_nanos() as u64;
        let peak = alloc_track::snapshot().peak_bytes.saturating_sub(live);
        let json = rows_json(&columns, &ran.sinks[0].bytes, row_cap).unwrap();
        best_native = Some(match best_native {
            Some(best) if best.0 <= ns => best,
            _ => (ns, peak, json),
        });
    }
    let (native_ns, native_peak, native_json) = best_native.unwrap();
    println!(
        "\n=== production run_native (ranked Q9) ===\n{:.1} ms  peak {:.2} MiB  {} scans in graph",
        ms(native_ns),
        mib(native_peak),
        scans.len()
    );

    let file = Arc::new(file);
    let mut best_pair: Option<Run> = None;
    let mut best_split: Option<Run> = None;
    for _ in 0..runs {
        let pair = run_pair(&file, &scans, spill, combine, &reducer_prog);
        let split = run_split(
            &file,
            &scans,
            spill,
            &ordinary,
            &distinct,
            combine,
            &reducer_prog,
        );
        best_pair = Some(min_run(best_pair, pair));
        best_split = Some(min_run(best_split, split));
    }
    let pair = best_pair.unwrap();
    let split = best_split.unwrap();
    print_run("pair-keyed (ranked reducer)", &pair);
    print_run("split → group-keyed final reduce (ranked)", &split);
    println!(
        "\nscan {:+.1} ms  reduce {:+.1} ms  total {:+.1} ms  wire {:+.2} MiB  peak {:+.2} MiB",
        ms(split.scan_ns) - ms(pair.scan_ns),
        ms(split.reduce_ns) - ms(pair.reduce_ns),
        ms(split.total_ns()) - ms(pair.total_ns()),
        (split.frame_bytes as f64 - pair.frame_bytes as f64) / (1024.0 * 1024.0),
        mib(split.peak) - mib(pair.peak)
    );
    match (&pair.groups, &split.groups) {
        (Ok(a), Ok(b)) if a == b => println!(
            "top-10 by COUNT(*) match pair-keyed output: {} rows",
            a.len()
        ),
        (Ok(a), Ok(b)) => println!(
            "MISMATCH: pair {} groups, split {} groups",
            a.len(),
            b.len()
        ),
        (a, b) => println!("group decode: pair {a:?} split {b:?}"),
    }
    println!(
        "production JSON {} bytes (for ranked-query comparison, not decoded here)\n{}",
        native_json.len(),
        native_json.chars().take(240).collect::<String>()
    );
}

struct Run {
    scan_ns: u64,
    reduce_ns: u64,
    peak: usize,
    frame_bytes: u64,
    ordinary_bytes: u64,
    distinct_bytes: u64,
    ordinary_groups: u64,
    distinct_groups: u64,
    scan: Timings,
    ordinary: Timings,
    distinct: Timings,
    combine: CombineStats,
    ordinary_combine: CombineStats,
    distinct_combine: CombineStats,
    keying: KeyingStats,
    ordinary_keying: KeyingStats,
    distinct_keying: KeyingStats,
    reduce: ReduceStats,
    ordinary_reduce: ReduceStats,
    distinct_reduce: ReduceStats,
    final_reduce: ReduceStats,
    groups: Result<Vec<(Vec<u8>, Vec<u64>)>, String>,
}

impl Run {
    fn total_ns(&self) -> u64 {
        self.scan_ns + self.reduce_ns
    }
}

fn min_run(best: Option<Run>, next: Run) -> Run {
    match best {
        Some(best) if best.total_ns() <= next.total_ns() => best,
        _ => next,
    }
}

fn run_pair(
    file: &Arc<Vec<u8>>,
    scans: &[&ExecutionTask],
    spill: u64,
    combine: &Combine,
    prog: &HashReducerProgram,
) -> Run {
    alloc_track::reset_peak();
    let live = alloc_track::snapshot().live_bytes;
    let catalog = &prog.catalog;
    let started = Instant::now();
    let (out, mut frames) = scan_all_pair(file, scans);
    let scan_ns = started.elapsed().as_nanos() as u64;
    end_stream(&mut frames);
    let schema = reducer_v2::schema(&combine.group_by, &combine.aggregates, catalog).unwrap();
    // Pair reducers do not rank COUNT(DISTINCT): a group's values may sit on several
    // reducers. Ranking is the finaliser tail (ORDER BY c LIMIT 10).
    let reduced = reduce(schema.clone(), &[&frames], spill, 0, None, None).unwrap();
    let groups = take_top(group_rows(schema.output(), &reduced.bytes), 10);
    let peak = alloc_track::snapshot().peak_bytes.saturating_sub(live);
    Run {
        scan_ns,
        reduce_ns: reduced.ns,
        peak,
        frame_bytes: out.combine.bytes_emitted,
        ordinary_bytes: 0,
        distinct_bytes: 0,
        ordinary_groups: 0,
        distinct_groups: 0,
        scan: out.timings,
        ordinary: Timings::default(),
        distinct: Timings::default(),
        combine: out.combine,
        ordinary_combine: CombineStats::default(),
        distinct_combine: CombineStats::default(),
        keying: out.keying,
        ordinary_keying: KeyingStats::default(),
        distinct_keying: KeyingStats::default(),
        reduce: reduced.stats,
        ordinary_reduce: ReduceStats::default(),
        distinct_reduce: ReduceStats::default(),
        final_reduce: ReduceStats::default(),
        groups,
    }
}

fn run_split(
    file: &Arc<Vec<u8>>,
    scans: &[&ExecutionTask],
    spill: u64,
    ordinary: &Combine,
    distinct: &Combine,
    combine: &Combine,
    prog: &HashReducerProgram,
) -> Run {
    alloc_track::reset_peak();
    let live = alloc_track::snapshot().live_bytes;
    let catalog = &prog.catalog;
    let started = Instant::now();
    let (ord_out, dist_out, mut ord_frames, mut dist_frames) =
        scan_all_split(file, scans, ordinary, distinct);
    let scan_ns = started.elapsed().as_nanos() as u64;
    end_stream(&mut ord_frames);
    end_stream(&mut dist_frames);
    let ord_schema = reducer_v2::schema(&ordinary.group_by, &ordinary.aggregates, catalog).unwrap();
    let dist_schema =
        reducer_v2::schema(&distinct.group_by, &distinct.aggregates, catalog).unwrap();
    let union_aggs = reducer_v2::folded(&combine.aggregates);
    let union = reducer_v2::schema(&combine.group_by, &union_aggs, catalog).unwrap();
    let ord_reduced = reduce(ord_schema.clone(), &[&ord_frames], spill, 0, None, None).unwrap();
    let dist_reduced = reduce(dist_schema.clone(), &[&dist_frames], spill, 0, None, None).unwrap();
    let mut ord_union = project_frames(&ord_schema, &union, &ord_reduced.bytes).unwrap();
    let mut dist_union = project_frames(&dist_schema, &union, &dist_reduced.bytes).unwrap();
    end_stream(&mut ord_union);
    end_stream(&mut dist_union);
    let merged = reduce(
        union.clone(),
        &[&ord_union, &dist_union],
        spill,
        0,
        None,
        None,
    )
    .unwrap();
    let reduce_ns = ord_reduced.ns + dist_reduced.ns + merged.ns;
    let groups = take_top(group_rows(&union, &merged.bytes), 10);
    let peak = alloc_track::snapshot().peak_bytes.saturating_sub(live);
    Run {
        scan_ns,
        reduce_ns,
        peak,
        frame_bytes: ord_out.combine.bytes_emitted + dist_out.combine.bytes_emitted,
        ordinary_bytes: ord_out.combine.bytes_emitted,
        distinct_bytes: dist_out.combine.bytes_emitted,
        ordinary_groups: ord_reduced.stats.new_groups,
        distinct_groups: dist_reduced.stats.new_groups,
        scan: {
            let mut t = ord_out.timings;
            t.key += dist_out.timings.key;
            t.lookup += dist_out.timings.lookup;
            t.update += dist_out.timings.update;
            t.flush += dist_out.timings.flush;
            t.write += dist_out.timings.write;
            t.resume += dist_out.timings.resume;
            t
        },
        ordinary: ord_out.timings,
        distinct: dist_out.timings,
        combine: {
            let mut c = ord_out.combine;
            c.absorb(dist_out.combine);
            c
        },
        ordinary_combine: ord_out.combine,
        distinct_combine: dist_out.combine,
        keying: {
            let mut k = ord_out.keying;
            k.absorb(dist_out.keying);
            k
        },
        ordinary_keying: ord_out.keying,
        distinct_keying: dist_out.keying,
        reduce: {
            let mut s = ord_reduced.stats;
            s.absorb(dist_reduced.stats);
            s.absorb(merged.stats);
            s
        },
        ordinary_reduce: ord_reduced.stats,
        distinct_reduce: dist_reduced.stats,
        final_reduce: merged.stats,
        groups,
    }
}

fn scan_all_pair(file: &Arc<Vec<u8>>, scans: &[&ExecutionTask]) -> (ScanOut, Vec<u8>) {
    let programs: Vec<(Vec<u8>, Vec<u32>)> = scans
        .iter()
        .map(|task| {
            (
                task.program.clone(),
                task.work
                    .as_ref()
                    .map_or(Vec::new(), |w| w.own_units.clone()),
            )
        })
        .collect();
    thread::scope(|scope| {
        let mut handles = Vec::new();
        for (program, units) in &programs {
            let file = file.clone();
            handles.push(scope.spawn(move || {
                let scan = decode_scan_program(&mut PlanCursor::new(&program[6..])).unwrap();
                pair_scan(&scan, &file, units).unwrap()
            }));
        }
        fold_scans(handles.into_iter().map(|h| h.join().unwrap()))
    })
}

fn scan_all_split(
    file: &Arc<Vec<u8>>,
    scans: &[&ExecutionTask],
    ordinary: &Combine,
    distinct: &Combine,
) -> (ScanOut, ScanOut, Vec<u8>, Vec<u8>) {
    let programs: Vec<(Vec<u8>, Vec<u32>)> = scans
        .iter()
        .map(|task| {
            (
                task.program.clone(),
                task.work
                    .as_ref()
                    .map_or(Vec::new(), |w| w.own_units.clone()),
            )
        })
        .collect();
    thread::scope(|scope| {
        let mut handles = Vec::new();
        for (program, units) in &programs {
            let file = file.clone();
            handles.push(scope.spawn(move || {
                let scan = decode_scan_program(&mut PlanCursor::new(&program[6..])).unwrap();
                split_scan(&scan, ordinary, distinct, &file, units).unwrap()
            }));
        }
        let mut ord = ScanOut::default();
        let mut dist = ScanOut::default();
        let mut ord_frames = Vec::new();
        let mut dist_frames = Vec::new();
        for handle in handles {
            let (o, d) = handle.join().unwrap();
            absorb(&mut ord, &o);
            absorb(&mut dist, &d);
            ord_frames.extend_from_slice(&o.frames);
            dist_frames.extend_from_slice(&d.frames);
        }
        (ord, dist, ord_frames, dist_frames)
    })
}

fn fold_scans(scans: impl Iterator<Item = ScanOut>) -> (ScanOut, Vec<u8>) {
    let mut out = ScanOut::default();
    let mut frames = Vec::new();
    for scan in scans {
        absorb(&mut out, &scan);
        frames.extend_from_slice(&scan.frames);
    }
    (out, frames)
}

/// Finaliser tail: ORDER BY COUNT(*) DESC LIMIT n. COUNT(*) is the second aggregate; SUM
/// occupies three words, so its count is at word 3.
fn take_top(
    groups: Result<Vec<(Vec<u8>, Vec<u64>)>, String>,
    n: usize,
) -> Result<Vec<(Vec<u8>, Vec<u64>)>, String> {
    let mut groups = groups?;
    groups.sort_by(|a, b| b.1[3].cmp(&a.1[3]).then_with(|| a.0.cmp(&b.0)));
    groups.truncate(n);
    Ok(groups)
}

fn absorb(dst: &mut ScanOut, src: &ScanOut) {
    dst.timings.absorb(src.timings);
    dst.combine.absorb(src.combine);
    dst.keying.absorb(src.keying);
}

fn print_run(title: &str, run: &Run) {
    println!("\n=== {title} ===");
    println!(
        "total {:.1} ms  scan {:.1}  reduce {:.1}  peak {:.2} MiB  wire {:.2} MiB",
        ms(run.total_ns()),
        ms(run.scan_ns),
        ms(run.reduce_ns),
        mib(run.peak),
        run.frame_bytes as f64 / (1024.0 * 1024.0)
    );
    if run.ordinary_bytes > 0 {
        println!(
            "  bytes  ordinary {:.2} MiB ({} groups, ins {} upd {})  distinct {:.2} MiB ({} groups, ins {} upd {})",
            run.ordinary_bytes as f64 / (1024.0 * 1024.0),
            run.ordinary_groups,
            run.ordinary_combine.inserted,
            run.ordinary_combine.updated,
            run.distinct_bytes as f64 / (1024.0 * 1024.0),
            run.distinct_groups,
            run.distinct_combine.inserted,
            run.distinct_combine.updated
        );
        println!(
            "  ordinary  key {:.1} lookup {:.1} update {:.1}  dict_hits {} keys_built {}",
            ms(run.ordinary.key),
            ms(run.ordinary.lookup),
            ms(run.ordinary.update),
            run.ordinary_keying.dict_hits,
            run.ordinary_keying.keys_built
        );
        println!(
            "  distinct  key {:.1} lookup {:.1} update {:.1}  dict_hits {} keys_built {}",
            ms(run.distinct.key),
            ms(run.distinct.lookup),
            ms(run.distinct.update),
            run.distinct_keying.dict_hits,
            run.distinct_keying.keys_built
        );
        println!(
            "  reduce    ordinary new {} fin {:.1}; distinct new {} fin {:.1}; final new {} upsert {:.1} fin {:.1}",
            run.ordinary_reduce.new_groups,
            ms(run.ordinary_reduce.finalize_ns),
            run.distinct_reduce.new_groups,
            ms(run.distinct_reduce.finalize_ns),
            run.final_reduce.new_groups,
            ms(run.final_reduce.upsert_ns),
            ms(run.final_reduce.finalize_ns)
        );
    } else {
        println!(
            "  source {:.1} key {:.1} lookup {:.1} update {:.1}  keying built {} dict_hits {}",
            ms(run.scan.source),
            ms(run.scan.key),
            ms(run.scan.lookup),
            ms(run.scan.update),
            run.keying.keys_built,
            run.keying.dict_hits
        );
        println!(
            "  combine ins {} upd {}  reduce new {} upsert {:.1} finalize {:.1}",
            run.combine.inserted,
            run.combine.updated,
            run.reduce.new_groups,
            ms(run.reduce.upsert_ns),
            ms(run.reduce.finalize_ns)
        );
    }
}

fn ms(ns: u64) -> f64 {
    ns as f64 / 1e6
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

fn footer(file: &[u8]) -> JobFooter {
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    JobFooter {
        file_size: n as u64,
        plan: wcol::formats::parquet::plan_footer(&file[n - 8 - len..n - 8]).unwrap(),
        footer: file[n - 8 - len..n - 8].to_vec(),
    }
}
