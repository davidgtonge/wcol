//! The aggregation cache lab (`src/lab`): one workload through each of several strategies,
//! printing each one's exact counters as a JSON line.
//!
//! ```text
//! aggcache synth  --rows N --card C --dist uniform|zipf|mixed --order random|runs|clustered
//!                 --key int|pair|text [run options]
//! aggcache cap    --file Q.cap [run options]
//! aggcache import --query Q32 --csv Q32.csv --out Q32.cap
//!
//! run options: --scans 4 --batch 32768 --ports 16 --stage gen|split|scan|all --check --refuse
//!   --scan "adaptive local forward unbounded cache:4:fifo:twohit front:4:clock:all ..."
//!   --budget 4194304 --front-budget 1048576 --filter 1 --segment 256 --key-room 96
//!   --reduce table|window --target 268435456 --window 1048576
//! ```
//!
//! `cache:ways:policy:admit[:budget]` is a scan-side cache; `front:...` a forwarding scan and
//! a cache in front of each port's window reducer. A cache is sized to its budget with
//! everything it holds: its slots, its filter (`--filter` entries a slot), the evicted
//! groups' buffer and the combiner forwarding its cold rows.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, BufWriter};

use wcol_aggregate::combine::{CombineMode, Combiner};
use wcol_aggregate::lab::cache::{Admit, Cache, CacheConfig, CacheStats, Policy};
use wcol_aggregate::lab::pipe::{self, CacheSetup, Reduce, Scan};
use wcol_aggregate::lab::work::{self, Dist, KeyKind, Order, Synth, Work};

fn main() {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    let mut opts: HashMap<String, String> = HashMap::new();
    while let Some(flag) = args.next() {
        let key = flag.trim_start_matches("--").to_string();
        let value = match key.as_str() {
            "check" | "refuse" => "1".to_string(),
            _ => args.next().unwrap_or_default(),
        };
        opts.insert(key, value);
    }
    let get = |k: &str, d: &str| opts.get(k).cloned().unwrap_or_else(|| d.to_string());
    let num = |k: &str, d: &str| -> usize { parse_bytes(&get(k, d)) };
    match command.as_str() {
        "import" => {
            let query =
                work::Query::named(&get("query", "")).expect("--query Q4|Q8|Q9|Q15|Q16|Q32|Q33");
            let csv = BufReader::new(File::open(get("csv", "")).expect("--csv"));
            let out = BufWriter::new(File::create(get("out", "")).expect("--out"));
            let rows = work::import(query, csv, out).expect("an import");
            println!("{{\"imported\":{rows}}}");
            return;
        }
        "synth" | "cap" => {}
        _ => panic!("aggcache synth|cap|import ..."),
    }
    let scans = num("scans", "4");
    let batch = num("batch", "32768");
    let work: Work = match command.as_str() {
        "synth" => {
            let card: f64 = get("card", "0.1").parse().expect("--card");
            let dist = match get("dist", "uniform").as_str() {
                "uniform" => Dist::Uniform,
                "zipf" => Dist::Zipf(get("zipf", "1.0").parse().expect("--zipf")),
                "mixed" => Dist::Mixed {
                    hot: num("hot", "1024"),
                },
                d => panic!("--dist {d}"),
            };
            let order = match get("order", "random").as_str() {
                "random" => Order::Random,
                "runs" => Order::Runs(num("run", "4")),
                "clustered" => Order::Clustered(num("window-keys", "4096")),
                o => panic!("--order {o}"),
            };
            let key = match get("key", "int").as_str() {
                "int" => KeyKind::Int,
                "pair" => KeyKind::Pair,
                "text" => KeyKind::Text,
                k => panic!("--key {k}"),
            };
            Synth {
                rows: num("rows", "2000000"),
                card,
                dist,
                order,
                key,
                scans,
                batch,
                seed: num("seed", "1") as u64,
            }
            .work()
        }
        _ => {
            let file = File::open(get("file", "")).expect("--file");
            work::read_capture(BufReader::new(file), scans, batch).expect("a capture")
        }
    };
    let stage = get("stage", "all");
    let keys: usize = work.scans.iter().flatten().map(|b| b.keys()).sum();
    if stage == "gen" {
        println!(
            "{{\"stage\":\"gen\",\"rows\":{},\"keys\":{keys}}}",
            work.rows()
        );
        return;
    }
    let ports = num("ports", "16") as u32;
    let budget = num("budget", "4194304");
    let (target, window) = (num("target", "268435456"), num("window", "1048576"));
    let base = match get("reduce", "table").as_str() {
        "table" => Reduce::Table { target },
        "window" => Reduce::Window { target, window },
        r => panic!("--reduce {r}"),
    };
    for name in get("scan", "adaptive").split_whitespace() {
        let mut parts = name.split(':');
        let kind = parts.next().unwrap_or_default();
        let shape: Vec<&str> = parts.collect();
        let combiner = |mode, budget| Scan::Combiner { mode, budget };
        let (scan, reduce) = match kind {
            "local" => (combiner(CombineMode::LocalAggregate, budget), base),
            "adaptive" => (combiner(CombineMode::Adaptive, budget), base),
            "forward" => (combiner(CombineMode::PartitionForward, budget), base),
            // A table that holds every group of its scan: conventional hash aggregation.
            "unbounded" => (combiner(CombineMode::LocalAggregate, 1 << 34), base),
            "cache" => {
                let setup = cache_setup(&work, &shape, &num, budget, ports);
                (Scan::Cache(setup), base)
            }
            // A scan forwarding every row, and a cache in front of each port's window reducer.
            "front" => {
                let front = num("front-budget", "1048576");
                let cache = cache_setup(&work, &shape, &num, front, 1);
                let scan = combiner(CombineMode::PartitionForward, budget);
                (
                    scan,
                    Reduce::Cache {
                        target,
                        window,
                        cache,
                    },
                )
            }
            s => panic!("--scan {s}"),
        };
        run(&work, name, scan, reduce, ports, &stage, &opts);
    }
}

fn run(
    work: &Work,
    name: &str,
    scan: Scan,
    reduce: Reduce,
    ports: u32,
    stage: &str,
    opts: &HashMap<String, String>,
) {
    let keys: usize = work.scans.iter().flatten().map(|b| b.keys()).sum();
    let mut t = pipe::Totals::default();
    let fronted = match reduce {
        Reduce::Cache { .. } => pipe::split(work, ports),
        _ => Vec::new(),
    };
    if stage == "split" {
        println!(
            "{{\"stage\":\"split\",\"rows\":{},\"keys\":{keys}}}",
            work.rows()
        );
        return;
    }
    // Wall time is read on CI runners only: never on a busy machine.
    let start = std::time::Instant::now();
    let sent = pipe::scan(work, scan, ports, &mut t);
    if let Some(path) = opts.get("arrivals") {
        // Each port's arriving hashes: a u64 count, then the hashes, little-endian.
        let mut out = Vec::new();
        for port in 0..ports as usize {
            let hashes = pipe::arrivals(&work.schema, &sent, port);
            out.extend_from_slice(&(hashes.len() as u64).to_le_bytes());
            hashes
                .iter()
                .for_each(|h| out.extend_from_slice(&h.to_le_bytes()));
        }
        std::fs::write(path, out).expect("arrivals written");
    }
    let scan_ns = start.elapsed().as_nanos();
    let outputs = match stage {
        "all" => {
            let fed: &[_] = match reduce {
                Reduce::Cache { .. } => &[],
                _ => &sent,
            };
            pipe::reduce(
                work,
                fed,
                &fronted,
                reduce,
                !opts.contains_key("refuse"),
                &mut t,
            )
        }
        _ => Vec::new(),
    };
    let ns = start.elapsed().as_nanos();
    let checked = match opts.contains_key("check") && stage == "all" {
        true => match pipe::check(work, &outputs) {
            Ok(groups) => format!("{groups}"),
            Err(e) => {
                eprintln!("CHECK FAILED: {name}: {e}");
                std::process::exit(2);
            }
        },
        false => "null".into(),
    };
    let slots = |s: &CacheSetup| s.config.sets * s.config.ways;
    let slots = match (scan, reduce) {
        (Scan::Cache(s), _) | (_, Reduce::Cache { cache: s, .. }) => slots(&s),
        _ => 0,
    };
    let c = &t.cache;
    let f = &t.front;
    // Rows that updated a slot: neither forwarded raw nor folded as a cold run.
    let cached = |s: &CacheStats| match s.keys {
        0 => 0,
        _ => t.rows - s.cold_rows - s.run_rows,
    };
    let r = &t.reduce;
    let sp = &r.spill;
    let budget = opts.get("budget").map_or("4194304", String::as_str);
    println!(
        "{{\"stage\":\"{stage}\",\"scan\":\"{name}\",\"reduce\":\"{}\",\"rows\":{},\"keys\":{keys},\
\"budget\":{budget},\"scan_bytes\":{},\"slots\":{slots},\"front_bytes\":{},\
\"c_keys\":{},\"c_hits\":{},\"c_cached_rows\":{},\"c_admitted\":{},\"c_evicted\":{},\"c_cold\":{},\"c_pinned\":{},\"c_long\":{},\"c_cold_rows\":{},\"c_runs\":{},\"c_run_rows\":{},\"c_compares\":{},\"c_flushed\":{},\
\"f_keys\":{},\"f_hits\":{},\"f_cached_rows\":{},\"f_admitted\":{},\"f_evicted\":{},\"f_cold\":{},\"f_cold_rows\":{},\"f_runs\":{},\"f_flushed\":{},\
\"comb_inserted\":{},\"comb_updated\":{},\"comb_appended\":{},\"comb_flushes\":{},\
\"states_frames\":{},\"states_rows\":{},\"states_bytes\":{},\"raw_frames\":{},\"raw_rows\":{},\"raw_bytes\":{},\
\"front_frames\":{},\"front_rows\":{},\"front_bytes_sent\":{},\"r_taken_rows\":{},\"r_taken_bytes\":{},\"r_new\":{},\"r_old\":{},\"r_appended\":{},\
\"spilled_groups\":{},\"spilled_bytes\":{},\"spilled_runs\":{},\"read_groups\":{},\"read_bytes\":{},\"in_memory\":{},\"rebuilt\":{},\"split\":{},\
\"table_groups\":{},\"table_capacity\":{},\"scan_ns\":{scan_ns},\"ns\":{ns},\"checked\":{checked}}}",
        reduce_name(reduce),
        t.rows,
        t.scan_bytes,
        t.front_bytes,
        c.keys, c.hits, cached(c), c.admitted, c.evicted, c.cold, c.pinned, c.long, c.cold_rows, c.runs, c.run_rows, c.compares, c.flushed,
        f.keys, f.hits, cached(f), f.admitted, f.evicted, f.cold, f.cold_rows, f.runs, f.flushed,
        t.combine.inserted, t.combine.updated, t.combine.appended, t.combine.flushes,
        t.states.frames, t.states.rows, t.states.bytes, t.raw.frames, t.raw.rows, t.raw.bytes,
        t.front_states.frames, t.front_states.rows, t.front_states.bytes,
        r.taken.rows, r.taken.bytes, r.new_groups, r.old_groups, r.appended,
        sp.spilled.records, sp.spilled.bytes, sp.spilled.runs, sp.read.records, sp.read.bytes, sp.in_memory, sp.rebuilt, sp.split,
        r.table.groups, r.table.capacity,
    );
}

fn reduce_name(r: Reduce) -> &'static str {
    match r {
        Reduce::Table { .. } => "table",
        Reduce::Window { .. } => "window",
        Reduce::Cache { .. } => "cache",
    }
}

/// A cache of `shape`, `ways:policy:admit[:budget]`, sized to `budget` (or the shape's) with
/// all it holds: the most sets, a power of two, that fit.
fn cache_setup(
    work: &Work,
    shape: &[&str],
    num: &dyn Fn(&str, &str) -> usize,
    budget: usize,
    ports: u32,
) -> CacheSetup {
    let schema = &work.schema;
    let at = |i: usize, d: &'static str| shape.get(i).copied().unwrap_or(d);
    let ways = parse_bytes(at(0, "4"));
    let policy = match at(1, "fifo") {
        "fifo" => Policy::Fifo,
        "rotate" => Policy::Rotate,
        "clock" => Policy::Clock,
        p => panic!("policy {p}"),
    };
    let twohit = match at(2, "twohit") {
        "twohit" => true,
        "all" => false,
        a => panic!("admit {a}"),
    };
    let budget = shape.get(3).map_or(budget, |b| parse_bytes(b));
    let key_room = match schema.packing() {
        wcol_aggregate::pack::Packing::Fixed(f) => f.key_len(),
        wcol_aggregate::pack::Packing::Canonical => num("key-room", "96"),
    };
    let filter = num("filter", "1");
    // What the cache holds besides its slots and filter scales with its budget, at most a
    // sixteenth for each: the forwarding combiner's sort (8 bytes a cold row it sorts at once),
    // and each buffer of waiting states, with its sort.
    let segment = num("segment", "256");
    let rows = work.batch_rows();
    let forward_rows = (budget / 16 / 8).clamp(1024, rows.max(1024));
    let group_bytes = 4 + key_room + 8 + 8 * schema.row_words() + 4 + 4;
    let staged = (budget / 16 / group_bytes).clamp(segment, 4096);
    let config = |sets: usize| CacheConfig {
        sets,
        ways,
        policy,
        admit: match twohit {
            true => Admit::TwoHit((sets * ways * filter).next_power_of_two()),
            false => Admit::All,
        },
        key_room,
    };
    let forward = pipe::combiner_config(schema, 1, ports, CombineMode::PartitionForward);
    let forward = Combiner::bytes_for(&wcol_aggregate::combine::CombinerConfig {
        groups: forward_rows,
        ..forward
    })
    .expect("a config");
    // Two buffers of waiting states, evicted groups and folded cold runs, and the spare
    // entries the runs fold in.
    let spares = segment * schema.state_bytes(wcol_aggregate::Widths::Widest);
    let fixed = forward + 2 * staged * group_bytes + spares + 4 * rows + 8 * (ports as usize + 1);
    let bytes = |sets: usize| {
        let c = config(sets);
        let filter = match c.admit {
            Admit::All => 0,
            Admit::TwoHit(n) => 2 * n,
        };
        fixed
            + sets * ways * Cache::slot_bytes(schema, &c)
            + filter
            + (sets * ways).div_ceil(64) * 8
            + sets
    };
    let (mut sets, mut hi) = (1usize, budget);
    while sets < hi {
        let mid = sets + (hi - sets).div_ceil(2);
        match bytes(mid) <= budget {
            true => sets = mid,
            false => hi = mid - 1,
        }
    }
    CacheSetup {
        config: config(sets),
        segment,
        staged,
        forward_rows,
    }
}

fn parse_bytes(s: &str) -> usize {
    let (n, mul) = match s.chars().last() {
        Some('K') | Some('k') => (&s[..s.len() - 1], 1 << 10),
        Some('M') | Some('m') => (&s[..s.len() - 1], 1 << 20),
        Some('G') | Some('g') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    n.parse::<usize>()
        .unwrap_or_else(|_| panic!("a number: {s}"))
        * mul
}
