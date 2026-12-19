//! Every strategy's results are exact: the reducers' outputs equal the rows' groups, whatever
//! the cache keeps, evicts or refuses.

use super::cache::{Admit, CacheConfig, Policy};
use super::pipe::{self, CacheSetup, Reduce, Scan, Totals};
use super::work::{self, Dist, KeyKind, Order, Synth, Work};
use crate::combine::CombineMode;

const PORTS: u32 = 4;
const TABLE: Reduce = Reduce::Table { target: 64 << 20 };

fn synth(rows: usize, card: f64, dist: Dist, order: Order, key: KeyKind) -> Work {
    let scans = 3;
    let (batch, seed) = (4096, 7);
    let s = Synth {
        rows,
        card,
        dist,
        order,
        key,
        scans,
        batch,
        seed,
    };
    s.work()
}

fn setup(sets: usize, ways: usize, policy: Policy, admit: Admit, key_room: usize) -> CacheSetup {
    let config = CacheConfig {
        sets,
        ways,
        policy,
        admit,
        key_room,
    };
    CacheSetup {
        config,
        segment: 64,
        staged: 256,
        forward_rows: 1024,
    }
}

fn cache(sets: usize, ways: usize, policy: Policy, admit: Admit, key_room: usize) -> Scan {
    Scan::Cache(setup(sets, ways, policy, admit, key_room))
}

fn combiner(mode: CombineMode) -> Scan {
    Scan::Combiner {
        mode,
        budget: 256 << 10,
    }
}

/// Run `work` and check its outputs.
fn exact(work: &Work, scan: Scan, reduce: Reduce, grant: bool) -> Totals {
    let mut t = Totals::default();
    let fronted = match reduce {
        Reduce::Cache { .. } => pipe::split(work, PORTS),
        _ => Vec::new(),
    };
    let sent = pipe::scan(work, scan, PORTS, &mut t);
    let fed = match reduce {
        Reduce::Cache { .. } => &[][..],
        _ => &sent[..],
    };
    let outputs = pipe::reduce(work, fed, &fronted, reduce, grant, &mut t);
    if let Err(e) = pipe::check(work, &outputs) {
        panic!("{scan:?} {reduce:?}: {e}");
    }
    t
}

fn key_room(work: &Work) -> usize {
    match work.schema.packing() {
        crate::pack::Packing::Fixed(f) => f.key_len(),
        crate::pack::Packing::Canonical => 96,
    }
}

fn strategies(room: usize) -> Vec<Scan> {
    vec![
        combiner(CombineMode::LocalAggregate),
        combiner(CombineMode::Adaptive),
        combiner(CombineMode::PartitionForward),
        cache(256, 1, Policy::Fifo, Admit::All, room),
        cache(64, 4, Policy::Clock, Admit::TwoHit(256), room),
        cache(32, 8, Policy::Rotate, Admit::All, room),
        cache(64, 2, Policy::Fifo, Admit::TwoHit(64), room),
    ]
}

#[test]
fn every_strategy_is_exact() {
    let works = [
        synth(40_000, 0.01, Dist::Uniform, Order::Random, KeyKind::Int),
        synth(40_000, 0.5, Dist::Zipf(1.0), Order::Runs(4), KeyKind::Pair),
        synth(
            30_000,
            0.5,
            Dist::Mixed { hot: 64 },
            Order::Clustered(512),
            KeyKind::Text,
        ),
        synth(30_000, 1.0, Dist::Uniform, Order::Random, KeyKind::Int),
    ];
    for work in &works {
        for scan in strategies(key_room(work)) {
            exact(work, scan, TABLE, true);
        }
    }
}

#[test]
fn a_tiny_cache_evicts_and_readmits() {
    let work = synth(40_000, 0.01, Dist::Uniform, Order::Random, KeyKind::Int);
    let t = exact(&work, cache(2, 2, Policy::Fifo, Admit::All, 8), TABLE, true);
    assert!(
        t.cache.evicted > 1_000 && t.cache.admitted > t.cache.evicted,
        "{:?}",
        t.cache
    );
    assert_eq!(t.cache.admitted, t.cache.evicted + t.cache.flushed);
}

#[test]
fn keys_sharing_hashes_are_told_apart() {
    let mut work = synth(20_000, 0.025, Dist::Uniform, Order::Runs(3), KeyKind::Int);
    for b in work.scans.iter_mut().flatten() {
        for h in &mut b.hashes {
            *h = match *h % 31 {
                // Keys whose hash is the cache's empty slot's.
                0 => super::cache::EMPTY,
                _ => (*h % 5).wrapping_mul(0x9e37_79b9_7f4a_7c15),
            };
        }
    }
    for scan in strategies(8) {
        exact(&work, scan, TABLE, true);
    }
    let t = exact(
        &work,
        cache(4, 8, Policy::Clock, Admit::All, 8),
        TABLE,
        true,
    );
    assert!(
        t.cache.compares > t.cache.hits && t.cache.long > 0,
        "{:?}",
        t.cache
    );
}

#[test]
fn every_key_unique_or_one_key() {
    let unique = synth(30_000, 1.0, Dist::Uniform, Order::Random, KeyKind::Pair);
    let t = exact(
        &unique,
        cache(64, 4, Policy::Fifo, Admit::TwoHit(256), 12),
        TABLE,
        true,
    );
    assert!(t.cache.admitted < 2_000, "{:?}", t.cache);
    let one = synth(30_000, 1e-9, Dist::Uniform, Order::Random, KeyKind::Int);
    for scan in strategies(8) {
        exact(&one, scan, TABLE, true);
    }
    let skew = synth(30_000, 0.2, Dist::Zipf(3.0), Order::Random, KeyKind::Int);
    for scan in strategies(8) {
        exact(&skew, scan, TABLE, true);
    }
}

#[test]
fn null_keys_and_values() {
    // Q32's shape: WatchID and ClientIP keys, SUM and AVG of two columns.
    let mut csv = String::new();
    for i in 0..5_000 {
        let watch = match i % 7 {
            0 => String::new(),
            _ => (i % 300).to_string(),
        };
        let ip = match i % 11 {
            0 => String::new(),
            _ => (i % 3).to_string(),
        };
        let refresh = if i % 5 == 0 {
            String::new()
        } else {
            (i % 2).to_string()
        };
        let width = if i % 13 == 0 {
            String::new()
        } else {
            (1000 + i % 900).to_string()
        };
        csv.push_str(&format!("{watch},{ip},{refresh},{width}\n"));
    }
    let work = capture("Q32", &csv);
    for scan in strategies(key_room(&work)) {
        exact(&work, scan, TABLE, true);
    }
}

fn capture(query: &str, csv: &str) -> Work {
    let mut bytes = Vec::new();
    let q = work::Query::named(query).expect("a query");
    work::import(q, csv.as_bytes(), &mut bytes).expect("an import");
    work::read_capture(&bytes[..], 2, 512).expect("a capture")
}

#[test]
fn long_keys_go_raw() {
    let work = synth(20_000, 0.05, Dist::Zipf(1.0), Order::Random, KeyKind::Text);
    let t = exact(
        &work,
        cache(64, 4, Policy::Fifo, Admit::All, 60),
        TABLE,
        true,
    );
    assert!(t.cache.long > 0 && t.cache.admitted > 0, "{:?}", t.cache);
}

#[test]
fn refused_growth_spills() {
    let work = synth(60_000, 0.5, Dist::Uniform, Order::Random, KeyKind::Int);
    let window = Reduce::Window {
        target: 256 << 10,
        window: 64 << 10,
    };
    for scan in [
        combiner(CombineMode::Adaptive),
        cache(64, 4, Policy::Fifo, Admit::TwoHit(256), 8),
    ] {
        let t = exact(&work, scan, window, false);
        assert!(t.reduce.spill.spilled.bytes > 0, "{:?}", t.reduce.spill);
    }
}

#[test]
fn distinct_pairs() {
    let mut csv = String::new();
    for i in 0..20_000u64 {
        let region = i % 37;
        let user = (i * 2_654_435_761) % 3_000;
        csv.push_str(&format!("{region},{user}\n"));
    }
    let work = capture("Q8", &csv);
    for scan in strategies(key_room(&work)) {
        exact(&work, scan, TABLE, true);
    }
}

#[test]
fn reducer_side_cache() {
    let works = [
        synth(
            40_000,
            0.05,
            Dist::Mixed { hot: 64 },
            Order::Random,
            KeyKind::Int,
        ),
        synth(30_000, 0.3, Dist::Zipf(1.0), Order::Runs(4), KeyKind::Text),
    ];
    for work in &works {
        let room = key_room(work);
        for admit in [Admit::All, Admit::TwoHit(1024)] {
            let front = setup(128, 4, Policy::Clock, admit, room);
            let reduce = Reduce::Cache {
                target: 64 << 20,
                window: 128 << 10,
                cache: front,
            };
            let t = exact(work, combiner(CombineMode::PartitionForward), reduce, true);
            assert!(t.front.keys > 0, "{:?}", t.front);
        }
    }
}
