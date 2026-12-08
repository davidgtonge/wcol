//! Whole-batch upsert kernels and an index load-factor sweep.
//!
//! `cargo run --release -p wcol-reducer-v2 --example upsert`
//!
//! Times a batch, not each row. Hashes, when used, are computed outside the timed region of
//! the prehashed variants. Production still hashes inside [`crate::table::upsert`].

use std::env;
use std::hint::black_box;
use std::time::Instant;

use crate::agg::{self, write, Agg, State};
use crate::schema::{put_key, AggSpec, Part, Schema};
use crate::table::{
    find, find_n, hash_key, occupy, push_new_row, upsert, upsert_pipeline, upsert_wave, Batch,
    Consumed, GroupTable, ProbeScratch,
};

const RUNS: usize = 9;

struct Packed {
    offsets: Vec<u32>,
    keys: Vec<u8>,
    rows: Vec<u64>,
    hashes: Vec<u64>,
    key_width: usize,
    row_words: usize,
}

impl Packed {
    fn batch(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets,
            keys: &self.keys,
            rows: &self.rows,
            sketches: &[],
        }
    }

    fn n(&self) -> usize {
        self.offsets.len() - 1
    }
}

fn q32_schema() -> Schema {
    let spec = |kind, agg| AggSpec {
        kind,
        column: 0,
        agg,
    };
    Schema::new(
        2,
        0,
        0,
        vec![
            spec(0, Agg::Count),
            spec(2, Agg::SumInt),
            spec(3, Agg::SumInt),
        ],
    )
    .unwrap()
}

fn pack_unique(schema: &Schema, n: usize) -> Packed {
    pack_with(schema, n, |i| i as i64)
}

fn pack_repeat(schema: &Schema, n: usize, per_group: usize) -> Packed {
    let distinct = (n / per_group).max(1);
    pack_with(schema, n, move |i| (i % distinct) as i64)
}

fn pack_skew(schema: &Schema, n: usize) -> Packed {
    // Half the rows hit 2% of keys.
    let hot = (n / 50).max(1);
    pack_with(schema, n, move |i| {
        if i % 2 == 0 {
            (i / 2 % hot) as i64
        } else {
            (hot + i / 2) as i64
        }
    })
}

fn pack_with(schema: &Schema, n: usize, key_of: impl Fn(usize) -> i64) -> Packed {
    let rw = schema.row_words();
    let max_key = schema.max_key_bytes();
    let mut keys = vec![0u8; n * max_key];
    let mut offsets = vec![0u32; n + 1];
    let mut rows = vec![0u64; n * rw];
    let mut used = 0u32;
    let mut width = 0;
    for i in 0..n {
        let k = key_of(i);
        let parts = [Part::Int(k), Part::Int(k.wrapping_mul(0x9e37))];
        let len = put_key(schema, &parts, &mut keys[used as usize..]).unwrap();
        if i == 0 {
            width = len;
        } else {
            debug_assert_eq!(len, width);
        }
        offsets[i] = used;
        used += len as u32;
        let row = &mut rows[i * rw..][..rw];
        for ((agg, span), state) in agg::spans(schema.aggs()).zip([
            State::Count(1),
            State::Int {
                count: 1,
                value: k.into(),
            },
            State::Int {
                count: 1,
                value: (i as i64).into(),
            },
        ]) {
            write(agg, &mut row[span], state).unwrap();
        }
    }
    offsets[n] = used;
    keys.truncate(used as usize);
    let hashes = (0..n)
        .map(|i| hash_key(batch_key(&offsets, &keys, i)))
        .collect();
    Packed {
        offsets,
        keys,
        rows,
        hashes,
        key_width: width,
        row_words: rw,
    }
}

fn batch_key<'a>(offsets: &'a [u32], keys: &'a [u8], i: usize) -> &'a [u8] {
    &keys[offsets[i] as usize..offsets[i + 1] as usize]
}

fn slice<'a>(p: &'a Packed, start: usize, end: usize) -> Batch<'a> {
    let rw = p.row_words;
    Batch {
        key_offsets: &p.offsets[start..=end],
        keys: &p.keys,
        rows: &p.rows[start * rw..end * rw],
        sketches: &[],
    }
}

fn table_for(p: &Packed, n: usize, slots: Option<usize>) -> GroupTable {
    let key_bytes = (p.offsets[n] as usize).max(1);
    match slots {
        Some(slots) => GroupTable::with_slots(n, key_bytes, 0, p.row_words, slots).unwrap(),
        None => GroupTable::new(n, key_bytes, 0, p.row_words).unwrap(),
    }
}

#[derive(Clone, Copy)]
struct Sample {
    ns: u64,
    probes: u64,
    probe_max: u32,
}

fn time(runs: usize, mut body: impl FnMut() -> Sample) -> Sample {
    let mut best = Sample {
        ns: u64::MAX,
        probes: 0,
        probe_max: 0,
    };
    for _ in 0..runs {
        let s = body();
        if s.ns < best.ns {
            best = s;
        }
    }
    best
}

fn ns_now() -> Instant {
    Instant::now()
}

fn elapsed(t: Instant) -> u64 {
    u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn hash_only(p: &Packed, n: usize) -> Sample {
    time(RUNS, || {
        let t0 = ns_now();
        let mut h = 0u64;
        for i in 0..n {
            h ^= hash_key(batch_key(&p.offsets, &p.keys, i));
        }
        black_box(h);
        Sample {
            ns: elapsed(t0),
            probes: 0,
            probe_max: 0,
        }
    })
}

fn upsert_all(p: &Packed, slots: Option<usize>) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    time(RUNS, || {
        let n = p.n();
        let mut t = table_for(p, n, slots);
        let t0 = ns_now();
        assert_eq!(upsert(&mut t, aggs, p.batch()), Ok(Consumed::All));
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

fn insert_prehashed(
    p: &Packed,
    n: usize,
    slots: Option<usize>,
    states: bool,
    probes: bool,
) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    time(RUNS, || {
        let mut t = table_for(p, n, slots);
        let mut probe_sum = 0u64;
        let mut probe_max = 0u32;
        let t0 = ns_now();
        for i in 0..n {
            let key = batch_key(&p.offsets, &p.keys, i);
            let hash = p.hashes[i];
            let (found, n) = if probes {
                find_n(&t, key, hash)
            } else {
                (find(&t, key, hash), 0)
            };
            probe_sum += u64::from(n);
            probe_max = probe_max.max(n);
            match found {
                Ok(_) => panic!("unique keys"),
                Err(slot) => {
                    occupy(&mut t, key, hash, slot).unwrap();
                    if states {
                        let rw = p.row_words;
                        push_new_row(&mut t, aggs, &p.rows[i * rw..][..rw]);
                    }
                }
            }
        }
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: probe_sum,
            probe_max,
        }
    })
}

fn insert_fixed_width(p: &Packed, n: usize) -> Sample {
    let w = p.key_width;
    debug_assert!(w > 0 && p.keys.len() >= n * w);
    let schema = q32_schema();
    let aggs = schema.aggs();
    time(RUNS, || {
        let mut t = table_for(p, n, None);
        let t0 = ns_now();
        for i in 0..n {
            let key = &p.keys[i * w..(i + 1) * w];
            let hash = p.hashes[i];
            match find(&t, key, hash) {
                Ok(_) => panic!("unique keys"),
                Err(slot) => {
                    occupy(&mut t, key, hash, slot).unwrap();
                    let rw = p.row_words;
                    push_new_row(&mut t, aggs, &p.rows[i * rw..][..rw]);
                }
            }
        }
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

fn print_row(label: &str, n: usize, s: Sample) {
    let ms = s.ns as f64 / 1e6;
    let ns_each = s.ns as f64 / n as f64;
    let mops = 1e9 / ns_each / 1e6;
    if s.probes > 0 {
        let avg = s.probes as f64 / n as f64;
        println!(
            "{label:<36} {ms:>7.2} ms  {ns_each:>6.1} ns/row  {mops:>5.2} M/s  probe avg {avg:.2} max {}",
            s.probe_max
        );
    } else {
        println!("{label:<36} {ms:>7.2} ms  {ns_each:>6.1} ns/row  {mops:>5.2} M/s");
    }
}

/// Index bytes at `slots` u64 buckets.
fn index_mib(slots: usize) -> f64 {
    (slots * 8) as f64 / (1 << 20) as f64
}

pub fn run() {
    let n = env::var("ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(262_144usize);
    let schema = q32_schema();
    // Load-factor rows fill a 2^18-slot index to 50/62.5/75/87.5% without pow2 rounding
    // collapsing the targets. Kernel rows are `n`, packed together when larger.
    let load_slots = 1usize << 18;
    let load_max = load_slots * 7 / 8;
    let pack_n = n.max(load_max);
    let packed = pack_unique(&schema, pack_n);
    let t = table_for(&packed, n, None);
    let prod_slots = t.slot_count();
    let prod_load = n as f64 / prod_slots as f64;
    println!(
        "upsert: {n} unique Q32-shaped keys ({} B), {} row words, {RUNS} runs, fastest batch",
        packed.key_width, packed.row_words
    );
    println!(
        "production index: {prod_slots} slots ({:.1} MiB), load {:.1}%",
        index_mib(prod_slots),
        prod_load * 100.0
    );

    println!("--- kernels (production index) ---");
    print_row("hash keys only", n, hash_only(&packed, n));
    print_row(
        "prehashed, key only",
        n,
        insert_prehashed(&packed, n, None, false, false),
    );
    print_row(
        "prehashed, key+state",
        n,
        insert_prehashed(&packed, n, None, true, false),
    );
    print_row(
        "prehashed, fixed-width key+state",
        n,
        insert_fixed_width(&packed, n),
    );
    let mut kernel = Packed {
        offsets: packed.offsets[..n + 1].to_vec(),
        keys: packed.keys[..packed.offsets[n] as usize].to_vec(),
        rows: packed.rows[..n * packed.row_words].to_vec(),
        hashes: packed.hashes[..n].to_vec(),
        key_width: packed.key_width,
        row_words: packed.row_words,
    };
    kernel.offsets[n] = packed.offsets[n];
    print_row("complete upsert", n, upsert_all(&kernel, None));

    println!(
        "--- load factor (prehashed key+state, {load_slots} slots, {:.1} MiB) ---",
        index_mib(load_slots)
    );
    println!(
        "{:<12} {:>8} {:>8} {:>8} {:>8} {:>10}",
        "target", "groups", "actual%", "ns/row", "avg prb", "max prb"
    );
    for (num, den, name) in [
        (1u32, 2u32, "50%"),
        (5, 8, "62.5%"),
        (3, 4, "75%"),
        (7, 8, "87.5%"),
    ] {
        let groups = load_slots * num as usize / den as usize;
        let s = insert_prehashed(&packed, groups, Some(load_slots), true, true);
        let actual = groups as f64 / load_slots as f64 * 100.0;
        let ns_each = s.ns as f64 / groups as f64;
        let avg = s.probes as f64 / groups as f64;
        println!(
            "{name:<12} {groups:>8} {actual:>7.1} {ns_each:>8.1} {avg:>8.2} {:>10}",
            s.probe_max
        );
    }

    println!("--- wave width (unique, isolated table) ---");
    print_row("scalar upsert", n, upsert_all(&kernel, None));
    for width in [1, 4, 8, 16, 32, 64] {
        print_row(&format!("wave {width}"), n, upsert_waved(&packed, n, width));
    }

    println!("--- isolated working set (unique, scalar vs wave 8) ---");
    println!(
        "{:<12} {:>8} {:>8} {:>8} {:>8}",
        "groups", "scalar", "wave 8", "ns/row s", "ns/row 8"
    );
    for groups in [4096usize, 16_384, 65_536, 262_144] {
        if groups > pack_n {
            continue;
        }
        let w = upsert_waved(&packed, groups, 8);
        let scalar = upsert_prefix(&packed, groups);
        println!(
            "{groups:<12} {:>8.2} {:>8.2} {:>8.1} {:>8.1}",
            scalar.ns as f64 / 1e6,
            w.ns as f64 / 1e6,
            scalar.ns as f64 / groups as f64,
            w.ns as f64 / groups as f64
        );
    }

    println!("--- wave width 8, distributions (isolated) ---");
    print_row("unique", n, upsert_waved(&packed, n, 8));
    let repeated = pack_repeat(&schema, n, 20);
    print_row("20 rows/group", n, upsert_waved(&repeated, n, 8));
    let skew = pack_skew(&schema, n);
    print_row("skew 50% on 2% keys", n, upsert_waved(&skew, n, 8));
    print_row("unique scalar", n, upsert_all(&kernel, None));
    print_row(
        "repeat scalar",
        n,
        upsert_all(&repeat_kernel(&repeated, n), None),
    );
    print_row("skew scalar", n, upsert_all(&repeat_kernel(&skew, n), None));

    println!("--- pipeline lookahead (unique, isolated) ---");
    print_row("scalar upsert", n, upsert_all(&kernel, None));
    for look in [1, 2, 4] {
        print_row(&format!("pipe {look}"), n, upsert_piped(&packed, n, look));
    }
    print_row("wave 8", n, upsert_waved(&packed, n, 8));

    println!("--- pipeline, 16 interleaved tables (lockstep stride 8) ---");
    if n % 16 == 0 {
        print_row(
            "scalar stride 8",
            n,
            upsert_tables(&packed, n, 16, 8, false),
        );
        for look in [1, 2, 4] {
            print_row(
                &format!("pipe {look}"),
                n,
                upsert_tables_pipe(&packed, n, 16, 8, look),
            );
        }
        print_row("wave 8", n, upsert_tables(&packed, n, 16, 8, true));
    }

    // Lockstep: both kernels take the same stride of rows per table before rotating, so the
    // comparison is probe interleaving under the same cache pressure, not fill-one-table-first.
    println!("--- interleaved tables (unique, lockstep stride 8) ---");
    println!(
        "{:<12} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "tables", "per", "wave 8", "scalar", "ns/row 8", "ns/row s"
    );
    for tables in [1, 4, 16, 64] {
        if n % tables != 0 {
            continue;
        }
        let per = n / tables;
        let w = upsert_tables(&packed, n, tables, 8, true);
        let s = upsert_tables(&packed, n, tables, 8, false);
        println!(
            "{tables:<12} {per:>8} {:>8.2} {:>8.2} {:>8.1} {:>8.1}",
            w.ns as f64 / 1e6,
            s.ns as f64 / 1e6,
            w.ns as f64 / n as f64,
            s.ns as f64 / n as f64
        );
    }

    println!("--- interleaved 16 tables, width sweep (unique, lockstep) ---");
    if n % 16 == 0 {
        print_row(
            "scalar stride 8",
            n,
            upsert_tables(&packed, n, 16, 8, false),
        );
        for width in [1, 4, 8, 16, 32, 64] {
            print_row(
                &format!("wave {width}"),
                n,
                upsert_tables(&packed, n, 16, width, true),
            );
        }
    }

    println!("--- interleaved 16 tables, distributions (lockstep stride 8) ---");
    if n % 16 == 0 {
        for (label, data) in [
            ("unique", &packed as &Packed),
            ("20 rows/group", &repeated),
            ("skew 50% on 2%", &skew),
        ] {
            let w = upsert_tables(data, n, 16, 8, true);
            let s = upsert_tables(data, n, 16, 8, false);
            println!(
                "{label:<16} wave {:>6.2} ms  {:>5.1} ns/row   scalar {:>6.2} ms  {:>5.1} ns/row",
                w.ns as f64 / 1e6,
                w.ns as f64 / n as f64,
                s.ns as f64 / 1e6,
                s.ns as f64 / n as f64
            );
        }
    }
}

fn repeat_kernel(p: &Packed, n: usize) -> Packed {
    Packed {
        offsets: p.offsets[..n + 1].to_vec(),
        keys: p.keys[..p.offsets[n] as usize].to_vec(),
        rows: p.rows[..n * p.row_words].to_vec(),
        hashes: p.hashes[..n].to_vec(),
        key_width: p.key_width,
        row_words: p.row_words,
    }
}

fn upsert_waved(p: &Packed, n: usize, width: usize) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    let mut scratch = ProbeScratch::new();
    time(RUNS, || {
        let mut t = table_for(p, n, None);
        let batch = slice(p, 0, n);
        let t0 = ns_now();
        assert_eq!(
            upsert_wave(&mut t, aggs, batch, width, &mut scratch),
            Ok(Consumed::All)
        );
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

fn upsert_prefix(p: &Packed, n: usize) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    time(RUNS, || {
        let mut t = table_for(p, n, None);
        let batch = slice(p, 0, n);
        let t0 = ns_now();
        assert_eq!(upsert(&mut t, aggs, batch), Ok(Consumed::All));
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

/// Fill `tables` in lockstep slices of `stride` so more than one index stays in the working
/// set. `wave` uses [`upsert_wave`] at that width; otherwise scalar [`upsert`] on the same
/// slices.
fn upsert_tables(p: &Packed, n: usize, tables: usize, stride: usize, wave: bool) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    let per = n / tables;
    let stride = stride.max(1);
    let mut scratch = ProbeScratch::new();
    time(RUNS, || {
        let mut ts: Vec<GroupTable> = (0..tables).map(|_| table_for(p, per, None)).collect();
        let t0 = ns_now();
        let waves = per / stride;
        for w in 0..waves {
            for t in 0..tables {
                let start = t * per + w * stride;
                let batch = slice(p, start, start + stride);
                let r = if wave {
                    upsert_wave(&mut ts[t], aggs, batch, stride, &mut scratch)
                } else {
                    upsert(&mut ts[t], aggs, batch)
                };
                assert_eq!(r, Ok(Consumed::All));
            }
        }
        let rem = per % stride;
        if rem > 0 {
            for t in 0..tables {
                let start = t * per + waves * stride;
                let batch = slice(p, start, start + rem);
                let r = if wave {
                    upsert_wave(&mut ts[t], aggs, batch, rem, &mut scratch)
                } else {
                    upsert(&mut ts[t], aggs, batch)
                };
                assert_eq!(r, Ok(Consumed::All));
            }
        }
        let ns = elapsed(t0);
        black_box(ts.iter().map(GroupTable::len).sum::<usize>());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

fn upsert_piped(p: &Packed, n: usize, lookahead: usize) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    time(RUNS, || {
        let mut t = table_for(p, n, None);
        let batch = slice(p, 0, n);
        let t0 = ns_now();
        assert_eq!(
            upsert_pipeline(&mut t, aggs, batch, lookahead),
            Ok(Consumed::All)
        );
        let ns = elapsed(t0);
        black_box(t.len());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}

fn upsert_tables_pipe(
    p: &Packed,
    n: usize,
    tables: usize,
    stride: usize,
    lookahead: usize,
) -> Sample {
    let schema = q32_schema();
    let aggs = schema.aggs();
    let per = n / tables;
    let stride = stride.max(1);
    time(RUNS, || {
        let mut ts: Vec<GroupTable> = (0..tables).map(|_| table_for(p, per, None)).collect();
        let t0 = ns_now();
        let waves = per / stride;
        for w in 0..waves {
            for t in 0..tables {
                let start = t * per + w * stride;
                let batch = slice(p, start, start + stride);
                assert_eq!(
                    upsert_pipeline(&mut ts[t], aggs, batch, lookahead),
                    Ok(Consumed::All)
                );
            }
        }
        let rem = per % stride;
        if rem > 0 {
            for t in 0..tables {
                let start = t * per + waves * stride;
                let batch = slice(p, start, start + rem);
                assert_eq!(
                    upsert_pipeline(&mut ts[t], aggs, batch, lookahead),
                    Ok(Consumed::All)
                );
            }
        }
        let ns = elapsed(t0);
        black_box(ts.iter().map(GroupTable::len).sum::<usize>());
        Sample {
            ns,
            probes: 0,
            probe_max: 0,
        }
    })
}
