//! The combiner, fed by a scan's batches.

use std::collections::BTreeMap;

use crate::alloc::{allocs, live_bytes};
use crate::host::{config, run, NEVER};
use crate::inputs::{Pairs, Rng, ALONE};
use crate::oracle::{read_output, Summary};
use crate::partials::{canonical_hash, key_part, snapshot_of, PartialKeyPart};
use wcol_aggregate::agg::{Agg, IntRows};
use wcol_aggregate::combine::{
    CombineMode, Combiner, CombinerConfig, Combining, KeyRows, Route, Taking, Wrote,
};
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema;
use wcol_aggregate::schema::{AggKind, AggSpec, KeyKind, Schema};
use wcol_aggregate::stream::{HEADER_BYTES, MAX_FRAME};
use wcol_data::wcs::{encode_frame, FRAME_END};

/// Every one of `n` rows kept, each a run of its own: the heads and selection bits of keys a row
/// each, for [`key_rows`].
fn each_row(n: usize) -> (Vec<u32>, Vec<u32>) {
    ((0..n as u32).collect(), vec![u32::MAX; n.div_ceil(32)])
}

/// The rows of `n` keys a row each, from [`each_row`]'s heads and bits.
fn key_rows((heads, kept): &(Vec<u32>, Vec<u32>), n: usize) -> KeyRows<'_> {
    KeyRows {
        heads: &heads[..n],
        kept,
        start: 0,
        end: n,
    }
}

/// `c`'s way of taking rows while it combines locally.
fn locally(c: &mut Combiner) -> Combining<'_> {
    match c.taking() {
        Taking::Local(local) => local,
        Taking::Forward(_) => panic!("the combiner forwards"),
    }
}

/// A combiner of COUNT(DISTINCT)s alone updates no state: every pair it sends counts 0, the
/// pairs of NULL values among them, and the reducer counts each group's present values,
/// resident or spilled, as the rows hold them. Ungrouped, as Q4, and grouped, as Q8.
#[test]
fn a_distinct_only_combiner_sends_counts_of_0_that_fold_to_the_rows_distinct_values() {
    use wcol_aggregate::agg::Input;
    const ROWS: usize = 3000;
    for (seed, pairs) in [Pairs::Ungrouped, Pairs::Numeric].into_iter().enumerate() {
        let schema = pairs.schema_of(ALONE);
        // Group `a`'s parts: for `Pairs::Numeric`, an int, now and then NULL, and a float.
        let group = |a: usize| match pairs.groups() {
            None => Vec::new(),
            Some(_) => {
                let int = match a % 7 {
                    0 => PartialKeyPart::Null,
                    _ => PartialKeyPart::Int(a as i128 - 20),
                };
                vec![int, PartialKeyPart::Float(((a % 3) as f64 + 0.5).to_bits())]
            }
        };
        // 3000 rows over 40 groups and 200 values, an eighth of them NULL; and each group's
        // values, as the reducer must count them.
        let mut rng = Rng(90 + seed as u64);
        let (mut offsets, mut keys, mut hashes, mut present) =
            (vec![0u32], Vec::new(), Vec::new(), Vec::new());
        let mut values: BTreeMap<Vec<PartialKeyPart>, Vec<usize>> = BTreeMap::new();
        let mut key = vec![0; schema.max_key_bytes()];
        for _ in 0..ROWS {
            let (a, value) = (rng.below(40), (rng.below(8) != 0).then(|| rng.below(200)));
            let seen = values.entry(group(a)).or_default();
            seen.extend(value);
            let mut parts = group(a);
            parts.push(value.map_or(PartialKeyPart::Null, |v| PartialKeyPart::Int(v as i128)));
            let parts: Vec<_> = parts.iter().map(|p| key_part(p).unwrap()).collect();
            let len = schema::put_key(&schema, &parts, &mut key).unwrap();
            let key = &key[..len];
            // Stored as the schema's tables store it, hashed canonical.
            let (packing, at) = (schema.packing(), keys.len());
            keys.resize(at + packing.stored_len(&CANONICAL, key), 0);
            packing.store(&CANONICAL, key, &mut keys[at..]);
            offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&schema, key));
            present.push(u8::from(value.is_some()));
        }
        let expect: Summary = values
            .into_iter()
            .map(|(group, mut seen)| {
                seen.sort_unstable();
                seen.dedup();
                (group, vec![(seen.len() as u64, None)])
            })
            .collect();
        // A table of 64 groups, so the pairs go in many flushes.
        let mut c = Combiner::new(CombinerConfig {
            key_bytes: schema.max_key_bytes(),
            sketch_bytes: 0,
            schema: schema.clone(),
            groups: 64,
            partitions: 1,
            route: Route::Group,
            frame_bytes: MAX_FRAME,
            mode: CombineMode::LocalAggregate,
        })
        .unwrap();
        let (mut ids, mut slot, mut stream) = (vec![0; ROWS], vec![0; MAX_FRAME], Vec::new());
        let (mut sent, mut nulls, each) = (0, 0, each_row(ROWS));
        let mut send = |c: &mut Combiner, stream: &mut Vec<u8>| {
            c.flush();
            // A table's frames go whole.
            while let Some(Wrote::Frame { len, .. }) = c.next_frame_into(&mut slot, None).unwrap() {
                let snap = snapshot_of(&schema, &slot[HEADER_BYTES..len]).unwrap();
                for pair in &snap.groups {
                    assert_eq!(pair.stats[0].count, 0, "{pairs:?}: {:?} counted", pair.key);
                    nulls += usize::from(pair.key.last() == Some(&PartialKeyPart::Null));
                }
                sent += snap.groups.len();
                stream.extend_from_slice(&slot[..len]);
            }
        };
        c.pass(ROWS as u64);
        let mut at = 0;
        while at < ROWS {
            let mut local = locally(&mut c);
            let groups = local
                .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
                .unwrap();
            let n = groups.count();
            at += groups
                .update(
                    key_rows(&each, n),
                    &[(Input::Present(&present[at..at + n]), 0)],
                )
                .unwrap();
            if at < ROWS {
                send(&mut c, &mut stream);
            }
        }
        send(&mut c, &mut stream);
        assert!(
            sent > 64 && nulls > 0,
            "{pairs:?}: {sent} pairs, {nulls} of NULL"
        );
        let mut end = vec![0; HEADER_BYTES];
        encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
        stream.extend_from_slice(&end);
        // Resident, and spilled.
        for (groups, io) in [(100_000, 64), (12, 1)] {
            let c = config(schema.clone(), 1, groups, io);
            let (out, stats) = run(c, vec![stream.clone()], 1, 2_000, NEVER).unwrap();
            let case = format!("{pairs:?}, {groups} groups");
            let (got, passed, _) = read_output(&schema, &out);
            assert_eq!((got, passed), (expect.clone(), ROWS as u64), "{case}");
            assert_eq!(groups == 12, stats.reads > 0, "{case}: spilled?");
        }
    }
}

#[test]
fn a_combiner_allocates_its_bytes_once_and_never_after() {
    use wcol_aggregate::agg::Input;
    use wcol_aggregate::schema::Part;
    let aggs = vec![
        AggSpec {
            kind: AggKind::CountStar,
            column: 1,
            agg: Agg::Count,
        },
        AggSpec {
            kind: AggKind::ApproxDistinct,
            column: 1,
            agg: Agg::Sketch,
        },
    ];
    let s = Schema::new(&[KeyKind::Int, KeyKind::String], aggs).unwrap();
    // 3000 rows over 500 groups with string keys, and a value each to sketch.
    let (mut offsets, mut keys, mut values) = (vec![0u32], Vec::new(), Vec::new());
    let mut hashes = Vec::new();
    let mut key = vec![0; s.max_key_bytes()];
    let mut rng = Rng(9);
    for _ in 0..3000 {
        let k = rng.below(500);
        let text = vec![b'k'; k % 40];
        let len =
            schema::put_key(&s, &[Part::Int(k as i64), Part::Bytes(&text)], &mut key).unwrap();
        keys.extend_from_slice(&key[..len]);
        offsets.push(keys.len() as u32);
        hashes.push(canonical_hash(&s, &key[..len]));
        values.push(rng.next() as i64);
    }
    let present = vec![1; values.len()];
    let config = CombinerConfig {
        key_bytes: 2 * s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes() + 4096,
        schema: s,
        groups: 64,
        partitions: 4,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::LocalAggregate,
    };
    let expect = Combiner::bytes_for(&config).unwrap();
    let before = live_bytes();
    let mut c = Combiner::new(config).unwrap();
    assert_eq!(live_bytes() - before, expect as isize);
    // The scan's ids and the host's frame slot.
    let (mut ids, mut slot, each) = (vec![0; 3000], vec![0; MAX_FRAME], each_row(3000));
    let (before, mut frames, mut at) = (allocs(), 0, 0);
    let mut send = |c: &mut Combiner| {
        c.flush();
        while c.next_frame_into(&mut slot, None).unwrap().is_some() {
            frames += 1;
        }
    };
    c.pass(3000);
    while at < 3000 {
        let mut local = locally(&mut c);
        let groups = local
            .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
            .unwrap();
        let n = groups.count();
        let sketched = Input::Int {
            values: IntRows::I64(&values[at..at + n]),
            present: &present[at..at + n],
        };
        at += groups
            .update(key_rows(&each, n), &[(Input::Rows, 0), (sketched, 0)])
            .unwrap();
        // Short of the end, the table or its sketches are full.
        if at < 3000 {
            send(&mut c);
        }
    }
    send(&mut c);
    assert_eq!(allocs(), before, "the combiner allocated");
    assert!(frames > 8, "{frames} frames");
}

/// Adaptive weighs a whole window of rows before it gives up combining: keys that never repeat
/// keep it local until a flush brings the rows it has weighed to the window, and that flush
/// switches it. The unit tests build with a window of 32 rows; this sees the one a build ships.
#[test]
fn adaptive_forwards_once_the_window_it_ships_with_saved_nothing() {
    use wcol_aggregate::agg::Input;
    use wcol_aggregate::schema::Part;
    const WINDOW: usize = 1 << 18;
    const BATCH: usize = 1 << 12;
    let count = AggSpec {
        kind: AggKind::CountStar,
        column: 1,
        agg: Agg::Count,
    };
    let sum = AggSpec {
        kind: AggKind::Sum,
        agg: Agg::SumInt,
        ..count
    };
    let s = Schema::new(&[KeyKind::Int, KeyKind::String], vec![count, sum]).unwrap();
    let mut c = Combiner::new(CombinerConfig {
        key_bytes: 2 * s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes(),
        schema: s.clone(),
        groups: BATCH,
        partitions: 4,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::Adaptive,
    })
    .unwrap();
    let (ones, present, each) = (vec![1i32; BATCH], vec![1u8; BATCH], each_row(BATCH));
    let (mut ids, mut slot) = (vec![0; BATCH], vec![0; MAX_FRAME]);
    let mut key = vec![0; s.max_key_bytes()];
    let mut send = |c: &mut Combiner| {
        c.flush();
        while c.next_frame_into(&mut slot, None).unwrap().is_some() {}
    };
    for first in (0..WINDOW).step_by(BATCH) {
        assert!(!c.forwarding(), "after {first} rows: {:?}", c.stats());
        // A batch of keys no row before it had.
        let (mut offsets, mut keys, mut hashes) = (vec![0u32], Vec::new(), Vec::new());
        for k in first..first + BATCH {
            let len = schema::put_key(&s, &[Part::Int(k as i64), Part::Bytes(b"k")], &mut key);
            let len = len.unwrap();
            keys.extend_from_slice(&key[..len]);
            offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&s, &key[..len]));
        }
        c.pass(BATCH as u64);
        let mut at = 0;
        while at < BATCH {
            let mut local = locally(&mut c);
            let groups = local
                .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
                .unwrap();
            let n = groups.count();
            let summed = Input::Int {
                values: IntRows::I32(&ones[..n]),
                present: &present[..n],
            };
            at += groups
                .update(key_rows(&each, n), &[(Input::Rows, 0), (summed, 0)])
                .unwrap();
            // Short of the batch's end, the table is full.
            if at < BATCH {
                send(&mut c);
            }
        }
        send(&mut c);
    }
    assert!(c.forwarding(), "{:?}", c.stats());
}
