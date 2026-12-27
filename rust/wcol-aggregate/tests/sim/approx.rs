//! approx_count_distinct: sketches, held in the table's arena.

use std::collections::HashSet;

use crate::host::{config, run, run_grown, NEVER};
use crate::inputs::{int_stat, sketch_snapshot, stream_of, Approx, Rng};
use crate::oracle::{approx_oracle, approx_output, assert_same, read_output, Value};
use crate::partials::hll::Hll;
use crate::partials::{PartialSnapshot, PartialStat};
use wcol_aggregate::stream::MAX_PAYLOAD;
use wcol_aggregate::{frame, ConfigError, Cut, Invalid, Limit, Reducer};

/// Groups with a few values each fill frames as their encoded sketches allow, resident and from
/// a merge: frames pack by their sketches' encoded size, not the longest a sketch can be.
#[test]
fn small_sketches_fill_output_frames() {
    let shape = Approx::A2;
    let mut rng = Rng(97);
    let snaps = (0..4).map(|_| {
        let mut snap = sketch_snapshot(&mut rng, shape, 8_000, 6_000);
        for group in &mut snap.groups {
            let values = 1 + rng.below(4) as i64;
            let mut hll = Hll::new();
            (0..values).for_each(|v| hll.insert_i64(v * 7_919 + rng.below(100) as i64));
            group.stats[0] = PartialStat {
                sketch: Some(hll),
                ..int_stat(values as u64, 1)
            };
        }
        snap
    });
    let (bytes, payloads) = stream_of(&shape.schema(), snaps.collect());
    let (expect, expect_passed, held) = approx_oracle(shape, &payloads);
    // A frame holds as many groups as fit their encoded sketches: between as many as fit
    // with the shortest output sketch, and with the longest.
    let schema = shape.schema();
    let fit = |sketch: usize| {
        let key = schema.min_stored_key_bytes();
        let fits = |n: usize| frame::fits(&schema, MAX_PAYLOAD, n, n * key, n * sketch);
        (1..).take_while(|&n| fits(n)).count()
    };
    let lengths = expect
        .values()
        .flatten()
        .filter_map(|(_, value)| match value {
            Some(Value::Sketch(bytes)) => Some(bytes.len()),
            _ => None,
        });
    let (shortest, longest) = lengths.fold((usize::MAX, 0), |(a, b), n| (a.min(n), b.max(n)));
    assert!(longest < 100, "small sketches: at most {longest} bytes");
    let (most, least) = (fit(shortest), fit(longest));
    assert!(held > 2 * most, "{held} groups, {most} a frame");
    for groups in [10_000, 500] {
        let c = config(shape.schema(), 1, groups, 64);
        let (out, stats) = run(c, vec![bytes.clone()], 3, 1 << 20, NEVER).unwrap();
        let (got, passed, frames) = read_output(&shape.schema(), &out);
        assert_same(&got, &expect, &format!("{groups} groups"));
        assert_eq!(passed, expect_passed);
        assert_eq!(groups < held, stats.reads > 0, "{groups} groups: spilled?");
        // Each partition a spilled reducer rebuilt ends on a frame of its own, part full.
        let packed = held.div_ceil(most)..=held.div_ceil(least) + stats.rebuilt as usize;
        assert!(packed.contains(&frames), "{groups} groups: {frames} frames");
    }
}

#[test]
fn approx_distinct_matches_the_oracle_resident_and_spilled() {
    let shapes = [Approx::A2, Approx::A3, Approx::A4, Approx::Pairs];
    for (seed, shape) in shapes.into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        let snaps = |rng: &mut Rng| {
            let snaps = (0..3).map(|_| sketch_snapshot(rng, shape, 60, 30));
            stream_of(&shape.schema(), snaps.collect())
        };
        let streams: Vec<_> = (0..3).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed, held) = approx_oracle(shape, &payloads);
        // Output sketches both sparse and dense, by their tag.
        let tags: HashSet<u8> = expect
            .values()
            .flatten()
            .filter_map(|(_, value)| match value {
                Some(Value::Sketch(bytes)) => Some(bytes[0]),
                _ => None,
            })
            .collect();
        let pairs = matches!(shape, Approx::Pairs);
        assert_eq!(tags, if pairs { [].into() } else { [0, 1].into() });
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // (groups, io, max_chunk, least arena): resident, whole and fragmented; spilled; spilled
        // into partitions that split, blocks cut at every buffer; and spilled for want of
        // sketch bytes, the arena holding only twice one row's longest sketches.
        let cases = [
            (1_000, 64, 1 << 20, false),
            (1_000, 64, 777, false),
            (25, 7, 5_000, false),
            (3, 1, 3_000, false),
            (1_000, 3, 5_000, true),
        ];
        for (i, (groups, io, chunk, least)) in cases.into_iter().enumerate() {
            let mut c = config(shape.schema(), 3, groups, io);
            if least {
                c.sketch_bytes = 2 * shape.schema().max_sketch_bytes();
            }
            let (out, stats) = run_grown(c, bytes.clone(), i as u64 + 1, chunk);
            let case = format!("{shape:?}, {groups} groups, chunk {chunk}, least arena {least}");
            let (got, passed) = approx_output(shape, &out);
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert_eq!(groups < held || least, stats.reads > 0, "{case}: spilled?");
        }
    }
}

#[test]
fn a_spilled_rank_reads_its_runs_once_and_outputs_whole_rows() {
    // SUM, COUNT(*), AVG and a sketch, ranked by the count: the groups a spilled rank keeps
    // carry their rows and sketches, so it reads its runs no more than an unranked query does.
    let shape = Approx::A3;
    let mut rng = Rng(31);
    let snaps = (0..3).map(|_| sketch_snapshot(&mut rng, shape, 60, 30));
    let (bytes, _) = stream_of(&shape.schema(), snaps.collect());
    let output = |groups, fetch: Option<u64>| {
        let mut c = config(shape.schema(), 1, groups, 7);
        c.limit = Limit {
            skip: 0,
            fetch,
            cut: fetch.map_or(Cut::None, |_| Cut::Rank(1)),
            ties: Vec::new(),
            having: None,
        };
        let (out, stats) = run(c, vec![bytes.clone()], 2, 5_000, NEVER).unwrap();
        (approx_output(shape, &out).0, stats)
    };
    let (_, unranked) = output(10, None);
    assert!(unranked.reads > 0, "spilled");
    for fetch in [1, 10, 25] {
        let (resident, stats) = output(1_000, Some(fetch));
        assert_eq!(
            (resident.len(), stats.reads),
            (fetch as usize, 0),
            "resident"
        );
        // Spilled, it outputs the top of each partition: among them, the resident top, whole.
        let (spilled, ranked) = output(10, Some(fetch));
        let kept = resident.iter().all(|(k, v)| spilled.get(k) == Some(v));
        assert!(kept, "{fetch} kept");
        assert!(
            spilled.len() as u64 <= fetch * ranked.rebuilt,
            "{fetch} kept"
        );
        assert_eq!(ranked.reads, unranked.reads, "{fetch} kept: runs read once");
    }
}

#[test]
fn a_cut_to_any_keeps_whole_rows_and_sketches_resident_or_spilled() {
    // SUM, COUNT(*), AVG and a sketch: the groups a cut to any keeps are as the uncut output has
    // them, and spilled, it reads fewer runs.
    let shape = Approx::A3;
    let mut rng = Rng(32);
    let snaps = (0..3).map(|_| sketch_snapshot(&mut rng, shape, 60, 30));
    let (bytes, _) = stream_of(&shape.schema(), snaps.collect());
    let output = |groups, cut, fetch| {
        let mut c = config(shape.schema(), 1, groups, 7);
        c.limit = Limit {
            fetch: Some(fetch),
            cut,
            ..Limit::default()
        };
        let (out, stats) = run(c, vec![bytes.clone()], 2, 5_000, NEVER).unwrap();
        (approx_output(shape, &out).0, stats)
    };
    for groups in [1_000, 10] {
        let (all, uncut) = output(groups, Cut::None, 5);
        assert_eq!(groups == 10, uncut.reads > 0, "spilled?");
        let (kept, stats) = output(groups, Cut::Any, 5);
        assert_eq!(kept.len(), 5, "{groups}");
        assert!(kept.iter().all(|(k, v)| all.get(k) == Some(v)), "{groups}");
        assert!(stats.reads <= uncut.reads, "{groups}");
        if uncut.reads > 0 {
            assert!(stats.reads < uncut.reads, "{stats:?} against {uncut:?}");
        }
    }
}

#[test]
fn a_rank_cannot_name_an_approx_distinct() {
    let mut c = config(Approx::A3.schema(), 1, 10, 0);
    let rank = |rank| Limit {
        skip: 0,
        fetch: Some(10),
        cut: Cut::Rank(rank),
        ties: Vec::new(),
        having: None,
    };
    c.limit = rank(1);
    assert!(Reducer::bytes_for(&c).is_ok());
    c.limit = rank(3);
    let invalid = Err(ConfigError::Invalid(Invalid::Cut));
    assert_eq!(Reducer::bytes_for(&c).map(drop), invalid);
}
