//! LIMIT and HAVING: ranks, ties and cuts.

use crate::host::{config, run, NEVER};
use crate::inputs::{
    grouped_aggs, grouped_schema, input, int_stat, snapshot, stream_of, Keys, Pairs, Rng,
};
use crate::oracle::{assert_top, oracle, read_output, Summary, Value};
use crate::partials::{PartialAggSpec, PartialKeyPart, PartialSnapshot};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema::{AggKind, AggSpec, KeyKind, Schema};
use wcol_aggregate::stream::MAX_PAYLOAD;
use wcol_aggregate::{frame, Bound, Config, ConfigError, Cut, Invalid, Limit, Reducer};

#[test]
fn a_ranked_query_outputs_the_top_groups_resident_or_spilled() {
    ranked_query_outputs_the_top_groups(Cut::Rank(0));
}

#[test]
fn a_cut_to_the_least_outputs_the_least_groups_by_key_resident_or_spilled() {
    ranked_query_outputs_the_top_groups(Cut::Least);
}

fn ranked_query_outputs_the_top_groups(cut: Cut) {
    let limit = |skip, fetch| Limit {
        skip,
        fetch,
        cut,
        ties: Vec::new(),
        having: None,
    };
    let limits = [
        limit(0, Some(10)),
        limit(7, Some(3)),
        limit(0, Some(1)),
        // Kept groups spanning several output frames.
        limit(0, Some(600)),
        // `keep` 0, at least every group, past `u32`, and no limit: nothing is cut.
        limit(0, Some(0)),
        limit(0, Some(100_000)),
        limit(0, Some(1 << 32)),
        limit(5, None),
    ];
    // Where nothing is cut (`keep` 0, a limit past `u32`, or none), nothing is held for
    // the cut.
    let unranked = config(grouped_schema(), 3, 100, 64);
    for limit in [&limits[4], &limits[6], &limits[7]] {
        let c = Config {
            limit: limit.clone(),
            ..unranked.clone()
        };
        assert_eq!(
            Reducer::bytes_for(&c),
            Reducer::bytes_for(&unranked),
            "{limit:?}"
        );
    }
    let aggs = grouped_aggs();
    // Each schema's tie orders: none, leaving ties to canonical bytes; every part in order;
    // and parts out of order. Negative integers, NULLs in each part, `-0.0` and NaN, and
    // strings of different lengths sort otherwise by their bytes.
    let orders: [(Keys, &[&[usize]]); 2] = [
        (Keys::Numeric, &[&[], &[0, 1], &[1, 0]]),
        (Keys::Strings, &[&[], &[0, 1, 2], &[2, 1]]),
    ];
    for (seed, (keys, orders)) in orders.into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        // Few rows per group, so many groups tie on count at every cutoff.
        let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 3, 200, 400)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed) = oracle(&aggs, &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            for (i, limit) in limits.iter().enumerate() {
                for &ties in orders {
                    let limit = Limit {
                        ties: ties.to_vec(),
                        ..limit.clone()
                    };
                    let mut c = config(keys.schema(), 3, groups, io);
                    c.limit = limit.clone();
                    let (out, stats) = run(c, bytes.clone(), i as u64 + 1, 3_000, NEVER).unwrap();
                    let (got, passed, _) = read_output(&keys.schema(), &out);
                    let case = format!("{limit:?}, {groups} groups");
                    assert_top(keys, &got, &all, &limit, &case);
                    assert_eq!(passed, expect_passed, "{case}");
                    assert_eq!(groups < all.len(), stats.reads > 0, "{case}: spilled?");
                }
            }
        }
    }
}

#[test]
fn a_cut_to_any_outputs_as_many_whole_groups_and_reads_no_partition_past_them() {
    let any = |skip, fetch| Limit {
        skip,
        fetch,
        cut: Cut::Any,
        ..Limit::default()
    };
    for (seed, keys) in [Keys::Numeric, Keys::Strings].into_iter().enumerate() {
        let frame_rows = frame::max_rows(&keys.schema(), MAX_PAYLOAD);
        let mut rng = Rng(70 + seed as u64);
        let streams: Vec<_> = (0..3)
            .map(|_| input(&mut rng, keys, 3, frame_rows, 3 * frame_rows))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let n = all.len() as u64;
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            let c = config(keys.schema(), 3, groups, io);
            let (_, uncut) = run(c.clone(), bytes.clone(), 1, 3_000, NEVER).unwrap();
            // None, a few past an offset, some spanning frames, all of them, and no limit.
            for (i, (limit, kept)) in [
                (any(0, Some(0)), 0),
                (any(7, Some(3)), 10),
                (
                    any(0, Some(2 * frame_rows as u64 + 1)),
                    2 * frame_rows as u64 + 1,
                ),
                (any(0, Some(n + 5)), n),
                (any(5, None), n),
            ]
            .into_iter()
            .enumerate()
            {
                let c = Config {
                    limit: limit.clone(),
                    ..c.clone()
                };
                let (out, stats) = run(c, bytes.clone(), i as u64 + 2, 3_000, NEVER).unwrap();
                let (got, passed, _) = read_output(&keys.schema(), &out);
                let case = format!("{keys:?}, {limit:?}, {groups} groups");
                let wrong = got.iter().filter(|(k, v)| all.get(*k) != Some(*v)).count();
                assert_eq!(wrong, 0, "{case}: groups not whole");
                assert_eq!(got.len() as u64, kept.min(n), "{case}");
                assert_eq!(passed, expect_passed, "{case}");
                assert_eq!(stats.reads > 0, uncut.reads > 0, "{case}: spilled alike");
                // Once it has output them, it rebuilds no more partitions.
                assert!(stats.rebuilt <= uncut.rebuilt, "{case}");
                if kept <= 10 && uncut.rebuilt > 1 {
                    assert!(stats.rebuilt < uncut.rebuilt, "{case}: {stats:?}");
                }
            }
        }
    }
}

#[test]
fn a_cut_to_any_or_the_least_is_of_a_grouped_query_s_groups_not_pairs() {
    let ungrouped = Schema::new(
        &[],
        vec![AggSpec {
            kind: AggKind::CountStar,
            column: u32::MAX,
            agg: Agg::Count,
        }],
    )
    .unwrap();
    for cut in [Cut::Any, Cut::Least] {
        for schema in [ungrouped.clone(), Pairs::Numeric.schema()] {
            let mut c = config(schema, 1, 10, 0);
            c.limit.cut = cut;
            let why = Invalid::Cut;
            assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
        }
        let mut c = config(grouped_schema(), 1, 10, 0);
        c.limit.cut = cut;
        assert!(Reducer::new(c).is_ok());
    }
}

#[test]
fn a_tie_waiting_for_room_in_a_frame_is_kept_once() {
    // Every group ties, and more are kept than a frame holds: ties keep arriving at full frames
    // and must wait for the flush.
    let mut rng = Rng(8);
    let mut snap = snapshot(&mut rng, Keys::Numeric, 6_000, 1 << 30);
    for group in &mut snap.groups {
        group.stats[0] = int_stat(1, 1);
    }
    let (bytes, payloads) = stream_of(&grouped_schema(), vec![snap]);
    let aggs = grouped_aggs();
    let (all, _) = oracle(&aggs, &payloads);
    let keep = 2 * frame::max_rows(&grouped_schema(), MAX_PAYLOAD) + 1;
    assert!(keep < all.len(), "{keep} of {} groups", all.len());
    let limit = Limit {
        skip: 0,
        fetch: Some(keep as u64),
        cut: Cut::Rank(0),
        ties: vec![0, 1],
        having: None,
    };
    for groups in [100_000, 300] {
        let mut c = config(grouped_schema(), 1, groups, 64);
        c.limit = limit.clone();
        let (out, _) = run(c, vec![bytes.clone()], 2, 9_000, NEVER).unwrap();
        let (got, _, frames) = read_output(&grouped_schema(), &out);
        assert!(frames > 2, "{frames} frames");
        assert_top(Keys::Numeric, &got, &all, &limit, &format!("{groups}"));
    }
}

#[test]
fn a_rank_of_long_tied_keys_keeps_the_top_resident_or_spilled() {
    // Every group ties, its first part 2,000 bytes longer: 100 such keys are more than a rank's
    // arena plans, which a cut of the table, resident or a partition's, never needs.
    let mut rng = Rng(14);
    let mut snap = snapshot(&mut rng, Keys::Strings, 1_000, 1 << 30);
    for group in &mut snap.groups {
        group.stats[0] = int_stat(1, 1);
        if let PartialKeyPart::Bytes(first) = &mut group.key[0] {
            first.splice(0..0, [b'w'; 2_000]);
        }
    }
    let schema = Keys::Strings.schema();
    let (bytes, payloads) = stream_of(&schema, vec![snap]);
    let (all, _) = oracle(&grouped_aggs(), &payloads);
    let limit = |fetch| Limit {
        skip: 0,
        fetch: Some(fetch),
        cut: Cut::Rank(0),
        ties: vec![2, 0, 1],
        having: None,
    };
    for fetch in [1, 100] {
        for groups in [100_000, 300] {
            let mut c = config(schema.clone(), 1, groups, 64);
            c.limit = limit(fetch);
            let (out, _) = run(c, vec![bytes.clone()], 4, 9_000, NEVER).unwrap();
            let (got, ..) = read_output(&schema, &out);
            let case = format!("{fetch} of {groups} groups");
            assert_top(Keys::Strings, &got, &all, &limit(fetch), &case);
        }
    }
}

#[test]
fn the_rank_reads_its_own_counts_wherever_they_are_in_the_row() {
    // The COUNT follows a SUM whose counts differ: ranking by the SUM's would keep other groups.
    let specs = [
        (AggKind::Sum, 1, Agg::SumInt),
        (AggKind::CountStar, u32::MAX, Agg::Count),
    ];
    let schema = Schema::new(
        &[KeyKind::Int, KeyKind::Float],
        specs
            .iter()
            .map(|&(kind, column, agg)| AggSpec { kind, column, agg })
            .collect(),
    )
    .unwrap();
    let aggs = specs.map(|(_, _, agg)| agg);
    let mut rng = Rng(12);
    let snaps = (0..3)
        .map(|_| {
            let mut snap = snapshot(&mut rng, Keys::Numeric, 400, 600);
            snap.aggs = specs
                .iter()
                .map(|&(kind, column, _)| PartialAggSpec { kind, column })
                .collect();
            for group in &mut snap.groups {
                let (sum, count) = (1 + rng.below(50) as u64, rng.below(50) as u64);
                group.stats = vec![int_stat(sum, 3), int_stat(count, 1)];
            }
            snap
        })
        .collect();
    let (bytes, payloads) = stream_of(&schema, snaps);
    let (all, _) = oracle(&aggs, &payloads);
    let limit = Limit {
        skip: 4,
        fetch: Some(20),
        cut: Cut::Rank(1),
        ties: Vec::new(),
        having: None,
    };
    for groups in [100_000, 50] {
        let mut c = config(schema.clone(), 1, groups, 64);
        c.limit = limit.clone();
        let (out, _) = run(c, vec![bytes.clone()], 3, 9_000, NEVER).unwrap();
        let (got, ..) = read_output(&schema, &out);
        assert_top(Keys::Numeric, &got, &all, &limit, &format!("{groups}"));
    }
}

#[test]
fn a_rank_must_name_a_count_of_a_grouped_query() {
    let ungrouped = Schema::new(
        &[],
        vec![AggSpec {
            kind: AggKind::CountStar,
            column: u32::MAX,
            agg: Agg::Count,
        }],
    )
    .unwrap();
    for (schema, rank) in [
        (grouped_schema(), 1),
        (grouped_schema(), 99),
        (ungrouped, 0),
    ] {
        let mut c = config(schema, 1, 10, 0);
        c.limit.cut = Cut::Rank(rank);
        let why = Invalid::Cut;
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
    }
    let mut c = config(grouped_schema(), 1, 10, 0);
    c.limit.cut = Cut::Rank(0);
    assert!(Reducer::new(c).is_ok());
}

#[test]
fn having_drops_groups_before_a_cut_resident_or_spilled() {
    let mut rng = Rng(41);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 200, 400))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (all, _) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    // A group's count, or its sum, which one of no values has none of.
    let held = |stats: &[(u64, Option<Value>)], aggregate: usize| match &stats[aggregate] {
        (count, _) if aggregate == 0 => Some(i128::from(*count)),
        (_, Some(Value::Int(sum))) => Some(*sum),
        (_, none) => {
            assert!(none.is_none(), "{none:?} is no integer");
            None
        }
    };
    let median = |aggregate| {
        let mut held: Vec<i128> = (all.values()).filter_map(|s| held(s, aggregate)).collect();
        held.sort_unstable();
        let median = held[held.len() / 2];
        assert!(held[0] < median && median < held[held.len() - 1]);
        median
    };
    let (count, sum) = (median(0), median(1).abs().max(1));
    assert!(all.values().any(|stats| held(stats, 1).is_none()));
    let bound = |aggregate, min, max| Bound {
        aggregate,
        min,
        max,
    };
    for having in [
        // At least, at most and exactly the median, and no count at all.
        bound(0, count, i128::MAX),
        bound(0, 0, count),
        bound(0, count, count),
        bound(0, 1, 0),
        // Sums of either sign, never one of no values.
        bound(1, sum, i128::MAX),
        bound(1, i128::MIN, -sum),
    ] {
        let kept: Summary = all
            .iter()
            .filter(|(_, stats)| {
                held(stats, having.aggregate).is_some_and(|value| having.holds(value))
            })
            .map(|(key, stats)| (key.clone(), stats.clone()))
            .collect();
        let having = Some(having);
        for cut in [Cut::None, Cut::Rank(0), Cut::Least, Cut::Any] {
            let limit = Limit {
                skip: 0,
                fetch: Some(5),
                cut,
                ties: vec![0, 1],
                having,
            };
            // Resident, then spilled into partitions that split.
            for (groups, io) in [(100_000, 64), (40, 1)] {
                let mut c = config(grouped_schema(), 3, groups, io);
                c.limit = limit.clone();
                let (out, _) = run(c, bytes.clone(), 1, 3_000, NEVER).unwrap();
                let (got, ..) = read_output(&grouped_schema(), &out);
                let case = format!("{limit:?}, {groups} groups");
                if cut == Cut::Any {
                    // Any five of them.
                    assert_eq!(got.len(), kept.len().min(5), "{case}");
                    assert!(got.iter().all(|(k, v)| kept.get(k) == Some(v)), "{case}");
                } else {
                    assert_top(Keys::Numeric, &got, &kept, &limit, &case);
                }
            }
        }
    }
}

#[test]
fn having_must_bound_a_count_or_a_sum_of_whole_groups() {
    let bound = |aggregate, min| Bound {
        aggregate,
        min,
        max: i128::MAX,
    };
    let count = |kind, column| AggSpec {
        kind,
        column,
        agg: Agg::Count,
    };
    let distinct = AggKind::CountDistinct;
    let pairs = Schema::new(
        &[KeyKind::Int, KeyKind::Float],
        vec![count(AggKind::CountStar, u32::MAX), count(distinct, 4)],
    )
    .unwrap();
    let ungrouped = Schema::new(&[], vec![count(AggKind::CountStar, u32::MAX)]).unwrap();
    for (schema, aggregate, min) in [
        // A sum's that holds 0, which a group of no values holds too.
        (grouped_schema(), 1, 0),
        (grouped_schema(), 2, 2),
        (grouped_schema(), 4, 2),
        (grouped_schema(), 99, 2),
        (pairs, 0, 2),
        (ungrouped, 0, 2),
    ] {
        let mut c = config(schema, 1, 10, 0);
        c.limit.having = Some(bound(aggregate, min));
        let why = Invalid::Having;
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
    }
    for (aggregate, min) in [(0, 0), (1, 1)] {
        let mut c = config(grouped_schema(), 1, 10, 0);
        c.limit.having = Some(bound(aggregate, min));
        assert!(Reducer::new(c).is_ok());
    }
}
