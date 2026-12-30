//! COUNT(DISTINCT): pairs, which fold into their groups.

use crate::host::{config, run, NEVER};
use crate::inputs::{
    distinct_snapshot, int_stat, pairs_of, stream_hashed, stream_of, Distinct, Pair, Pairs, Rng,
    ALONE, DISTINCT_KINDS, HASHES,
};
use crate::oracle::{
    assert_same, assert_top, distinct_oracle, output_labels, read_output, Summary,
};
use crate::partials::{canonical_hash, PartialSnapshot};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema::{AggKind, AggSpec, KeyKind, Schema};
use wcol_aggregate::stream::HEADER_BYTES;
use wcol_aggregate::{schema, Config, Cut, Limit};
use wcol_data::wcs::{encode_frame, FRAME_END};

#[test]
fn count_distinct_matches_the_oracle_resident_spilled_and_ranked() {
    let unranked = Limit::default();
    // Ties go by the second group part, then the first: a NULL or negative integer, a float, a
    // string.
    let top = Limit {
        skip: 3,
        fetch: Some(10),
        cut: Cut::Rank(0),
        ties: vec![1, 0],
        having: None,
    };
    let shapes = [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings]
        .into_iter()
        .enumerate()
        .flat_map(|shape| [(shape, DISTINCT_KINDS.len()), (shape, ALONE)]);
    for ((seed, pairs), aggs) in shapes {
        let mut rng = Rng(70 + seed as u64);
        let schema = pairs.schema_of(aggs);
        // Few values and frames from every stream, so each pair is in many inputs and runs,
        // and many groups tie on their distinct count.
        let snaps = |rng: &mut Rng| {
            let snaps = (0..3).map(|_| distinct_snapshot(rng, pairs, aggs, 150, 40, 30));
            stream_of(&schema, snaps.collect())
        };
        let streams: Vec<_> = (0..3).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed, all_pairs) = distinct_oracle(&payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let limits = match pairs.groups() {
            Some(_) => vec![unranked.clone(), top.clone()],
            None => vec![unranked.clone()],
        };
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            for (i, limit) in limits.iter().enumerate() {
                let mut c = config(schema.clone(), 3, groups, io);
                c.limit = limit.clone();
                let (out, stats) = run(c, bytes.clone(), i as u64 + 1, 2_000, NEVER).unwrap();
                let (got, passed, _) = read_output(&schema, &out);
                let case = format!("{pairs:?}, {aggs} aggregates, {limit:?}, {groups} groups");
                match pairs.groups() {
                    Some(keys) => assert_top(keys, &got, &all, limit, &case),
                    None => assert_same(&got, &all, &case),
                }
                assert_eq!(passed, expect_passed, "{case}");
                assert_eq!(groups < all_pairs, stats.reads > 0, "{case}: spilled?");
                // Folded counts are stamped with no limit and no offset.
                let label = (u32::MAX, 0, matches!(limit.cut, Cut::Rank(_)));
                assert!(
                    output_labels(&schema, &out).iter().all(|&l| l == label),
                    "{case}"
                );
            }
        }
    }
}

/// Folding a few groups' many pairs adds their counts and sums up past what any pair's row
/// holds, and their sketches and text up past the arena: the reducer widens the table's columns
/// and grows its arena before it folds, or, refused, spills the pairs and folds fewer at a
/// time. Its groups are the oracle's whichever it does.
#[test]
fn folding_many_pairs_into_few_groups_widens_or_spills_first() {
    for (seed, pairs) in [Pairs::Numeric, Pairs::Strings].into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        let schema = pairs.schema_of(DISTINCT_KINDS.len());
        let snaps = |rng: &mut Rng| {
            let snaps = (0..2)
                .map(|_| distinct_snapshot(rng, pairs, DISTINCT_KINDS.len(), 2_000, 3, 1_000));
            stream_of(&schema, snaps.collect())
        };
        let streams: Vec<_> = (0..2).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, _, all_pairs) = distinct_oracle(&payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // Resident; in a table of every pair, with no room past it; and spilled.
        for (groups, io) in [(100_000, 64), (all_pairs, 64), (500, 7)] {
            let c = config(schema.clone(), 2, groups, io);
            let (out, stats) = run(c, bytes.clone(), 1, 2_000, NEVER).unwrap();
            let (got, ..) = read_output(&schema, &out);
            assert_same(
                &got,
                &all,
                &format!("{pairs:?}, {groups} groups: {stats:?}"),
            );
        }
    }
}

/// Pairs that fit the table, but not the wider column their fold needs, spill to fold fewer at a
/// time: into partitions the emptied table is widened for, so that none splits for want of it.
#[test]
fn a_fold_with_no_room_to_widen_spills_its_pairs_once() {
    let shape = Distinct::Exact(Pairs::Numeric);
    let pairs: Vec<_> = (0..3).flat_map(|a| pairs_of(a, 0..40)).collect();
    let mut snap = shape.partial(&pairs);
    let pairs = snap.groups.iter_mut();
    pairs.for_each(|pair| pair.stats[1] = int_stat(200, 1));
    let (bytes, payloads) = stream_of(&shape.schema(), vec![snap]);
    let c = config(shape.schema(), 1, 200, 64);
    let (out, stats) = run(c, vec![bytes], 1, 2_000, NEVER).unwrap();
    let case = format!("{stats:?}");
    assert_same(&shape.output(&out).0, &shape.expect(&payloads).0, &case);
    assert_eq!((stats.spills, stats.split), (1, 0), "{case}");
}

/// A distinct count over no rows outputs what the oracle does: an ungrouped one its one empty
/// row, held as its NULL value's pair even when the plan proves the column never NULL.
#[test]
fn a_count_distinct_over_no_rows_outputs_what_the_oracle_does() {
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let empty_row = Summary::from([(vec![], vec![(0, None); 4])]);
    let required = |schema: Schema| {
        let (parts, specs) = (schema.key_parts(), schema.specs().to_vec());
        let width = |p: usize| match schema.key_kind(p) {
            KeyKind::Float => 8,
            KeyKind::Int | KeyKind::String => 4,
        };
        let proofs = schema::Proofs {
            key_widths: (0..parts).map(width).collect(),
            nullable_keys: 0,
            ..schema::Proofs::none(parts, &specs)
        };
        schema.with_proofs(proofs).unwrap()
    };
    for pairs in [Pairs::Ungrouped, Pairs::Numeric] {
        let expect = match pairs.groups() {
            Some(_) => Summary::new(),
            None => empty_row.clone(),
        };
        for schema in [pairs.schema(), required(pairs.schema())] {
            for inputs in [0, 2] {
                let c = config(schema.clone(), inputs, 1, 4);
                let (out, _) = run(c, vec![end.clone(); inputs], 1, 9, NEVER).unwrap();
                assert_eq!(read_output(&schema, &out), (expect.clone(), 0, 1));
            }
        }
    }
}

#[test]
fn a_count_distinct_schema_needs_its_value_and_one_column() {
    let spec = |kind, column| AggSpec {
        kind,
        column,
        agg: Agg::Count,
    };
    let distinct = AggKind::CountDistinct;
    assert!(Schema::new(&[], vec![spec(distinct, 4)]).is_err());
    assert!(Schema::new(
        &[KeyKind::Int; 2],
        vec![spec(distinct, 4), spec(distinct, 5)]
    )
    .is_err());
    let s = Schema::new(
        &[KeyKind::Int, KeyKind::Float],
        vec![spec(distinct, 4), spec(distinct, 4)],
    )
    .unwrap();
    assert!(s.pairs() && s.grouped());
    let out = s.output();
    assert!(!out.pairs() && out.grouped());
    assert_eq!(
        out.specs(),
        [spec(AggKind::Count, 4), spec(AggKind::Count, 4)],
        "COUNT(DISTINCT)s output as COUNTs"
    );
    assert_eq!(
        (s.max_key_bytes(), out.max_key_bytes()),
        (24, 12),
        "the group's mask and word, then the value's"
    );
    let ungrouped = Schema::new(&[KeyKind::String], vec![spec(distinct, 4)]).unwrap();
    assert!(ungrouped.pairs() && !ungrouped.grouped() && !ungrouped.output().grouped());
}

/// Pair-hash partitions part one group's values: every group's pairs, wherever they arrive and
/// however small the table, fold into exactly one output group. Group 0 has 400 values, groups 1
/// and 2 150 each, 40 medium groups 5 to 9 each, whose pairs split into partitions mostly empty,
/// and 300 light groups 2 each. They arrive as group 0 alone, then the rest, so
/// that a partition's first segments hold group 0 alone and later ones other groups too; the
/// rest, then group 0 alone; and spread over three streams. Tables of a few pairs split
/// partitions by group, then the heavy groups' by pair, recursively; one hash for every pair
/// makes the pair-hash split's first eight levels part nothing.
#[test]
fn every_group_of_pairs_is_output_once_however_its_pairs_split() {
    let heavy = pairs_of(0, 0..400);
    let medium = (320..360).flat_map(|a| pairs_of(a, 0..5 + a % 5));
    let mixed: Vec<_> = [pairs_of(1, 0..150), pairs_of(2, 0..150)]
        .concat()
        .into_iter()
        .chain(medium)
        .collect();
    let light: Vec<_> = (10..310).flat_map(|a| pairs_of(a, 0..2)).collect();
    let rest = [mixed.clone(), light.clone()].concat();
    let third =
        |pairs: &[Pair], i: usize| -> Vec<_> { pairs.iter().copied().skip(i).step_by(3).collect() };
    let orders: [(&str, Vec<Vec<Vec<Pair>>>); 3] = [
        (
            "one group, then the rest",
            vec![vec![heavy.clone(), rest.clone()]],
        ),
        (
            "the rest, then one group",
            vec![vec![rest.clone(), heavy.clone()]],
        ),
        (
            "spread over three streams",
            (0..3)
                .map(|i| vec![third(&heavy, i), third(&mixed, i), third(&light, i)])
                .collect(),
        ),
    ];
    let shapes = [
        Distinct::Exact(Pairs::Numeric),
        Distinct::Exact(Pairs::Strings),
        Distinct::Alone(Pairs::Numeric),
        Distinct::WithSketch,
    ];
    // The heavy groups rank first; ranked, a reducer outputs the top of each partition.
    let top = Limit {
        skip: 0,
        fetch: Some(3),
        cut: Cut::Rank(0),
        ties: vec![0],
        having: None,
    };
    for shape in shapes {
        let schema = shape.schema();
        for (order, streams) in &orders {
            for (hashing, hash) in HASHES {
                let streams: Vec<_> = streams
                    .iter()
                    .map(|parts| {
                        let snaps = parts.iter().map(|pairs| shape.partial(pairs)).collect();
                        stream_hashed(&schema, snaps, hash)
                    })
                    .collect();
                let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
                let (expect, expect_passed) = shape.expect(&payloads);
                let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
                let at = |groups, io, blocks: usize| {
                    let mut c = config(schema.clone(), bytes.len(), groups, io);
                    c.block_memory = blocks * c.io_bytes;
                    c
                };
                // Arenas at their least, so keys and sketches grow past the config's size too.
                let least = |c: Config| Config {
                    key_bytes: c.schema.max_key_bytes(),
                    sketch_bytes: Config::min_sketch_bytes(&c.schema),
                    ..c
                };
                let (_, all) =
                    run(least(at(40, 7, 1 << 16)), bytes.clone(), 3, 2_000, NEVER).unwrap();
                assert_eq!(all.spills, 0, "{shape:?}, {order}, {hashing}: {all:?}");
                // Blocks kept in memory: none, a few, then twice the bytes of a table holding
                // every pair. The receiving table grows into half of what it and the blocks
                // share, too little for every pair, and spills; a rebuild's grows into what the
                // blocks leave, enough for a partition's pairs.
                let twice = Config {
                    block_memory: 2 * all.table.live as usize,
                    ..least(at(40, 7, 0))
                };
                let configs = [at(3, 1, 0), at(8, 64, 3), twice];
                // Except string pairs whose heaviest group comes last: their partition's first
                // segment holds few of its pairs, so a rebuild that weighs the partition by it
                // (`spill::projected`) splits rather than grow.
                let heavy_last_strings = matches!(shape, Distinct::Exact(Pairs::Strings))
                    && *order == "the rest, then one group";
                for (seed, planned) in configs.iter().enumerate() {
                    for limit in [Limit::default(), top.clone()] {
                        let groups = planned.groups;
                        let c = Config {
                            limit: limit.clone(),
                            ..planned.clone()
                        };
                        let (out, stats) =
                            run(c, bytes.clone(), seed as u64 + 1, 2_000, NEVER).unwrap();
                        let (got, passed) = shape.output(&out);
                        let case = format!(
                            "{shape:?}, {order}, {hashing}, {groups} pairs, {limit:?}: {stats:?}"
                        );
                        match (limit.cut, shape.groups()) {
                            (Cut::None, _) => assert_same(&got, &expect, &case),
                            (Cut::Any | Cut::Least, _) => {
                                unreachable!("pairs take no cut to any or the least")
                            }
                            (Cut::Rank(_), Some(keys)) => {
                                assert_top(keys, &got, &expect, &limit, &case)
                            }
                            // Groups 0, 1 and 2 hold the most values, and rank first.
                            (Cut::Rank(_), None) => {
                                let mut heavy: Vec<_> = expect.iter().collect();
                                heavy.sort_by_key(|(_, stats)| std::cmp::Reverse(stats[0].0));
                                let kept = heavy[..3].iter().all(|(k, v)| got.get(*k) == Some(*v));
                                let as_oracle = got.iter().all(|(k, v)| expect.get(k) == Some(v));
                                assert!(kept && as_oracle, "{case}");
                            }
                        }
                        assert_eq!(passed, expect_passed, "{case}");
                        // A rebuild grows its table into the blocks' budget rather than split:
                        // with none, it splits; with room for a partition, it does not.
                        match seed {
                            0 => assert!(stats.split > 0, "{case}"),
                            2 => {
                                assert!(stats.spills > 0, "{case}");
                                assert!(heavy_last_strings || stats.split == 0, "{case}");
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}

/// A heavy group's pairs are spilled once more than they would be alone, whatever is beside them:
/// a rebuild's first split parts the heaviest group's by their own hash, rather than write them
/// again at every split until no other group is left with them.
#[test]
fn a_heavy_groups_pairs_are_not_spilled_again_with_the_groups_beside_it() {
    let shape = Distinct::Exact(Pairs::Numeric);
    let heavy = pairs_of(0, 0..8_000);
    let light: Vec<_> = (1..20_001).map(|a| (a, Some(1))).collect();
    // Frames that each hold a part of every group there is, as scans send them.
    let spilled = |pairs: &[&[Pair]]| {
        let part = |i| -> Vec<_> {
            let some =
                |pairs: &&[Pair]| pairs[i..].iter().copied().step_by(100).collect::<Vec<_>>();
            pairs.iter().flat_map(some).collect()
        };
        let partials = (0..100).map(|i| shape.partial(&part(i))).collect();
        let (bytes, payloads) = stream_hashed(&shape.schema(), partials, canonical_hash);
        let c = config(shape.schema(), 1, 64, 64);
        let (out, stats) = run(c, vec![bytes], 1, 2_000, NEVER).unwrap();
        let (got, _) = shape.output(&out);
        assert_same(&got, &shape.expect(&payloads).0, &format!("{stats:?}"));
        stats.spilled_groups
    };
    let (alone, beside) = (spilled(&[&heavy]), spilled(&[&light]));
    let together = spilled(&[&heavy, &light]);
    assert!(
        together <= alone + beside + heavy.len() as u64,
        "{together} spilled, {alone} and {beside} apart"
    );
}

/// An ungrouped distinct count's pairs split by their own hash from the first spill: its one
/// group folds across all of them, ended by the last rebuilt, wherever the empty ones fall. A
/// few values in a table of three leave most of the sixteen empty.
#[test]
fn an_ungrouped_distinct_count_is_output_once_from_partitions_mostly_empty() {
    let shapes = [
        Distinct::Exact(Pairs::Ungrouped),
        Distinct::Alone(Pairs::Ungrouped),
    ];
    for (shape, values) in shapes
        .into_iter()
        .flat_map(|s| [4, 5, 7, 11, 20, 400].map(|v| (s, v)))
    {
        for (hashing, hash) in HASHES {
            let snaps = vec![shape.partial(&pairs_of(0, 0..values))];
            let (bytes, payloads) = stream_hashed(&shape.schema(), snaps, hash);
            let (expect, expect_passed) = shape.expect(&payloads);
            let c = config(shape.schema(), 1, 3, 1);
            let (out, stats) = run(c, vec![bytes], values as u64, 2_000, NEVER).unwrap();
            let (got, passed) = shape.output(&out);
            let case = format!("{shape:?}, {values} values, {hashing}: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert!(stats.spills > 0, "{case}");
        }
    }
}
