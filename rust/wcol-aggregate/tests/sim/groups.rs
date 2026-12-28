//! Output against the oracle, however the input is cut, interleaved and spilled.

use crate::host::{config, run, run_granting, run_grown, NEVER};
use crate::inputs::{
    float_stat, frame_lens, grouped_aggs, grouped_schema, input, int_stat, narrow_schema, pairs_of,
    snapshot, stream_hashed, stream_of, Distinct, Keys, Pairs, Rng, HASHES, KINDS, ONE_HASH,
};
use crate::oracle::{assert_same, assert_top, oracle, read_output, Summary};
use crate::partials::{frames_of, PartialGroup, PartialSnapshot};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::frame::DecodeError;
use wcol_aggregate::schema::{AggKind, AggSpec, Schema};
use wcol_aggregate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use wcol_aggregate::{frame, schema, Cut, Error, Widths};
use wcol_data::wcs::{encode_frame, FRAME_END};

#[test]
fn matches_the_oracle_across_fragmentation_interleaving_and_spills() {
    let mut rng = Rng(42);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 4, 150, 120))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let cases = [
        // (groups, io, max_chunk). Tables of a few groups split every partition.
        (100_000, 64, 100_000),
        (100_000, 64, 7),
        (1, 1, 5_000),
        (2, 3, 300),
        (3, 1, 64),
        (7, 5, 1_000),
        (50, 16, 40),
        (64, 2, 100_000),
    ];
    for (seed, &(groups, io, chunk)) in cases.iter().enumerate() {
        let c = config(grouped_schema(), 3, groups, io);
        let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 1, chunk);
        let (got, passed, frames) = read_output(&grouped_schema(), &out);
        assert_same(
            &got,
            &expect,
            &format!("groups {groups} io {io} chunk {chunk}"),
        );
        assert_eq!(passed, expect_passed);
        assert!(frames >= 1);
        if groups < expect.len() {
            assert!(
                stats.writes > 0 && stats.reads > 0,
                "expected spills: {stats:?}"
            );
        }
    }
}

#[test]
fn string_keys_match_the_oracle_through_spills_and_small_arenas() {
    let mut rng = Rng(77);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 4, 150, 400)).collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let max_key = keys.schema().max_key_bytes();
    let cases = [
        // (groups, key_bytes, io, max_chunk). The smallest arena holds one longest key, so the
        // arena runs out long before the groups do.
        (100_000, 4 << 20, 64, 100_000),
        (100_000, max_key, 0, 5_000),
        (100_000, max_key + 4_000, 1, 300),
        (1, max_key, 7, 5_000),
        (40, max_key, 5_003, 64),
        (100_000, 2 * max_key, 3, 100_000),
    ];
    for (seed, &(groups, key_bytes, io, chunk)) in cases.iter().enumerate() {
        let mut c = config(keys.schema(), 3, groups, io);
        c.key_bytes = key_bytes;
        let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 11, chunk);
        let (got, passed, frames) = read_output(&keys.schema(), &out);
        let case = format!("groups {groups} key_bytes {key_bytes} io {io}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed);
        assert!(frames >= 1);
        if key_bytes < 2 * max_key {
            assert!(stats.writes > 0 && stats.reads > 0, "{case}: no spills");
        }
    }
}

#[test]
fn string_output_fills_frames_by_bytes_from_a_rebuild() {
    // Thousands of string groups spilled and rebuilt: the output frames fill by their string
    // bytes, long before they reach the most rows a frame can hold.
    let mut rng = Rng(21);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, keys, 2, 3_000, 20_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(keys.schema(), 2, 2_000, 999);
    let (out, stats) = run(c, bytes, 4, 50_000, NEVER).unwrap();
    let (got, passed, frames) = read_output(&keys.schema(), &out);
    assert_same(&got, &expect, "string output");
    assert_eq!(passed, expect_passed);
    assert!(
        stats.reads > 0,
        "expected the output to come from a rebuild"
    );
    // More frames than the rows alone need: string bytes fill them first.
    let by_rows = got
        .len()
        .div_ceil(frame::max_rows(&keys.schema(), MAX_PAYLOAD));
    assert!(frames > by_rows, "{frames} frames for {} groups", got.len());
}

#[test]
fn large_partials_split_into_many_frames_are_decoded() {
    let mut rng = Rng(7);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 2, 3_000, 5_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let frames: usize = streams.iter().map(|(b, _)| frame_lens(b).count()).sum();
    assert!(
        frames > 2 * payloads.len(),
        "{frames} frames: expected split partials"
    );
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    for groups in [100_000, 500] {
        let c = config(grouped_schema(), 2, groups, 128);
        let (out, _) = run(c, bytes.clone(), 3, 50_000, NEVER).unwrap();
        let (got, passed, frames) = read_output(&grouped_schema(), &out);
        assert_eq!((got, passed), (expect.clone(), expect_passed));
        assert!(frames > 1, "expected the output to need several frames");
    }
}

#[test]
fn an_ungrouped_aggregate_over_no_rows_outputs_one_empty_row() {
    let specs = vec![
        AggSpec {
            kind: AggKind::CountStar,
            column: u32::MAX,
            agg: Agg::Count,
        },
        AggSpec {
            kind: AggKind::Sum,
            column: 1,
            agg: Agg::SumInt,
        },
    ];
    let schema = Schema::new(0, 0, 0, specs).unwrap();
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let empty_row = Summary::from([(vec![], vec![(0, None), (0, None)])]);
    for inputs in [0, 2] {
        // Streams of only an End frame, or producers that never opened theirs.
        for stream in [end.clone(), Vec::new()] {
            let c = config(schema.clone(), inputs, 1, 4);
            let (out, _) = run(c, vec![stream; inputs], 1, 9, NEVER).unwrap();
            assert_eq!(read_output(&schema, &out), (empty_row.clone(), 0, 1));
        }
    }
}

#[test]
fn a_producer_that_never_opened_its_stream_contributes_nothing() {
    let mut rng = Rng(31);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 100, 80))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let [(first, _), (second, _)] = <[_; 2]>::try_from(streams).unwrap();
    // Resident, and spilled through a small table.
    for groups in [100_000, 7] {
        let c = config(grouped_schema(), 4, groups, 16);
        let inputs = vec![Vec::new(), first.clone(), Vec::new(), second.clone()];
        let (out, _) = run(c, inputs, 3, 500, NEVER).unwrap();
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
    }
}

/// Keys packed to the plan's widths spill, merge and come out as canonical ones do: integers of
/// both signs and NULLs in one byte, then two. A value past its width has no frame, and a frame
/// packed by other proofs fails the job.
#[test]
fn narrow_keys_match_the_oracle_across_spills() {
    let snapshots = |rng: &mut Rng, distinct| -> Vec<_> {
        (0..4)
            .map(|_| snapshot(rng, Keys::Numeric, 150, distinct))
            .collect()
    };
    for (width, distinct) in [(1, 120), (2, 3000)] {
        let mut rng = Rng(width.into());
        let streams: Vec<_> = (0..3)
            .map(|_| stream_of(&narrow_schema(width), snapshots(&mut rng, distinct)))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        for (seed, &(groups, io, chunk)) in [(100_000, 64, 7), (3, 1, 64), (50, 16, 40)]
            .iter()
            .enumerate()
        {
            let c = config(narrow_schema(width), 3, groups, io);
            let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 1, chunk);
            let (got, passed, _) = read_output(&narrow_schema(width), &out);
            assert_same(&got, &expect, &format!("width {width} groups {groups}"));
            assert_eq!(passed, expect_passed);
            assert_eq!(groups < expect.len(), stats.writes > 0, "{stats:?}");
        }
    }
    let wide = snapshots(&mut Rng(9), 300);
    assert!(wide
        .iter()
        .any(|s| frames_of(&narrow_schema(1), s).is_err()));
    let (wide, _) = stream_of(&Keys::Numeric.schema(), wide);
    let c = config(narrow_schema(1), 1, 100_000, 64);
    let schema = DecodeError::Schema;
    assert_eq!(
        run(c, vec![wide], 1, 100, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: schema
        })
    );
}

/// [`grouped_schema`], its integer column proven never NULL: COUNT(*), SUM(int) and MAX(int)
/// count alike, so the table holds one count for the three.
fn shared_count_schema() -> Schema {
    let specs: Vec<AggSpec> = KINDS
        .map(|(kind, column, agg)| AggSpec { kind, column, agg })
        .to_vec();
    let proofs = schema::Proofs {
        counts_rows: KINDS.map(|(_, column, _)| column != 2).to_vec(),
        ..schema::Proofs::none(2, &specs)
    };
    let shared = grouped_schema().with_proofs(proofs).unwrap();
    let narrowest = |s: &Schema| s.state_bytes(Widths::Narrowest);
    assert_eq!(narrowest(&shared) + 2, narrowest(&grouped_schema()));
    shared
}

/// `snap` with integer values of the first `widths` of four ranges, a byte's to near `i64`'s,
/// and both signs: all four make sums that need `i128`.
fn wide_values(rng: &mut Rng, mut snap: PartialSnapshot, widths: usize) -> PartialSnapshot {
    for group in &mut snap.groups {
        let count = group.stats[0].count;
        let magnitude = match rng.below(widths) {
            0 => rng.below(100) as i64,
            1 => rng.below(1 << 20) as i64,
            2 => rng.below(1 << 40) as i64,
            _ => i64::MAX - rng.below(1000) as i64,
        };
        let v = if rng.below(2) == 0 {
            magnitude
        } else {
            -magnitude
        };
        for (stat, (_, _, agg)) in group.stats.iter_mut().zip(KINDS) {
            if matches!(agg, Agg::SumInt | Agg::MaxInt) {
                *stat = int_stat(count, v);
            }
        }
    }
    snap
}

/// Integer states that start at a byte widen as values of every width and sign arrive, a few
/// keys taking most rows, NULLs among them: through grants, through refusals that spill and
/// refit the emptied table, and within the floor's own room, under packed and canonical keys.
/// A table that grew and then spilled refits within the bytes it holds. Spilled groups of one width
/// merge with those of another. The output is the oracle's however the host answers.
#[test]
fn widening_columns_match_the_oracle_through_grants_and_refusals() {
    for keys in [Keys::Numeric, Keys::Strings] {
        let schemas = match keys {
            Keys::Numeric => vec![grouped_schema(), shared_count_schema()],
            Keys::Strings => vec![keys.schema()],
        };
        widening_matches_the_oracle(keys, &schemas);
    }
}

/// The widening test over groups of `keys`, planned with each of `schemas`.
fn widening_matches_the_oracle(keys: Keys, schemas: &[Schema]) {
    let mut rng = Rng(21);
    let streams: Vec<_> = (0..2)
        .map(|_| {
            // Every other frame's groups come from five keys. The first half's values fit a
            // byte, so a table can grow and spill before a column widens: emptied, it refits.
            let snaps = (0..8).map(|f| {
                let distinct = if f % 2 == 0 { 5 } else { 2000 };
                let snap = snapshot(&mut rng, keys, 150, distinct);
                wide_values(&mut rng, snap, if f < 4 { 1 } else { 4 })
            });
            stream_of(&keys.schema(), snaps.collect())
        })
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    for schema in schemas {
        for (groups, io) in [(100_000, 64), (40, 16)] {
            // 20,000 bytes let a table grow, then refuse it, spilling it before it widens.
            for pool in [isize::MAX, 20_000, 2_000, 0] {
                let c = config(schema.clone(), 2, groups, io);
                let (out, stats) = run_granting(c, bytes.clone(), 3, 500, pool);
                let (got, passed, _) = read_output(&keys.schema(), &out);
                let case = format!("{keys:?}, {groups} groups, a pool of {pool}: {stats:?}");
                assert_same(&got, &expect, &case);
                assert_eq!(passed, expect_passed, "{case}");
                assert!(stats.widenings > 0, "{case}");
                assert_eq!(
                    stats.writes > 0,
                    groups < expect.len() || pool < isize::MAX,
                    "{case}"
                );
                // Tables of 40 groups spill segments at many widths, which their partitions'
                // rebuilds read back.
                assert!(groups > 40 || stats.rebuilt > 1, "{case}");
            }
        }
    }
}

#[test]
fn keys_of_one_hash_split_on_their_second_hash_and_match_the_oracle() {
    // Every key carries one hash: the table probes one chain, and the first eight levels of a
    // partition's digits, which come from the carried hash, part nothing until each key's second
    // hash does. String keys include ones of 3,000 bytes.
    for (seed, keys) in [Keys::Numeric, Keys::Strings].into_iter().enumerate() {
        let mut rng = Rng(70 + seed as u64);
        let snaps = (0..3).map(|_| snapshot(&mut rng, keys, 150, 400)).collect();
        let (bytes, payloads) = stream_hashed(&keys.schema(), snaps, ONE_HASH);
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        for (groups, io) in [(8, 1), (40, 64)] {
            let c = config(keys.schema(), 1, groups, io);
            let (out, stats) = run(c, vec![bytes.clone()], seed as u64 + 1, 5_000, NEVER).unwrap();
            let (got, passed, _) = read_output(&keys.schema(), &out);
            let case = format!("{keys:?}, {groups} groups: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert!(stats.split >= 8, "{case}");
        }
    }
}

/// A group whose parts each fit a column's narrowest width, but whose sum does not: its count of
/// 200 in each of eight partials. Spills part it between runs, so a rebuild meets its parts in a
/// table at its full size, which cannot widen there. The spill that makes room leaves the column
/// wide, so the parts merge once they meet again, and the partition splits once at most.
#[test]
fn a_group_whose_parts_sum_past_their_width_is_rebuilt() {
    let mut rng = Rng(81);
    let heavy = Keys::Numeric.key(&mut Rng(5), 5);
    let snaps = (0..8)
        .map(|_| {
            let mut snap = snapshot(&mut rng, Keys::Numeric, 300, 3_000);
            let stats = KINDS
                .iter()
                .map(|&(_, _, agg)| match agg {
                    Agg::Count | Agg::SumInt | Agg::MinInt | Agg::MaxInt => int_stat(200, 7),
                    _ => float_stat(200, 7.0),
                })
                .collect();
            snap.groups.retain(|g| g.key != heavy);
            snap.groups.push(PartialGroup {
                key: heavy.clone(),
                stats,
            });
            snap
        })
        .collect();
    let (bytes, payloads) = stream_of(&grouped_schema(), snaps);
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    for groups in [8, 40] {
        let c = config(grouped_schema(), 1, groups, 64);
        let (out, stats) = run(c, vec![bytes.clone()], 3, 5_000, NEVER).unwrap();
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{groups} groups: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        assert!(stats.widenings > 0 && stats.spills > 8, "{case}");
    }
}

/// Random runs: of plain groups or a distinct count's pairs, light groups beside a heavy one,
/// through tables of a few groups or of all, with blocks kept, growths granted and groups cut at
/// random, by a host that answers late and out of turn ([`host_run`]). Each outputs the oracle's
/// groups; one that does not runs alone by its number.
#[test]
fn random_runs_output_the_oracles_groups() {
    const RUNS: u64 = 200;
    let (mut split, mut refused, mut widened) = (0, 0, 0);
    for nth in 0..RUNS {
        let mut rng = Rng((nth + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let pick = |rng: &mut Rng, of: &[usize]| of[rng.below(of.len())];
        let keys = [Keys::Numeric, Keys::Strings][rng.below(2)];
        let shape = [
            None,
            None,
            Some(Distinct::Exact(Pairs::Numeric)),
            Some(Distinct::Exact(Pairs::Strings)),
            Some(Distinct::Alone(Pairs::Numeric)),
            Some(Distinct::Alone(Pairs::Ungrouped)),
            Some(Distinct::WithSketch),
        ][rng.below(7)];
        let schema = shape.map_or(keys.schema(), Distinct::schema);
        let (light, heavy) = (
            pick(&mut rng, &[0, 5, 60, 400]),
            pick(&mut rng, &[1, 50, 500]),
        );
        let mut rows = pairs_of(0, 0..heavy);
        rows.extend((1..=light).flat_map(|a| pairs_of(a, 0..1 + a % 4)));
        rows.extend_from_within(..rows.len() / 2);
        if rng.below(3) > 0 {
            for i in (1..rows.len()).rev() {
                rows.swap(i, rng.below(i + 1));
            }
        }
        let inputs = 1 + rng.below(4);
        let mut snaps = vec![Vec::new(); inputs];
        for rows in rows.chunks(pick(&mut rng, &[40, 700])) {
            let snap = match shape {
                None => snapshot(&mut rng, keys, rows.len(), light + heavy),
                Some(shape) => {
                    let mut snap = shape.partial(rows);
                    // Counts that outgrow their column as they add up.
                    if matches!(shape, Distinct::Exact(_)) && rng.below(2) == 0 {
                        let pairs = snap.groups.iter_mut();
                        pairs.for_each(|pair| pair.stats[1] = int_stat(200, 1));
                    }
                    snap
                }
            };
            snaps[rng.below(inputs)].push(snap);
        }
        let hash = HASHES[usize::from(rng.below(6) == 0)].1;
        let streams = snaps.into_iter().map(|s| stream_hashed(&schema, s, hash));
        let (bytes, payloads): (Vec<_>, Vec<_>) = streams.unzip();
        let payloads = payloads.concat();
        let (all, expect_passed) = match shape {
            None => oracle(&grouped_aggs(), &payloads),
            Some(shape) => shape.expect(&payloads),
        };
        let groups = pick(&mut rng, &[3, 8, 20, 64, 1_000]);
        let io = pick(&mut rng, &[1, 7, 64, 4_000]);
        let mut c = config(schema.clone(), inputs, groups, io);
        c.start_groups = 1 + rng.below(groups);
        c.block_memory = pick(&mut rng, &[0, 2, 20, 300]) * c.io_bytes;
        let ranked_by = shape.map_or(Some(keys), Distinct::groups);
        c.limit.fetch = Some(rng.below(50) as u64);
        match rng.below(4) {
            0 if shape.is_none() => c.limit.cut = Cut::Any,
            1 if ranked_by.is_some() => (c.limit.cut, c.limit.ties) = (Cut::Rank(0), vec![0]),
            _ => c.limit.fetch = None,
        }
        let limit = c.limit.clone();
        let pool = [isize::MAX, 0, rng.below(60_000) as isize][rng.below(3)];
        let (out, stats) = run_granting(c, bytes, rng.next(), 5_000, pool);
        let (got, passed) = match shape {
            None => (read_output(&schema, &out).0, read_output(&schema, &out).1),
            Some(shape) => shape.output(&out),
        };
        let case = format!("run {nth}, {shape:?} of {groups} groups, {limit:?}: {stats:?}");
        match (limit.cut, ranked_by) {
            (Cut::Any, _) => {
                let kept = all.len().min(limit.fetch.unwrap() as usize);
                assert_eq!(got.len(), kept, "{case}");
                assert!(got.iter().all(|(k, v)| all.get(k) == Some(v)), "{case}");
            }
            (Cut::Rank(_), Some(keys)) => assert_top(keys, &got, &all, &limit, &case),
            _ => assert_same(&got, &all, &case),
        }
        assert_eq!(passed, expect_passed, "{case}");
        split += u64::from(stats.split > 0);
        refused += u64::from(stats.late.refused > 0);
        widened += u64::from(stats.late.widened > 0);
    }
    let least = split.min(refused).min(widened);
    assert!(
        least > 10,
        "{split} split, {refused} refused late, {widened} widened late"
    );
}
