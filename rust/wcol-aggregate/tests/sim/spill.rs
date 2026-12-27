//! Spills: how partitions split, and what a rebuild reads.

use crate::host::{config, run, run_granting, NEVER};
use crate::inputs::{
    grouped_aggs, grouped_schema, input, pairs_of, snapshot, stream_hashed, stream_of, Distinct,
    Keys, Pairs, Rng, ONE_HASH,
};
use crate::oracle::{assert_same, oracle, read_output};
use crate::partials::PartialSnapshot;
use wcol_aggregate::frame;
use wcol_aggregate::stream::MAX_PAYLOAD;

#[test]
fn a_partition_the_table_cannot_hold_splits_until_its_parts_fit() {
    // Nearly every key is new: thousands of groups, a sixteenth of them a partition, through a
    // table of 8 groups. Each partition splits, and its parts split again.
    let mut rng = Rng(5);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 10, 400, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(grouped_schema(), 2, 8, 64);
    let (out, stats) = run(c, bytes, 1, 100_000, NEVER).unwrap();
    let (got, passed, _) = read_output(&grouped_schema(), &out);
    assert_same(&got, &expect, "split partitions");
    assert_eq!(passed, expect_passed);
    assert!(stats.split > 16 && stats.rebuilt > 16, "{stats:?}");
}

/// The groups resident when the streams end spill too, once a spill made partitions: every
/// partition is then rebuilt from its segments alone. A reducer opened at full size asks for no
/// growth, and a pool of none changes nothing.
#[test]
fn the_last_resident_groups_spill_once_more_and_every_partition_is_rebuilt() {
    // Nearly every key is new, so a table of 100 groups spills a few times and holds some
    // groups when the streams end.
    let mut rng = Rng(9);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 150, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let mut c = config(grouped_schema(), 2, 100, 64);
    c.start_groups = c.groups;
    let run = |pool: isize| {
        let (out, stats) = run_granting(c.clone(), bytes.clone(), 4, 100_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("a pool of {pool}"));
        assert_eq!(passed, expect_passed, "a pool of {pool}");
        stats
    };
    let (all, none) = (run(isize::MAX), run(0));
    assert_eq!(all, none);
    assert!(all.grows == 0 && all.refused == 0, "{all:?}");
    assert_eq!(all.spills, all.at_size + 1, "{all:?}");
    assert!(
        all.split == 0 && all.spilled_groups >= expect.len() as u64,
        "{all:?}"
    );
    assert!(all.rebuilt >= 16 && all.segments >= all.rebuilt, "{all:?}");
}

/// Thousands of spills through a table of two groups, the host granting a few blocks and
/// refusing the rest: what the reducer knows of its spills is a descriptor a partition, so every
/// step holds within its floor and what was granted however many it spills ([`host_run`]'s
/// check). Partitions split level after level: plain groups, and one group's distinct values
/// among light groups, every key carrying one hash, so that the heavy group's pairs split by
/// their own hash past the levels that hash parts nothing.
#[test]
fn thousands_of_spills_hold_within_the_floor_and_what_was_granted() {
    let mut rng = Rng(23);
    for frames in [3, 12] {
        let streams: Vec<_> = (0..2)
            .map(|_| input(&mut rng, Keys::Numeric, frames, 400, 1_000_000))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let mut c = config(grouped_schema(), 2, 2, 1);
        c.block_memory = 4 * c.io_bytes;
        let pool = 3 * c.io_bytes as isize;
        let (out, stats) = run_granting(c, bytes, frames as u64, 100_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{frames} frames: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        let at_least = 1_000 * frames as u64 / 3;
        assert!(stats.spills >= at_least && stats.split > 16, "{case}");
        assert!(stats.in_memory > 0 && stats.writes > 0, "{case}");
    }
    let shape = Distinct::Exact(Pairs::Numeric);
    let light = (1..400).flat_map(|a| pairs_of(a, 0..4));
    let pairs: Vec<_> = pairs_of(0, 0..3_000).into_iter().chain(light).collect();
    let (bytes, payloads) = stream_hashed(&shape.schema(), vec![shape.partial(&pairs)], ONE_HASH);
    let (expect, expect_passed) = shape.expect(&payloads);
    let mut c = config(shape.schema(), 1, 2, 1);
    c.block_memory = 4 * c.io_bytes;
    let pool = 3 * c.io_bytes as isize;
    let (out, stats) = run_granting(c, vec![bytes], 5, 100_000, pool);
    let (got, passed) = shape.output(&out);
    let case = format!("one heavy group: {stats:?}");
    assert_same(&got, &expect, &case);
    assert_eq!(passed, expect_passed, "{case}");
    assert!(stats.spills >= 1_000 && stats.split > 16, "{case}");
}

/// A segment's block holds more groups than a frame: at 256 KiB, as hosts read, a block of
/// narrow states holds several frames' rows. A rebuild decodes it a frame's rows at a time, and
/// the frames it then outputs start their keys afresh.
#[test]
fn blocks_of_more_groups_than_a_frame_are_rebuilt_in_slices() {
    let mut rng = Rng(77);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 6, 30_000, 60_000))
        .collect();
    let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let rows = frame::max_rows(&grouped_schema(), MAX_PAYLOAD);
    let c = config(grouped_schema(), 2, 40_000, 256 << 10);
    let (out, stats) = run(c, bytes, 5, 50_000, NEVER).unwrap();
    let (got, passed, _) = read_output(&grouped_schema(), &out);
    assert_same(&got, &expect, &format!("{stats:?}"));
    assert_eq!(passed, expect_passed);
    let per_segment = (stats.spilled_groups / stats.segments.max(1)) as usize;
    assert!(
        per_segment > rows,
        "{per_segment} groups a segment, {rows} a frame"
    );
}

/// Blocks kept in memory and blocks on the host are one format, rebuilt alike: any share of a
/// spill's blocks kept in memory, none to all, the host granting the bytes or refusing some,
/// gives the groups the oracle has, within the bytes granted (each step's check). With room
/// for every group, the table grows to hold them and never spills.
#[test]
fn spilled_blocks_in_memory_or_on_the_host_rebuild_alike() {
    let mut rng = Rng(91);
    for keys in [Keys::Numeric, Keys::Strings] {
        let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 4, 150, 120)).collect();
        let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        for (seed, (groups, io)) in [(3, 1), (8, 64), (40, 7)].into_iter().enumerate() {
            const EVERY_GROUP: usize = 1 << 16;
            for blocks in [0usize, 2, 3, EVERY_GROUP] {
                let mut c = config(keys.schema(), 3, groups, io);
                c.block_memory = blocks.saturating_mul(c.io_bytes);
                // Every growth granted, or a pool of a few blocks that refuses most.
                let pools = [isize::MAX, 3 * c.io_bytes as isize];
                for pool in pools {
                    let seed = seed as u64 + 1;
                    let (out, stats) = run_granting(c.clone(), bytes.clone(), seed, 2_000, pool);
                    let (got, passed, _) = read_output(&keys.schema(), &out);
                    let case =
                        format!("{keys:?} {groups} groups, {blocks} blocks, {pool}: {stats:?}");
                    assert_same(&got, &expect, &case);
                    assert_eq!(passed, expect_passed, "{case}");
                    match (blocks, pool) {
                        (0, _) => assert!(stats.spills > 0 && stats.in_memory == 0, "{case}"),
                        (2, isize::MAX) => assert!(stats.in_memory > 0, "{case}"),
                        (3, isize::MAX) => assert!(
                            stats.in_memory > 0 && stats.writes > 0 && stats.reads > 0,
                            "{case}"
                        ),
                        (EVERY_GROUP, isize::MAX) => assert_eq!(stats.spills, 0, "{case}"),
                        _ => assert!(stats.spills > 0, "{case}"),
                    }
                }
            }
        }
    }
}

/// Rows whose keys hardly repeat within a filling of the table skip its lookup, each a group of
/// its own until spilled, and the rebuild combines them as the oracle does. Keys that repeat
/// within a filling are found by key, and input that turns from unique to repeating is found
/// by key again once the appended fillings end.
#[test]
fn rows_that_hardly_repeat_bypass_the_lookup_and_rebuild_alike() {
    let mut rng = Rng(97);
    for keys in [Keys::Numeric, Keys::Strings] {
        let schema = keys.schema();
        let mut snaps = |frames, rows, distinct| -> Vec<PartialSnapshot> {
            (0..frames)
                .map(|_| snapshot(&mut rng, keys, rows, distinct))
                .collect()
        };
        // Frames of 10 rows of 50 keys repeat within a 40-group table's filling.
        let unique = snaps(6, 150, 1 << 30);
        let repeating = snaps(60, 10, 50);
        let mut turning = snaps(3, 150, 1 << 30);
        let unique_rows = turning.iter().map(|s| s.groups.len()).sum::<usize>();
        turning.extend(snaps(60, 10, 50));
        let cases = [(0, unique), (1, repeating), (2, turning)];
        for (shape, input) in cases {
            let (stream, payloads) = stream_of(&schema, input);
            let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
            let rows = payloads.iter().map(|p| p.groups.len()).sum::<usize>();
            for (seed, (groups, io)) in [(8, 64), (40, 7)].into_iter().enumerate() {
                let c = config(schema.clone(), 1, groups, io);
                let (out, stats) =
                    run_granting(c, vec![stream.clone()], seed as u64 + 1, 700, isize::MAX);
                let (got, passed, _) = read_output(&schema, &out);
                let case = format!("{keys:?} shape {shape}, {groups} groups: {stats:?}");
                assert_same(&got, &expect, &case);
                assert_eq!(passed, expect_passed, "{case}");
                let appended = stats.appended as usize;
                match (shape, groups) {
                    (0, _) => assert!(appended > 0 && appended < rows, "{case}"),
                    (1, 40) => assert!(stats.spills > 0 && appended == 0, "{case}"),
                    // An 8-group filling of the repeating rows seldom repeats: they may append.
                    (2, 8) => assert!(appended > 0, "{case}"),
                    (2, _) => assert!(
                        appended > 0 && appended <= unique_rows + 8 * groups,
                        "{case}"
                    ),
                    _ => {}
                }
            }
        }
    }
}
