//! The bytes a reducer holds, and its growths.

use crate::alloc::{allocs, live_bytes, peak_bytes, reset_peak};
use crate::host::{
    config, host_run, on_host_thread, run, run_granting, Grants, Host, Stats, AS_ASKED, FEW,
    INTACT, NEVER, WATCHDOG,
};
use crate::inputs::{
    float_stat, grouped_aggs, grouped_schema, input, int_stat, pairs_of, sketch_snapshot, snapshot,
    stream_of, Approx, Distinct, Keys, Pairs, Rng, KINDS,
};
use crate::oracle::{assert_same, distinct_oracle, oracle, read_output};
use crate::partials::{canonical_hash, PartialGroup, PartialSnapshot};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema::{AggKind, AggSpec, KeyKind, Schema};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_aggregate::table::Batch;
use wcol_aggregate::{
    frame, schema, step, Action, Config, ConfigError, Cut, Event, Invalid, Limit, Reducer, Widths,
};
use wcol_data::wcs::{encode_frame, FRAME_END};

#[test]
fn a_reducer_opens_below_bytes_for_and_a_full_one_holds_all_of_it() {
    let schemas = [Keys::Numeric.schema(), Keys::Strings.schema()];
    let pairs = [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings].map(Pairs::schema);
    let approx = [Approx::A2, Approx::A3, Approx::A4, Approx::Pairs].map(Approx::schema);
    for schema in schemas.into_iter().chain(pairs).chain(approx) {
        // A rank names a count, where there is one.
        let count = schema.output().aggs().iter().position(|&g| g == Agg::Count);
        let cases = [(0, 1, 1, None), (3, 100, 64, None), (8, 5_000, 7, Some(50))];
        for (inputs, groups, io, fetch) in cases {
            let mut c = config(schema.clone(), inputs, groups, io);
            c.limit = Limit {
                skip: 9,
                fetch,
                cut: count
                    .filter(|_| schema.grouped())
                    .map_or(Cut::None, Cut::Rank),
                ties: Vec::new(),
                having: None,
            };
            let opened = |c: Config| {
                let before = live_bytes();
                let r = Reducer::new(c).unwrap();
                let opened = live_bytes() - before;
                drop(r);
                opened
            };
            // Opened at full size, a reducer holds all of its floor but what it allocates to spill
            // and its columns' room to widen: its floor holds them at their widest.
            // `bytes_for` adds the old column a widening holds beside its new one, when a column
            // may widen. One that grows opens with less.
            let full = Config {
                start_groups: groups,
                ..c.clone()
            };
            let (widest, narrowest) = (
                schema.state_bytes(Widths::Widest) as isize,
                schema.state_bytes(Widths::Narrowest) as isize,
            );
            let floor = Reducer::floor_bytes(&full).unwrap() as isize;
            let room = groups as isize * (widest - narrowest);
            let spill = Reducer::spill_bytes(&full).unwrap() as isize;
            assert_eq!(opened(full.clone()) + room, floor - spill);
            let most = Reducer::bytes_for(&full).unwrap() as isize;
            match room {
                0 => assert_eq!(most, floor),
                _ => assert!(most > floor, "{most} of {floor}"),
            }
            let small = opened(c);
            assert!(small < most - spill || groups == 1, "{small} of {most}");
        }
    }
}

#[test]
fn growing_holds_one_old_buffer_beside_a_full_size_that_bytes_for_counts() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let c = config(grouped_schema(), 1, 50, 16);
    let full = Config {
        start_groups: 50,
        ..c.clone()
    };
    let (most, full_most) = (Reducer::bytes_for(&c), Reducer::bytes_for(&full));
    let (most, full_most) = (most.unwrap() as isize, full_most.unwrap() as isize);
    let (_, grown) = run(c, vec![bytes.clone()], 1, 1_000, NEVER).unwrap();
    let (_, opened_full) = run(full, vec![bytes], 1, 1_000, NEVER).unwrap();
    assert!(grown.writes > 0, "expected a spill: {grown:?}");
    // Opened at full size, a reducer that spilled holds as it rebuilds its table, at the widths
    // its columns reached, the spill block and the read buffer: within `bytes_for`, which also
    // counts the old column a widening holds beside its new one. Grown, it holds old buffers beside new ones on the way, within what its
    // `bytes_for` adds for that ([`a_growth_keeps_its_extra_bytes_and_frees_its_temporary_ones_when_its_step_returns`]).
    assert!(
        opened_full.peak <= full_most,
        "{opened_full:?}, {full_most}"
    );
    assert!(grown.peak <= most, "{grown:?}, {most}");
}

#[test]
fn growing_one_word_rows_frees_the_old_index_before_the_new_one() {
    // Opened at groups that do not fill its index, a table with a row of one word has no larger
    // buffer. Held beside its new one it would pass what the growth was granted, which counts
    // rows, keys, hashes and the order as old buffers, and not the index.
    let count = AggSpec {
        kind: AggKind::CountStar,
        column: u32::MAX,
        agg: Agg::Count,
    };
    let schema = Schema::new(&[KeyKind::Int], vec![count]).unwrap();
    let packing = schema.packing();
    let (mut stream, mut frame) = (Vec::new(), vec![0; 2 * MAX_FRAME]);
    let mut key = vec![0; schema.max_key_bytes()];
    for first in (0..400).step_by(100) {
        let (mut key_offsets, mut keys) = (vec![0], Vec::new());
        let mut hashes = Vec::new();
        for v in first..first + 100 {
            let n = schema::put_key(&schema, &[schema::Part::Int(v)], &mut key).unwrap();
            let at = keys.len();
            keys.resize(at + packing.stored_len(&CANONICAL, &key[..n]), 0);
            packing.store(&CANONICAL, &key[..n], &mut keys[at..]);
            key_offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&schema, &key[..n]));
        }
        let batch = Batch {
            key_offsets: &key_offsets,
            keys: &keys,
            hashes: &hashes,
            rows: &[1; 100],
            sketches: &[],
        };
        let n = frame::encode(&mut frame, &schema, frame::Label::NONE, 0, batch);
        stream.extend_from_slice(&frame[..n]);
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    stream.extend_from_slice(&frame[..n]);
    let c = Config {
        start_groups: 65,
        ..config(schema, 1, 129, 16)
    };
    grow_alone(c, stream, 1);
}

#[test]
fn growths_go_ahead_as_the_pool_grants_and_a_refusal_spills_instead() {
    let mut rng = Rng(11);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 4, 150, 120))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(grouped_schema(), 3, 100_000, 16);
    // `run_granting` checks every step against the floor and what was granted.
    let run = |pool: isize| {
        let (out, stats) = run_granting(c.clone(), bytes.clone(), 3, 1_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("a pool of {pool}"));
        assert_eq!(passed, expect_passed, "a pool of {pool}");
        stats
    };
    let all = run(isize::MAX);
    let (some, none) = (run(all.granted / 2), run(0));
    assert!(all.grows > 0 && all.refused == 0, "{all:?}");
    assert!(some.grows > 0 && some.refused > 0, "{some:?}");
    assert!(none.grows == 0 && none.refused > 0, "{none:?}");
    // Where a growth was refused, the reducer spilled instead.
    assert_eq!(all.writes, 0, "{all:?}");
    assert!(
        some.writes > 0 && none.writes >= some.writes,
        "{some:?} {none:?}"
    );
}

#[test]
fn a_growth_keeps_its_extra_bytes_and_frees_its_temporary_ones_when_its_step_returns() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let c = config(grouped_schema(), 1, 500, 16);
    let held_old = grow_alone(c, bytes, 6);
    assert!(held_old > 0, "no growth held an old buffer");
}

/// Feed `bytes` to a reducer of `c`, whose table grows `most` times before it does anything
/// else. After each growth it holds no more than its floor and what it was granted to keep, and
/// within the growth's step no more past that than its temporary bytes. How many held an old
/// buffer.
fn grow_alone(c: Config, bytes: Vec<u8>, most: usize) -> usize {
    // Its floor but the spill block and the read buffer, which nothing here allocates: what it opened
    // with, and its columns' room to widen in its opening table.
    let floor = (Reducer::floor_bytes(&c).unwrap() - 2 * c.io_bytes) as isize;
    let before = live_bytes();
    let mut r = Reducer::new(c).unwrap();
    let mut held = live_bytes() - before;
    let mut host = Host {
        fed: vec![0],
        ended: vec![false],
        inputs: vec![bytes],
        rng: Rng(1),
        max_chunk: 1_000,
        cut: false,
        carries: 0,
    };
    let (mut event, mut granted, mut extras) = (Event::Poll, None, 0);
    let (mut growths, mut held_old) = (0, 0);
    loop {
        let before = live_bytes();
        reset_peak();
        let action = step(&mut r, event);
        let (kept, peak) = (live_bytes() - before, peak_bytes() - before);
        let (extra, temporary) = granted.take().unwrap_or((0, 0));
        extras += extra;
        assert!(
            held + kept <= floor + extras,
            "kept {kept} bytes of {extra} granted, beside {held} of a floor of {floor} and {extras}"
        );
        assert!(
            held + peak <= floor + extras + temporary,
            "held {peak} bytes of {extra} + {temporary} granted, beside {held}"
        );
        // Alone, as the floor's room for wider columns would hide it.
        assert!(
            peak - kept.max(0) <= temporary,
            "held {} bytes past what it kept, of {temporary} granted",
            peak - kept
        );
        // The old buffer is held beside the new one only within the step.
        held_old += usize::from(temporary > 0 && peak > kept);
        held += kept;
        event = match action {
            _ if growths == most => break,
            Action::NeedInput => host.feed(&mut r).expect("input for the reducer"),
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => {
                granted = Some((extra_bytes as isize, temporary_bytes as isize));
                growths += 1;
                Event::Done(op)
            }
            other => panic!("the table grows before anything else: {other:?}"),
        };
    }
    held_old
}

#[test]
fn a_start_outside_one_to_groups_is_invalid() {
    let c = config(grouped_schema(), 1, 10, 0);
    for start in [0, 11] {
        let c = Config {
            start_groups: start,
            ..c.clone()
        };
        let invalid = Err(ConfigError::Invalid(Invalid::StartGroups));
        assert_eq!(Reducer::bytes_for(&c).map(drop), invalid);
    }
}

#[test]
fn a_config_below_the_longest_key_or_block_is_invalid() {
    let schema = Keys::Strings.schema();
    let fits = config(schema.clone(), 1, 4, 0);
    assert!(Reducer::bytes_for(&fits).is_ok());
    let cases = [
        (
            Config {
                key_bytes: fits.key_bytes.min(schema.max_key_bytes()) - 1,
                ..fits.clone()
            },
            Invalid::KeyBytes,
        ),
        (
            Config {
                io_bytes: fits.io_bytes - 1,
                ..fits.clone()
            },
            Invalid::IoBytes,
        ),
    ];
    let sketched = config(Approx::A4.schema(), 1, 4, 0);
    let below = Config {
        sketch_bytes: 2 * sketched.schema.max_sketch_bytes() - 1,
        ..sketched
    };
    for (c, why) in cases.into_iter().chain([(below, Invalid::SketchBytes)]) {
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
        let before = allocs();
        assert!(matches!(Reducer::new(c), Err(ConfigError::Invalid(_))));
        assert_eq!(allocs(), before);
    }
}

#[test]
fn an_oversized_config_fails_before_allocating() {
    let oversized = [
        config(grouped_schema(), 1, 1, usize::MAX / 2),
        config(grouped_schema(), usize::MAX / 4, 1, 1),
        // Each part fits; together, the table of the most groups, the spill block and the read
        // buffer pass `isize::MAX`.
        config(
            grouped_schema(),
            1,
            u32::MAX as usize - 1,
            usize::MAX / 4 - (1 << 30),
        ),
    ];
    for c in oversized {
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::TooLarge));
        let before = allocs();
        assert!(matches!(Reducer::new(c), Err(ConfigError::TooLarge)));
        assert_eq!(allocs(), before);
    }
}

/// A rebuild whose partition outgrows the config's table grows the table into the blocks'
/// budget, what the blocks kept in memory leave of it, rather than split the partition; with no
/// budget, or a host that refuses the growth, it splits. Every step holds within `bytes_for`,
/// the floor and what was granted ([`host_run`]'s check), the table's growth past the config's
/// size included.
#[test]
fn a_rebuild_grows_its_table_into_the_blocks_budget_before_it_splits() {
    let mut rng = Rng(31);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 400, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    // Some 2,400 groups, about 150 a partition, in a table of 64.
    let at = |blocks: usize| {
        let mut c = config(grouped_schema(), 2, 64, 1);
        c.block_memory = blocks * c.io_bytes;
        c
    };
    let checked = |(out, stats): (Vec<u8>, Stats), case: &str| {
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{case}: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        assert!(stats.spills > 0, "{case}");
        (stats, case)
    };
    let (none, case) = checked(
        run(at(0), bytes.clone(), 1, 5_000, NEVER).unwrap(),
        "no blocks",
    );
    assert!(none.split > 0, "{case}");
    // Room for a partition's groups in the rebuild's table, not for every group in the
    // receiving one, which grows into half of what it and the blocks share.
    let room = run(at(1536), bytes.clone(), 1, 5_000, NEVER).unwrap();
    let (room, case) = checked(room, "room for a partition");
    assert_eq!(room.split, 0, "{case}");
    // Every group spills, and some one of the sixteen partitions holds more than 64 of them:
    // rebuilt without a split, its table grew past the config's size.
    assert!(expect.len() > 16 * 64, "{case}");
    // The host grants nothing past the floor: the table neither grows nor keeps a block.
    let refused = run_granting(at(1 << 16), bytes, 1, 5_000, 0);
    let (refused, case) = checked(refused, "every growth refused");
    assert!(refused.split > 0 && refused.refused > 0, "{case}");
}

/// Before its first spill, a receiving table grows past the config's size into half of what it
/// and the blocks share, so groups that fit there never spill. Groups that do not fit spill once
/// from there, and that spill gives the blocks what the table held past the config's size: the
/// table spills at the config's size after it, and with room for those blocks, as here, nothing
/// reaches the host. So it goes for packed keys, for string keys and for sketches, whose arenas
/// start at their least and grow past the config's size too. Every step holds within
/// `bytes_for` and what was granted ([`host_run`]'s check).
#[test]
fn a_receiving_table_grows_into_the_blocks_budget_until_its_first_spill() {
    let mut rng = Rng(37);
    let keyed = |rng: &mut Rng, keys: Keys| {
        let streams = (0..2).map(|_| input(rng, keys, 3, 400, 1_000_000));
        let streams: Vec<_> = streams.collect();
        (keys.schema(), grouped_aggs().to_vec(), streams)
    };
    let sketched = |rng: &mut Rng| {
        let (shape, mut streams) = (Approx::A3, Vec::new());
        for _ in 0..2 {
            let snaps = (0..3).map(|_| sketch_snapshot(rng, shape, 400, 1_000_000));
            streams.push(stream_of(&shape.schema(), snaps.collect()));
        }
        (shape.schema(), shape.aggs(), streams)
    };
    // Some 2,400 groups in a table of 64.
    let inputs = [
        keyed(&mut rng, Keys::Numeric),
        keyed(&mut rng, Keys::Strings),
        sketched(&mut rng),
    ];
    for (schema, aggs, streams) in inputs {
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&aggs, &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let checked = |block_memory: usize| {
            let c = Config {
                key_bytes: schema.max_key_bytes(),
                sketch_bytes: Config::min_sketch_bytes(&schema),
                block_memory,
                ..config(schema.clone(), 2, 64, 1 << 10)
            };
            let (out, stats) = run(c, bytes.clone(), 1, 5_000, NEVER).unwrap();
            let (got, passed, _) = read_output(&schema, &out);
            let case = format!("{aggs:?}, {block_memory} bytes of blocks: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            (stats, case)
        };
        let (none, case) = checked(0);
        assert!(none.spills > 0 && none.writes > 0, "{case}");
        let (all, case) = checked(1 << 30);
        assert_eq!(all.spills, 0, "{case}");
        // Half again the bytes of the table that holds every group: the blocks hold every spill
        // but the receiving table, which grows into half of what it and they share, does not
        // hold every group. Before its first spill it holds more than a quarter of that table's
        // bytes, where at the config's size it would hold 64 of the 2,400 groups.
        let (some, case) = checked(all.table.live as usize * 3 / 2);
        assert!(some.spills > 0 && some.spills < none.spills, "{case}");
        assert!(
            some.writes + some.reads == 0 && some.in_memory > 0,
            "{case}"
        );
        assert!(4 * some.table.live > all.table.live, "{case}, all: {all:?}");
    }
}

/// A receiving table that grew past the config's size opens again within it once its first spill
/// is sealed: its old buffers go before its new ones are made, so that step never holds more than
/// it began with.
#[test]
fn a_table_that_opens_again_holds_no_more_than_it_gave_up() {
    let mut rng = Rng(41);
    for keys in [Keys::Numeric, Keys::Strings] {
        let schema = keys.schema();
        // Frames of fewer groups than the table opens again for, lent one at a time: the step that
        // opens it ends before it spills again, which would keep blocks in memory.
        let (bytes, _) = input(&mut rng, keys, 200, 10, 1_000_000);
        let c = Config {
            key_bytes: schema.max_key_bytes(),
            block_memory: 1 << 17,
            ..config(schema, 1, 64, 1 << 10)
        };
        let mut r = Reducer::new(c).unwrap();
        let mut host = Host {
            fed: vec![0],
            ended: vec![false],
            inputs: vec![bytes],
            rng: Rng(1),
            max_chunk: 1,
            cut: false,
            carries: 0,
        };
        let (mut event, mut written, mut granted) = (Event::Poll, 0, 0);
        let sealed = loop {
            event = match step(&mut r, event) {
                Action::NeedInput => host.feed(&mut r).expect("input for the reducer"),
                // Well past the config's size, whatever it asks for is refused: the table's growth,
                // so it spills, and room to keep the blocks, so the host has them all.
                Action::Grow { op, .. } if granted > 1 << 15 => Event::Refused(op),
                Action::Grow {
                    op, extra_bytes, ..
                } => {
                    granted += extra_bytes;
                    Event::Done(op)
                }
                Action::Write { op, .. } => {
                    written += 1;
                    Event::Done(op)
                }
                Action::Seal { op, .. } => break Event::Done(op),
                other => panic!("a first spill comes before anything else: {other:?}"),
            }
        };
        assert!(written > 1, "{keys:?}: a spill of {written} blocks");
        let before = live_bytes();
        reset_peak();
        step(&mut r, sealed);
        let (after, peak) = (live_bytes() - before, peak_bytes() - before);
        assert!(after < 0, "{keys:?}: gave up nothing, {after}");
        assert_eq!(peak, 0, "{keys:?}: held more on the way to {after}");
    }
}

/// Every growth refused alone, the rest granted: a reducer asks as it receives, spills, rebuilds
/// and folds pairs, for its table, a wider column and its blocks, and whichever the host
/// refuses, it outputs the oracle's groups. A count of 200 in each of the later partials fits a
/// byte until a rebuild adds two of them up, so a column widens there too.
#[test]
fn any_one_growth_refused_changes_no_group() {
    let whole = Limit::default();
    let any = Limit {
        fetch: Some(1 << 20),
        cut: Cut::Any,
        ..whole.clone()
    };
    let (alone, pairs) = (Some(Pairs::Ungrouped), Some(Pairs::Numeric));
    // What is grouped, and cut; the groups a table holds, and the spill blocks kept in memory.
    let cases = [
        (None, &whole, 40, 400),
        (None, &any, 40, 200),
        (None, &any, 8, 15),
        (alone, &whole, 8, 20),
        (pairs, &whole, 8, 200),
        (pairs, &whole, 4, 30),
        (pairs, &whole, 100_000, 0),
    ];
    for (i, (pairs, limit, groups, blocks)) in cases.into_iter().enumerate() {
        let mut rng = Rng(83 + i as u64);
        let schema = pairs.map_or(grouped_schema(), Pairs::schema);
        let snaps = (0..8).map(|partial| match pairs {
            None => heavy_snapshot(&mut rng, partial),
            Some(pairs) => {
                // Each partial shares half its values with the next.
                let values = 40 * partial..40 * partial + 80;
                let of_three: Vec<_> = (0..3).flat_map(|a| pairs_of(a, values.clone())).collect();
                let mut snap = Distinct::Exact(pairs).partial(&of_three);
                let later = snap.groups.iter_mut().filter(|_| partial >= 4);
                later.for_each(|pair| pair.stats[1] = int_stat(200, 1));
                snap
            }
        });
        let (stream, payloads) = stream_of(&schema, snaps.collect());
        let expect = match pairs {
            None => oracle(&grouped_aggs(), &payloads).0,
            Some(_) => distinct_oracle(&payloads).0,
        };
        let mut c = config(schema.clone(), 1, groups, 64);
        (c.block_memory, c.limit) = (blocks * c.io_bytes, limit.clone());
        let run = |nth: usize| {
            let (c, inputs) = (c.clone(), vec![stream.clone()]);
            // Another seed a run: other stale answers, and other cuts of the input.
            let seed = nth as u64;
            let (store, grants) = ((NEVER, INTACT, AS_ASKED), Grants::AllBut(nth));
            let ran = on_host_thread(WATCHDOG, move |steps| {
                host_run(steps, (c, FEW), inputs, seed, 2_000, store, grants)
            });
            let (out, stats) = ran.unwrap();
            let case = format!("case {i}, growth {nth} refused: {stats:?}");
            assert_same(&read_output(&schema, &out).0, &expect, &case);
            stats
        };
        let all = run(usize::MAX);
        let refused: usize = (0..all.grows).map(|nth| run(nth).late.refused).sum();
        let case = format!("case {i}, {refused} refused late: {all:?}");
        assert!(refused > 0 && all.late.widened > 0, "{case}");
        assert!(all.grows > all.late.granted, "{case}");
        assert_eq!(all.spills > 0, groups < 100_000, "{case}");
    }
}

/// The `nth` partial of groups each its own, but for one of 200 rows in each from the fifth on,
/// every other of them short, so that a filling of the table may hold two.
fn heavy_snapshot(rng: &mut Rng, nth: usize) -> PartialSnapshot {
    let mut snap = snapshot(rng, Keys::Numeric, 150, 1 << 30);
    if nth >= 4 {
        let stats = KINDS.iter().map(|&(_, _, agg)| match agg {
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => float_stat(200, 7.0),
            _ => int_stat(200, 7),
        });
        let (key, stats) = (Keys::Numeric.key(&mut Rng(5), 5), stats.collect());
        snap.groups.retain(|g| g.key != key);
        snap.groups
            .truncate(if nth.is_multiple_of(2) { 3 } else { 150 });
        snap.groups.push(PartialGroup { key, stats });
    }
    snap
}
