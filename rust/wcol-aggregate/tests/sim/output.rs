//! Output frames: their size, hashes, labels and columns.

use crate::host::{config, run, NEVER};
use crate::inputs::{
    distinct_snapshot, frame_lens, grouped_aggs, grouped_schema, input, labelled_input,
    narrow_schema, stream_of, Approx, Keys, Pairs, Rng, DISTINCT_KINDS, NO_LABEL,
};
use crate::oracle::{assert_same, assert_top, oracle, output_labels, read_output, Summary};
use crate::partials::{canonical_hash, PartialSnapshot};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema::{AggKind, AggSpec, Schema};
use wcol_aggregate::stream::{HEADER_BYTES, MAX_FRAME};
use wcol_aggregate::{frame, Config, ConfigError, Cut, Emit, Error, Invalid, Limit, Reducer};
use wcol_data::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};

/// Assert each group of `bytes`, a reducer's output frames written in `schema`, carries its
/// key's hash: the next reducer finds the group by it, and hashes nothing again.
fn assert_hashes_carried(schema: &Schema, bytes: &[u8], case: &str) {
    for (kind, len, at) in output_frames(bytes) {
        if kind != FRAME_PARTIAL {
            continue;
        }
        let payload = &bytes[at + HEADER_BYTES..][..len];
        let header = frame::open(payload, schema, frame::Origin::Outside).unwrap();
        let n = header.rows;
        let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
        let mut rows = vec![0; n * schema.row_words()];
        frame::decode_rows(
            payload,
            schema,
            &header,
            0..n,
            frame::RowsOut {
                key_offsets: &mut offsets,
                hashes: &mut hashes,
                states: &mut rows,
            },
        );
        let keys = header.keys(payload);
        for (i, &hash) in hashes.iter().enumerate() {
            let mut canonical = [0; wcol_aggregate::pack::MAX_FIXED];
            let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
            let key = schema.packing().unpack(stored, &mut canonical);
            assert_eq!(hash, canonical_hash(schema, key), "{case}: group {i}");
        }
    }
}

/// Each frame of `bytes`: its kind, payload length, and where it starts.
fn output_frames(bytes: &[u8]) -> impl Iterator<Item = (u8, usize, usize)> + '_ {
    let mut at = 0;
    core::iter::from_fn(move || {
        let header = bytes.get(at..at + HEADER_BYTES)?;
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        let frame = (header[5], len, at);
        at += HEADER_BYTES + len;
        Some(frame)
    })
}

#[test]
fn output_frames_carry_each_groups_hash_resident_or_spilled() {
    // A group sent straight from the table carries the hash it arrived with, padded or not; a
    // group folded from pairs, or kept by a rank's round over them, its own group's hash.
    let mut rng = Rng(91);
    for keys in [Keys::Numeric, Keys::Strings] {
        let (stream, _) = input(&mut rng, keys, 3, 200, 300);
        let (schema, lacked) = (
            keys.schema(),
            AggSpec {
                kind: AggKind::Sum,
                column: 9,
                agg: Agg::SumInt,
            },
        );
        let specs = [vec![lacked], schema.specs().to_vec()].concat();
        let union = Schema::new(
            schema.key_parts(),
            schema.float_keys(),
            schema.string_keys(),
            specs,
        )
        .unwrap();
        let at = (1..union.specs().len()).collect();
        let union = Emit { schema: union, at };
        for (groups, emit) in [(100_000, None), (20, None), (20, Some(union))] {
            let c = Config {
                emit: emit.clone(),
                ..config(schema.clone(), 1, groups, 64)
            };
            let written = emit.map_or(schema.clone(), |emit| emit.schema);
            let (out, _) = run(c, vec![stream.clone()], 3, 1_000, NEVER).unwrap();
            assert_hashes_carried(&written, &out, &format!("{keys:?}, {groups} groups"));
        }
    }
    let top = Limit {
        fetch: Some(10),
        cut: Cut::Rank(0),
        ..Limit::default()
    };
    for pairs in [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings] {
        let snaps =
            (0..3).map(|_| distinct_snapshot(&mut rng, pairs, DISTINCT_KINDS.len(), 150, 40, 30));
        let (stream, _) = stream_of(&pairs.schema(), snaps.collect());
        for (groups, limit) in [
            (100_000, Limit::default()),
            (40, Limit::default()),
            (40, top.clone()),
        ] {
            if matches!(limit.cut, Cut::Rank(_)) && pairs.groups().is_none() {
                continue;
            }
            let c = Config {
                limit,
                ..config(pairs.schema(), 1, groups, 1)
            };
            let (out, _) = run(c, vec![stream.clone()], 4, 2_000, NEVER).unwrap();
            let case = format!("{pairs:?}, {groups} groups");
            assert_hashes_carried(pairs.schema().output(), &out, &case);
        }
    }
}

#[test]
fn output_frames_are_at_most_the_frame_bytes_resident_or_spilled() {
    // String groups, some of 3,000-byte keys, sent in frames of 4 KiB, a slot's: every group
    // arrives, and no frame is longer.
    let mut rng = Rng(23);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, keys, 2, 1_000, 5_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    const FRAME: usize = 4 << 10;
    for groups in [100_000, 200] {
        let c = Config {
            frame_bytes: FRAME,
            ..config(keys.schema(), 2, groups, 999)
        };
        let (out, _) = run(c, bytes.clone(), 6, 50_000, NEVER).unwrap();
        let (got, passed, frames) = read_output(&keys.schema(), &out);
        assert_same(&got, &expect, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
        assert!(frames > 1);
        assert!(frame_lens(&out).all(|len| len <= FRAME), "groups {groups}");
    }
}

#[test]
fn an_output_padded_to_a_union_holds_empty_states_for_the_aggregates_it_lacks() {
    // As Q9's families do: each reducer pads its output to the union of their aggregates, so
    // one reducer later merges their streams. An aggregate an output lacks is empty in it, even
    // one alike to its own, as a folded COUNT(DISTINCT c) is to a COUNT(c): placed, not matched.
    let mut rng = Rng(8);
    let (stream, payloads) = input(&mut rng, Keys::Numeric, 3, 200, 300);
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let schema = grouped_schema();
    let lacked = schema.specs()[0];
    let specs = [vec![lacked], schema.specs().to_vec()].concat();
    let union = Schema::new(2, 0b10, 0, specs).unwrap();
    let at = 0;
    let emit = Emit {
        at: (1..union.specs().len()).collect(),
        schema: union.clone(),
    };
    for groups in [100_000, 20] {
        let c = Config {
            emit: Some(emit.clone()),
            ..config(schema.clone(), 1, groups, 64)
        };
        let (out, _) = run(c, vec![stream.clone()], 3, 1_000, NEVER).unwrap();
        let (got, passed, _) = read_output(&union, &out);
        let padded: Summary = expect
            .iter()
            .map(|(key, stats)| {
                let mut stats = stats.clone();
                stats.insert(at, (0, None));
                (key.clone(), stats)
            })
            .collect();
        assert_same(&got, &padded, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
    }
}

#[test]
fn a_group_whose_key_no_output_frame_holds_fails_the_reducer() {
    // A frame of 2 KiB holds any row, but not a group of a 3,000-byte key.
    let mut rng = Rng(31);
    let keys = Keys::Strings;
    let (stream, _) = input(&mut rng, keys, 1, 300, 300);
    for groups in [100_000, 20] {
        let c = Config {
            frame_bytes: 2 << 10,
            ..config(keys.schema(), 1, groups, 999)
        };
        let got = run(c, vec![stream.clone()], 2, 1_000, NEVER).err();
        assert_eq!(got, Some(Error::KeyTooLong), "groups {groups}");
    }
}

#[test]
fn a_frame_short_of_a_group_or_an_emit_that_drops_or_twice_places_an_aggregate_or_repacks_keys_is_invalid(
) {
    let sketched = config(Approx::A4.schema(), 1, 4, 0);
    let schema = &sketched.schema;
    let key = schema.min_stored_key_bytes();
    let smallest = HEADER_BYTES + frame::bytes(schema, 1, key, schema.max_sketch_bytes());
    let fits = Config {
        frame_bytes: smallest,
        ..sketched.clone()
    };
    assert!(Reducer::bytes_for(&fits).is_ok());
    let dropped = Schema::new(1, 0, 0, schema.specs()[1..].to_vec()).unwrap();
    let rekeyed = Schema::new(2, 0, 0, schema.specs().to_vec()).unwrap();
    let every = |schema: Schema| Emit {
        at: (0..schema.specs().len()).collect(),
        schema,
    };
    let twice = Emit {
        at: vec![0; schema.specs().len()],
        schema: schema.clone(),
    };
    let cases = [
        (smallest - 1, None, Invalid::FrameBytes),
        (MAX_FRAME + 1, None, Invalid::FrameBytes),
        (MAX_FRAME, Some(every(dropped)), Invalid::Emit),
        (MAX_FRAME, Some(every(rekeyed)), Invalid::Emit),
        (MAX_FRAME, Some(twice), Invalid::Emit),
    ];
    for (frame_bytes, emit, why) in cases {
        let c = Config {
            frame_bytes,
            emit,
            ..sketched.clone()
        };
        assert_eq!(
            Reducer::bytes_for(&c).map(drop),
            Err(ConfigError::Invalid(why))
        );
    }
    // Keys packed by other proofs: a table's keys go into its frames as they lie.
    let repacked = Config {
        emit: Some(every(narrow_schema(1))),
        ..config(grouped_schema(), 1, 4, 0)
    };
    assert_eq!(
        Reducer::bytes_for(&repacked).map(drop),
        Err(ConfigError::Invalid(Invalid::Emit))
    );
}

#[test]
fn producers_labels_are_ignored_and_the_output_carries_the_configured_one() {
    // Producers label their partials with the query's LIMIT; the reducer's spec decides.
    let mut rng = Rng(33);
    let producer = (10, 1000, true);
    let streams: Vec<_> = (0..2)
        .map(|_| labelled_input(&mut rng, Keys::Numeric, 3, 200, 300, producer))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let limit = |skip, fetch, cut| Limit {
        skip,
        fetch,
        cut,
        ties: Vec::new(),
        having: None,
    };
    let cases = [
        (Limit::default(), NO_LABEL),
        (limit(1000, Some(10), Cut::Rank(0)), (10, 1000, true)),
        (limit(0, None, Cut::Rank(0)), (u32::MAX, 0, true)),
        // Counts past `u32` saturate.
        (
            limit(1 << 32, Some(1 << 32), Cut::None),
            (u32::MAX, u32::MAX, false),
        ),
    ];
    for (seed, (limit, label)) in cases.into_iter().enumerate() {
        // Resident, then spilling.
        for groups in [100_000, 20] {
            let mut c = config(grouped_schema(), 2, groups, 64);
            c.limit = limit.clone();
            let (out, _) = run(c, bytes.clone(), seed as u64 + 1, 5_000, NEVER).unwrap();
            let (got, passed, frames) = read_output(&grouped_schema(), &out);
            assert_top(
                Keys::Numeric,
                &got,
                &expect,
                &limit,
                &format!("{limit:?}, {groups}"),
            );
            assert_eq!(passed, expect_passed);
            assert_eq!(
                output_labels(&grouped_schema(), &out),
                vec![label; frames],
                "{limit:?}"
            );
        }
    }
    // With no groups at all, the empty partial carries the label too.
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let mut c = config(grouped_schema(), 1, 10, 0);
    c.limit = limit(3, Some(5), Cut::Rank(0));
    let (out, _) = run(c, vec![end], 1, 9, NEVER).unwrap();
    assert_eq!(output_labels(&grouped_schema(), &out), vec![(5, 3, true)]);
}
