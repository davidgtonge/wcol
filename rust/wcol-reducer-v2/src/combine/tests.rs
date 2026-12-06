use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::agg::{self, Agg, Input, State};
use crate::frame::{decode_rows, open};
use crate::schema::{put_key, Part, APPROX_DISTINCT, COUNT_DISTINCT};
use crate::sketch::{self, Slot};
use crate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use crate::testutil::{spec, Groups, Rng};

/// GROUP BY (int, string) with COUNT(*), SUM of an int, MIN of a float and approx distinct.
fn schema() -> Schema {
    let specs = vec![
        spec(0, Agg::Count),
        spec(2, Agg::SumInt),
        spec(4, Agg::MinFloat),
        spec(APPROX_DISTINCT, Agg::Sketch),
    ];
    Schema::new(2, 0, 0b10, specs).unwrap()
}

const WORDS: [&[u8]; 3] = [b"", b"alpha", b"a much longer string value"];

/// `n` rows of `schema()` as one-row partials, over `distinct` groups.
fn rows(seed: u64, n: usize, distinct: u64) -> Groups {
    let mut rng = Rng::new(seed);
    rows_of((0..n).map(|_| {
        let k = rng.below(distinct);
        (
            k as i64,
            WORDS[k as usize % 3],
            rng.below(1000) as i64 - 500,
        )
    }))
}

/// One-row partials of `schema()`: each a key's int and string, and the value its SUM, MIN
/// and approx distinct see.
fn rows_of<'a>(rows: impl IntoIterator<Item = (i64, &'a [u8], i64)>) -> Groups {
    let s = schema();
    let mut g = Groups::new(s.row_words());
    let mut key = vec![0; s.max_key_bytes()];
    for (int, string, v) in rows {
        let len = put_key(&s, &[Part::Int(int), Part::Bytes(string)], &mut key).unwrap();
        let mut row = vec![0; s.row_words()];
        let states = [
            State::Count(1),
            State::Int {
                count: 1,
                value: v.into(),
            },
            State::Float {
                count: 1,
                value: v as f64 / 4.0,
            },
            State::Count(1),
        ];
        for ((g, span), state) in agg::spans(s.aggs()).zip(states) {
            agg::write(g, &mut row[span], state).unwrap();
        }
        let start = g.sketches.len();
        g.sketches.extend_from_slice(&sketch::of_value(v));
        *row.last_mut().unwrap() = Slot::of(start..g.sketches.len()).word();
        g.push(&key[..len], &row);
    }
    g
}

/// Each group's row, its sketch slots replaced by the sketches' bytes.
type Summary = BTreeMap<Vec<u8>, (Vec<u64>, Vec<Vec<u8>>)>;

fn summary(s: &Schema, t: &GroupTable) -> Summary {
    (0..t.len())
        .map(|id| {
            let mut row = t.row(id).to_vec();
            let mut sketches = Vec::new();
            for (_, span) in agg::spans(s.aggs()).filter(|(g, _)| *g == Agg::Sketch) {
                sketches.push(agg::sketch_in(&row[span.clone()], t.sketches()).to_vec());
                row[span.start + 1] = 0;
            }
            (t.key(id).to_vec(), (row, sketches))
        })
        .collect()
}

/// One table big enough for every group, with `batches` merged into it.
fn merged<'a>(s: &Schema, batches: impl IntoIterator<Item = Batch<'a>>) -> Summary {
    let mut t = GroupTable::new(4096, 1 << 20, 32 << 20, s.row_words()).unwrap();
    for batch in batches {
        assert_eq!(upsert(&mut t, s.aggs(), batch), Ok(Consumed::All));
    }
    summary(s, &t)
}

fn config(groups: usize, partitions: u32) -> CombinerConfig {
    let s = schema();
    CombinerConfig {
        key_bytes: s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes() + 64 * groups,
        schema: s,
        groups,
        partitions,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
    }
}

/// What a combiner sent: each frame's partition and payload.
type Sent = Vec<(u32, Vec<u8>)>;

/// Take every frame of a flush, checking each against the partition announced for it.
fn drain(c: &mut Combiner, sent: &mut Sent) {
    c.flush();
    while let Some(next) = c.next_partition() {
        let (p, frame) = c.next_frame().unwrap().unwrap();
        assert_eq!(p, next);
        assert!(frame.len() <= MAX_FRAME);
        sent.push((p, frame[HEADER_BYTES..].to_vec()));
    }
    // The last frame ended the flush.
    assert!(c.is_empty());
    assert_eq!(c.next_frame(), Ok(None));
}

/// Feed `input` in slices of `slice` rows, flushing whenever the table fills, and at the end.
fn combine(c: &mut Combiner, input: &Groups, slice: usize) -> Sent {
    let mut sent = Vec::new();
    let mut at = 0;
    while at < input.len() {
        let end = (at + slice).min(input.len());
        c.pass((end - at) as u64);
        while at < end {
            let took = c.add(input.batch(at..end)).unwrap();
            at += took;
            if at < end {
                drain(c, &mut sent);
            }
        }
    }
    drain(c, &mut sent);
    sent
}

/// The frames' groups, decoded, as owned batches.
fn decoded(s: &Schema, sent: &Sent) -> Vec<(u32, Groups, u64)> {
    sent.iter()
        .map(|(p, payload)| {
            let header = open(payload, s).unwrap();
            let (n, rw) = (header.rows, s.row_words());
            let (mut offsets, mut words) = (vec![0; n + 1], vec![0; n * rw]);
            decode_rows(payload, s, &header, 0..n, &mut offsets, &mut words);
            let mut g = Groups::new(rw);
            let (keys, sketches) = (header.keys(payload), header.sketches(payload));
            for i in 0..n {
                let key = &keys[offsets[i] as usize..offsets[i + 1] as usize];
                g.push_sketched(s.aggs(), key, &words[i * rw..][..rw], sketches);
            }
            (*p, g, header.passed_rows)
        })
        .collect()
}

#[test]
fn frames_merge_to_the_rows_whatever_the_flushes() {
    let s = schema();
    let input = rows(1, 3000, 400);
    let expect = merged(&s, [input.all()]);
    for (groups, slice) in [(4096, 3000), (50, 7), (1, 1), (17, 1000)] {
        let mut c = Combiner::new(config(groups, 5)).unwrap();
        let sent = combine(&mut c, &input, slice);
        let frames = decoded(&s, &sent);
        let got = merged(&s, frames.iter().map(|(_, g, _)| g.all()));
        assert_eq!(got, expect, "{groups} groups, slices of {slice}");
        // Every group goes to one partition, whichever flush sent it.
        let mut owner = BTreeMap::new();
        for (p, g, _) in &frames {
            for i in 0..g.len() {
                assert_eq!(*owner.entry(g.key(i).to_vec()).or_insert(*p), *p);
            }
        }
        assert_eq!(owner.values().collect::<BTreeSet<_>>().len(), 5);
    }
}

#[test]
fn a_flush_sends_each_partition_in_full_frames_in_order() {
    let s = schema();
    let input = rows(2, 20_000, 20_000);
    let mut c = Combiner::new(CombinerConfig {
        key_bytes: 4 << 20,
        ..config(20_000, 3)
    })
    .unwrap();
    let sent = combine(&mut c, &input, 20_000);
    // One flush, the table holding every group.
    let partitions: Vec<u32> = sent.iter().map(|(p, _)| *p).collect();
    assert!(partitions.is_sorted(), "{partitions:?}");
    // Each frame but a partition's last is full: one more group would not have fit.
    for (i, (_, g, _)) in decoded(&s, &sent).iter().enumerate() {
        if sent.get(i + 1).is_some_and(|(p, _)| *p == sent[i].0) {
            let sketch_bytes = g.sketches.len() + sketch::MAX_SKETCH;
            assert!(!frame::fits(
                &s,
                MAX_PAYLOAD,
                g.len() + 1,
                g.keys.len() + s.max_key_bytes(),
                sketch_bytes
            ));
            assert!(frame::bytes(&s, g.len(), g.keys.len(), g.sketches.len()) > MAX_PAYLOAD / 2);
        }
    }
}

#[test]
fn passed_rows_go_on_each_flushs_first_frame() {
    let s = schema();
    let input = rows(3, 500, 100);
    let mut c = Combiner::new(config(30, 4)).unwrap();
    let sent = combine(&mut c, &input, 100);
    let frames = decoded(&s, &sent);
    assert_eq!(frames.iter().map(|(_, _, passed)| passed).sum::<u64>(), 500);
    // Several flushes, each a run of partitions in order: a frame carries rows only if it
    // starts a flush, which a partition no greater than the previous frame's marks.
    let mut previous = None;
    for (p, _, passed) in &frames {
        let starts = previous.is_none_or(|q| *p < q);
        if !starts {
            assert_eq!(*passed, 0);
        }
        previous = Some(*p);
    }
}

#[test]
fn pairs_route_by_their_group_or_by_the_whole_pair() {
    // GROUP BY one int, COUNT(DISTINCT) of an int: the pair's value is the second part.
    let s = Schema::new(2, 0, 0, vec![spec(COUNT_DISTINCT, Agg::Count)]).unwrap();
    let mut input = Groups::new(s.row_words());
    let mut key = vec![0; s.max_key_bytes()];
    for group in 0..4 {
        for value in 0..200 {
            let len = put_key(&s, &[Part::Int(group), Part::Int(value)], &mut key).unwrap();
            input.push(&key[..len], &[1]);
        }
    }
    let group_len = s.group_layout().fixed();
    for (route, owners) in [(Route::Group, 1), (Route::Key, 8)] {
        let config = CombinerConfig {
            schema: s.clone(),
            groups: 1000,
            key_bytes: s.max_key_bytes(),
            sketch_bytes: 0,
            partitions: 8,
            route,
            frame_bytes: MAX_FRAME,
        };
        let mut c = Combiner::new(config).unwrap();
        let sent = combine(&mut c, &input, 800);
        let mut by_group: BTreeMap<Vec<u8>, BTreeSet<u32>> = BTreeMap::new();
        for (p, g, _) in decoded(&s, &sent) {
            for i in 0..g.len() {
                by_group
                    .entry(g.key(i)[..group_len].to_vec())
                    .or_default()
                    .insert(p);
            }
        }
        assert_eq!(by_group.len(), 4);
        assert!(
            by_group.values().all(|ps| ps.len() == owners),
            "{route:?}: {by_group:?}"
        );
    }
}

#[test]
fn every_combiner_sends_a_group_to_the_same_partition() {
    let s = schema();
    let input = rows(4, 2000, 2000);
    let partitions_of = |groups| {
        let mut c = Combiner::new(config(groups, 7)).unwrap();
        let mut owner = BTreeMap::new();
        for (p, g, _) in decoded(&s, &combine(&mut c, &input, 300)) {
            for i in 0..g.len() {
                owner.insert(g.key(i).to_vec(), p);
            }
        }
        owner
    };
    let owner = partitions_of(4096);
    assert_eq!(owner, partitions_of(60));
    // Spread evenly: every partition within a fifth of its share.
    let mut counts = [0usize; 7];
    owner.values().for_each(|&p| counts[p as usize] += 1);
    let share = owner.len() / 7;
    assert!(
        counts.iter().all(|&n| n.abs_diff(share) < share / 5),
        "{counts:?}"
    );
}

#[test]
fn rows_cannot_be_added_while_a_flush_is_being_sent() {
    let input = rows(5, 10, 10);
    let mut c = Combiner::new(config(16, 2)).unwrap();
    assert_eq!(c.add(input.all()), Ok(10));
    c.flush();
    assert_eq!(c.add(input.all()), Err(CombineError::Flushing));
    while c.next_partition().is_some() {
        c.next_frame().unwrap();
    }
    // Rows go in straight after the last frame.
    assert_eq!(c.add(input.all()), Ok(10));
    // An empty table flushes nothing, and drops its passed rows.
    let mut empty = Combiner::new(config(16, 2)).unwrap();
    empty.pass(3);
    empty.flush();
    assert_eq!(empty.next_partition(), None);
    assert_eq!(empty.next_frame(), Ok(None));
    assert_eq!(empty.add(input.all()), Ok(10));
    empty.flush();
    let (_, frame) = empty.next_frame().unwrap().unwrap();
    assert_eq!(
        open(&frame[HEADER_BYTES..], &schema()).unwrap().passed_rows,
        0
    );
}

#[test]
fn configs_that_cannot_work_are_rejected() {
    let s = schema();
    let invalid = |config| Combiner::bytes_for(&config).map(|_| ()).unwrap_err();
    let ok = config(16, 2);
    assert!(Combiner::bytes_for(&ok).is_ok());
    let cases = [
        (
            CombinerConfig {
                partitions: 0,
                ..ok.clone()
            },
            Invalid::Partitions,
        ),
        (
            CombinerConfig {
                key_bytes: s.max_key_bytes() - 1,
                ..ok.clone()
            },
            Invalid::KeyBytes,
        ),
        (
            CombinerConfig {
                sketch_bytes: s.max_sketch_bytes() - 1,
                ..ok.clone()
            },
            Invalid::SketchBytes,
        ),
        (
            CombinerConfig {
                groups: 0,
                ..ok.clone()
            },
            Invalid::Groups,
        ),
    ];
    for (config, what) in cases {
        assert_eq!(invalid(config), ConfigError::Invalid(what));
    }
}

#[test]
fn capped_frames_fit_their_cap_and_merge_to_the_same_groups() {
    let s = schema();
    let input = rows(6, 6000, 3000);
    let expect = merged(&s, [input.all()]);
    let mut frames = Vec::new();
    for cap in [MAX_FRAME, 48 << 10, 32 << 10, 24 << 10] {
        let mut c = Combiner::new(CombinerConfig {
            frame_bytes: cap,
            ..config(4096, 3)
        })
        .unwrap();
        let sent = combine(&mut c, &input, input.len());
        for (_, payload) in &sent {
            assert!(
                HEADER_BYTES + payload.len() <= cap,
                "{} > {cap}",
                payload.len()
            );
        }
        let got = merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all()));
        assert_eq!(got, expect, "cap {cap}");
        frames.push(sent.len());
    }
    // A smaller cap sends the same groups in more frames.
    assert!(frames.is_sorted() && frames[0] < frames[3], "{frames:?}");
}

#[test]
fn the_smallest_cap_holds_one_group_with_its_largest_sketch() {
    // A string key and a sketch; and a sketch alone.
    let strings = schema();
    let sketch_only = Schema::new(1, 0, 0, vec![spec(APPROX_DISTINCT, Agg::Sketch)]).unwrap();
    for s in [&strings, &sketch_only] {
        let smallest = HEADER_BYTES + frame::bytes(s, 1, s.key_fixed(), s.max_sketch_bytes());
        let at = |frame_bytes| CombinerConfig {
            schema: s.clone(),
            groups: 4,
            key_bytes: s.max_key_bytes(),
            sketch_bytes: 4 * s.max_sketch_bytes(),
            partitions: 1,
            route: Route::Key,
            frame_bytes,
        };
        assert!(Combiner::bytes_for(&at(smallest)).is_ok());
        for refused in [smallest - 1, MAX_FRAME + 1] {
            assert_eq!(
                Combiner::bytes_for(&at(refused)).map(|_| ()),
                Err(ConfigError::Invalid(Invalid::FrameBytes)),
                "{refused}"
            );
        }
        // A smaller frame takes less memory.
        assert!(
            Combiner::bytes_for(&at(smallest)).unwrap()
                < Combiner::bytes_for(&at(MAX_FRAME)).unwrap()
        );
    }
    // One group of `strings`, an empty string in its key, whose values set the most registers a
    // sparse sketch holds: its sketch is the largest, and still goes in a frame of the
    // smallest cap.
    let s = &strings;
    let smallest = HEADER_BYTES + frame::bytes(s, 1, s.key_fixed(), s.max_sketch_bytes());
    let mut registers = BTreeSet::new();
    let values = (0..)
        .filter(|&v| registers.insert(sketch::of_value(v)[5..7].to_vec()))
        .take(sketch::SPARSE_MAX);
    let one_group = rows_of(values.map(|v| (7, &b""[..], v)));
    // Room for the sketch's sparse and dense forms at once, so the one add takes every row.
    let mut c = Combiner::new(CombinerConfig {
        frame_bytes: smallest,
        sketch_bytes: 4 * s.max_sketch_bytes(),
        ..config(4, 1)
    })
    .unwrap();
    assert_eq!(c.add(one_group.all()), Ok(one_group.len()));
    let mut sent = Vec::new();
    c.flush();
    while let Some((p, frame)) = c.next_frame().unwrap() {
        assert!(frame.len() <= smallest);
        sent.push((p, frame[HEADER_BYTES..].to_vec()));
    }
    let [(_, payload)] = sent.as_slice() else {
        panic!("one frame");
    };
    let header = open(payload, s).unwrap();
    assert_eq!(header.sketches(payload).len(), s.max_sketch_bytes());
    assert_eq!(
        merged(s, [decoded(s, &sent)[0].1.all()]),
        merged(s, [one_group.all()])
    );
}

#[test]
fn a_key_longer_than_the_cap_holds_is_refused_and_nothing_of_its_batch_applied() {
    let s = schema();
    let smallest = HEADER_BYTES + frame::bytes(&s, 1, s.key_fixed(), s.max_sketch_bytes());
    // Room for string values of up to 10 bytes.
    let mut c = Combiner::new(CombinerConfig {
        frame_bytes: smallest + 10,
        ..config(16, 2)
    })
    .unwrap();
    let short = rows_of([(1, &b"alpha"[..], 3)]);
    let long = rows_of([(2, &b"alpha"[..], 3), (3, &b"eleven char"[..], 4)]);
    assert_eq!(c.add(long.all()), Err(CombineError::KeyTooLong));
    assert!(c.is_empty());
    assert_eq!(c.add(short.all()), Ok(1));
    let at_limit = rows_of([(4, &b"ten chars!"[..], 5)]);
    assert_eq!(c.add(at_limit.all()), Ok(1));
}

/// Feed the keys of `input` and their raw values, `v` for each row as `rows_of` takes it, in
/// slices of `slice` rows: ids, then updates, flushing whenever either finds the table full.
fn combine_raw(c: &mut Combiner, input: &Groups, values: &[i64], slice: usize) -> Sent {
    let quarters: Vec<f64> = values.iter().map(|&v| v as f64 / 4.0).collect();
    let present = vec![1; values.len()];
    let (mut sent, mut ids) = (Vec::new(), vec![0; slice]);
    let mut at = 0;
    while at < input.len() {
        let end = (at + slice).min(input.len());
        c.pass((end - at) as u64);
        while at < end {
            let keys = input.batch(at..end);
            let n = c.group_ids(keys.key_offsets, keys.keys, &mut ids).unwrap();
            let ints = Input::Int {
                values: &values[at..at + n],
                present: &present[at..at + n],
            };
            let floats = Input::Float {
                values: &quarters[at..at + n],
                present: &present[at..at + n],
            };
            let inputs = [(Input::Rows, 0), (ints, 0), (floats, 0), (ints, 0)];
            at += c.update(&ids[..n], &inputs).unwrap();
            if at < end {
                drain(c, &mut sent);
            }
        }
    }
    drain(c, &mut sent);
    sent
}

#[test]
fn updating_with_raw_values_sends_what_adding_their_partials_does() {
    // Ids run out part-way through slices (few groups), and so does the sketch arena (a small
    // one): either way the scan flushes and carries on, and the groups sent are the same.
    let s = schema();
    let mut rng = Rng::new(5);
    let picked: Vec<(i64, i64)> = (0..3000)
        .map(|_| (rng.below(400) as i64, rng.below(1000) as i64 - 500))
        .collect();
    let input = rows_of(picked.iter().map(|&(k, v)| (k, WORDS[k as usize % 3], v)));
    let values: Vec<i64> = picked.iter().map(|&(_, v)| v).collect();
    let expect = merged(&s, [input.all()]);
    for (groups, sketch_bytes, slice) in
        [(4096, 1 << 20, 3000), (50, 0, 7), (1, 0, 1), (17, 0, 1000)]
    {
        let mut config = config(groups, 5);
        config.sketch_bytes += sketch_bytes;
        let mut c = Combiner::new(config).unwrap();
        let sent = combine_raw(&mut c, &input, &values, slice);
        let frames = decoded(&s, &sent);
        let got = merged(&s, frames.iter().map(|(_, g, _)| g.all()));
        assert_eq!(got, expect, "{groups} groups, slices of {slice}");
        let passed: u64 = frames.iter().map(|(_, _, passed)| passed).sum();
        assert_eq!(passed, 3000);
    }
}

#[test]
fn ids_and_updates_wait_while_a_flush_is_being_sent() {
    let input = rows(3, 10, 10);
    let mut c = Combiner::new(config(4, 1)).unwrap();
    let keys = input.all();
    // The table holds 4 groups: the fifth distinct key does not fit.
    let key = |i: usize| &keys.keys[keys.key_offsets[i] as usize..keys.key_offsets[i + 1] as usize];
    let mut seen = Vec::new();
    let fifth = (0..10).find(|&i| {
        if !seen.contains(&key(i)) {
            seen.push(key(i));
        }
        seen.len() == 5
    });
    let mut ids = [0; 10];
    let fifth = fifth.unwrap();
    assert_eq!(
        c.group_ids(keys.key_offsets, keys.keys, &mut ids),
        Ok(fifth)
    );
    c.flush();
    assert_eq!(
        c.group_ids(keys.key_offsets, keys.keys, &mut ids),
        Err(CombineError::Flushing)
    );
    assert_eq!(
        c.update(&ids[..fifth], &[(Input::Rows, 0); 4]),
        Err(CombineError::Flushing)
    );
}

/// A batch resumed at row `k` passes its key offsets from `k` on, not rebased to 0.
#[test]
fn ids_of_a_batch_resumed_part_way_match_ids_of_the_whole() {
    let input = rows(5, 40, 12);
    let keys = input.all();
    let mut whole = [0; 40];
    let mut c = Combiner::new(config(64, 1)).unwrap();
    assert_eq!(c.group_ids(keys.key_offsets, keys.keys, &mut whole), Ok(40));
    let mut parts = [0; 40];
    let mut c = Combiner::new(config(64, 1)).unwrap();
    for (from, to) in [(0, 17), (17, 40)] {
        let offsets = &keys.key_offsets[from..=to];
        assert_eq!(
            c.group_ids(offsets, keys.keys, &mut parts[from..]),
            Ok(to - from)
        );
    }
    assert_eq!(parts, whole);
    assert_eq!(c.group_ids(&[], keys.keys, &mut []), Ok(0));
}
