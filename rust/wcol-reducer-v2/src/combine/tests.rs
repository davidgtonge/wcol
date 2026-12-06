use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::agg::{self, Agg, State};
use crate::frame::{decode_rows, open};
use crate::schema::{put_key, Part, APPROX_DISTINCT, COUNT_DISTINCT};
use crate::sketch::{self, Slot};
use crate::stream::HEADER_BYTES;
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
    let s = schema();
    let mut rng = Rng::new(seed);
    let mut g = Groups::new(s.row_words());
    let mut key = vec![0; s.max_key_bytes()];
    for _ in 0..n {
        let k = rng.below(distinct);
        let parts = [Part::Int(k as i64), Part::Bytes(WORDS[k as usize % 3])];
        let len = put_key(&s, &parts, &mut key).unwrap();
        let v = rng.below(1000) as i64 - 500;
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
