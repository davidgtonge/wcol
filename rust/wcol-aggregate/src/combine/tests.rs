use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use super::*;
use crate::agg::{self, Agg, FloatRows, Input, IntRows, State};
use crate::arena::Slot;
use crate::frame::{decode_rows, open, Origin, RowsOut};
use crate::pack::{CANONICAL, MAX_FIXED};
use crate::schema::{canonical_key_hash, put_key, AggKind, KeyKind, Part};
use crate::sketch;
use crate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use crate::table::{Batch, Consumed};
use crate::testutil::{self, row_of, spec, upsert, EachRow, Groups, Rng};

/// GROUP BY (int, string) with COUNT(*), SUM of an int, MIN of a float and approx distinct.
fn schema() -> Schema {
    let specs = vec![
        spec(AggKind::CountStar, Agg::Count),
        spec(AggKind::Sum, Agg::SumInt),
        spec(AggKind::Min, Agg::MinFloat),
        spec(AggKind::ApproxDistinct, Agg::Sketch),
    ];
    Schema::new(&[KeyKind::Int, KeyKind::String], specs).unwrap()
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
    rows_in(&schema(), rows)
}

/// One-row partials of `s`, which is `schema()` with or without its approx distinct.
fn rows_in<'a>(s: &Schema, rows: impl IntoIterator<Item = (i64, &'a [u8], i64)>) -> Groups {
    let mut g = Groups::of(s);
    let mut key = vec![0; s.max_key_bytes()];
    for (int, string, v) in rows {
        let len = put_key(s, &[Part::Int(int), Part::Bytes(string)], &mut key).unwrap();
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
        if frame::has_sketches(s) {
            let start = g.sketches.len();
            g.sketches.extend_from_slice(&sketch::of_value(v));
            *row.last_mut().unwrap() = Slot::of(start..g.sketches.len()).word();
        }
        g.push(&key[..len], &row);
    }
    g
}

/// Each group's row, its sketch slots replaced by the sketches' bytes.
type Summary = BTreeMap<Vec<u8>, (Vec<u64>, Vec<Vec<u8>>)>;

fn summary(s: &Schema, t: &GroupTable) -> Summary {
    (0..t.len())
        .map(|id| {
            let mut row = row_of(t, id);
            let mut sketches = Vec::new();
            for (_, span) in agg::spans(s.aggs()).filter(|(g, _)| *g == Agg::Sketch) {
                sketches.push(
                    agg::held_in(crate::arena::Kind::Sketch, &row[span.clone()], t.sketches())
                        .to_vec(),
                );
                row[span.start + 1] = 0;
            }
            (t.key(id).to_vec(), (row, sketches))
        })
        .collect()
}

/// One table big enough for every group, with `batches` merged into it.
fn merged<'a>(s: &Schema, batches: impl IntoIterator<Item = Batch<'a>>) -> Summary {
    let mut t = testutil::open(4096, 1 << 20, 32 << 20, s.aggs(), &CANONICAL).unwrap();
    for batch in batches {
        assert_eq!(upsert(&mut t, batch), Ok(Consumed::All));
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
        mode: CombineMode::LocalAggregate,
    }
}

/// COUNT, SUM, MIN: no sketches, so [`CombineMode::PartitionForward`] can run.
fn numbers() -> Schema {
    Schema::new(
        &[KeyKind::Int, KeyKind::String],
        vec![
            spec(AggKind::CountStar, Agg::Count),
            spec(AggKind::Sum, Agg::SumInt),
            spec(AggKind::Min, Agg::MinFloat),
        ],
    )
    .unwrap()
}

fn number_config(groups: usize, partitions: u32) -> CombinerConfig {
    let s = numbers();
    CombinerConfig {
        key_bytes: s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes(),
        schema: s,
        groups,
        partitions,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::LocalAggregate,
    }
}

fn number_rows_of<'a>(rows: impl IntoIterator<Item = (i64, &'a [u8], i64)>) -> Groups {
    rows_in(&numbers(), rows)
}

fn number_rows(seed: u64, n: usize, distinct: u64) -> Groups {
    let mut rng = Rng::new(seed);
    number_rows_of((0..n).map(|_| {
        let k = rng.below(distinct);
        (
            k as i64,
            WORDS[k as usize % 3],
            rng.below(1000) as i64 - 500,
        )
    }))
}

/// What a combiner sent, each frame's partition and payload, and each partition's slot, lent
/// to it as a host lends one: a frame open in it stays there until it closes.
#[derive(Default)]
struct Sent {
    frames: Vec<(u32, Vec<u8>)>,
    slots: Vec<Vec<u8>>,
}

impl core::ops::Deref for Sent {
    type Target = Vec<(u32, Vec<u8>)>;

    fn deref(&self) -> &Self::Target {
        &self.frames
    }
}

/// The next frame of a table's drain, or of closing, in a fresh slot of `frame_bytes`: each
/// goes whole.
fn next_frame(
    c: &mut Combiner,
    rows: Option<&Forwarded>,
) -> Result<Option<(u32, Vec<u8>)>, CombineError> {
    let mut out = vec![0; c.common.config.frame_bytes];
    Ok(c.next_frame_into(&mut out, rows)?.map(|wrote| match wrote {
        Wrote::Frame { partition, len } => {
            out.truncate(len);
            (partition, out)
        }
        Wrote::Held { .. } => panic!("a frame held open in a slot no host keeps"),
    }))
}

/// Take every frame already waiting, lending `rows` when they were forwarded, and each
/// partition its slot.
fn take_frames(c: &mut Combiner, rows: Option<&Forwarded>, sent: &mut Sent) {
    while c.next_partition().is_some() {
        take_frame(c, rows, sent);
    }
}

/// Take the next frame, lending its partition's slot, which keeps a frame left open in it.
fn take_frame(c: &mut Combiner, rows: Option<&Forwarded>, sent: &mut Sent) -> Wrote {
    let Sent { frames, slots } = sent;
    let next = c.next_partition().expect("a frame waits");
    let p = next as usize;
    if slots.len() <= p {
        slots.resize(p + 1, Vec::new());
    }
    let slot = &mut slots[p];
    slot.resize(c.common.config.frame_bytes, 0);
    let wrote = c.next_frame_into(slot, rows).unwrap().unwrap();
    match wrote {
        Wrote::Frame { partition, len } => {
            assert_eq!(partition, next);
            assert!(len <= MAX_FRAME);
            frames.push((partition, slot[HEADER_BYTES..len].to_vec()));
        }
        Wrote::Held { partition } => assert_eq!(partition, next),
    }
    wrote
}

/// Take every frame of a flush, checking each against the partition announced for it.
fn drain(c: &mut Combiner, sent: &mut Sent) {
    c.flush();
    take_frames(c, None, sent);
    // The last frame ended the flush.
    assert!(c.is_empty());
    assert_eq!(next_frame(c, None), Ok(None));
}

/// Number partials' raw values, as a scan reads them: each SUM's value, present when counted.
struct Raw {
    values: Vec<i64>,
    quarters: Vec<f64>,
    present: Vec<u8>,
    refs: Vec<u32>,
}

impl Raw {
    fn of(input: &Groups) -> Self {
        let span = agg::spans(numbers().aggs()).nth(1).unwrap().1;
        let (values, present) = (0..input.len())
            .map(
                |i| match agg::read(Agg::SumInt, &input.row(i)[span.clone()]) {
                    State::Int { count, value } => {
                        (i64::try_from(value).unwrap(), u8::from(count > 0))
                    }
                    other => panic!("{other:?}"),
                },
            )
            .unzip();
        Self::of_values(values, present)
    }

    fn of_values(values: Vec<i64>, present: Vec<u8>) -> Self {
        Self {
            quarters: values.iter().map(|&v| v as f64 / 4.0).collect(),
            refs: (0..values.len() as u32).collect(),
            values,
            present,
        }
    }

    fn inputs(&self) -> [(Input<'_>, i8); 3] {
        let (values, quarters, present) = (&self.values, &self.quarters, &self.present);
        [
            (Input::Rows, 0),
            (
                Input::Int {
                    values: IntRows::I64(values),
                    present,
                },
                0,
            ),
            (
                Input::Float {
                    values: FloatRows::F64(quarters),
                    present,
                },
                0,
            ),
        ]
    }
}

/// `input`'s rows as a scan forwards them: each row its own key, its values from `raw`.
fn forwarded<'a>(input: &'a Groups, raw: &'a Raw, inputs: &'a [(Input<'a>, i8)]) -> Forwarded<'a> {
    Forwarded {
        key_offsets: &input.offsets,
        keys: &input.keys,
        hashes: &input.hashes,
        refs: &raw.refs,
        inputs,
    }
}

/// `c`'s way of taking rows while it combines locally.
fn locally(c: &mut Combiner) -> Combining<'_> {
    match c.taking() {
        Taking::Local(local) => local,
        Taking::Forward(_) => panic!("the combiner forwards"),
    }
}

/// `c`'s way of taking rows once it forwards.
fn forwarding(c: &mut Combiner) -> Forwarding<'_> {
    match c.taking() {
        Taking::Forward(forward) => forward,
        Taking::Local(_) => panic!("the combiner combines locally"),
    }
}

/// Forward `kept` of `rows`, taking each sort's frames before the rest: as a scan resumes.
fn forward_rows(c: &mut Combiner, rows: &Forwarded, kept: &[u32], sent: &mut Sent) {
    let mut at = 0;
    while at < kept.len() {
        let stopped = forwarding(c).forward(rows, &kept[at..]).unwrap();
        take_frames(c, Some(rows), sent);
        at = match stopped {
            Some(row) => at + kept[at..].iter().position(|&r| r == row).unwrap(),
            None => kept.len(),
        };
    }
}

/// How many leading keys of a batch `c` gives groups, into `ids`.
fn given(
    c: &mut Combiner,
    key_offsets: &[u32],
    keys: &[u8],
    hashes: &[u64],
    ids: &mut [u32],
) -> Result<usize, CombineError> {
    let mut local = locally(c);
    let groups = local.group_ids(key_offsets, keys, hashes, ids)?;
    Ok(groups.count())
}

/// Give `rows` of `input`, one-row partials, to `c` as the scan does: their keys' ids, then
/// their raw values, each its SUM's (0 without one), which `rows_of` took. Returns how many
/// leading rows were applied: fewer than all when the table or its sketch arena is full.
fn add(c: &mut Combiner, input: &Groups, rows: Range<usize>) -> Result<usize, CombineError> {
    let s = c.schema().clone();
    let sum = agg::spans(s.aggs()).find(|(g, _)| *g == Agg::SumInt);
    let values: Vec<i64> = rows
        .clone()
        .map(|i| match &sum {
            Some((_, span)) => match agg::read(Agg::SumInt, &input.row(i)[span.clone()]) {
                State::Int { value, .. } => value as i64,
                state => panic!("{state:?}"),
            },
            None => 0,
        })
        .collect();
    let quarters: Vec<f64> = values.iter().map(|&v| v as f64 / 4.0).collect();
    let present = vec![1; values.len()];
    let stored = input.stored(s.packing());
    let batch = stored.batch(rows.clone());
    let mut ids = vec![0; rows.len()];
    let mut local = locally(c);
    let groups = local.group_ids(batch.key_offsets, batch.keys, batch.hashes, &mut ids)?;
    let n = groups.count();
    let inputs: Vec<(Input, i8)> = s
        .aggs()
        .iter()
        .map(|agg| match agg {
            Agg::Count => (Input::Rows, 0),
            Agg::MinFloat => {
                let (values, present) = (&quarters[..n], &present[..n]);
                (
                    Input::Float {
                        values: FloatRows::F64(values),
                        present,
                    },
                    0,
                )
            }
            _ => {
                let (values, present) = (&values[..n], &present[..n]);
                (
                    Input::Int {
                        values: IntRows::I64(values),
                        present,
                    },
                    0,
                )
            }
        })
        .collect();
    groups.update(EachRow::new(n).rows(n), &inputs)
}

/// Feed `input` in slices of `slice` rows, flushing whenever the table or its sketch arena
/// fills, and at the end. Once the combiner forwards, the rest of each slice is forwarded from
/// its raw values.
fn combine(c: &mut Combiner, input: &Groups, slice: usize) -> Sent {
    let stored = input.stored(c.schema().packing());
    let mut sent = Sent::default();
    let mut raw = None;
    let mut at = 0;
    while at < input.len() {
        let end = (at + slice).min(input.len());
        c.pass((end - at) as u64);
        while at < end {
            if c.forwarding() {
                let raw = raw.get_or_insert_with(|| Raw::of(input));
                let inputs = raw.inputs();
                let rows = forwarded(&stored, raw, &inputs);
                let kept: Vec<u32> = (at as u32..end as u32).collect();
                forward_rows(c, &rows, &kept, &mut sent);
                at = end;
                continue;
            }
            at += add(c, input, at..end).unwrap();
            if at < end {
                if c.next_partition().is_none() {
                    c.flush();
                }
                take_frames(c, None, &mut sent);
            }
        }
    }
    drain(c, &mut sent);
    sent
}

/// The frames' groups, decoded, as owned batches.
fn decoded(s: &Schema, sent: &[(u32, Vec<u8>)]) -> Vec<(u32, Groups, u64)> {
    sent.iter()
        .map(|(p, payload)| {
            let header = open(payload, s, Origin::Outside).unwrap();
            let (n, rw) = (header.rows, s.row_words());
            let (mut offsets, mut words) = (vec![0; n + 1], vec![0; n * rw]);
            let mut hashes = vec![0; n];
            decode_rows(
                payload,
                s,
                &header,
                0..n,
                RowsOut {
                    key_offsets: &mut offsets,
                    hashes: &mut hashes,
                    states: &mut words,
                },
            );
            let mut g = Groups::of(s);
            let (keys, sketches) = (header.keys(payload), header.sketches(payload));
            let mut canonical = [0; MAX_FIXED];
            for i in 0..n {
                let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
                let key = s.packing().unpack(stored, &mut canonical);
                assert_eq!(hashes[i], canonical_key_hash(s, key), "row {i}'s hash");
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
    // Ids run out part-way through slices (few groups), and so does the sketch arena (a small
    // one): either way the scan flushes and carries on, and the groups sent are the same.
    for (groups, sketch_bytes, slice) in
        [(4096, 1 << 20, 3000), (50, 0, 7), (1, 0, 1), (17, 0, 1000)]
    {
        let mut config = config(groups, 5);
        config.sketch_bytes += sketch_bytes;
        let mut c = Combiner::new(config).unwrap();
        let sent = combine(&mut c, &input, slice);
        let frames = decoded(&s, &sent);
        let got = merged(&s, frames.iter().map(|(_, g, _)| g.all()));
        assert_eq!(got, expect, "{groups} groups, slices of {slice}");
        let passed: u64 = frames.iter().map(|(_, _, passed)| passed).sum();
        assert_eq!(passed, 3000);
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

/// A filling whose keys found groups for under a twentieth of their bytes has the next fillings
/// append each key as a group of its own, and the one after them find groups by key again:
/// frames then repeat keys, which merge to the same groups. Keys that repeat within a filling
/// keep finding them.
#[test]
fn fillings_that_find_few_groups_append_and_still_merge_to_the_rows() {
    let s = schema();
    for (seed, distinct, appends) in [(3, 1_000_000, true), (4, 20, false)] {
        let input = rows(seed, 3000, distinct);
        let expect = merged(&s, [input.all()]);
        let mut c = Combiner::new(config(50, 5)).unwrap();
        let sent = combine(&mut c, &input, 7);
        let got = merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all()));
        assert_eq!(got, expect, "{distinct} distinct");
        let stats = c.stats();
        match appends {
            // Sixty fillings of 50 keys: one by key, eight appended, and again.
            true => assert!(
                stats.appended > stats.inserted / 2 && stats.inserted - stats.appended > 100,
                "{stats:?}"
            ),
            false => assert_eq!(stats.appended, 0, "{stats:?}"),
        }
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
    let s = Schema::new(
        &[KeyKind::Int; 2],
        vec![spec(AggKind::CountDistinct, Agg::Count)],
    )
    .unwrap();
    let mut input = Groups::of(&s);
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
            mode: CombineMode::LocalAggregate,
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

/// A caller's mistake in a batch is an error, never a panic: ids for fewer keys than it
/// gives, key offsets that go backwards, or ones that end past the keys' bytes.
#[test]
fn a_batch_with_too_few_ids_or_offsets_out_of_order_is_refused() {
    let input = rows(5, 10, 10);
    let mut c = Combiner::new(config(16, 2)).unwrap();
    let stored = input.stored(c.schema().packing());
    let batch = stored.batch(0..10);
    assert_eq!(
        given(
            &mut c,
            batch.key_offsets,
            batch.keys,
            batch.hashes,
            &mut [0; 9]
        ),
        Err(CombineError::Internal("an id for each key"))
    );
    let mut backwards = batch.key_offsets.to_vec();
    backwards.swap(3, 4);
    assert_eq!(
        given(&mut c, &backwards, batch.keys, batch.hashes, &mut [0; 10]),
        Err(CombineError::Internal("key offsets out of order"))
    );
    // Each key as long as it was, so only the bytes they end past tell them from keys.
    let past: Vec<u32> = batch.key_offsets.iter().map(|at| at + 1).collect();
    assert_eq!(
        given(&mut c, &past, batch.keys, batch.hashes, &mut [0; 10]),
        Err(CombineError::Internal("key offsets past the keys' bytes"))
    );
    // Offsets that pass `u32::MAX` and start again: each step a key's length in 32 bits, and
    // the last within the bytes.
    let around = [u32::MAX - 3, 4];
    assert_eq!(
        given(&mut c, &around, batch.keys, batch.hashes, &mut [0; 1]),
        Err(CombineError::Internal("key offsets out of order"))
    );
    assert!(c.is_empty());
    assert_eq!(add(&mut c, &input, 0..10), Ok(10));
}

/// As text keys' offsets, a packed key's that go backwards by passing `u32::MAX` are refused,
/// though each step is a key's length in 32 bits and the last lies within the bytes.
#[test]
fn packed_key_offsets_that_start_again_are_refused() {
    let schema = Schema::new(&[KeyKind::Int], vec![spec(AggKind::CountStar, Agg::Count)]).unwrap();
    let Packing::Fixed(fixed) = schema.packing() else {
        panic!("a number's keys are packed");
    };
    let len = fixed.key_len();
    let mut c = Combiner::new(CombinerConfig {
        key_bytes: 16 * schema.max_key_bytes(),
        sketch_bytes: 0,
        schema,
        groups: 16,
        partitions: 1,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::LocalAggregate,
    })
    .unwrap();
    let start = u32::MAX - 3;
    assert_eq!(
        given(
            &mut c,
            &[start, start.wrapping_add(len as u32)],
            &vec![0; len],
            &[0],
            &mut [0]
        ),
        Err(CombineError::Internal("a key not packed as the schema's"))
    );
}

#[test]
fn rows_cannot_be_added_while_a_flush_is_being_sent() {
    let input = rows(5, 10, 10);
    let mut c = Combiner::new(config(16, 2)).unwrap();
    assert_eq!(add(&mut c, &input, 0..10), Ok(10));
    c.flush();
    assert_eq!(add(&mut c, &input, 0..10), Err(CombineError::Flushing));
    while c.next_partition().is_some() {
        next_frame(&mut c, None).unwrap();
    }
    // Rows go in straight after the last frame.
    assert_eq!(add(&mut c, &input, 0..10), Ok(10));
    // An empty table flushes nothing, and drops its passed rows.
    let mut empty = Combiner::new(config(16, 2)).unwrap();
    empty.pass(3);
    empty.flush();
    assert_eq!(empty.next_partition(), None);
    assert_eq!(next_frame(&mut empty, None), Ok(None));
    assert_eq!(add(&mut empty, &input, 0..10), Ok(10));
    empty.flush();
    let (_, frame) = next_frame(&mut empty, None).unwrap().unwrap();
    assert_eq!(
        open(&frame[HEADER_BYTES..], &schema(), Origin::Outside)
            .unwrap()
            .passed_rows,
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
        for (_, payload) in sent.iter() {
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
    let sketch_only = Schema::new(
        &[KeyKind::Int],
        vec![spec(AggKind::ApproxDistinct, Agg::Sketch)],
    )
    .unwrap();
    for s in [&strings, &sketch_only] {
        let key = s.min_stored_key_bytes();
        let smallest = HEADER_BYTES + frame::bytes(s, 1, key, s.max_sketch_bytes());
        let at = |frame_bytes| CombinerConfig {
            schema: s.clone(),
            groups: 4,
            key_bytes: s.max_key_bytes(),
            sketch_bytes: 4 * s.max_sketch_bytes(),
            partitions: 1,
            route: Route::Key,
            frame_bytes,
            mode: CombineMode::LocalAggregate,
        };
        assert!(Combiner::bytes_for(&at(smallest)).is_ok());
        for refused in [smallest - 1, MAX_FRAME + 1] {
            assert_eq!(
                Combiner::bytes_for(&at(refused)).map(|_| ()),
                Err(ConfigError::Invalid(Invalid::FrameBytes)),
                "{refused}"
            );
        }
        // The frame's slot is the host's: the combiner's own bytes do not grow with it.
        assert_eq!(
            Combiner::bytes_for(&at(smallest)),
            Combiner::bytes_for(&at(MAX_FRAME))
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
    assert_eq!(
        add(&mut c, &one_group, 0..one_group.len()),
        Ok(one_group.len())
    );
    let mut sent = Vec::new();
    c.flush();
    while let Some((p, frame)) = next_frame(&mut c, None).unwrap() {
        assert!(frame.len() <= smallest);
        sent.push((p, frame[HEADER_BYTES..].to_vec()));
    }
    let [(_, payload)] = sent.as_slice() else {
        panic!("one frame");
    };
    let header = open(payload, s, Origin::Outside).unwrap();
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
    assert_eq!(add(&mut c, &long, 0..2), Err(CombineError::KeyTooLong));
    assert!(c.is_empty());
    assert_eq!(add(&mut c, &short, 0..1), Ok(1));
    let at_limit = rows_of([(4, &b"ten chars!"[..], 5)]);
    assert_eq!(add(&mut c, &at_limit, 0..1), Ok(1));
}

/// Feed the keys of `input` and their raw values, `v` for each row as `rows_of` takes it, in
/// slices of `slice` rows: ids, then updates, flushing whenever either finds the table full.
fn combine_raw(c: &mut Combiner, input: &Groups, values: &[i64], slice: usize) -> Sent {
    let quarters: Vec<f64> = values.iter().map(|&v| v as f64 / 4.0).collect();
    let present = vec![1; values.len()];
    let (mut sent, mut ids) = (Sent::default(), vec![0; slice]);
    let mut at = 0;
    while at < input.len() {
        let end = (at + slice).min(input.len());
        c.pass((end - at) as u64);
        while at < end {
            let keys = input.batch(at..end);
            let mut local = locally(c);
            let groups = local
                .group_ids(keys.key_offsets, keys.keys, keys.hashes, &mut ids)
                .unwrap();
            let n = groups.count();
            let ints = Input::Int {
                values: IntRows::I64(&values[at..at + n]),
                present: &present[at..at + n],
            };
            let floats = Input::Float {
                values: FloatRows::F64(&quarters[at..at + n]),
                present: &present[at..at + n],
            };
            let inputs = [(Input::Rows, 0), (ints, 0), (floats, 0), (ints, 0)];
            at += groups.update(EachRow::new(n).rows(n), &inputs).unwrap();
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
fn ids_wait_while_a_flush_is_being_sent() {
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
        given(&mut c, keys.key_offsets, keys.keys, keys.hashes, &mut ids),
        Ok(fifth)
    );
    c.flush();
    assert_eq!(
        given(&mut c, keys.key_offsets, keys.keys, keys.hashes, &mut ids),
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
    assert_eq!(
        given(&mut c, keys.key_offsets, keys.keys, keys.hashes, &mut whole),
        Ok(40)
    );
    let mut parts = [0; 40];
    let mut c = Combiner::new(config(64, 1)).unwrap();
    for (from, to) in [(0, 17), (17, 40)] {
        let offsets = &keys.key_offsets[from..=to];
        assert_eq!(
            given(
                &mut c,
                offsets,
                keys.keys,
                &keys.hashes[from..to],
                &mut parts[from..]
            ),
            Ok(to - from)
        );
    }
    assert_eq!(parts, whole);
    assert_eq!(given(&mut c, &[], keys.keys, &[], &mut []), Ok(0));
}

#[test]
fn sketches_stay_on_the_local_path() {
    let c = Combiner::new(CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..config(16, 2)
    })
    .unwrap();
    assert!(!c.forwarding());
}

#[test]
fn forward_frames_merge_to_the_same_groups_as_local() {
    let s = numbers();
    let input = number_rows(7, 2500, 400);
    let expect = merged(&s, [input.all()]);
    for (groups, slice) in [(4096, 2500), (40, 9), (1, 1)] {
        let mut local = Combiner::new(number_config(groups, 5)).unwrap();
        let mut forward = Combiner::new(CombinerConfig {
            mode: CombineMode::PartitionForward,
            ..number_config(groups, 5)
        })
        .unwrap();
        assert!(forward.forwarding());
        for (name, sent) in [
            ("local", combine(&mut local, &input, slice)),
            ("forward", combine(&mut forward, &input, slice)),
        ] {
            let got = merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all()));
            assert_eq!(got, expect, "{name}, {groups} groups, slices of {slice}");
        }
        assert!(!local.forwarding());
        let mut owner = BTreeMap::new();
        for (p, g, _) in decoded(
            &s,
            &combine(
                &mut Combiner::new(number_config(groups, 5)).unwrap(),
                &input,
                slice,
            ),
        ) {
            for i in 0..g.len() {
                owner.insert(g.key(i).to_vec(), p);
            }
        }
        for (p, g, _) in decoded(
            &s,
            &combine(
                &mut Combiner::new(CombinerConfig {
                    mode: CombineMode::PartitionForward,
                    ..number_config(groups, 5)
                })
                .unwrap(),
                &input,
                slice,
            ),
        ) {
            for i in 0..g.len() {
                assert_eq!(*owner.get(g.key(i)).unwrap(), p);
            }
        }
    }
}

#[test]
fn unique_keys_switch_to_forward_under_adaptive() {
    let s = numbers();
    let unique = number_rows(8, 200, 200);
    let expect = merged(&s, [unique.all()]);
    let mut c = Combiner::new(CombinerConfig {
        mode: CombineMode::Adaptive,
        ..number_config(16, 3)
    })
    .unwrap();
    assert!(!c.forwarding());
    let sent = combine(&mut c, &unique, 50);
    assert!(c.forwarding(), "{:?}", c.stats());
    assert_eq!(
        merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all())),
        expect
    );
}

#[test]
fn sketches_keep_adaptive_on_the_local_path() {
    let unique = rows(8, 200, 200);
    let mut c = Combiner::new(CombinerConfig {
        mode: CombineMode::Adaptive,
        ..config(16, 3)
    })
    .unwrap();
    let sent = combine(&mut c, &unique, 50);
    assert!(!c.forwarding(), "{:?}", c.stats());
    let s = schema();
    assert_eq!(
        merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all())),
        merged(&s, [unique.all()])
    );
}

/// Rows forwarded in any order, more than one sort holds, go out once each and merge to the
/// same groups as local add.
#[test]
fn forwarded_rows_resume_when_the_order_fills_and_merge_like_local() {
    let s = numbers();
    let mut rng = Rng::new(11);
    let picked: Vec<(i64, i64)> = (0..800)
        .map(|_| (rng.below(80) as i64, rng.below(1000) as i64 - 500))
        .collect();
    let input = number_rows_of(picked.iter().map(|&(k, v)| (k, WORDS[k as usize % 3], v)));
    let raw = Raw::of_values(picked.iter().map(|&(_, v)| v).collect(), vec![1; 800]);
    let expect = merged(&s, [input.all()]);
    for kept in [
        (0..800).collect::<Vec<u32>>(),
        (0..800).rev().collect(),
        (0..800).filter(|r| r % 3 != 1).collect(),
    ] {
        let mut c = Combiner::new(CombinerConfig {
            mode: CombineMode::PartitionForward,
            ..number_config(64, 5)
        })
        .unwrap();
        let inputs = raw.inputs();
        let rows = forwarded(&input, &raw, &inputs);
        let mut sent = Sent::default();
        c.pass(kept.len() as u64);
        forward_rows(&mut c, &rows, &kept, &mut sent);
        drain(&mut c, &mut sent);
        let frames = decoded(&s, &sent);
        let frame_rows: usize = frames.iter().map(|(_, g, _)| g.len()).sum();
        assert_eq!(frame_rows, kept.len(), "each kept row once");
        assert_eq!(c.stats().sent.rows, kept.len() as u64);
        assert_eq!(
            frames.iter().map(|(_, _, passed)| passed).sum::<u64>(),
            kept.len() as u64
        );
        let only: Vec<Groups> = vec![{
            let mut g = Groups::of(&s);
            for &r in &kept {
                g.push(input.key(r as usize), input.row(r as usize));
            }
            g
        }];
        let want = merged(&s, only.iter().map(Groups::all));
        assert_eq!(merged(&s, frames.iter().map(|(_, g, _)| g.all())), want);
        if kept.len() == 800 {
            assert_eq!(want, expect);
        }
    }
}

/// A forwarded drain under backpressure: a short buffer takes nothing and moves nothing on,
/// and the frame a whole one then takes is the one a combiner never held back sends.
#[test]
fn forwarded_frames_go_out_once_under_backpressure() {
    let s = numbers();
    let input = number_rows(13, 3000, 2000);
    let raw = Raw::of(&input);
    let inputs = raw.inputs();
    let rows = forwarded(&input, &raw, &inputs);
    let config = CombinerConfig {
        mode: CombineMode::PartitionForward,
        frame_bytes: 4 << 10,
        ..number_config(1024, 7)
    };
    let (mut own, mut lent) = (
        Combiner::new(config.clone()).unwrap(),
        Combiner::new(config.clone()).unwrap(),
    );
    let mut short = vec![0; config.frame_bytes - 1];
    let (mut own_sent, mut lent_sent) = (Sent::default(), Sent::default());
    let all: Vec<u32> = (0..input.len() as u32).collect();
    let mut at = 0u32;
    while (at as usize) < input.len() {
        own.pass(1);
        lent.pass(1);
        let stopped = forwarding(&mut own)
            .forward(&rows, &all[at as usize..])
            .unwrap();
        assert_eq!(
            forwarding(&mut lent)
                .forward(&rows, &all[at as usize..])
                .unwrap(),
            stopped
        );
        take_frames(&mut own, Some(&rows), &mut own_sent);
        while let Some(p) = lent.next_partition() {
            assert_eq!(lent.next_frame_into(&mut short, Some(&rows)), Ok(None));
            assert_eq!(lent.next_partition(), Some(p));
            assert!(lent.needs_rows());
            take_frame(&mut lent, Some(&rows), &mut lent_sent);
        }
        assert!(!lent.needs_rows());
        at = stopped.unwrap_or(input.len() as u32);
    }
    drain(&mut own, &mut own_sent);
    drain(&mut lent, &mut lent_sent);
    assert_eq!(lent_sent.frames, own_sent.frames);
    let frames = decoded(&s, &own_sent);
    assert_eq!(
        frames.iter().map(|(_, g, _)| g.len()).sum::<usize>(),
        input.len()
    );
    assert_eq!(
        merged(&s, frames.iter().map(|(_, g, _)| g.all())),
        merged(&s, [input.all()])
    );
    // A forwarded drain needs its rows, and taking more rows waits for it.
    let all: Vec<u32> = (0..20).collect();
    forwarding(&mut lent).forward(&rows, &all[..10]).unwrap();
    assert!(matches!(
        next_frame(&mut lent, None),
        Err(CombineError::Internal(_))
    ));
    assert_eq!(
        forwarding(&mut lent).forward(&rows, &all[10..]),
        Err(CombineError::Flushing)
    );
}

/// Forwarded rows of a partition join one frame across batches, which goes once it is full:
/// a batch's few rows of each partition do not each cost a frame. Closing sends the rest, and
/// rows after it open new frames.
#[test]
fn a_partition_s_forwarded_rows_fill_one_frame_across_batches() {
    let s = numbers();
    let input = number_rows(17, 3000, 2500);
    let raw = Raw::of(&input);
    let inputs = raw.inputs();
    let rows = forwarded(&input, &raw, &inputs);
    let config = CombinerConfig {
        mode: CombineMode::PartitionForward,
        frame_bytes: 4 << 10,
        ..number_config(1024, 4)
    };
    let mut c = Combiner::new(config.clone()).unwrap();
    let mut sent = Sent::default();
    let all: Vec<u32> = (0..input.len() as u32).collect();
    // 20 rows a batch: 5 a partition.
    for batch in all.chunks(20).take(100) {
        c.pass(batch.len() as u64);
        forward_rows(&mut c, &rows, batch, &mut sent);
    }
    let full = sent.len();
    assert!(full > 0 && full < 100, "{full} frames of 100 batches");
    // Room for keys as long as its first rows' leaves some unused when later keys are longer
    // or shorter.
    assert!(
        sent.iter()
            .all(|(_, payload)| HEADER_BYTES + payload.len() > config.frame_bytes * 2 / 3),
        "a frame goes once full"
    );
    assert!(!c.is_empty(), "frames are open");
    c.close();
    let mut closing = Vec::new();
    while let Some(p) = c.next_partition() {
        assert!(!c.needs_rows(), "closing reads no batch");
        closing.push(p);
        take_frame(&mut c, None, &mut sent);
    }
    // A frame that filled with its batch's last rows closed then.
    assert!(
        !closing.is_empty() && closing.is_sorted() && closing.windows(2).all(|w| w[0] != w[1]),
        "each open frame closes once: {closing:?}"
    );
    assert!(c.is_empty());
    for batch in all[2000..].chunks(20) {
        c.pass(batch.len() as u64);
        forward_rows(&mut c, &rows, batch, &mut sent);
    }
    drain(&mut c, &mut sent);
    let frames = decoded(&s, &sent);
    let kept: Vec<u32> = all[..2000].iter().chain(&all[2000..]).copied().collect();
    assert_eq!(
        frames.iter().map(|(_, g, _)| g.len()).sum::<usize>(),
        kept.len(),
        "each row once"
    );
    assert_eq!(
        frames.iter().map(|(_, _, passed)| passed).sum::<u64>(),
        kept.len() as u64
    );
    assert_eq!(
        merged(&s, frames.iter().map(|(_, g, _)| g.all())),
        merged(&s, [input.all()])
    );
}

/// A frame open without a column's presence closes for rows with a NULL there, which open the
/// next; rows without one join a frame that sends it. Either way the groups are the batches'.
#[test]
fn a_frame_closes_for_rows_whose_nulls_it_does_not_send() {
    let s = numbers();
    let input = number_rows(19, 30, 30);
    let values: Vec<i64> = (0..30).collect();
    let (whole, holed) = (
        Raw::of_values(values.clone(), vec![1; 30]),
        Raw::of_values(values, (0..30).map(|i| u8::from(i != 15)).collect()),
    );
    let (whole_inputs, holed_inputs) = (whole.inputs(), holed.inputs());
    let batches = [
        (forwarded(&input, &whole, &whole_inputs), 0..10),
        (forwarded(&input, &holed, &holed_inputs), 10..20),
        (forwarded(&input, &whole, &whole_inputs), 20..30),
    ];
    let config = CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..number_config(64, 1)
    };
    let mut c = Combiner::new(config.clone()).unwrap();
    let mut sent = Sent::default();
    for (rows, batch) in &batches {
        let kept: Vec<u32> = batch.clone().map(|r| r as u32).collect();
        c.pass(kept.len() as u64);
        forward_rows(&mut c, rows, &kept, &mut sent);
    }
    drain(&mut c, &mut sent);
    let frames = decoded(&s, &sent);
    let held: Vec<usize> = frames.iter().map(|(_, g, _)| g.len()).collect();
    assert_eq!(held, [10, 20]);
    // As each batch alone sends them.
    let mut alone = Sent::default();
    for (rows, batch) in &batches {
        let mut c = Combiner::new(config.clone()).unwrap();
        let kept: Vec<u32> = batch.clone().map(|r| r as u32).collect();
        forward_rows(&mut c, rows, &kept, &mut alone);
        drain(&mut c, &mut alone);
    }
    assert_eq!(
        merged(&s, frames.iter().map(|(_, g, _)| g.all())),
        merged(&s, decoded(&s, &alone).iter().map(|(_, g, _)| g.all()))
    );
}

#[test]
fn mixed_local_and_forward_frames_merge_to_local() {
    let s = numbers();
    let input = number_rows(12, 600, 80);
    let expect = merged(&s, [input.all()]);
    let mut local = Combiner::new(number_config(64, 4)).unwrap();
    local.pass(300);
    let mut sent = Sent::default();
    let mut at = 0;
    while at < 300 {
        at += add(&mut local, &input, at..300).unwrap();
        if at < 300 {
            drain(&mut local, &mut sent);
        }
    }
    drain(&mut local, &mut sent);
    let mut forward = Combiner::new(CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..number_config(64, 4)
    })
    .unwrap();
    assert!(forward.forwarding());
    let raw = Raw::of(&input);
    let inputs = raw.inputs();
    forward.pass(300);
    let kept: Vec<u32> = (300..600).collect();
    forward_rows(
        &mut forward,
        &forwarded(&input, &raw, &inputs),
        &kept,
        &mut sent,
    );
    drain(&mut forward, &mut sent);
    let got = merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all()));
    assert_eq!(got, expect);
}

#[test]
fn forwarded_nulls_match_local_update() {
    let s = numbers();
    let input = number_rows_of([(1, &b"a"[..], 10), (1, &b"a"[..], 20), (2, &b"b"[..], 3)]);
    let values = Raw::of_values(vec![10, 20, 3], vec![1, 0, 1]);
    let raw = values.inputs();
    let keys = input.all();
    let mut ids = [0u32; 3];
    let mut local = Combiner::new(number_config(8, 3)).unwrap();
    local.pass(3);
    let mut combining = locally(&mut local);
    let groups = combining
        .group_ids(keys.key_offsets, keys.keys, keys.hashes, &mut ids)
        .unwrap();
    assert_eq!(groups.update(EachRow::new(3).rows(3), &raw), Ok(3));
    let mut local_sent = Sent::default();
    drain(&mut local, &mut local_sent);
    let mut forward = Combiner::new(CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..number_config(8, 3)
    })
    .unwrap();
    forward.pass(3);
    let mut forward_sent = Sent::default();
    let rows = forwarded(&input, &values, &raw);
    forward_rows(&mut forward, &rows, &[0, 1, 2], &mut forward_sent);
    drain(&mut forward, &mut forward_sent);
    assert_eq!(
        merged(
            &s,
            decoded(&s, &forward_sent).iter().map(|(_, g, _)| g.all())
        ),
        merged(&s, decoded(&s, &local_sent).iter().map(|(_, g, _)| g.all()))
    );
}

/// COUNT(*) and SUM of a 32-bit column over `parts` key parts, those in `strings` strings.
fn counted(key_kinds: &[KeyKind]) -> Schema {
    Schema::new(
        key_kinds,
        vec![
            spec(AggKind::CountStar, Agg::Count),
            spec(AggKind::Sum, Agg::SumInt),
        ],
    )
    .unwrap()
}

/// [`adapt_nulls`] of values none of which is NULL.
fn adapt(s: &Schema, keys: &[Vec<Part>]) -> (bool, u64, u64) {
    adapt_nulls(s, keys, |_| false)
}

/// Adaptive over a row of each of `keys`, its value NULL where `null(row)`, 50 a batch and a
/// table of 64 groups, until it switches: whether it did, the groups it sent, and the rows that
/// went into them.
fn adapt_nulls(s: &Schema, keys: &[Vec<Part>], null: impl Fn(usize) -> bool) -> (bool, u64, u64) {
    let mut input = Groups::of(s);
    let mut key = vec![0; s.max_key_bytes()];
    for parts in keys {
        let len = put_key(s, parts, &mut key).unwrap();
        input.push(&key[..len], &vec![0; s.row_words()]);
    }
    let stored = input.stored(s.packing());
    let mut c = Combiner::new(CombinerConfig {
        schema: s.clone(),
        key_bytes: 64 * s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes(),
        groups: 64,
        partitions: 4,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::Adaptive,
    })
    .unwrap();
    let (ones, mut ids) = (vec![1i32; 50], vec![0; 50]);
    let present: Vec<u8> = (0..keys.len()).map(|row| u8::from(!null(row))).collect();
    let (mut sent, mut at) = (Sent::default(), 0);
    while at < keys.len() && !c.forwarding() {
        let end = (at + 50).min(keys.len());
        let batch = stored.batch(at..end);
        let mut local = locally(&mut c);
        let groups = local
            .group_ids(batch.key_offsets, batch.keys, batch.hashes, &mut ids)
            .unwrap();
        let n = groups.count();
        let sum = Input::Int {
            values: IntRows::I32(&ones[..n]),
            present: &present[at..at + n],
        };
        groups
            .update(EachRow::new(n).rows(n), &[(Input::Rows, 0), (sum, 0)])
            .unwrap();
        at += n;
        if at < end {
            c.flush();
            take_frames(&mut c, None, &mut sent);
        }
    }
    // A switch follows a flush; a combiner still local sends its last groups too.
    if !c.forwarding() {
        drain(&mut c, &mut sent);
    }
    let groups = sent
        .iter()
        .map(|(_, f)| open(f, s, Origin::Outside).unwrap().rows as u64)
        .sum();
    (c.forwarding(), groups, c.stats().rows)
}

/// Mixed hot and unique keys, a hot key in every `hot`: half or a third of the rows.
fn mixed(n: usize, hot: usize, key: impl Fn(i64) -> Vec<Part<'static>>) -> Vec<Vec<Part<'static>>> {
    let mut rng = Rng::new(5);
    (0..n)
        .map(|i| match i % hot {
            0 => key(rng.below(8) as i64),
            _ => key(1000 + i as i64),
        })
        .collect()
}

/// Groups of a COUNT and a SUM take more bytes than the rows they fold when half the keys or
/// more are new: Adaptive forwards then, though the groups are under four fifths of the rows.
#[test]
fn mixed_number_keys_forward_once_states_outweigh_rows() {
    for (s, keys) in [
        (
            counted(&[KeyKind::Int]),
            mixed(2000, 2, |k| vec![Part::Int(k)]),
        ),
        (
            counted(&[KeyKind::Int; 2]),
            mixed(2000, 3, |k| vec![Part::Int(k % 7), Part::Int(k)]),
        ),
    ] {
        let (forwarding, groups, rows) = adapt(&s, &keys);
        assert!(forwarding, "{groups} groups of {rows} rows");
        assert!(5 * groups < 4 * rows, "{groups} groups of {rows} rows");
    }
}

/// The row each input switches after, as the first version of the rule gave them: a change of how
/// the rule counts must not move one. `None` stays local to its end.
#[test]
fn adaptive_switches_after_the_same_row_as_ever() {
    let int = |k: i64| vec![Part::Int(k)];
    // Rows that fold four to a group, then none that do.
    let folding = |rows: i64| -> Vec<Vec<Part>> {
        let key = |i| if i < rows { i / 4 } else { i };
        (0..20_000).map(|i| int(key(i))).collect()
    };
    let never = |_| false;
    let switched = |keys: &[Vec<Part>], null: fn(usize) -> bool| {
        let (forwarding, _, rows) = adapt_nulls(&counted(&[KeyKind::Int]), keys, null);
        forwarding.then_some(rows)
    };
    let rows = [
        // Early: the first flush past the window.
        switched(&folding(0), never),
        switched(&mixed(20_000, 2, int), never),
        // Late: what the rows that fold saved is spent first.
        switched(&folding(200), never),
        switched(&folding(460), never),
        switched(&folding(5_000), never),
        // A NULL in a filling's first update adds a byte to each of its rows, one after none.
        switched(&folding(600), |row| row % 100 < 50),
        switched(&folding(600), |row| row % 100 >= 50),
        // Never.
        switched(&folding(20_000), never),
        switched(&mixed(20_000, 1, int), never),
    ];
    assert_eq!(rows[..2], [64, 113].map(Some), "early");
    let late = [342, 729, 7_270, 962, 898].map(Some);
    assert_eq!(rows[2..7], late, "late");
    assert_eq!(rows[7..], [None, None], "never");
}

/// Keys in runs fold to few groups, and a long text key costs a Raw row as much as a group:
/// Adaptive stays local for both.
#[test]
fn runs_and_text_keys_stay_local() {
    const LONG: &[u8] = b"a text key as long as a typical URL's path and its query string";
    let runs: Vec<Vec<Part>> = (0..2000).map(|i| vec![Part::Int(i / 8)]).collect();
    let (forwarding, groups, rows) = adapt(&counted(&[KeyKind::Int]), &runs);
    assert!(
        !forwarding && 8 * groups == rows,
        "{groups} groups of {rows} rows"
    );
    let text = mixed(2000, 2, |k| vec![Part::Int(k), Part::Bytes(LONG)]);
    let (forwarding, groups, rows) = adapt(&counted(&[KeyKind::Int, KeyKind::String]), &text);
    assert!(!forwarding, "{groups} groups of {rows} rows");
    assert!(2 * groups > rows, "{groups} groups of {rows} rows");
}

/// Equal keys in long runs: Adaptive sees updates in the first window and stays local;
/// forced forward still merges to the same groups.
#[test]
fn clustered_runs_stay_local_under_adaptive() {
    let s = numbers();
    let input = number_rows_of((0..2000).map(|i| {
        let k = i / 50;
        (k as i64, WORDS[k as usize % 3], i as i64)
    }));
    let expect = merged(&s, [input.all()]);
    let mut adaptive = Combiner::new(CombinerConfig {
        mode: CombineMode::Adaptive,
        ..number_config(64, 4)
    })
    .unwrap();
    let sent = combine(&mut adaptive, &input, 200);
    assert!(!adaptive.forwarding(), "{:?}", adaptive.stats());
    assert_eq!(
        merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all())),
        expect
    );
    let mut forward = Combiner::new(CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..number_config(64, 4)
    })
    .unwrap();
    let sent = combine(&mut forward, &input, 200);
    assert!(forward.forwarding());
    assert_eq!(
        merged(&s, decoded(&s, &sent).iter().map(|(_, g, _)| g.all())),
        expect
    );
}

#[test]
fn the_table_is_counted_at_its_fullest_and_once_dropped() {
    let s = numbers();
    let local = number_config(16, 3);
    let mut c = Combiner::new(local.clone()).unwrap();
    combine(&mut c, &number_rows(5, 200, 30), 50);
    let table = c.stats().table;
    assert_eq!((table.tables, table.groups, table.capacity), (1, 16, 16));
    let order = 2 * 4 * 16;
    assert_eq!(
        table.order,
        table::Bytes {
            allocated: order,
            live: order
        }
    );
    // Everything `bytes_for` counts but the partitions' starts and open frames, a group's
    // row, the list of the table's columns, and how a Raw frame's inputs are laid out.
    let rest = 4 * (3 + 1)
        + 3 * size_of::<Option<Open>>() as u64
        + 8 * s.row_words() as u64
        + s.columns().heap_bytes() as u64
        + crate::raw::Shape::bytes_for(s.aggs().len()) as u64;
    assert_eq!(
        table.total().allocated + rest,
        Combiner::bytes_for(&local).unwrap() as u64
    );
    // A table dropped for forwarding is counted as it was; forwarding from open has none.
    let adaptive = CombinerConfig {
        mode: CombineMode::Adaptive,
        ..local.clone()
    };
    let mut c = Combiner::new(adaptive).unwrap();
    combine(&mut c, &number_rows(8, 200, 200), 50);
    assert!(c.forwarding());
    assert_eq!((c.stats().table.tables, c.stats().table.groups), (1, 16));
    let forward = CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..local
    };
    let c = Combiner::new(forward).unwrap();
    assert_eq!(c.stats().table, TableMemory::default());
}

/// Forwarding does not allocate the group table.
#[test]
fn forward_skips_the_group_table() {
    let local = number_config(1 << 16, 8);
    let forward = CombinerConfig {
        mode: CombineMode::PartitionForward,
        ..local.clone()
    };
    let local_bytes = Combiner::bytes_for(&local).unwrap();
    let forward_bytes = Combiner::bytes_for(&forward).unwrap();
    assert!(
        forward_bytes < local_bytes / 2,
        "forward {forward_bytes} local {local_bytes}"
    );
    assert!(Combiner::new(forward).unwrap().forwarding());
}
