use wcol_reducer_v2::schema::{AggSpec, APPROX_DISTINCT, COUNT_DISTINCT};

use super::*;
use wcol_engine::for_v2::query::KIND_APPROX_DISTINCT;

fn spec(kind: u8, agg: Agg) -> AggSpec {
    AggSpec {
        kind,
        column: 1,
        agg,
    }
}

/// GROUP BY (int, string, float) with COUNT(*), SUM of an int, MAX of a float, approx distinct.
fn schema() -> Schema {
    let specs = vec![
        spec(0, Agg::Count),
        spec(2, Agg::SumInt),
        spec(5, Agg::MaxFloat),
        spec(APPROX_DISTINCT, Agg::Sketch),
    ];
    Schema::new(3, 0b100, 0b010, specs).unwrap()
}

fn stat(count: u64, int: bool) -> PartialStat {
    PartialStat {
        count,
        flags: if int && count > 0 { INT_FLAGS } else { 0 },
        sum_i: 0,
        sum_f: 0.0,
        min_i: 0,
        max_i: 0,
        min_f: 0.0,
        max_f: 0.0,
        sketch: None,
    }
}

fn sketch_of(values: impl Iterator<Item = i64>) -> Hll {
    let mut hll = Hll::new();
    values.for_each(|v| hll.insert_i64(v));
    hll
}

/// `n` groups: NULLs, a `-0.0`, long strings, empty and dense sketches.
fn snapshot(n: usize) -> PartialSnapshot {
    let groups = (0..n)
        .map(|i| {
            let count = (i % 4) as u64;
            let key = vec![
                if i % 9 == 0 {
                    PartialKeyPart::Null
                } else {
                    PartialKeyPart::Int(i as i128 - 20)
                },
                PartialKeyPart::Bytes(vec![b'k'; i % 300]),
                PartialKeyPart::Float(if i % 5 == 0 {
                    (-0.0f64).to_bits()
                } else {
                    (i as f64 / 4.0).to_bits()
                }),
            ];
            let sum = PartialStat {
                sum_i: (i as i128) << 66,
                ..stat(count, true)
            };
            let max = PartialStat {
                max_f: -(i as f64),
                ..stat(count, false)
            };
            let values = 0..(i as i64 % 3) * if i % 50 == 1 { 20_000 } else { 7 };
            let distinct = PartialStat {
                sketch: Some(sketch_of(values)),
                ..stat(count, true)
            };
            PartialGroup {
                key,
                stats: vec![stat(count, true), sum, max, distinct],
            }
        })
        .collect();
    PartialSnapshot {
        grouped: true,
        order_groups_by_count: true,
        limit: 9,
        offset: 1,
        passed_rows: 1234,
        aggs: [0, 2, 5, KIND_APPROX_DISTINCT]
            .map(|kind| PartialAggSpec { kind, column: 1 })
            .to_vec(),
        groups,
        key_len: 3,
        key_float_mask: 0b100,
        key_string_mask: 0b010,
    }
}

/// A stat as finalisation reads it: count, integer flag, the aggregate's own field, sketch bytes.
type Read = (u64, bool, u128, Vec<u8>);

/// What finalisation reads of a group: its key, floats canonical, and each stat, all zero when
/// empty.
fn read(aggs: &[Agg], group: &PartialGroup) -> (Vec<PartialKeyPart>, Vec<Read>) {
    let key = group
        .key
        .iter()
        .map(|part| match part {
            PartialKeyPart::Float(bits) if f64::from_bits(*bits) == 0.0 => PartialKeyPart::Float(0),
            part => part.clone(),
        })
        .collect();
    let stats = aggs
        .iter()
        .zip(&group.stats)
        .map(|(g, s)| {
            let own = match g {
                Agg::SumInt => s.sum_i as u128,
                Agg::MinInt => s.min_i as u128,
                Agg::MaxInt => s.max_i as u128,
                Agg::SumFloat => s.sum_f.to_bits().into(),
                Agg::MinFloat => s.min_f.to_bits().into(),
                Agg::MaxFloat => s.max_f.to_bits().into(),
                Agg::Count | Agg::Sketch => 0,
            };
            let mut sketch = Vec::new();
            if let Some(hll) = s.sketch.as_ref().filter(|_| s.count > 0) {
                hll.encode(&mut sketch);
            }
            match s.count {
                0 => (0, false, 0, Vec::new()),
                count => (count, s.flags & 1 != 0, own, sketch),
            }
        })
        .collect();
    (key, stats)
}

#[test]
fn snapshots_round_trip_through_frames_split_where_they_fill() {
    let s = schema();
    let snap = snapshot(400);
    let payloads = frames_of(&s, &snap).unwrap();
    assert!(payloads.len() > 2, "{} frames", payloads.len());
    let back: Vec<PartialSnapshot> = payloads
        .iter()
        .map(|p| snapshot_of(&s, p).unwrap())
        .collect();
    for (i, b) in back.iter().enumerate() {
        assert_eq!((b.limit, b.offset, b.order_groups_by_count), (9, 1, true));
        assert_eq!(b.passed_rows, if i == 0 { 1234 } else { 0 });
        assert_eq!(
            (b.key_len, b.key_float_mask, b.key_string_mask, &b.aggs),
            (3, 0b100, 0b010, &snap.aggs)
        );
    }
    let got: Vec<_> = back
        .iter()
        .flat_map(|b| &b.groups)
        .map(|g| read(s.aggs(), g))
        .collect();
    let expect: Vec<_> = snap.groups.iter().map(|g| read(s.aggs(), g)).collect();
    assert_eq!(got, expect);
}

#[test]
fn a_snapshot_of_no_groups_is_one_empty_frame() {
    let s = schema();
    let snap = PartialSnapshot {
        groups: Vec::new(),
        ..snapshot(0)
    };
    let payloads = frames_of(&s, &snap).unwrap();
    assert_eq!(payloads.len(), 1);
    let back = snapshot_of(&s, &payloads[0]).unwrap();
    assert_eq!((back.groups.len(), back.passed_rows), (0, 1234));
}

#[test]
fn pairs_round_trip() {
    let s = Schema::new(2, 0, 0b01, vec![spec(COUNT_DISTINCT, Agg::Count)]).unwrap();
    let group = |value: i128| PartialGroup {
        key: vec![
            PartialKeyPart::Bytes(b"g".to_vec()),
            PartialKeyPart::Int(value),
        ],
        stats: vec![stat(3, true)],
    };
    let snap = PartialSnapshot {
        grouped: true,
        aggs: vec![PartialAggSpec {
            kind: COUNT_DISTINCT,
            column: 1,
        }],
        groups: vec![group(1), group(2)],
        key_len: 2,
        key_float_mask: 0,
        key_string_mask: 0b01,
        ..snapshot(0)
    };
    let payloads = frames_of(&s, &snap).unwrap();
    let back = snapshot_of(&s, &payloads[0]).unwrap();
    assert_eq!(back.groups, snap.groups);
}

#[test]
fn what_v2_cannot_hold_is_an_error() {
    let s = schema();
    let mut snap = snapshot(3);
    snap.groups[1].key[1] = PartialKeyPart::Int(4);
    assert!(frames_of(&s, &snap).unwrap_err().contains("key"));
    let mut snap = snapshot(3);
    snap.groups[1].stats[1].flags = 0;
    assert!(frames_of(&s, &snap).unwrap_err().contains("SumInt"));
    let mut snap = snapshot(3);
    snap.groups[1].key[0] = PartialKeyPart::Int(1 << 70);
    assert!(frames_of(&s, &snap).is_err());
    let payload = &frames_of(&s, &snapshot(3)).unwrap()[0];
    assert!(snapshot_of(&s, &payload[..payload.len() - 1]).is_err());
}
