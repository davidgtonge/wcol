//! The oracle, and what the reducer's output is compared with it by.

use std::collections::BTreeMap;

use crate::inputs::{Approx, Keys, Label, DISTINCT_KINDS};
use crate::partials::{
    distinct_counts_snapshot, finalize_groups, merge_partial_snapshots, snapshot_of, PartialGroup,
    PartialKeyPart, PartialSnapshot,
};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{HEADER_BYTES, MAX_PAYLOAD};
use wcol_aggregate::{Cut, Limit};
use wcol_data::wcs::{FRAME_END, FRAME_PARTIAL};

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Int(i128),
    FloatBits(u64),
    /// A sketch's bytes, as the oracle encodes it.
    Sketch(Vec<u8>),
}

/// DuckDB's order makes every NaN equal and `-0.0` equal to `0.0`, so which of them a merge
/// keeps is unspecified: compare one representative of each.
fn float(v: f64) -> Value {
    Value::FloatBits(one_float(v).to_bits())
}

/// One NaN, and `0.0` for `-0.0`.
pub(crate) fn one_float(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
}

pub(crate) type Summary = BTreeMap<Vec<PartialKeyPart>, Vec<(u64, Option<Value>)>>;

/// What finalisation reads from each stat.
fn summarize(aggs: &[Agg], groups: &[PartialGroup], into: &mut Summary) {
    for group in groups {
        assert_eq!(group.stats.len(), aggs.len());
        let stats = aggs
            .iter()
            .zip(&group.stats)
            .map(|(agg, s)| {
                let value = match (s.count, agg) {
                    (0, _) | (_, Agg::Count) => None,
                    (_, Agg::SumInt) => Some(Value::Int(s.sum_i)),
                    (_, Agg::MinInt) => Some(Value::Int(s.min_i)),
                    (_, Agg::MaxInt) => Some(Value::Int(s.max_i)),
                    (_, Agg::SumFloat) => Some(float(s.sum_f)),
                    (_, Agg::MinFloat) => Some(float(s.min_f)),
                    (_, Agg::MaxFloat) => Some(float(s.max_f)),
                    (_, Agg::Sketch) => {
                        let mut bytes = Vec::new();
                        s.sketch.as_ref().expect("a sketch").encode(&mut bytes);
                        Some(Value::Sketch(bytes))
                    }
                    (_, Agg::MinText | Agg::MaxText | Agg::Codeviation) => {
                        unreachable!("no simulated text state or codeviation")
                    }
                };
                (s.count, value)
            })
            .collect();
        assert!(
            into.insert(group.key.clone(), stats).is_none(),
            "group sent twice"
        );
    }
}

pub(crate) fn oracle(aggs: &[Agg], payloads: &[PartialSnapshot]) -> (Summary, u64) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let mut summary = Summary::new();
    summarize(aggs, &merged.groups, &mut summary);
    (summary, merged.passed_rows)
}

/// The groups of `all` a reducer under `limit` outputs: with a rank and a limit below
/// `u32::MAX`, the `offset + limit` (each clamped to `u32`) first in rank order; every group
/// when that is 0 or covers them. Rank order is the highest count first, then each part of the
/// tie order ascending with NULLs last (integers signed, floats in DuckDB's order, strings by
/// bytes), then the smaller canonical key. A cut to the least ranks by the tie order alone.
fn ranked(keys: Keys, all: &Summary, limit: &Limit) -> Summary {
    let clamp = |n: u64| u64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let (rank, fetch) = match (limit.cut, limit.fetch.map(clamp)) {
        (Cut::Rank(rank), Some(fetch)) => (Some(rank), fetch),
        (Cut::Least, Some(fetch)) => (None, fetch),
        _ => return all.clone(),
    };
    let keep = clamp(limit.skip) + fetch;
    if fetch == u64::from(u32::MAX) || keep == 0 {
        return all.clone();
    }
    let mut order: Vec<_> = all
        .iter()
        .map(|(key, stats)| {
            let ties = tie_values(&limit.ties, key);
            (
                std::cmp::Reverse(rank.map_or(0, |rank| stats[rank].0)),
                ties,
                keys.canonical(key),
                key,
            )
        })
        .collect();
    order.sort();
    order
        .into_iter()
        .take(keep as usize)
        .map(|(.., key)| (key.clone(), all[key].clone()))
        .collect()
}

/// A ranked reducer's output `got` against the oracle's groups `all`: each group it outputs as
/// the oracle has it, and among them the top ones. A reducer that spilled outputs the top of
/// each partition it rebuilt, which the finalizer cuts again.
pub(crate) fn assert_top(keys: Keys, got: &Summary, all: &Summary, limit: &Limit, case: &str) {
    let wrong: Vec<_> = got
        .iter()
        .filter(|(k, v)| all.get(*k) != Some(*v))
        .take(3)
        .collect();
    assert!(
        wrong.is_empty(),
        "{case}: not as the oracle has them: {wrong:?}"
    );
    assert_same(&ranked(keys, got, limit), &ranked(keys, all, limit), case);
}

/// `key`'s parts `parts`, each as it sorts: NULL last, then its value.
fn tie_values(parts: &[usize], key: &[PartialKeyPart]) -> Vec<(bool, i128, u64, Vec<u8>)> {
    let value = |part: &PartialKeyPart| match part {
        PartialKeyPart::Null => (true, 0, 0, Vec::new()),
        PartialKeyPart::Int(v) => (false, *v, 0, Vec::new()),
        PartialKeyPart::Float(bits) => (false, 0, float_order(*bits), Vec::new()),
        PartialKeyPart::Bytes(b) => (false, 0, 0, b.clone()),
    };
    parts.iter().map(|&p| value(&key[p])).collect()
}

/// DuckDB's DOUBLE order as a `u64`, as the finalizer sorts: `-0.0` with `0.0`, NaN last.
fn float_order(bits: u64) -> u64 {
    let bits = one_float(f64::from_bits(bits)).to_bits();
    match bits >> 63 {
        1 => !bits,
        _ => bits | 1 << 63,
    }
}

/// The output of a reducer of `schema`: Partial frames, read as the oracle reads them, then
/// exactly one End frame.
fn output_snapshots(schema: &Schema, bytes: &[u8]) -> Vec<PartialSnapshot> {
    let mut snaps = Vec::new();
    let mut at = 0;
    loop {
        let header = &bytes[at..at + HEADER_BYTES];
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        assert!(len <= MAX_PAYLOAD);
        let payload = &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len];
        at += HEADER_BYTES + len;
        match header[5] {
            FRAME_PARTIAL => snaps.push(snapshot_of(schema.output(), payload).unwrap()),
            FRAME_END => break,
            other => panic!("unexpected output frame {other}"),
        }
    }
    assert_eq!(at, bytes.len(), "bytes after End");
    snaps
}

/// The output of a reducer of `schema` summarised, its passed rows, and its Partial frames.
pub(crate) fn read_output(schema: &Schema, bytes: &[u8]) -> (Summary, u64, usize) {
    let snaps = output_snapshots(schema, bytes);
    let mut summary = Summary::new();
    for snap in &snaps {
        summarize(schema.output().aggs(), &snap.groups, &mut summary);
    }
    let passed = snaps.iter().map(|snap| snap.passed_rows).sum();
    (summary, passed, snaps.len())
}

/// The label of each Partial frame of the reducer's output.
pub(crate) fn output_labels(schema: &Schema, bytes: &[u8]) -> Vec<Label> {
    let snaps = output_snapshots(schema, bytes);
    let label = |snap: &PartialSnapshot| (snap.limit, snap.offset, snap.order_groups_by_count);
    snaps.iter().map(label).collect()
}

/// The groups the oracle outputs for these pair partials: it merges them, then folds
/// each group's pairs. Also how many pairs there are.
pub(crate) fn distinct_oracle(payloads: &[PartialSnapshot]) -> (Summary, u64, usize) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let folded = distinct_counts_snapshot(&merged).unwrap();
    let aggs: Vec<Agg> = DISTINCT_KINDS[..merged.aggs.len()]
        .iter()
        .map(|&(_, _, agg)| agg)
        .collect();
    let mut summary = Summary::new();
    summarize(&aggs, &folded.groups, &mut summary);
    (summary, folded.passed_rows, merged.groups.len())
}

/// What the reducer must output for these partials, their passed rows, and the rows the reducer
/// holds: groups, or pairs.
///
/// A2 to A4: the oracle's merge, its sketches byte for byte. Pairs: the oracle's final answer
/// (`finalize_groups`), as the reducer's output must finalize to it. Not the oracle's reducer,
/// whose fold (`distinct_counts_snapshot`) replaces a sketch with its estimate and drops it, so
/// the finalizer then estimates an empty sketch.
pub(crate) fn approx_oracle(shape: Approx, payloads: &[PartialSnapshot]) -> (Summary, u64, usize) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let mut summary = Summary::new();
    match shape {
        Approx::Pairs => summarize(
            &[Agg::Count; 2],
            &finalize_groups(&merged).unwrap(),
            &mut summary,
        ),
        _ => summarize(&shape.aggs(), &merged.groups, &mut summary),
    }
    (summary, merged.passed_rows, merged.groups.len())
}

/// The reducer's output as [`approx_oracle`] states it, and its passed rows.
pub(crate) fn approx_output(shape: Approx, bytes: &[u8]) -> (Summary, u64) {
    let Approx::Pairs = shape else {
        let (summary, passed, _) = read_output(&shape.schema(), bytes);
        return (summary, passed);
    };
    let snaps = output_snapshots(&shape.schema(), bytes);
    let mut summary = Summary::new();
    for snap in &snaps {
        summarize(
            &[Agg::Count; 2],
            &finalize_groups(snap).unwrap(),
            &mut summary,
        );
    }
    (summary, snaps.iter().map(|snap| snap.passed_rows).sum())
}

pub(crate) fn assert_same(got: &Summary, expect: &Summary, case: &str) {
    let missing: Vec<_> = expect
        .keys()
        .filter(|k| !got.contains_key(*k))
        .take(3)
        .collect();
    let extra: Vec<_> = got
        .keys()
        .filter(|k| !expect.contains_key(*k))
        .take(3)
        .collect();
    let differ: Vec<_> = expect
        .iter()
        .filter(|(k, v)| got.get(*k).is_some_and(|g| g != *v))
        .take(3)
        .map(|(k, v)| (k, v, &got[k]))
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty() && differ.is_empty(),
        "{case}: {} vs {} groups; missing {missing:?}; extra {extra:?}; differ {differ:?}",
        got.len(),
        expect.len()
    );
}
