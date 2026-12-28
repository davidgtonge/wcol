//! The reducer's differential oracle: a node's groups as plain values, merged and finalised as the
//! old engine merged and finalised its partials before the reducer replaced it, and the partial
//! frames that carry them. Shared by `tests/sim` and `examples/bench.rs`.

#[path = "hll.rs"]
pub mod hll;

use hll::Hll;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::arena::Slot;
use wcol_aggregate::frame;
use wcol_aggregate::frame::Label;
use wcol_aggregate::pack::{Packing, MAX_FIXED};
use wcol_aggregate::schema::{put_key, read_key, AggKind, Part, Schema};
use wcol_aggregate::sketch;
use wcol_aggregate::stream::{HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_aggregate::table::Batch;
use wcol_data::float_key::{canonical_f64, float_key, key_to_f64};

/// How an integer (or count) stat is flagged.
pub const INT_FLAGS: u8 = 1 | 4;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PartialAggSpec {
    pub kind: AggKind,
    pub column: u32,
}

/// A key part, ordered NULL first, then integers, floats by DuckDB's order, and bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum PartialKeyPart {
    Null,
    Int(i128),
    Float(u64),
    Bytes(Vec<u8>),
}

impl PartialKeyPart {
    fn rank(&self) -> u8 {
        match self {
            PartialKeyPart::Null => 0,
            PartialKeyPart::Int(_) => 1,
            PartialKeyPart::Float(_) => 2,
            PartialKeyPart::Bytes(_) => 3,
        }
    }
}

impl Ord for PartialKeyPart {
    fn cmp(&self, other: &Self) -> Ordering {
        use PartialKeyPart::*;
        match (self, other) {
            (Int(a), Int(b)) => a.cmp(b),
            (Float(a), Float(b)) => {
                float_key(f64::from_bits(*a)).cmp(&float_key(f64::from_bits(*b)))
            }
            (Bytes(a), Bytes(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

impl PartialOrd for PartialKeyPart {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// One aggregate's state as the oracle holds it: every field, flag bit 1 marking an integer.
#[derive(Clone, Debug, PartialEq)]
pub struct PartialStat {
    pub count: u64,
    pub flags: u8,
    pub sum_i: i128,
    pub sum_f: f64,
    pub min_i: i128,
    pub max_i: i128,
    pub min_f: f64,
    pub max_f: f64,
    /// `approx_count_distinct` state; `None` for every other aggregate.
    pub sketch: Option<Hll>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PartialGroup {
    pub key: Vec<PartialKeyPart>,
    pub stats: Vec<PartialStat>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PartialSnapshot {
    pub grouped: bool,
    pub order_groups_by_count: bool,
    pub limit: u32,
    pub offset: u32,
    pub passed_rows: u64,
    pub aggs: Vec<PartialAggSpec>,
    pub groups: Vec<PartialGroup>,
    pub key_len: u8,
    pub key_float_mask: u32,
    pub key_string_mask: u32,
}

/// `snap` with its float key parts as a node sends them: one NaN, and `0.0` for `-0.0`.
pub fn canonical_keys(mut snap: PartialSnapshot) -> PartialSnapshot {
    for part in snap.groups.iter_mut().flat_map(|group| &mut group.key) {
        if let PartialKeyPart::Float(bits) = part {
            *bits = canonical_f64(f64::from_bits(*bits)).to_bits();
        }
    }
    snap
}

/// `left` and `right` merged: groups in first-seen order, each key's stats merged.
pub fn merge_partial_snapshots(
    left: &PartialSnapshot,
    right: &PartialSnapshot,
) -> Result<PartialSnapshot, String> {
    let same_query = left.aggs == right.aggs
        && left.grouped == right.grouped
        && left.order_groups_by_count == right.order_groups_by_count
        && (left.limit, left.offset) == (right.limit, right.offset);
    if !same_query {
        return Err("partials of different queries".into());
    }
    let mut merged = left.clone();
    let mut index: HashMap<_, _> = (merged.groups.iter().enumerate())
        .map(|(at, group)| (group.key.clone(), at))
        .collect();
    merged.passed_rows += right.passed_rows;
    for group in &right.groups {
        match index.get(&group.key) {
            Some(&at) => {
                for (stat, more) in merged.groups[at].stats.iter_mut().zip(&group.stats) {
                    merge_stat(stat, more)?;
                }
            }
            None => {
                index.insert(group.key.clone(), merged.groups.len());
                merged.groups.push(group.clone());
            }
        }
    }
    Ok(merged)
}

fn merge_stat(left: &mut PartialStat, right: &PartialStat) -> Result<(), String> {
    if right.count == 0 {
        return Ok(());
    }
    if left.count == 0 {
        *left = right.clone();
        return Ok(());
    }
    if let Some(sketch) = &right.sketch {
        left.sketch.get_or_insert_with(Hll::new).merge(sketch);
    }
    if left.flags & 1 != right.flags & 1 {
        return Err("an integer stat merged with a float one".into());
    }
    left.count += right.count;
    if left.flags & 1 != 0 {
        left.sum_i = left.sum_i.checked_add(right.sum_i).ok_or("sum overflow")?;
        left.min_i = left.min_i.min(right.min_i);
        left.max_i = left.max_i.max(right.max_i);
        (left.sum_f, left.min_f, left.max_f) =
            (left.sum_i as f64, left.min_i as f64, left.max_i as f64);
    } else {
        left.sum_f += right.sum_f;
        left.min_f = key_to_f64(float_key(left.min_f).min(float_key(right.min_f)));
        left.max_f = key_to_f64(float_key(left.max_f).max(float_key(right.max_f)));
    }
    Ok(())
}

fn count_stat(count: u64) -> PartialStat {
    let value = i128::from(count);
    PartialStat {
        count,
        flags: INT_FLAGS,
        sum_i: value,
        sum_f: count as f64,
        min_i: value,
        max_i: value,
        min_f: count as f64,
        max_f: count as f64,
        sketch: None,
    }
}

fn empty_stat() -> PartialStat {
    PartialStat {
        count: 0,
        flags: 0,
        sum_i: 0,
        sum_f: 0.0,
        min_i: 0,
        max_i: 0,
        min_f: f64::NAN,
        max_f: f64::NAN,
        sketch: None,
    }
}

/// A merged snapshot's result groups, before ordering and LIMIT. A COUNT(DISTINCT)'s value,
/// the last key part, is folded away into a count of its non-NULL values; a count stat takes
/// its canonical form and an approx distinct its estimate; and an ungrouped aggregate of no
/// rows is one row of empty stats.
pub fn finalize_groups(snap: &PartialSnapshot) -> Result<Vec<PartialGroup>, String> {
    let distinct = snap
        .aggs
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let only_distinct = snap
        .aggs
        .iter()
        .all(|agg| agg.kind == AggKind::CountDistinct);
    let mut groups = if distinct && !snap.grouped && only_distinct {
        // One cardinality already, or a set of values to count.
        let count = match snap.groups.as_slice() {
            [one] if one.key.is_empty() => one.stats.first().map_or(0, |stat| stat.count),
            groups => groups
                .iter()
                .filter(|group| group.key.last() != Some(&PartialKeyPart::Null))
                .count() as u64,
        };
        let stats = vec![count_stat(count); snap.aggs.len()];
        vec![PartialGroup {
            key: Vec::new(),
            stats,
        }]
    } else if distinct {
        let mut folded: BTreeMap<Vec<PartialKeyPart>, (Vec<PartialStat>, Vec<u64>)> =
            BTreeMap::new();
        for group in &snap.groups {
            let (last, prefix) = group.key.split_last().ok_or("no distinct key part")?;
            let (stats, counts) = folded.entry(prefix.to_vec()).or_insert_with(|| {
                (
                    vec![empty_stat(); snap.aggs.len()],
                    vec![0; snap.aggs.len()],
                )
            });
            for (i, (agg, stat)) in snap.aggs.iter().zip(&group.stats).enumerate() {
                if agg.kind != AggKind::CountDistinct {
                    merge_stat(&mut stats[i], stat)?;
                } else if *last != PartialKeyPart::Null {
                    counts[i] += 1;
                }
            }
        }
        let fold = |(key, (mut stats, counts)): (_, (Vec<PartialStat>, Vec<u64>))| {
            for (i, agg) in snap.aggs.iter().enumerate() {
                if agg.kind == AggKind::CountDistinct {
                    stats[i] = count_stat(counts[i]);
                }
            }
            PartialGroup { key, stats }
        };
        folded.into_iter().map(fold).collect()
    } else {
        snap.groups.clone()
    };
    for group in &mut groups {
        for (agg, stat) in snap.aggs.iter().zip(&mut group.stats) {
            if agg.kind == AggKind::ApproxDistinct {
                let estimate = stat.sketch.as_ref().map_or(0.0, Hll::estimate);
                *stat = count_stat(estimate.round() as u64);
            } else if matches!(agg.kind, AggKind::CountStar | AggKind::Count) && stat.count > 0 {
                *stat = count_stat(stat.count);
            }
        }
    }
    if !snap.grouped && groups.is_empty() {
        let counted = [
            AggKind::CountStar,
            AggKind::Count,
            AggKind::CountDistinct,
            AggKind::ApproxDistinct,
        ];
        let stat = |agg: &PartialAggSpec| match counted.contains(&agg.kind) {
            true => count_stat(0),
            false => empty_stat(),
        };
        let stats = snap.aggs.iter().map(stat).collect();
        groups.push(PartialGroup {
            key: Vec::new(),
            stats,
        });
    }
    Ok(groups)
}

/// A reducer's snapshot with each COUNT(DISTINCT) replaced by its count: the reducer holds
/// every (group, value) pair of its groups, so the count is final there.
pub fn distinct_counts_snapshot(snap: &PartialSnapshot) -> Result<PartialSnapshot, String> {
    if !snap
        .aggs
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct)
    {
        return Ok(snap.clone());
    }
    let key_len = if snap.grouped {
        snap.key_len.saturating_sub(1)
    } else {
        0
    };
    let keep = 1u32
        .checked_shl(key_len.into())
        .map_or(u32::MAX, |bit| bit - 1);
    let count = |agg: &PartialAggSpec| PartialAggSpec {
        kind: if agg.kind == AggKind::CountDistinct {
            AggKind::Count
        } else {
            agg.kind
        },
        column: agg.column,
    };
    Ok(PartialSnapshot {
        aggs: snap.aggs.iter().map(count).collect(),
        groups: finalize_groups(snap)?,
        key_len,
        key_float_mask: snap.key_float_mask & keep,
        key_string_mask: snap.key_string_mask & keep,
        limit: u32::MAX,
        offset: 0,
        ..snap.clone()
    })
}

/// `snapshot`'s groups as the payloads of partial frames of `schema`, each as full as it fits,
/// their keys as `schema`'s tables store them. The first carries the snapshot's passed rows; a
/// snapshot of no groups is one empty frame.
pub fn frames_of(schema: &Schema, snapshot: &PartialSnapshot) -> Result<Vec<Vec<u8>>, String> {
    frames_hashed(schema, snapshot, canonical_hash)
}

/// The hash a scan gives `key`, a canonical key of `schema`.
pub fn canonical_hash(schema: &Schema, key: &[u8]) -> u64 {
    wcol_aggregate::canonical_key_hash(schema, key)
}

/// [`frames_of`], each key carrying `hash` of its canonical bytes: a producer's, or a
/// pathological one. A key past the widths `schema` proves is an error: it has no frame.
pub fn frames_hashed(
    schema: &Schema,
    snapshot: &PartialSnapshot,
    hash: fn(&Schema, &[u8]) -> u64,
) -> Result<Vec<Vec<u8>>, String> {
    let label = Label {
        limit: snapshot.limit,
        offset: snapshot.offset,
        ranked: snapshot.order_groups_by_count,
    };
    let (mut key, mut stored) = (vec![0; schema.max_key_bytes()], [0; MAX_FIXED]);
    let mut pending = Pending::default();
    let (mut payloads, mut frame) = (Vec::new(), vec![0; MAX_FRAME]);
    let mut encode = |pending: &mut Pending, payloads: &mut Vec<Vec<u8>>| {
        let passed = match payloads.is_empty() {
            true => snapshot.passed_rows,
            false => 0,
        };
        let len = frame::encode(&mut frame, schema, label, passed, pending.batch());
        payloads.push(frame[HEADER_BYTES..len].to_vec());
        *pending = Pending::default();
    };
    for group in &snapshot.groups {
        let parts = group
            .key
            .iter()
            .map(key_part)
            .collect::<Result<Vec<_>, _>>()?;
        let len = put_key(schema, &parts, &mut key).map_err(|e| format!("a key: {e:?}"))?;
        let stored = match schema.packing() {
            Packing::Canonical => &key[..len],
            Packing::Fixed(fixed) => {
                fixed
                    .pack(&key[..len], &mut stored)
                    .ok_or("a key past its proven widths")?;
                &stored[..fixed.key_len()]
            }
        };
        let (mut row, sketches) = row_of(schema, group)?;
        let rows = pending.offsets.len() - 1;
        let keys = pending.keys.len() + stored.len();
        let all = pending.sketches.len() + sketches.len();
        if rows > 0 && !frame::fits(schema, MAX_PAYLOAD, rows + 1, keys, all) {
            encode(&mut pending, &mut payloads);
        }
        // Point the row's sketches at where they will lie.
        let mut at = pending.sketches.len();
        for (g, span) in agg::spans(schema.aggs()) {
            if g == Agg::Sketch && row[span.start] != 0 {
                let len = sketch::len(&sketches[at - pending.sketches.len()..]);
                row[span.start + 1] = Slot::of(at..at + len).word();
                at += len;
            }
        }
        pending.keys.extend_from_slice(stored);
        pending.offsets.push(pending.keys.len() as u32);
        pending.hashes.push(hash(schema, &key[..len]));
        pending.rows.extend_from_slice(&row);
        pending.sketches.extend_from_slice(&sketches);
    }
    if pending.offsets.len() > 1 || payloads.is_empty() {
        encode(&mut pending, &mut payloads);
    }
    Ok(payloads)
}

/// The rows of the next frame, laid out as a [`Batch`].
struct Pending {
    offsets: Vec<u32>,
    hashes: Vec<u64>,
    keys: Vec<u8>,
    rows: Vec<u64>,
    sketches: Vec<u8>,
}

impl Default for Pending {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            hashes: Vec::new(),
            keys: Vec::new(),
            rows: Vec::new(),
            sketches: Vec::new(),
        }
    }
}

impl Pending {
    fn batch(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets,
            keys: &self.keys,
            hashes: &self.hashes,
            rows: &self.rows,
            sketches: &self.sketches,
        }
    }
}

/// The partial frame `payload` of `schema` as a snapshot: each stat's count, integer flag and own
/// field, and approx distinct's sketch.
pub fn snapshot_of(schema: &Schema, payload: &[u8]) -> Result<PartialSnapshot, String> {
    let header = frame::open(payload, schema, frame::Origin::Outside)
        .map_err(|e| format!("a malformed frame: {e:?}"))?;
    let (n, words) = (header.rows, schema.row_words());
    let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
    let mut rows = vec![0; n * words];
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
    let (keys, sketches) = (header.keys(payload), header.sketches(payload));
    let groups = (0..n)
        .map(|i| {
            let row = &rows[i * words..][..words];
            let stats = agg::spans(schema.aggs())
                .map(|(g, span)| stat_of(g, &row[span], sketches))
                .collect::<Result<_, _>>()?;
            let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
            let mut canonical = [0; MAX_FIXED];
            let key = schema.packing().unpack(stored, &mut canonical);
            let key = read_key(schema, key).map(partial_key_part).collect();
            Ok(PartialGroup { key, stats })
        })
        .collect::<Result<_, String>>()?;
    let spec = |s: &wcol_aggregate::schema::AggSpec| PartialAggSpec {
        kind: s.kind,
        column: s.column,
    };
    Ok(PartialSnapshot {
        grouped: schema.grouped(),
        order_groups_by_count: header.label.ranked,
        limit: header.label.limit,
        offset: header.label.offset,
        passed_rows: header.passed_rows,
        aggs: schema.specs().iter().map(spec).collect(),
        groups,
        key_len: schema.key_parts() as u8,
        key_float_mask: schema.float_keys(),
        key_string_mask: schema.string_keys(),
    })
}

pub fn key_part(part: &PartialKeyPart) -> Result<Part<'_>, String> {
    Ok(match part {
        PartialKeyPart::Null => Part::Null,
        PartialKeyPart::Int(v) => Part::Int(i64::try_from(*v).map_err(|_| "a key past i64")?),
        PartialKeyPart::Float(bits) => Part::Float(f64::from_bits(*bits)),
        PartialKeyPart::Bytes(b) => Part::Bytes(b.as_slice()),
    })
}

fn partial_key_part(part: Part) -> PartialKeyPart {
    match part {
        Part::Null => PartialKeyPart::Null,
        Part::Int(v) => PartialKeyPart::Int(v.into()),
        Part::Float(v) => PartialKeyPart::Float(v.to_bits()),
        Part::Bytes(b) => PartialKeyPart::Bytes(b.to_vec()),
    }
}

/// `group`'s row of `schema`'s states, and its non-empty sketches end to end; the row's sketch
/// slots are left for the caller to point.
fn row_of(schema: &Schema, group: &PartialGroup) -> Result<(Vec<u64>, Vec<u8>), String> {
    if group.stats.len() != schema.aggs().len() {
        return Err("a group's stats are not the schema's aggregates".into());
    }
    let mut row = vec![0; schema.row_words()];
    let mut sketches = Vec::new();
    for ((g, span), stat) in agg::spans(schema.aggs()).zip(&group.stats) {
        let (count, int) = (stat.count, stat.flags & 1 != 0);
        let state = match g {
            Agg::Count | Agg::Sketch => State::Count(count),
            Agg::SumInt | Agg::MinInt | Agg::MaxInt if int || count == 0 => {
                let value = match g {
                    Agg::SumInt => stat.sum_i,
                    Agg::MinInt => stat.min_i,
                    _ => stat.max_i,
                };
                State::Int { count, value }
            }
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat if !int || count == 0 => {
                let value = match g {
                    Agg::SumFloat => stat.sum_f,
                    Agg::MinFloat => stat.min_f,
                    _ => stat.max_f,
                };
                State::Float { count, value }
            }
            _ => return Err(format!("a stat that is not a {g:?}")),
        };
        agg::write(g, &mut row[span], state).map_err(|e| format!("a stat: {e:?}"))?;
        if g == Agg::Sketch && count > 0 {
            let hll = stat
                .sketch
                .as_ref()
                .ok_or("an approx distinct without a sketch")?;
            hll.encode(&mut sketches);
        }
    }
    Ok((row, sketches))
}

/// One aggregate's state `w` as a stat, its sketch in `sketches`.
fn stat_of(g: Agg, w: &[u64], sketches: &[u8]) -> Result<PartialStat, String> {
    let mut stat = PartialStat {
        min_f: 0.0,
        max_f: 0.0,
        ..empty_stat()
    };
    match agg::read(g, w) {
        State::Count(count) => {
            stat.count = count;
            stat.flags = if count > 0 { INT_FLAGS } else { 0 };
        }
        State::Int { count, value } => {
            stat.count = count;
            if count > 0 {
                stat.flags = INT_FLAGS;
                match g {
                    Agg::SumInt => stat.sum_i = value,
                    Agg::MinInt => stat.min_i = value,
                    _ => stat.max_i = value,
                }
            }
        }
        State::Float { count, value } => {
            stat.count = count;
            if count > 0 {
                match g {
                    Agg::SumFloat => stat.sum_f = value,
                    Agg::MinFloat => stat.min_f = value,
                    _ => stat.max_f = value,
                }
            }
        }
    }
    if g == Agg::Sketch {
        stat.sketch = Some(
            Hll::decode(agg::held_in(
                wcol_aggregate::arena::Kind::Sketch,
                w,
                sketches,
            ))?
            .0,
        );
    }
    Ok(stat)
}
