//! The inputs: nodes' partials, drawn at random, as streams of partial frames.

use std::collections::BTreeMap;
use std::ops::Range;

use crate::oracle::{
    approx_oracle, approx_output, distinct_oracle, one_float, read_output, Summary,
};
use crate::partials::hll::Hll;
use crate::partials::{
    canonical_hash, canonical_keys, frames_hashed, PartialAggSpec, PartialGroup, PartialKeyPart,
    PartialSnapshot, PartialStat, INT_FLAGS,
};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema;
use wcol_aggregate::schema::{AggKind, AggSpec, Schema};
use wcol_aggregate::stream::{HEADER_BYTES, MAX_FRAME};
use wcol_data::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};

pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// GROUP BY (int, float): COUNT(*), SUM(int), AVG(float), MIN(float), MAX(int), MAX(float).
pub(crate) const KINDS: [(AggKind, u32, Agg); 6] = [
    (AggKind::CountStar, u32::MAX, Agg::Count),
    (AggKind::Sum, 1, Agg::SumInt),
    (AggKind::Avg, 2, Agg::SumFloat),
    (AggKind::Min, 2, Agg::MinFloat),
    (AggKind::Max, 1, Agg::MaxInt),
    (AggKind::Max, 2, Agg::MaxFloat),
];

pub(crate) fn grouped_aggs() -> [Agg; 6] {
    KINDS.map(|(_, _, agg)| agg)
}

/// The key a group of a node's partial has.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Keys {
    /// (int, float), as [`grouped_schema`].
    Numeric,
    /// (string, int, string), as [`string_schema`]: NULLs and empty strings, values sharing
    /// prefixes, and now and then a value of 3,000 bytes, so run blocks vary in what they hold.
    Strings,
}

impl Keys {
    pub(crate) fn schema(self) -> Schema {
        let specs = KINDS.map(|(kind, column, agg)| AggSpec { kind, column, agg });
        match self {
            Keys::Numeric => Schema::new(2, 0b10, 0, specs.to_vec()).unwrap(),
            Keys::Strings => Schema::new(3, 0, 0b101, specs.to_vec()).unwrap(),
        }
    }

    /// The canonical key of `parts`, written out here as `key.rs` documents it: the NULL mask,
    /// the numeric parts, then the string parts with their lengths.
    pub(crate) fn canonical(self, parts: &[PartialKeyPart]) -> Vec<u8> {
        use PartialKeyPart::{Bytes, Float, Int, Null};
        let (numeric, strings): (&[usize], &[usize]) = match self {
            Keys::Numeric => (&[0, 1], &[]),
            Keys::Strings => (&[1], &[0, 2]),
        };
        let nulls = parts.iter().enumerate().filter(|(_, p)| **p == Null);
        let mask = nulls.fold(0u32, |mask, (p, _)| mask | 1 << p);
        let mut key = mask.to_be_bytes().to_vec();
        for &p in numeric {
            let word = match parts[p] {
                Null => 0,
                Int(v) => v as i64 as u64,
                Float(bits) => one_float(f64::from_bits(bits)).to_bits(),
                Bytes(_) => panic!("a string in numeric part {p}"),
            };
            key.extend(word.to_be_bytes());
        }
        for &p in strings {
            let value: &[u8] = match &parts[p] {
                Null => &[],
                Bytes(b) => b,
                _ => panic!("a number in string part {p}"),
            };
            key.extend((value.len() as u32).to_be_bytes());
            key.extend_from_slice(value);
        }
        key
    }

    /// Group `a`'s key; `rng` picks the parts that vary between nodes.
    pub(crate) fn key(self, rng: &mut Rng, a: usize) -> Vec<PartialKeyPart> {
        // Odd groups' integers are negative: their canonical bytes sort after every positive.
        let int = match (a % 17, a % 2) {
            (0, _) => PartialKeyPart::Null,
            (_, 0) => PartialKeyPart::Int(a as i128),
            _ => PartialKeyPart::Int(-(a as i128)),
        };
        match self {
            Keys::Numeric => {
                let float_keys = [0.0, -0.0, f64::NAN, 1.5, -2.0];
                let float = match rng.below(7) {
                    5 => PartialKeyPart::Null,
                    i => PartialKeyPart::Float(float_keys[i % 5].to_bits()),
                };
                vec![int, float]
            }
            Keys::Strings => {
                let first = match a % 13 {
                    0 => PartialKeyPart::Null,
                    1 => PartialKeyPart::Bytes(Vec::new()),
                    _ if a % 101 == 2 => PartialKeyPart::Bytes(vec![b'w'; 3_000]),
                    _ => PartialKeyPart::Bytes(format!("/{a:x}").repeat(1 + a % 5).into_bytes()),
                };
                let last = match rng.below(4) {
                    0 => PartialKeyPart::Null,
                    1 => PartialKeyPart::Bytes(Vec::new()),
                    i => PartialKeyPart::Bytes(b"https://example.com/path"[..8 * i].to_vec()),
                };
                vec![first, int, last]
            }
        }
    }
}

pub(crate) fn grouped_schema() -> Schema {
    Keys::Numeric.schema()
}

/// A node's stat for `count` integer rows all holding `v`.
pub(crate) fn int_stat(count: u64, v: i64) -> PartialStat {
    PartialStat {
        count,
        flags: if count == 0 { 0 } else { INT_FLAGS },
        sum_i: i128::from(v) * i128::from(count),
        sum_f: v as f64 * count as f64,
        min_i: v.into(),
        max_i: v.into(),
        min_f: if count == 0 { f64::NAN } else { v as f64 },
        max_f: if count == 0 { f64::NAN } else { v as f64 },
        sketch: None,
    }
}

/// A node's stat for `count` float rows all holding `v`.
pub(crate) fn float_stat(count: u64, v: f64) -> PartialStat {
    PartialStat {
        count,
        flags: 0,
        sum_i: 0,
        sum_f: v * count as f64,
        min_i: 0,
        max_i: 0,
        min_f: if count == 0 { f64::NAN } else { v },
        max_f: if count == 0 { f64::NAN } else { v },
        sketch: None,
    }
}

pub(crate) fn snapshot(
    rng: &mut Rng,
    keys: Keys,
    groups: usize,
    distinct: usize,
) -> PartialSnapshot {
    let groups = (0..groups)
        .map(|_| {
            let a = rng.below(distinct);
            let key = keys.key(rng, a);
            let count = if rng.below(10) == 0 {
                0
            } else {
                1 + rng.below(5) as u64
            };
            let v = rng.below(2000) as i64 - 1000;
            let extreme = [f64::NAN, -0.0, 0.0, 0.5, v as f64][rng.below(5)];
            let stats = KINDS
                .iter()
                .map(|&(_, _, agg)| match agg {
                    Agg::Count => int_stat(count, 1),
                    Agg::SumInt | Agg::MinInt | Agg::MaxInt => int_stat(count, v),
                    Agg::SumFloat => float_stat(count, v as f64),
                    Agg::MinFloat | Agg::MaxFloat => float_stat(count, extreme),
                    Agg::Sketch | Agg::MinText | Agg::MaxText | Agg::Codeviation => {
                        unreachable!("KINDS holds no held state or codeviation")
                    }
                })
                .collect::<Vec<_>>();
            PartialGroup { key, stats }
        })
        .collect::<Vec<_>>();
    let mut merged = PartialSnapshot {
        grouped: true,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: KINDS
            .iter()
            .map(|&(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: Vec::new(),
        key_len: 0,
        key_float_mask: 0,
        key_string_mask: 0,
    };
    let schema = keys.schema();
    (
        merged.key_len,
        merged.key_float_mask,
        merged.key_string_mask,
    ) = match keys {
        Keys::Numeric => (2, 0b10, 0),
        Keys::Strings => (3, 0, 0b101),
    };
    debug_assert_eq!(schema.max_key_bytes() > 0, merged.key_len > 0);
    // A node's partial has each key once.
    let mut seen = BTreeMap::new();
    for group in groups {
        seen.entry(group.key.clone()).or_insert(group);
    }
    merged.groups = seen.into_values().collect();
    merged
}

/// One input stream: WCS1 Partial frames of `frames` snapshots, then End.
pub(crate) fn input(
    rng: &mut Rng,
    keys: Keys,
    frames: usize,
    groups: usize,
    distinct: usize,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    labelled_input(rng, keys, frames, groups, distinct, NO_LABEL)
}

/// A partial header's limit, offset and ranked flag.
pub(crate) type Label = (u32, u32, bool);

pub(crate) const NO_LABEL: Label = (u32::MAX, 0, false);

/// [`input`], its partials carrying `label` as a producer's do.
pub(crate) fn labelled_input(
    rng: &mut Rng,
    keys: Keys,
    frames: usize,
    groups: usize,
    distinct: usize,
    label: Label,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    let snaps = (0..frames).map(|_| {
        let mut snap = snapshot(rng, keys, groups, distinct);
        (snap.limit, snap.offset, snap.order_groups_by_count) = label;
        snap
    });
    stream_of(&keys.schema(), snaps.collect())
}

/// One input stream of `snaps` as partial frames of `schema`, each as full as it fits, then End;
/// and `snaps` with the keys a node sends, which the oracle merges.
pub(crate) fn stream_of(
    schema: &Schema,
    snaps: Vec<PartialSnapshot>,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    stream_hashed(schema, snaps, canonical_hash)
}

/// [`stream_of`], each key carrying `hash` of its canonical bytes.
pub(crate) fn stream_hashed(
    schema: &Schema,
    snaps: Vec<PartialSnapshot>,
    hash: fn(&Schema, &[u8]) -> u64,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    let mut bytes = Vec::new();
    let mut out = vec![0; MAX_FRAME];
    for snap in &snaps {
        for frame in frames_hashed(schema, snap, hash).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &frame, &mut out).unwrap();
            bytes.extend_from_slice(&out[..n]);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut out).unwrap();
    bytes.extend_from_slice(&out[..n]);
    (bytes, snaps.into_iter().map(canonical_keys).collect())
}

/// The length of each frame `stream` holds, header included, End included.
pub(crate) fn frame_lens(stream: &[u8]) -> impl Iterator<Item = usize> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let header = stream.get(at..at + HEADER_BYTES)?;
        let len = HEADER_BYTES + u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        at += len;
        Some(len)
    })
}

/// [`grouped_schema`] whose integer key part the plan proves fits `width` bytes.
pub(crate) fn narrow_schema(width: u8) -> Schema {
    let schema = grouped_schema();
    let specs: Vec<AggSpec> = KINDS
        .map(|(kind, column, agg)| AggSpec { kind, column, agg })
        .to_vec();
    let proofs = schema::Proofs {
        key_widths: vec![width, 8],
        ..schema::Proofs::none(2, &specs)
    };
    let narrow = schema.with_proofs(proofs).unwrap();
    // A one-byte NULL bitmap, the integer at `width`, the float's 8, of today's 20.
    assert_eq!(narrow.max_stored_key_bytes(), 1 + usize::from(width) + 8);
    narrow
}

/// COUNT(DISTINCT) of the last key part, beside COUNT(*), SUM(int) and MIN(float) as in Q9.
pub(crate) const DISTINCT_KINDS: [(AggKind, u32, Agg); 4] = [
    (AggKind::CountDistinct, 9, Agg::Count),
    (AggKind::CountStar, u32::MAX, Agg::Count),
    (AggKind::Sum, 1, Agg::SumInt),
    (AggKind::Min, 2, Agg::MinFloat),
];

/// The COUNT(DISTINCT) alone, as Q4 and Q8: the first of [`DISTINCT_KINDS`].
pub(crate) const ALONE: usize = 1;

/// What a COUNT(DISTINCT)'s pairs are keyed by: their group's parts, then the counted value.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Pairs {
    /// No GROUP BY and an integer value: Q4, and Q5 and S2 with their text hashed.
    Ungrouped,
    /// [`Keys::Numeric`] groups and an integer value, as Q8 to Q11.
    Numeric,
    /// [`Keys::Strings`] groups and a string value: a group's pairs differ only past parts of
    /// varying length.
    Strings,
}

impl Pairs {
    /// Key parts, float parts and string parts, the value last.
    fn wire(self) -> (usize, u32, u32) {
        match self {
            Pairs::Ungrouped => (1, 0, 0),
            Pairs::Numeric => (3, 0b010, 0),
            Pairs::Strings => (4, 0, 0b1101),
        }
    }

    pub(crate) fn schema(self) -> Schema {
        self.schema_of(DISTINCT_KINDS.len())
    }

    /// The schema of the first `aggs` of [`DISTINCT_KINDS`].
    pub(crate) fn schema_of(self, aggs: usize) -> Schema {
        let specs = DISTINCT_KINDS[..aggs]
            .iter()
            .map(|&(kind, column, agg)| AggSpec { kind, column, agg });
        let (parts, floats, strings) = self.wire();
        Schema::new(parts, floats, strings, specs.collect()).unwrap()
    }

    /// The keys of the groups the pairs fold into, which a rank's ties are cut by.
    pub(crate) fn groups(self) -> Option<Keys> {
        match self {
            Pairs::Ungrouped => None,
            Pairs::Numeric => Some(Keys::Numeric),
            Pairs::Strings => Some(Keys::Strings),
        }
    }

    /// Group `a`'s key, as [`Keys::key`] picks it, then value `v`, `None` being NULL.
    pub(crate) fn key(self, rng: &mut Rng, a: usize, v: Option<usize>) -> Vec<PartialKeyPart> {
        let mut parts = self.groups().map_or(Vec::new(), |keys| keys.key(rng, a));
        parts.push(match (self, v) {
            (_, None) => PartialKeyPart::Null,
            (Pairs::Strings, Some(v)) => {
                PartialKeyPart::Bytes(format!("u{v}").repeat(1 + v % 3).into_bytes())
            }
            (_, Some(v)) => PartialKeyPart::Int(v as i128 - 50),
        });
        parts
    }
}

/// A node's partial of `rows` rows, of `groups` groups and `values` values, of the first `aggs`
/// of [`DISTINCT_KINDS`]: one row per pair, as a scan sends them.
pub(crate) fn distinct_snapshot(
    rng: &mut Rng,
    pairs: Pairs,
    aggs: usize,
    rows: usize,
    groups: usize,
    values: usize,
) -> PartialSnapshot {
    let mut seen = BTreeMap::new();
    for _ in 0..rows {
        let a = rng.below(groups);
        let value = (rng.below(8) != 0).then(|| rng.below(values));
        let key = pairs.key(rng, a, value);
        let count = 1 + rng.below(4) as u64;
        let v = rng.below(2000) as i64 - 1000;
        let min = [f64::NAN, -0.0, 0.5, v as f64][rng.below(4)];
        // A pair's COUNT(DISTINCT) state is never read: it counts once when its value is
        // present. A scan counts the rows whose value is not NULL, but every eleventh value
        // counts none, as a combiner of COUNT(DISTINCT)s alone sends them all.
        let distinct = match value {
            Some(v) if v % 11 != 10 => count,
            _ => 0,
        };
        let mut stats = vec![
            int_stat(distinct, 1),
            int_stat(count, 1),
            int_stat(count, v),
            float_stat(count, min),
        ];
        stats.truncate(aggs);
        // A node's partial has each key once.
        seen.entry(key.clone())
            .or_insert(PartialGroup { key, stats });
    }
    let (key_len, key_float_mask, key_string_mask) = pairs.wire();
    PartialSnapshot {
        grouped: pairs.groups().is_some(),
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: DISTINCT_KINDS[..aggs]
            .iter()
            .map(|&(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: seen.into_values().collect(),
        key_len: key_len as u8,
        key_float_mask,
        key_string_mask,
    }
}

/// ClickBench's approx_count_distinct shapes, grouped by an integer.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Approx {
    /// `approx_count_distinct(UserID)`, ranked by the finalizer, never by a reducer.
    A2,
    /// SUM, COUNT(*), AVG and `approx_count_distinct(UserID)`.
    A3,
    /// Two sketches: `approx_count_distinct(ClientIP)` and `approx_count_distinct(RegionID)`.
    A4,
    /// COUNT(DISTINCT) beside one: (group, value) pairs whose rows carry the sketch.
    Pairs,
}

impl Approx {
    fn kinds(self) -> Vec<(AggKind, u32, Agg)> {
        let approx = |column| (AggKind::ApproxDistinct, column, Agg::Sketch);
        match self {
            Approx::A2 => vec![approx(9)],
            Approx::A3 => vec![
                (AggKind::Sum, 1, Agg::SumInt),
                (AggKind::CountStar, u32::MAX, Agg::Count),
                (AggKind::Avg, 2, Agg::SumInt),
                approx(9),
            ],
            Approx::A4 => vec![approx(7), approx(8)],
            Approx::Pairs => vec![(AggKind::CountDistinct, 5, Agg::Count), approx(9)],
        }
    }

    pub(crate) fn aggs(self) -> Vec<Agg> {
        self.kinds().into_iter().map(|(_, _, agg)| agg).collect()
    }

    /// The group's part, and a pair's value.
    pub(crate) fn key_parts(self) -> usize {
        1 + usize::from(matches!(self, Approx::Pairs))
    }

    pub(crate) fn schema(self) -> Schema {
        let specs = self.kinds().into_iter();
        let specs = specs.map(|(kind, column, agg)| AggSpec { kind, column, agg });
        Schema::new(self.key_parts(), 0, 0, specs.collect()).unwrap()
    }
}

/// A stat of `n` rows whose values group `a`'s scan inserted into a sketch: from a window that
/// moves between nodes, so a group's sketches overlap; mostly a few values, none now and then,
/// and now and then enough to make the sketch dense.
fn sketch_stat(rng: &mut Rng, a: usize) -> PartialStat {
    let n = match rng.below(20) {
        0 => 9_000,
        1 => 0,
        _ => 1 + rng.below(40),
    };
    let start = (a * 1_000_000 + rng.below(3_000)) as i64;
    let mut hll = Hll::new();
    (start..start + n as i64).for_each(|v| hll.insert_i64(v));
    PartialStat {
        sketch: Some(hll),
        ..int_stat(n as u64, 1)
    }
}

/// A node's partial of `rows` rows of `groups` groups; for pairs, of 30 values and NULL.
pub(crate) fn sketch_snapshot(
    rng: &mut Rng,
    shape: Approx,
    rows: usize,
    groups: usize,
) -> PartialSnapshot {
    let mut seen = BTreeMap::new();
    for _ in 0..rows {
        let a = rng.below(groups);
        let mut key = vec![PartialKeyPart::Int(a as i128)];
        if let Approx::Pairs = shape {
            key.push(match rng.below(8) {
                0 => PartialKeyPart::Null,
                _ => PartialKeyPart::Int(rng.below(30) as i128),
            });
        }
        let count = 1 + rng.below(4) as u64;
        let v = rng.below(2000) as i64 - 1000;
        let counted = key.last() != Some(&PartialKeyPart::Null);
        let stats = shape
            .kinds()
            .into_iter()
            .map(|(kind, _, agg)| match (kind, agg) {
                (_, Agg::Sketch) => sketch_stat(rng, a),
                (AggKind::CountDistinct, _) => int_stat(if counted { count } else { 0 }, 1),
                (_, Agg::Count) => int_stat(count, 1),
                _ => int_stat(count, v),
            })
            .collect();
        seen.entry(key.clone())
            .or_insert(PartialGroup { key, stats });
    }
    PartialSnapshot {
        grouped: true,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: shape
            .kinds()
            .into_iter()
            .map(|(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: seen.into_values().collect(),
        key_len: shape.key_parts() as u8,
        key_float_mask: 0,
        key_string_mask: 0,
    }
}

/// A key's hash from its canonical bytes and their schema.
type Hash = fn(&Schema, &[u8]) -> u64;

/// Every key's hash, as a pathological producer might give them.
pub(crate) const ONE_HASH: Hash = |_, _| 0x5eed_5eed_5eed_5eed;

/// What each key carries, named: the producers' hash, and [`ONE_HASH`].
pub(crate) const HASHES: [(&str, Hash); 2] = [("hashed", canonical_hash), ("one hash", ONE_HASH)];

/// A group's number and a value, `None` being NULL.
pub(crate) type Pair = (usize, Option<usize>);

/// A distinct count: exact, alone or beside Q9's others, or exact beside an
/// approx_count_distinct.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Distinct {
    Exact(Pairs),
    Alone(Pairs),
    WithSketch,
}

impl Distinct {
    pub(crate) fn schema(self) -> Schema {
        match self {
            Distinct::Exact(pairs) => pairs.schema(),
            Distinct::Alone(pairs) => pairs.schema_of(ALONE),
            Distinct::WithSketch => Approx::Pairs.schema(),
        }
    }

    /// A node's partial holding each of `pairs`, a group's number and a value, once, one row
    /// each, a `None` value NULL. A group's key depends on its number alone.
    pub(crate) fn partial(self, pairs: &[Pair]) -> PartialSnapshot {
        let mut seen = BTreeMap::new();
        for &(a, value) in pairs {
            let mut rng = Rng(a as u64 * 7_919 + value.map_or(0, |v| v as u64 + 1));
            let counted = u64::from(value.is_some());
            let (key, stats) = match self {
                Distinct::Exact(pairs) => (
                    pairs.key(&mut Rng(a as u64 + 1), a, value),
                    vec![
                        int_stat(counted, 1),
                        int_stat(1, 1),
                        int_stat(1, a as i64),
                        float_stat(1, value.map_or(0.5, |v| v as f64)),
                    ],
                ),
                Distinct::Alone(pairs) => (
                    pairs.key(&mut Rng(a as u64 + 1), a, value),
                    vec![int_stat(counted, 1)],
                ),
                Distinct::WithSketch => (
                    vec![
                        PartialKeyPart::Int(a as i128),
                        value.map_or(PartialKeyPart::Null, |v| PartialKeyPart::Int(v as i128)),
                    ],
                    vec![int_stat(counted, 1), sketch_stat(&mut rng, a)],
                ),
            };
            seen.entry(key.clone())
                .or_insert(PartialGroup { key, stats });
        }
        let (aggs, (key_len, key_float_mask, key_string_mask)) = match self {
            Distinct::Exact(pairs) => (DISTINCT_KINDS.to_vec(), pairs.wire()),
            Distinct::Alone(pairs) => (DISTINCT_KINDS[..ALONE].to_vec(), pairs.wire()),
            Distinct::WithSketch => (Approx::Pairs.kinds(), (2, 0, 0)),
        };
        PartialSnapshot {
            grouped: true,
            order_groups_by_count: false,
            limit: u32::MAX,
            offset: 0,
            passed_rows: pairs.len() as u64,
            aggs: aggs
                .into_iter()
                .map(|(kind, column, _)| PartialAggSpec { kind, column })
                .collect(),
            groups: seen.into_values().collect(),
            key_len: key_len as u8,
            key_float_mask,
            key_string_mask,
        }
    }

    /// What the reducer outputs for these partials, folded, and their passed rows.
    pub(crate) fn expect(self, payloads: &[PartialSnapshot]) -> (Summary, u64) {
        match self {
            Distinct::Exact(_) | Distinct::Alone(_) => {
                let (summary, passed, _) = distinct_oracle(payloads);
                (summary, passed)
            }
            Distinct::WithSketch => {
                let (summary, passed, _) = approx_oracle(Approx::Pairs, payloads);
                (summary, passed)
            }
        }
    }

    /// The keys of the groups pairs fold into, which a rank's ties are cut by.
    pub(crate) fn groups(self) -> Option<Keys> {
        match self {
            Distinct::Exact(pairs) | Distinct::Alone(pairs) => pairs.groups(),
            Distinct::WithSketch => None,
        }
    }

    pub(crate) fn output(self, out: &[u8]) -> (Summary, u64) {
        match self {
            Distinct::Exact(_) | Distinct::Alone(_) => {
                let (summary, passed, _) = read_output(&self.schema(), out);
                (summary, passed)
            }
            Distinct::WithSketch => approx_output(Approx::Pairs, out),
        }
    }
}

/// The pairs of group `a`, values `values`, every seventh `None` (NULL).
pub(crate) fn pairs_of(a: usize, values: Range<usize>) -> Vec<Pair> {
    values.map(|v| (a, (v % 7 != 6).then_some(v))).collect()
}
