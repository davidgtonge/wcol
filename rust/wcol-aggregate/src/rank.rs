//! The top `keep` groups by count, highest first, ties going in the LIMIT's tie order
//! ([`Ties`]): the order the finalizer sorts them in, so that a reducer keeps every group the
//! query can output.
//!
//! Resident groups are cut where they lie ([`cut_table`]). Pass A [`observe`]s every count into
//! a min-heap of `keep` counts, the caller's buffer, which gives the threshold, the lowest count
//! kept, and how many groups tied at it are kept. Pass B keeps the groups above it and chooses
//! the tied ones with a bounded heap of `ties` table ids, or with one pass of smallest keys when
//! every count is the same. A tied group is compared with the last kept by their leads
//! ([`Ties::lead`]) first, and by the whole tie order only when those are equal.
//!
//! A COUNT(DISTINCT)'s groups are cut alike, once its pairs fold into them in the table
//! ([`crate::spill::fold`]).

use core::cmp::Ordering;

use crate::agg::float_key;
use crate::heap::{sift_down, sift_up};
use crate::key;
use crate::pack::Packing;
use crate::schema::Schema;
use crate::table::{retain_ids, GroupTable};

/// A LIMIT's order among groups of one count: each key part of `parts` ascending, NULLs last
/// (integers signed, floats in DuckDB's order, strings by bytes), as the finalizer sorts them;
/// then the canonical bytes, which make the order total.
#[derive(Clone, Copy)]
pub(crate) struct Ties<'a> {
    out: &'a Schema,
    parts: &'a [usize],
    packing: &'a Packing,
}

impl<'a> Ties<'a> {
    /// The order of the groups of `out`, a grouped schema, whose key parts each of `parts` is
    /// one of ([`crate::Config::limit`]), their keys stored as `packing` says.
    pub(crate) fn new(out: &'a Schema, parts: &'a [usize], packing: &'a Packing) -> Self {
        Self {
            out,
            parts,
            packing,
        }
    }

    /// The order of two stored keys, by their canonical parts, each read where it lies.
    pub(crate) fn cmp(self, a: &[u8], b: &[u8]) -> Ordering {
        if self.parts.is_empty() {
            // Stored keys keep the canonical order ([`crate::pack`]).
            return key::cmp(a, b);
        }
        let (mask_a, mask_b) = (self.mask(a), self.mask(b));
        for &p in self.parts {
            let bit = 1 << p;
            let order = match (mask_a & bit != 0, mask_b & bit != 0) {
                (false, false) => self.values(p, a, b),
                // NULL last.
                (null_a, null_b) => null_a.cmp(&null_b),
            };
            if order.is_ne() {
                return order;
            }
        }
        key::cmp(a, b)
    }

    /// A stored key's NULL mask, of its one segment's parts ([`crate::pack::Fixed::mask_field`]).
    fn mask(self, key: &[u8]) -> u32 {
        match self.packing {
            // A mask is 4 canonical bytes.
            Packing::Fixed(fixed) => fixed.field(key, fixed.mask_field(0)) as u32,
            Packing::Canonical => key::mask(key),
        }
    }

    /// Part `p` of two stored keys in which it is not NULL.
    fn values(self, p: usize, a: &[u8], b: &[u8]) -> Ordering {
        self.part(p, a).cmp(&self.part(p, b))
    }

    /// Part `p` of a stored key in which it is not NULL, as this order compares it. A packed
    /// key has no string part.
    fn part<'k>(self, p: usize, key: &'k [u8]) -> Ordered<'k> {
        let bits = match self.packing {
            Packing::Fixed(fixed) => fixed.field(key, fixed.part_field(0, p)),
            Packing::Canonical => {
                let layout = self.out.group_layout();
                let (strings, before) = (self.out.string_keys(), (1u32 << p) - 1);
                if self.out.is_string(p) {
                    let j = (strings & before).count_ones() as usize;
                    return Ordered::String(layout.string(key, j));
                }
                layout.numeric(key, (before & !strings).count_ones() as usize)
            }
        };
        Ordered::Number(match self.out.is_float(p) {
            true => float_key(f64::from_bits(bits)),
            // Signed order, as unsigned.
            false => bits ^ 1 << 63,
        })
    }

    /// Where a stored key falls in this order by its first part alone: keys whose leads differ
    /// are in their leads' order, and keys whose leads are equal need [`Ties::cmp`]. A NULL
    /// leads after every value, and a string by its first 8 bytes.
    fn lead(self, key: &[u8]) -> u128 {
        let Some(&p) = self.parts.first() else {
            return 0;
        };
        if self.mask(key) & 1 << p != 0 {
            return 1 << 64;
        }
        match self.part(p, key) {
            Ordered::Number(x) => u128::from(x),
            Ordered::String(s) => {
                let mut prefix = [0; 8];
                let n = s.len().min(8);
                prefix[..n].copy_from_slice(&s[..n]);
                u128::from(u64::from_be_bytes(prefix))
            }
        }
    }
}

/// A key part as [`Ties`] compares it: a number as a word in its value's order, a string as
/// its bytes. Part `p` is one or the other in every key.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Ordered<'k> {
    Number(u64),
    String(&'k [u8]),
}

/// Add `count` to the highest counts in `heap[..len]`, where `heap` holds `keep` counts.
/// Returns the new `len`.
fn observe(heap: &mut [u64], len: usize, count: u64) -> usize {
    let less = |a: u64, b: u64| a < b;
    if len < heap.len() {
        heap[len] = count;
        sift_up(&mut heap[..=len], len, less);
        len + 1
    } else {
        // A full heap's minimum is the lowest count kept so far; a count no higher than it
        // ranks no higher than every kept one.
        if heap.first().is_some_and(|&min| count > min) {
            heap[0] = count;
            sift_down(heap, 0, less);
        }
        len
    }
}

/// Both passes over resident groups, whose counts are word `word` of their rows: keep the
/// groups above the threshold, and the first of those tied at it in `ties` order.
///
/// Ties are chosen with a bounded heap of `ties` ids, not by collecting every tied group.
/// When every ranking value is identical, pass A is enough to select the `keep` first keys,
/// and with no count (a cut to the least) every group ties.
/// `heap` holds `keep` counts, `ids` at least the table's groups, and `last` a longest key.
pub(crate) fn cut_table(
    t: &mut GroupTable,
    word: Option<usize>,
    ties: Ties,
    heap: &mut [u64],
    ids: &mut [u32],
    last: &mut [u8],
) {
    let (n, k) = (t.len(), heap.len());
    if k == 0 || n <= k {
        return;
    }
    let Some(word) = word else {
        let mut chosen = First::default();
        for id in 0..n {
            chosen = consider_first(t, ties, &mut ids[..k], chosen, last, id);
        }
        retain_ids(t, &mut ids[..k]);
        return;
    };
    let (mut first, mut all_equal) = (None, true);
    let (mut obs, mut chosen) = (0, First::default());
    t.each_count(word, |id, count| {
        all_equal &= count == *first.get_or_insert(count);
        obs = observe(heap, obs, count);
        if all_equal {
            chosen = consider_first(t, ties, &mut ids[..k], chosen, last, id);
        }
    });
    if all_equal {
        retain_ids(t, &mut ids[..k]);
        return;
    }
    // The heap is full: there are more groups than `keep`.
    let threshold = heap[0];
    let mut above = 0;
    t.each_count(word, |id, count| {
        if count > threshold {
            ids[above] = id as u32;
            above += 1;
        }
    });
    let (tied, mut chosen) = (&mut ids[above..k], First::default());
    t.each_count(word, |id, count| {
        if count == threshold {
            chosen = consider_first(t, ties, tied, chosen, last, id);
        }
    });
    debug_assert_eq!(chosen.len, k - above);
    retain_ids(t, &mut ids[..k]);
}

/// The ids [`consider_first`] has kept, and once they are as many as it keeps, the last of
/// them: its key's length, the key cached in a buffer, and its lead ([`Ties::lead`]).
#[derive(Clone, Copy, Default)]
struct First {
    len: usize,
    key_len: usize,
    lead: u128,
}

/// Keep the `heap.len()` first keys in `ties` order: a max-heap, the last of them cached in
/// `last` and `kept`.
fn consider_first(
    t: &GroupTable,
    ties: Ties,
    heap: &mut [u32],
    kept: First,
    last: &mut [u8],
    id: usize,
) -> First {
    let k = heap.len();
    if kept.len < k {
        heap[kept.len] = id as u32;
        let len = kept.len + 1;
        if len < k {
            return First { len, ..kept };
        }
        for i in (0..k / 2).rev() {
            sift_key(t, ties, heap, i);
        }
        return cache_last(t, ties, heap[0], last, len);
    }
    let key = t.key(id);
    // Most keys fall after the last kept by their first part alone.
    let after = match ties.lead(key).cmp(&kept.lead) {
        Ordering::Equal => ties.cmp(key, &last[..kept.key_len]).is_ge(),
        order => order.is_gt(),
    };
    if after {
        return kept;
    }
    heap[0] = id as u32;
    sift_key(t, ties, heap, 0);
    cache_last(t, ties, heap[0], last, kept.len)
}

fn cache_last(t: &GroupTable, ties: Ties, id: u32, last: &mut [u8], len: usize) -> First {
    let key = t.key(id as usize);
    last[..key.len()].copy_from_slice(key);
    First {
        len,
        key_len: key.len(),
        lead: ties.lead(key),
    }
}

fn sift_key(t: &GroupTable, ties: Ties, heap: &mut [u32], i: usize) {
    let less = |a: u32, b: u32| ties.cmp(t.key(a as usize), t.key(b as usize)).is_gt();
    sift_down(heap, i, less);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::Agg;
    use crate::pack::CANONICAL;
    use crate::schema::{put_key, AggSpec, Part, Proofs};
    use crate::testutil::{open, upsert, Groups, Rng};
    use core::cmp::Reverse;

    /// (int, string, float, int) keys, the string a string part: the parts a tie order reads.
    fn schema() -> Schema {
        let count = AggSpec {
            kind: 0,
            column: u32::MAX,
            agg: Agg::Count,
        };
        Schema::new(4, 0b0100, 0b0010, vec![count]).unwrap()
    }

    #[derive(Clone, Debug, PartialEq)]
    enum Value {
        Null,
        Int(i64),
        Str(Vec<u8>),
        Float(f64),
    }

    /// Keys whose canonical bytes and the rule disagree: negative integers, strings of every
    /// length sharing prefixes and bytes past ASCII, NULLs in each part, and `-0.0`, NaN and
    /// infinities.
    fn random_parts(rng: &mut Rng) -> Vec<Value> {
        let null = |rng: &mut Rng| rng.below(6) == 0;
        let int = |rng: &mut Rng| match null(rng) {
            true => Value::Null,
            false => Value::Int(rng.below(9) as i64 - 4),
        };
        let words: [&[u8]; 10] = [
            b"",
            b"a",
            b"ab",
            b"b",
            b"ba",
            b"\xc3\x85l",
            b"zz",
            b"abcdefgh",
            b"abcdefgh\0",
            b"abcdefghij",
        ];
        let string = match null(rng) {
            true => Value::Null,
            false => Value::Str(words[rng.below(10) as usize].to_vec()),
        };
        let floats = [
            -1.5,
            -0.0,
            0.0,
            2.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let float = match null(rng) {
            true => Value::Null,
            false => Value::Float(floats[rng.below(7) as usize]),
        };
        vec![int(rng), string, float, int(rng)]
    }

    fn key_of(schema: &Schema, parts: &[Value]) -> Vec<u8> {
        let parts: Vec<Part> = parts
            .iter()
            .map(|value| match value {
                Value::Null => Part::Null,
                Value::Int(v) => Part::Int(*v),
                Value::Str(s) => Part::Bytes(s),
                Value::Float(f) => Part::Float(*f),
            })
            .collect();
        let mut key = vec![0; 64];
        let len = put_key(schema, &parts, &mut key).unwrap();
        key.truncate(len);
        key
    }

    /// The rule, from the values themselves: each part of `order` ascending, NULLs last, then
    /// the canonical bytes.
    fn rule(order: &[usize], a: (&[Value], &[u8]), b: (&[Value], &[u8])) -> Ordering {
        let value = |v: &Value| match v {
            Value::Null => None,
            Value::Int(i) => Some((Some(*i), None, None)),
            Value::Str(s) => Some((None, Some(s.clone()), None)),
            Value::Float(f) => Some((None, None, Some(float_key(*f)))),
        };
        order
            .iter()
            .map(|&p| match (value(&a.0[p]), value(&b.0[p])) {
                (Some(x), Some(y)) => x.cmp(&y),
                (x, y) => x.is_none().cmp(&y.is_none()),
            })
            .find(|order| order.is_ne())
            .unwrap_or_else(|| a.1.cmp(b.1))
    }

    const ORDERS: [&[usize]; 4] = [&[], &[0, 1, 2, 3], &[1], &[3, 2, 0]];

    #[test]
    fn ties_order_each_part_as_the_finalizer_does_then_the_bytes() {
        let schema = schema();
        let mut rng = Rng::new(4);
        let parts: Vec<_> = (0..300).map(|_| random_parts(&mut rng)).collect();
        let keys: Vec<_> = parts.iter().map(|p| key_of(&schema, p)).collect();
        for order in ORDERS {
            let ties = Ties::new(&schema, order, &CANONICAL);
            for (a, b) in (0..parts.len()).zip(parts.len() / 2..) {
                let (a, b) = (a, b % parts.len());
                let expect = rule(order, (&parts[a], &keys[a]), (&parts[b], &keys[b]));
                let got = ties.cmp(&keys[a], &keys[b]);
                assert_eq!(got, expect, "{order:?}: {:?} vs {:?}", parts[a], parts[b]);
                assert_leads(ties, &keys[a], &keys[b], expect);
            }
        }
        // Where the bytes disagree: -1 after 1, "b" before "ab", a NULL first part before a
        // NULL second one.
        let ties = Ties::new(&schema, &[0, 1], &CANONICAL);
        let key = |a, b| key_of(&schema, &[a, b, Value::Null, Value::Null]);
        let (one, minus) = (Value::Int(1), Value::Int(-1));
        let (ab, b) = (Value::Str(b"ab".to_vec()), Value::Str(b"b".to_vec()));
        for (first, second) in [
            (key(minus.clone(), b.clone()), key(one.clone(), b.clone())),
            (key(one.clone(), ab.clone()), key(one.clone(), b.clone())),
            (key(one.clone(), Value::Null), key(Value::Null, b.clone())),
        ] {
            assert!(key::cmp(&first, &second).is_gt(), "the bytes disagree");
            assert!(ties.cmp(&first, &second).is_lt(), "the rule");
        }
    }

    /// Two keys' leads are equal, or ordered as the keys are.
    fn assert_leads(ties: Ties, a: &[u8], b: &[u8], order: Ordering) {
        let leads = ties.lead(a).cmp(&ties.lead(b));
        assert!(
            leads.is_eq() || leads == order,
            "leads {leads:?}, keys {order:?}"
        );
    }

    /// Packed keys order ties by their parts read where they lie, as the rule orders their
    /// values: each part narrower than its canonical bytes, with negative values and NULLs.
    #[test]
    fn packed_keys_order_ties_as_their_parts_do() {
        let count = AggSpec {
            kind: 0,
            column: u32::MAX,
            agg: Agg::Count,
        };
        // (int of 1 byte, float, int of 2 bytes), each part nullable.
        let proofs = Proofs {
            key_widths: vec![1, 8, 2],
            nullable_keys: 0b111,
            counts_rows: vec![true],
        };
        let schema = Schema::new(3, 0b010, 0, vec![count]).unwrap();
        let schema = schema.with_proofs(proofs).unwrap();
        let Packing::Fixed(fixed) = schema.packing() else {
            panic!("a key of numeric parts packs");
        };
        let mut rng = Rng::new(9);
        let floats = [-1.5, -0.0, 0.0, 2.0, f64::NAN, f64::INFINITY];
        let mut value = |part| match (rng.below(6), part) {
            (0, _) => Value::Null,
            (_, 0) => Value::Int(rng.below(256) as i64 - 128),
            (_, 1) => Value::Float(floats[rng.below(6) as usize]),
            _ => Value::Int(rng.below(1 << 16) as i64 - (1 << 15)),
        };
        let groups: Vec<(Vec<Value>, Vec<u8>, Vec<u8>)> = (0..300)
            .map(|_| {
                let parts: Vec<Value> = (0..3).map(&mut value).collect();
                let canonical = key_of(&schema, &parts);
                let mut packed = vec![0; fixed.key_len()];
                fixed.pack(&canonical, &mut packed).expect("each part fits");
                (parts, canonical, packed)
            })
            .collect();
        for order in [&[][..], &[0, 1, 2], &[2], &[1, 0]] {
            let ties = Ties::new(&schema, order, schema.packing());
            for (a, b) in groups.iter().zip(groups.iter().rev()) {
                let expect = rule(order, (&a.0, &a.1), (&b.0, &b.1));
                let (x, y) = (&a.0, &b.0);
                assert_eq!(ties.cmp(&a.2, &b.2), expect, "{order:?}: {x:?} vs {y:?}");
                assert_leads(ties, &a.2, &b.2, expect);
            }
        }
    }

    /// Random groups: keys, their parts, and counts, of which many tie.
    fn groups(rng: &mut Rng, n: usize, range: u64) -> Vec<(u64, Vec<Value>, Vec<u8>)> {
        let schema = schema();
        let mut seen = std::collections::BTreeSet::new();
        let mut groups = Vec::new();
        while groups.len() < n {
            let parts = random_parts(rng);
            let key = key_of(&schema, &parts);
            if seen.insert(key.clone()) {
                groups.push((rng.below(range), parts, key));
            }
        }
        groups
    }

    /// The keys of the `keep` first groups in rank order, sorted; every group for `keep` 0.
    fn sorted(order: &[usize], groups: &[(u64, Vec<Value>, Vec<u8>)], keep: usize) -> Vec<Vec<u8>> {
        let mut by_rank: Vec<_> = groups.iter().collect();
        by_rank.sort_by(|a, b| {
            let ties = || rule(order, (&a.1, &a.2), (&b.1, &b.2));
            Reverse(a.0).cmp(&Reverse(b.0)).then_with(ties)
        });
        if keep > 0 {
            by_rank.truncate(keep);
        }
        let mut keys: Vec<_> = by_rank.into_iter().map(|g| g.2.clone()).collect();
        keys.sort();
        keys
    }

    /// The groups' table, keyed and counted as given.
    fn table(groups: &[(u64, Vec<Value>, Vec<u8>)]) -> GroupTable {
        let mut rows = Groups::new(1);
        for (count, _, key) in groups {
            rows.push(key, &[*count]);
        }
        let n = groups.len();
        let mut t = open(n.max(1), n * 64 + 64, 0, &[Agg::Count], &CANONICAL).unwrap();
        upsert(&mut t, rows.all()).unwrap();
        t
    }

    #[test]
    fn the_table_cut_keeps_what_a_sort_does() {
        let schema = schema();
        let mut rng = Rng::new(9);
        for case in 0..800 {
            let n = rng.below(80) as usize + 1;
            let range = [1, 3, 1 << 40][case % 3];
            let groups = groups(&mut rng, n, range);
            let keep = rng.below(n as u64 + 3) as usize;
            let order = ORDERS[case % ORDERS.len()];
            let expect = sorted(order, &groups, keep);
            let mut t = table(&groups);
            let (mut heap, mut ids, mut last) = (vec![0; keep], vec![0; n], vec![0; 64]);
            let ties = Ties::new(&schema, order, &CANONICAL);
            cut_table(&mut t, Some(0), ties, &mut heap, &mut ids, &mut last);
            let mut got: Vec<_> = (0..t.len()).map(|id| t.key(id).to_vec()).collect();
            got.sort();
            assert_eq!(got, expect, "case {case} keep {keep}");
            // With no count, the cut keeps the least keys, as a sort of equal counts does.
            let tied: Vec<_> = groups
                .iter()
                .map(|(_, v, k)| (0, v.clone(), k.clone()))
                .collect();
            let mut t = table(&groups);
            cut_table(&mut t, None, ties, &mut heap, &mut ids, &mut last);
            let mut got: Vec<_> = (0..t.len()).map(|id| t.key(id).to_vec()).collect();
            got.sort();
            assert_eq!(
                got,
                sorted(order, &tied, keep),
                "case {case} keep {keep}, least"
            );
        }
    }
}
