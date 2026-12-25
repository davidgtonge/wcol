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
mod tests;
