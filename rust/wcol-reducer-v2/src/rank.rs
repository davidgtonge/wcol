//! The top `keep` groups by count, highest first, ties going to the smaller canonical key,
//! found in two passes over the complete groups without holding any key.
//!
//! Pass A [`observe`]s every group's count once, in any order, keeping the `keep` highest in a
//! min-heap of counts: the caller's buffer of `keep` words, the kernel's only memory. [`cut`]
//! then gives the threshold, the lowest count kept, and how many groups tied at it are kept.
//! Pass B sees the groups in canonical key order and [`admit`]s those above the threshold and
//! the first tied ones.
//!
//! Resident groups are not in key order, so [`cut_table`] runs pass B differently: a bounded
//! heap of `ties` keys, or one pass of smallest keys when every count is the same.

use crate::heap::{sift_down, sift_up};
use crate::key;
use crate::table::{retain_ids, GroupTable};

/// Which groups pass B outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// Every group: there are no more than `keep`, or `keep` is 0.
    All,
    /// Groups whose count is above `threshold`, and the first `ties` whose count equals it.
    Top { threshold: u64, ties: usize },
}

/// Add `count` to the highest counts in `heap[..len]`, where `heap` holds `keep` counts.
/// Returns the new `len`.
pub fn observe(heap: &mut [u64], len: usize, count: u64) -> usize {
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

/// The cut once every count is observed into `heap[..len]`.
pub fn cut(heap: &[u64], len: usize) -> Cut {
    match heap.first() {
        Some(&threshold) if len == heap.len() => {
            let above = heap.iter().filter(|&&count| count > threshold).count();
            Cut::Top {
                threshold,
                ties: heap.len() - above,
            }
        }
        _ => Cut::All,
    }
}

/// Whether to output the next group, in canonical key order, whose count is `count`.
pub fn admit(cut: &mut Cut, count: u64) -> bool {
    match cut {
        Cut::All => true,
        Cut::Top { threshold, ties } => {
            if count != *threshold {
                return count > *threshold;
            }
            let admitted = *ties > 0;
            *ties = ties.saturating_sub(1);
            admitted
        }
    }
}

/// Both passes over resident groups, whose counts are word `word` of their rows: keep the
/// groups above the threshold, and those tied at it up to the last tie kept in key order.
///
/// Ties are chosen with a bounded heap of `ties` keys, not by collecting every tied group.
/// When every ranking value is identical, pass A is enough to select the `keep` smallest keys.
/// `heap` holds `keep` counts, `ids` at least the table's groups, and `last` a longest key.
pub fn cut_table(
    t: &mut GroupTable,
    word: usize,
    heap: &mut [u64],
    ids: &mut [u32],
    last: &mut [u8],
) {
    let (n, k) = (t.len(), heap.len());
    if k == 0 || n <= k {
        return;
    }
    let first = t.row(0)[word];
    let mut all_equal = true;
    let mut obs = 0;
    let mut selected = 0;
    let mut cutoff_len = 0;
    for id in 0..n {
        let count = t.row(id)[word];
        if count != first {
            all_equal = false;
        }
        obs = observe(heap, obs, count);
        if all_equal {
            selected = consider_smallest(t, &mut ids[..k], selected, last, &mut cutoff_len, id);
        }
    }
    if all_equal {
        retain_ids(t, &mut ids[..k]);
        return;
    }
    let Cut::Top { threshold, ties } = cut(heap, obs) else {
        return;
    };
    let mut above = 0;
    for id in 0..n {
        if t.row(id)[word] > threshold {
            ids[above] = id as u32;
            above += 1;
        }
    }
    let mut selected = 0;
    let mut cutoff_len = 0;
    for id in 0..n {
        if t.row(id)[word] == threshold {
            selected =
                consider_smallest(t, &mut ids[above..k], selected, last, &mut cutoff_len, id);
        }
    }
    debug_assert_eq!(selected, ties);
    retain_ids(t, &mut ids[..k]);
}

/// Keep the `heap.len()` smallest keys: a max-heap, `last` caching the largest of them.
fn consider_smallest(
    t: &GroupTable,
    heap: &mut [u32],
    len: usize,
    last: &mut [u8],
    cutoff_len: &mut usize,
    id: usize,
) -> usize {
    let k = heap.len();
    if len < k {
        heap[len] = id as u32;
        let len = len + 1;
        if len == k {
            for i in (0..k / 2).rev() {
                sift_key(t, heap, i);
            }
            *cutoff_len = cache_key(t, heap[0], last);
        }
        return len;
    }
    if key::cmp(t.key(id), &last[..*cutoff_len]).is_ge() {
        return len;
    }
    heap[0] = id as u32;
    sift_key(t, heap, 0);
    *cutoff_len = cache_key(t, heap[0], last);
    len
}

fn cache_key(t: &GroupTable, id: u32, last: &mut [u8]) -> usize {
    let key = t.key(id as usize);
    last[..key.len()].copy_from_slice(key);
    key.len()
}

fn sift_key(t: &GroupTable, heap: &mut [u32], i: usize) {
    let less = |a: u32, b: u32| key::cmp(t.key(a as usize), t.key(b as usize)).is_gt();
    sift_down(heap, i, less);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::Agg;
    use crate::table::upsert;
    use crate::testutil::{Groups, Rng};
    use core::cmp::Reverse;

    /// The groups, by index in key order, that the two passes output.
    fn top(counts: &[u64], observed_in: &[usize], keep: usize) -> Vec<usize> {
        let mut heap = vec![0; keep];
        let len = observed_in
            .iter()
            .fold(0, |len, &i| observe(&mut heap, len, counts[i]));
        let mut cut = cut(&heap, len);
        (0..counts.len())
            .filter(|&i| admit(&mut cut, counts[i]))
            .collect()
    }

    /// The groups a sort outputs: count descending, then key; all of them for `keep` 0.
    fn sorted(counts: &[u64], keep: usize) -> Vec<usize> {
        let mut order: Vec<usize> = (0..counts.len()).collect();
        order.sort_by_key(|&i| (Reverse(counts[i]), i));
        if keep > 0 {
            order.truncate(keep);
        }
        order.sort_unstable();
        order
    }

    #[test]
    fn the_passes_output_what_a_sort_does() {
        let mut rng = Rng::new(5);
        for case in 0..2000 {
            let n = rng.below(60) as usize;
            // Narrow ranges make many ties at the threshold; wide ones make none.
            let range = [1, 2, 5, 1 << 40][case % 4];
            let counts: Vec<u64> = (0..n).map(|_| rng.below(range)).collect();
            // Pass A's order is the table's, not key order.
            let mut observed_in: Vec<usize> = (0..n).collect();
            for i in (1..n).rev() {
                observed_in.swap(i, rng.below(i as u64 + 1) as usize);
            }
            let keep = rng.below(n as u64 + 3) as usize;
            assert_eq!(
                top(&counts, &observed_in, keep),
                sorted(&counts, keep),
                "{counts:?} keep {keep}"
            );
        }
    }

    #[test]
    fn nothing_is_cut_with_no_more_groups_than_keep() {
        let mut heap = [0; 3];
        assert_eq!(cut(&heap, 0), Cut::All);
        assert_eq!(cut(&[], 0), Cut::All);
        let len = [7, 7].iter().fold(0, |len, &c| observe(&mut heap, len, c));
        assert_eq!(cut(&heap, len), Cut::All);
        let len = observe(&mut heap, len, 1);
        assert_eq!(
            cut(&heap, len),
            Cut::Top {
                threshold: 1,
                ties: 1
            }
        );
    }

    #[test]
    fn ties_at_the_threshold_go_to_the_first_in_key_order() {
        let counts = [3, 9, 3, 3, 9, 3];
        assert_eq!(top(&counts, &[5, 4, 3, 2, 1, 0], 4), [0, 1, 2, 4]);
        assert_eq!(top(&counts, &[0, 1, 2, 3, 4, 5], 2), [1, 4]);
    }

    #[test]
    fn all_equal_counts_keep_the_smallest_keys() {
        let n = 80;
        let keep = 7;
        let mut rows = Groups::new(1);
        for i in 0..n {
            let mut key = (i as u64)
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .to_be_bytes()
                .to_vec();
            key.resize(8 + i % 3, 0);
            rows.push(&key, &[1]);
        }
        let mut t = GroupTable::new(n, n * 10, 0, 1).unwrap();
        upsert(&mut t, &[Agg::Count], rows.all()).unwrap();
        let mut expect: Vec<_> = (0..n).map(|i| rows.key(i).to_vec()).collect();
        expect.sort();
        expect.truncate(keep);
        let (mut heap, mut ids, mut last) = (vec![0; keep], vec![0; n], vec![0; 10]);
        cut_table(&mut t, 0, &mut heap, &mut ids, &mut last);
        let mut got: Vec<_> = (0..t.len()).map(|id| t.key(id).to_vec()).collect();
        got.sort();
        assert_eq!(got, expect);
    }

    #[test]
    fn the_table_cut_keeps_what_a_sort_does() {
        let mut rng = Rng::new(9);
        for case in 0..500 {
            let n = rng.below(80) as usize + 1;
            let range = [1, 3, 1 << 40][case % 3];
            let mut rows = Groups::new(1);
            let mut expect = Vec::new();
            for i in 0..n {
                // Distinct keys of 8 to 10 bytes, inserted out of key order.
                let mut key = (i as u64)
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .to_be_bytes()
                    .to_vec();
                key.resize(8 + i % 3, 0);
                let count = rng.below(range);
                rows.push(&key, &[count]);
                expect.push((Reverse(count), key));
            }
            expect.sort();
            let keep = rng.below(n as u64 + 3) as usize;
            if keep > 0 {
                expect.truncate(keep);
            }
            let mut t = GroupTable::new(n, n * 10, 0, 1).unwrap();
            upsert(&mut t, &[Agg::Count], rows.all()).unwrap();
            let (mut heap, mut ids, mut last) = (vec![0; keep], vec![0; n], vec![0; 10]);
            cut_table(&mut t, 0, &mut heap, &mut ids, &mut last);
            let mut got: Vec<_> = (0..t.len())
                .map(|id| (Reverse(t.row(id)[0]), t.key(id).to_vec()))
                .collect();
            got.sort();
            assert_eq!(got, expect, "case {case} keep {keep}");
        }
    }
}
