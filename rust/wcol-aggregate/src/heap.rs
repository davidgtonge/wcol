//! Binary min-heap moves on a caller's slice, ordered by `less`: the rank kernel's counts and
//! tied groups live in fixed buffers, so it cannot use an allocating heap ([`crate::rank`]).

/// Move `heap[i]` up to its place.
pub fn sift_up<T: Copy>(heap: &mut [T], mut i: usize, less: impl Fn(T, T) -> bool) {
    while i > 0 {
        let parent = (i - 1) / 2;
        if !less(heap[i], heap[parent]) {
            break;
        }
        heap.swap(i, parent);
        i = parent;
    }
}

/// Move `heap[i]` down to its place.
pub fn sift_down<T: Copy>(heap: &mut [T], mut i: usize, less: impl Fn(T, T) -> bool) {
    loop {
        let left = 2 * i + 1;
        if left >= heap.len() {
            return;
        }
        let right = left + 1;
        let child = if right < heap.len() && less(heap[right], heap[left]) {
            right
        } else {
            left
        };
        if !less(heap[child], heap[i]) {
            return;
        }
        heap.swap(i, child);
        i = child;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::Rng;

    #[test]
    fn the_heap_yields_items_in_order() {
        let mut rng = Rng::new(11);
        let keys: Vec<u64> = (0..40).map(|_| rng.below(7)).collect();
        let less = |a: u32, b: u32| (keys[a as usize], a) < (keys[b as usize], b);
        let mut heap = vec![0u32; keys.len()];
        for (len, c) in (0..keys.len() as u32).enumerate() {
            heap[len] = c;
            sift_up(&mut heap[..=len], len, less);
        }
        let mut popped = Vec::new();
        for len in (1..=keys.len()).rev() {
            popped.push(heap[0]);
            heap.swap(0, len - 1);
            sift_down(&mut heap[..len - 1], 0, less);
        }
        let mut expect: Vec<u32> = (0..keys.len() as u32).collect();
        expect.sort_by_key(|&c| (keys[c as usize], c));
        assert_eq!(popped, expect);
    }
}
