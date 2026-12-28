//! S3-FIFO (Yang et al., SOSP 2023): which block's slot goes to a new one. Pure: it moves no bytes.
//!
//! A new block queues in `small`, a tenth of the cache. One that a later query has used by the time
//! it reaches the front moves to `main`; any other leaves, and only its key is remembered, in
//! `ghost`: if it comes back soon it goes to `main` at once. So a scan of much that nobody asks for
//! again passes through `small` and leaves what is in `main`.
//!
//! The paper counts every use. Here a query counts once a block, as one query reads a block many
//! times, for the columns and pages in it, which says nothing of whether another will.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

/// The most uses counted: a block of `main` stays for as many more rounds.
const MOST_USES: u8 = 3;
/// `small`'s part of the cache.
const SMALL_PART: usize = 10;

pub struct S3Fifo<K> {
    slots: usize,
    held: HashMap<K, Held>,
    small: VecDeque<K>,
    main: VecDeque<K>,
    /// Keys that left `small` unused, oldest first, each with its number in `ghosts`: a key that
    /// came back since has another there, or none.
    ghost: VecDeque<(K, u64)>,
    ghosts: HashMap<K, u64>,
    left: u64,
}

struct Held {
    slot: u32,
    uses: u8,
    /// The last query to use it.
    query: u32,
}

impl<K: Copy + Eq + Hash> S3Fifo<K> {
    pub fn new(slots: usize) -> Self {
        Self {
            slots,
            held: HashMap::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: VecDeque::new(),
            ghosts: HashMap::new(),
            left: 0,
        }
    }

    pub fn contains(&self, key: &K) -> bool {
        self.held.contains_key(key)
    }

    /// The slot of `key`, used by `query`.
    pub fn get(&mut self, key: &K, query: u32) -> Option<u32> {
        let held = self.held.get_mut(key)?;
        if held.query != query {
            held.query = query;
            held.uses = MOST_USES.min(held.uses + 1);
        }
        Some(held.slot)
    }

    /// Hold `key`, which is not held, in `slot`, for `query`.
    pub fn insert(&mut self, key: K, slot: u32, query: u32) {
        let queue = match self.ghosts.remove(&key) {
            Some(_) => &mut self.main,
            None => &mut self.small,
        };
        queue.push_back(key);
        let uses = 0;
        self.held.insert(key, Held { slot, uses, query });
    }

    /// Hold `key` no longer. It looks at every key held, as it is for what seldom happens.
    pub fn remove(&mut self, key: &K) {
        self.held.remove(key);
        self.small.retain(|held| held != key);
        self.main.retain(|held| held != key);
    }

    /// Let go of a block, and return its slot; `None` if none is held.
    pub fn evict(&mut self) -> Option<u32> {
        loop {
            let from_small = self.small.len() > self.slots / SMALL_PART || self.main.is_empty();
            let queue = match from_small {
                true => &mut self.small,
                false => &mut self.main,
            };
            let key = queue.pop_front()?;
            let held = self.held.get_mut(&key)?;
            if held.uses > 0 {
                // Each turn takes a block from `small` or a use from `main`, so this ends.
                held.uses = if from_small { 0 } else { held.uses - 1 };
                self.main.push_back(key);
                continue;
            }
            let slot = held.slot;
            self.held.remove(&key);
            if from_small {
                self.remember(key);
            }
            return Some(slot);
        }
    }

    /// Remember that `key` left, for as many blocks as the cache has.
    fn remember(&mut self, key: K) {
        self.left += 1;
        self.ghost.push_back((key, self.left));
        self.ghosts.insert(key, self.left);
        while self.ghost.len() > self.slots {
            let Some((old, number)) = self.ghost.pop_front() else {
                return;
            };
            if self.ghosts.get(&old) == Some(&number) {
                self.ghosts.remove(&old);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::S3Fifo;

    /// Use `key` in `query` as a cache would; whether it was held.
    fn read(cache: &mut S3Fifo<u32>, slots: u32, key: u32, query: u32) -> bool {
        if cache.get(&key, query).is_some() {
            return true;
        }
        let held = cache.held.len() as u32;
        let slot = if held < slots {
            held
        } else {
            cache.evict().unwrap()
        };
        cache.insert(key, slot, query);
        false
    }

    #[test]
    fn a_long_scan_leaves_what_queries_share() {
        let mut cache = S3Fifo::new(100);
        for query in 0..2 {
            for key in 0..50 {
                read(&mut cache, 100, key, query);
            }
        }
        // Each block of the scan is read many times, by the one query.
        for key in 1000..3000 {
            for _ in 0..5 {
                read(&mut cache, 100, key, 2);
            }
        }
        assert!((0..50).all(|key| read(&mut cache, 100, key, 3)));
    }

    #[test]
    fn a_block_that_comes_back_stays() {
        let mut cache = S3Fifo::new(10);
        for key in 0..11 {
            read(&mut cache, 10, key, 0);
        }
        assert!(!read(&mut cache, 10, 0, 1), "the first left for the last");
        for key in 20..60 {
            read(&mut cache, 10, key, 2);
        }
        assert!(read(&mut cache, 10, 0, 3));
    }

    #[test]
    fn every_slot_holds_one_block_and_what_it_remembers_is_bounded() {
        let mut cache = S3Fifo::new(16);
        let mut key = 1u32;
        for query in 0..20_000 {
            key = key.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            // Some keys far more often than others.
            read(&mut cache, 16, (key >> 16) % (1 + (key >> 8) % 64), query);
        }
        let mut slots: Vec<u32> = cache.held.values().map(|held| held.slot).collect();
        slots.sort_unstable();
        assert_eq!(slots, (0..16).collect::<Vec<_>>());
        assert_eq!(cache.small.len() + cache.main.len(), 16);
        assert!(cache.ghost.len() <= 16 && cache.ghosts.len() <= 16);
        assert!((0..16).all(|_| cache.evict().is_some()));
        assert_eq!(cache.evict(), None);
    }
}
