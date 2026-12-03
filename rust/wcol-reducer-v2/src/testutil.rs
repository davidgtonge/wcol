//! Helpers shared by the unit tests.

use core::ops::Range;

use crate::table::Batch;

/// A xorshift generator: deterministic, so a failing case runs the same again.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        // Xorshift never leaves zero.
        Self(seed | 1)
    }

    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Owned groups, keys and rows of `row_words` words, laid out as a [`Batch`].
#[derive(Debug, PartialEq)]
pub struct Groups {
    pub offsets: Vec<u32>,
    pub keys: Vec<u8>,
    pub rows: Vec<u64>,
    row_words: usize,
}

impl Groups {
    pub fn new(row_words: usize) -> Self {
        Self {
            offsets: vec![0],
            keys: Vec::new(),
            rows: Vec::new(),
            row_words,
        }
    }

    pub fn push(&mut self, key: &[u8], row: &[u64]) {
        assert_eq!(row.len(), self.row_words);
        self.keys.extend_from_slice(key);
        self.offsets.push(self.keys.len() as u32);
        self.rows.extend_from_slice(row);
    }

    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn key(&self, i: usize) -> &[u8] {
        &self.keys[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    pub fn row(&self, i: usize) -> &[u64] {
        &self.rows[i * self.row_words..][..self.row_words]
    }

    pub fn batch(&self, ids: Range<usize>) -> Batch<'_> {
        Batch {
            key_offsets: &self.offsets[ids.start..=ids.end],
            keys: &self.keys,
            rows: &self.rows[ids.start * self.row_words..ids.end * self.row_words],
        }
    }

    pub fn all(&self) -> Batch<'_> {
        self.batch(0..self.len())
    }
}
