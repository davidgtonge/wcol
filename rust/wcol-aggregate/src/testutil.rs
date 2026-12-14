//! Helpers shared by the unit tests.

use core::ops::Range;

/// The reference sketch the unit tests check `sketch.rs` against.
#[path = "../tests/common/hll.rs"]
pub mod hll;

use crate::agg::{self, Agg, AggError};
use crate::columns::{Layout, Widths};
use crate::pack::Packing;
use crate::schema::AggSpec;
use crate::sketch::Slot;
use crate::table::{self, Batch, Consumed, GroupTable};
use crate::ConfigError;

/// A table of `aggs`' states, every column at its widest, as rows of a table took them.
pub fn open(
    groups: usize,
    key_bytes: usize,
    sketch_bytes: usize,
    aggs: &[Agg],
    packing: &Packing,
) -> Result<GroupTable, ConfigError> {
    let states = (&Layout::new(aggs, &[]), Widths::Widest);
    GroupTable::new(groups, key_bytes, sketch_bytes, states, packing)
}

/// [`table::upsert`], with ids of its own.
pub fn upsert(t: &mut GroupTable, batch: Batch) -> Result<Consumed, AggError> {
    let mut ids = vec![0; batch.len()];
    table::upsert(t, batch, table::KeyForm::Canonical, &mut ids)
}

/// Group `id`'s states as a row.
pub fn row_of(t: &GroupTable, id: usize) -> Vec<u64> {
    let mut row = vec![0; t.states().row_words()];
    t.row(id, &mut row);
    row
}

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

/// Owned groups, keys and rows of `row_words` words and their sketches, laid out as a
/// [`Batch`].
#[derive(Debug, PartialEq)]
pub struct Groups {
    pub offsets: Vec<u32>,
    pub keys: Vec<u8>,
    pub hashes: Vec<u64>,
    pub rows: Vec<u64>,
    pub sketches: Vec<u8>,
    row_words: usize,
}

impl Groups {
    pub fn new(row_words: usize) -> Self {
        Self {
            offsets: vec![0],
            keys: Vec::new(),
            hashes: Vec::new(),
            rows: Vec::new(),
            sketches: Vec::new(),
            row_words,
        }
    }

    pub fn push(&mut self, key: &[u8], row: &[u64]) {
        assert_eq!(row.len(), self.row_words);
        self.keys.extend_from_slice(key);
        self.offsets.push(self.keys.len() as u32);
        self.hashes.push(crate::key::hash(key));
        self.rows.extend_from_slice(row);
    }

    /// Push `row` of `aggs`, copying its sketches from `from`, its holder's bytes.
    pub fn push_sketched(&mut self, aggs: &[Agg], key: &[u8], row: &[u64], from: &[u8]) {
        self.push(key, row);
        let at = self.rows.len() - row.len();
        for (_, span) in agg::spans(aggs).filter(|(g, _)| *g == Agg::Sketch) {
            let w = &mut self.rows[at..][span];
            let sketch = agg::sketch_in(w, from);
            let start = self.sketches.len();
            self.sketches.extend_from_slice(sketch);
            w[1] = Slot::of(start..self.sketches.len()).word();
        }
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
            hashes: &self.hashes[ids.start..ids.end],
            rows: &self.rows[ids.start * self.row_words..ids.end * self.row_words],
            sketches: &self.sketches,
        }
    }

    pub fn all(&self) -> Batch<'_> {
        self.batch(0..self.len())
    }
}

/// An aggregate of wire kind `kind` over column 1, kept as `agg`.
pub fn spec(kind: u8, agg: Agg) -> AggSpec {
    AggSpec {
        kind,
        column: 1,
        agg,
    }
}
