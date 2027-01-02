//! Helpers shared by the unit tests.

use core::ops::Range;

/// The reference sketch the unit tests check `sketch.rs` against.
#[path = "../tests/common/hll.rs"]
pub mod hll;

use crate::agg::{self, Agg, AggError, State};
use crate::arena::Slot;
use crate::columns::{Layout, Widths};
use crate::combine::KeyRows;
use crate::pack::{Packing, CANONICAL};
use crate::schema::{AggKind, AggSpec, Schema};
use crate::table::{self, Batch, Consumed, GroupTable, TableSize};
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
    let size = TableSize {
        groups,
        key_bytes,
        sketch_bytes,
    };
    GroupTable::new(size, states, packing)
}

/// [`table::upsert`], with ids of its own.
pub fn upsert(t: &mut GroupTable, batch: Batch) -> Result<Consumed, AggError> {
    let mut ids = vec![0; batch.len()];
    table::upsert(t, batch, &mut ids)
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

/// A hash of keys that a test's tables only compare as bytes: any one, as long as the test
/// hashes each key by it alone. Keys whose hash must be a scan's hash them by
/// [`crate::schema::canonical_key_hash`].
pub fn hash(key: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(key)
}

/// Owned groups, keys and rows of `row_words` words and their sketches, laid out as a
/// [`Batch`]: each canonical key hashed as a scan hashes it, by its schema, or by [`hash`].
#[derive(Debug, PartialEq)]
pub struct Groups {
    pub offsets: Vec<u32>,
    pub keys: Vec<u8>,
    pub hashes: Vec<u64>,
    pub rows: Vec<u64>,
    pub sketches: Vec<u8>,
    row_words: usize,
    schema: Option<Schema>,
}

impl Groups {
    /// Groups whose keys only a table compares, hashed by [`hash`].
    pub fn new(row_words: usize) -> Self {
        Self {
            offsets: vec![0],
            keys: Vec::new(),
            hashes: Vec::new(),
            rows: Vec::new(),
            sketches: Vec::new(),
            row_words,
            schema: None,
        }
    }

    /// Groups of `schema`, each canonical key hashed as a scan hashes it.
    pub fn of(schema: &Schema) -> Self {
        Self {
            schema: Some(schema.clone()),
            ..Self::new(schema.row_words())
        }
    }

    pub fn push(&mut self, key: &[u8], row: &[u64]) {
        assert_eq!(row.len(), self.row_words);
        self.keys.extend_from_slice(key);
        self.offsets.push(self.keys.len() as u32);
        self.hashes.push(match &self.schema {
            Some(s) => crate::schema::canonical_key_hash(s, key),
            None => hash(key),
        });
        self.rows.extend_from_slice(row);
    }

    /// Push `row` of `aggs`, copying its held states from `from`, its holder's bytes.
    pub fn push_sketched(&mut self, aggs: &[Agg], key: &[u8], row: &[u64], from: &[u8]) {
        self.push(key, row);
        let at = self.rows.len() - row.len();
        for (kind, span) in agg::held_spans(aggs) {
            let w = &mut self.rows[at..][span];
            let sketch = agg::held_in(kind, w, from);
            let start = self.sketches.len();
            self.sketches.extend_from_slice(sketch);
            w[1] = Slot::of(start..self.sketches.len()).word();
        }
    }

    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    /// These groups, their canonical keys as `packing` stores them, their hashes kept.
    pub fn stored(&self, packing: &Packing) -> Groups {
        let mut keys = Vec::new();
        let mut offsets = vec![0];
        for i in 0..self.len() {
            let at = keys.len();
            keys.resize(at + packing.stored_len(&CANONICAL, self.key(i)), 0);
            packing.store(&CANONICAL, self.key(i), &mut keys[at..]);
            offsets.push(keys.len() as u32);
        }
        Groups {
            offsets,
            keys,
            hashes: self.hashes.clone(),
            rows: self.rows.clone(),
            sketches: self.sketches.clone(),
            row_words: self.row_words,
            schema: self.schema.clone(),
        }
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
pub fn spec(kind: AggKind, agg: Agg) -> AggSpec {
    AggSpec {
        kind,
        column: 1,
        agg,
    }
}

/// Aggregate `index`'s state in `row`.
pub fn read_at(aggs: &[Agg], row: &[u64], index: usize) -> State {
    let (agg, span) = agg::spans(aggs)
        .nth(index)
        .expect("an aggregate of the row");
    agg::read(agg, &row[span])
}

/// Set aggregate `index`'s state in `row`.
pub fn write_at(aggs: &[Agg], row: &mut [u64], index: usize, state: State) -> Result<(), AggError> {
    let (agg, span) = agg::spans(aggs)
        .nth(index)
        .expect("an aggregate of the row");
    agg::write(agg, &mut row[span], state)
}

/// A dropped row's group in a test's group array ([`runs_of`]).
pub const NO_GROUP: u32 = u32::MAX;

/// A batch's runs as a scan gives them ([`agg::Runs`]), from a group a row.
pub struct Grouped {
    groups: Vec<u32>,
    heads: Vec<u32>,
    kept: Vec<u32>,
    start: usize,
    end: usize,
}

impl Grouped {
    /// The runs of `groups`, [`NO_GROUP`] for a dropped row, as batch rows from `start`: each
    /// kept row starts a run when its group is not the last kept row's, or `split` says so.
    pub fn at(groups: &[u32], start: usize, mut split: impl FnMut(usize) -> bool) -> Self {
        let end = start + groups.len();
        let mut runs = Self {
            groups: Vec::new(),
            heads: Vec::new(),
            kept: vec![0; end.div_ceil(32)],
            start,
            end,
        };
        for (i, &g) in groups.iter().enumerate().filter(|&(_, &g)| g != NO_GROUP) {
            let row = start + i;
            runs.kept[row >> 5] |= 1 << (row & 31);
            if runs.groups.last() != Some(&g) || split(i) {
                runs.groups.push(g);
                runs.heads.push(row as u32);
            }
        }
        runs
    }

    pub fn runs(&self) -> agg::Runs<'_> {
        agg::Runs {
            groups: &self.groups,
            heads: &self.heads,
            kept: agg::Kept::Bits(&self.kept),
            start: self.start,
            end: self.end,
        }
    }
}

/// The first `n` rows' heads and selection bits, a key each and all kept ([`KeyRows`]).
pub struct EachRow {
    heads: Vec<u32>,
    kept: Vec<u32>,
}

impl EachRow {
    pub fn new(n: usize) -> Self {
        Self {
            heads: (0..n as u32).collect(),
            kept: vec![u32::MAX; n.div_ceil(32)],
        }
    }

    /// The first `n` of them.
    pub fn rows(&self, n: usize) -> KeyRows<'_> {
        KeyRows {
            heads: &self.heads[..n],
            kept: &self.kept,
            start: 0,
            end: n,
        }
    }
}

/// The runs of `groups` from row 0, [`NO_GROUP`] for a dropped row ([`Grouped::at`]).
pub fn runs_of(groups: &[u32]) -> Grouped {
    Grouped::at(groups, 0, |_| false)
}
