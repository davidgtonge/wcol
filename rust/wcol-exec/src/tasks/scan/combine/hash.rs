//! A row exchange's hashes (`RowSend::Hash`): each row's key of some columns, written and
//! hashed as the aggregate's tables store and hash a group's key ([`build::write_keys`]), so a
//! row goes to the partition its group would. One hash, whatever the payload the exchange moves.

use wcol_aggregate::schema::Schema;
use wcol_aggregate::Fold;
use wcol_data::catalog::CatalogColumn;
use wcol_data::WcolBatch;

use super::{build, place, Columns, Inputs, Places};
use crate::tasks::reduce::schema;

/// What hashing a batch's rows holds for each row: its row, word, fold and hash, and its key's
/// offset ([`RowHashes::hash`]).
pub const ROW_HASH_BYTES: usize = 2 * size_of::<u32>() + 2 * size_of::<u64>() + size_of::<Fold>();

/// The keys of `keys`' columns, and room to write and hash a batch's.
pub(crate) struct RowHashes {
    schema: Schema,
    inputs: Inputs,
    places: Places,
    heads: Vec<u32>,
    words: Vec<u64>,
    folds: Vec<Fold>,
    offsets: Vec<u32>,
    keys: Vec<u8>,
    hashes: Vec<u64>,
}

impl RowHashes {
    /// The hashes of keys of columns `keys`, typed by `catalog`, grouped as a GROUP BY of them.
    pub(crate) fn new(keys: &[u32], catalog: &[CatalogColumn]) -> Result<Self, String> {
        let schema = schema(keys, &[], catalog).map_err(|why| format!("{why:?}"))?;
        Ok(Self {
            schema,
            inputs: Inputs {
                keys: keys.to_vec(),
                hashed: false,
                aggs: Vec::new(),
            },
            places: Places::default(),
            heads: Vec::new(),
            words: Vec::new(),
            folds: Vec::new(),
            offsets: Vec::new(),
            keys: Vec::new(),
            hashes: Vec::new(),
        })
    }

    /// The hash of each of `rows`' keys in `batch`, in order.
    pub(crate) fn hash(&mut self, batch: &WcolBatch<'_>, rows: &[u32]) -> Result<&[u64], String> {
        place(&mut self.places, &self.inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places: &self.places,
        };
        let n = rows.len();
        let strings = self.schema.string_keys();
        let texts = (0..self.schema.key_parts()).filter(|&p| strings >> p & 1 == 1);
        let text_bytes: usize = rows
            .iter()
            .map(|&row| {
                (texts.clone())
                    .map(|p| build::text_len(columns.key(p), row as usize))
                    .sum::<usize>()
            })
            .sum();
        self.heads.clear();
        self.heads.extend_from_slice(rows);
        self.words.resize(n, 0);
        self.folds.resize(n, Fold::START);
        self.offsets.resize(n + 1, 0);
        self.offsets[0] = 0;
        self.keys
            .resize(n * self.schema.min_stored_key_bytes() + text_bytes, 0);
        self.hashes.resize(n, 0);
        let scratch = build::Scratch {
            heads: &self.heads,
            words: &mut self.words,
            folds: &mut self.folds,
        };
        build::write_keys(
            &self.schema,
            columns,
            false,
            scratch,
            &mut self.offsets,
            &mut self.keys,
            &mut self.hashes,
        )
        .map_err(|fault| format!("a row's key of columns {:?}: {fault:?}", self.inputs.keys))?;
        Ok(&self.hashes)
    }
}

/// The partition of `partitions` a key hashed to `hash` goes to: its high half, spread evenly
/// by multiply-shift, as the aggregate's exchange routes a group (`wcol_aggregate`'s `route`).
pub(crate) fn route(hash: u64, partitions: u32) -> u32 {
    (((hash >> 32) * u64::from(partitions)) >> 32) as u32
}

#[cfg(test)]
mod tests;
