//! A row exchange's hashes (`RowSend::Hash`): each row's key of some columns, written and
//! hashed as the aggregate's tables store and hash a group's key ([`build::write_keys`]), so a
//! row goes to the partition its group would. One hash, whatever the payload the exchange moves.

use wcol_aggregate::schema::Schema;
use wcol_aggregate::Fold;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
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
    pub(crate) fn new(keys: &[u32], catalog: &[CatalogColumn]) -> WcolResult<Self> {
        let schema = schema(keys, &[], catalog)?;
        Ok(Self {
            schema,
            inputs: Inputs {
                keys: keys.to_vec(),
                text: build::TextKeys::Stored,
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

    /// What hashing `batch_rows` rows holds: [`ROW_HASH_BYTES`] and a key's fixed part each. A
    /// text key's bytes are its column's.
    pub(crate) fn bytes_for(&self, batch_rows: usize) -> Option<usize> {
        batch_rows.checked_mul(ROW_HASH_BYTES + self.schema.min_stored_key_bytes())
    }

    /// The hash of each of `rows`' keys in `batch`, in order.
    pub(crate) fn hash(&mut self, batch: &WcolBatch<'_>, rows: &[u32]) -> WcolResult<&[u64]> {
        place(&mut self.places, &self.inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places: &self.places,
        };
        let n = rows.len();
        let strings = self.schema.string_keys();
        let texts = (0..self.schema.key_parts()).filter(|&p| strings >> p & 1 == 1);
        // Each key's start, where a canonical key is written ([`build::write_keys`]).
        self.offsets.clear();
        self.offsets.push(0);
        let mut end = 0;
        for &row in rows {
            let text: usize = (texts.clone())
                .map(|p| build::text_len(columns.key(p), row as usize))
                .sum();
            end += self.schema.min_stored_key_bytes() + text;
            self.offsets.push(end as u32);
        }
        self.heads.clear();
        self.heads.extend_from_slice(rows);
        self.words.resize(n, 0);
        self.folds.resize(n, Fold::START);
        // Exactly: a task asks its host for one copy of the text (`RowSink::text_copies`).
        self.keys.reserve_exact(end.saturating_sub(self.keys.len()));
        self.keys.resize(end, 0);
        self.hashes.resize(n, 0);
        let scratch = build::Scratch {
            heads: &self.heads,
            words: &mut self.words,
            folds: &mut self.folds,
        };
        build::write_keys(
            &self.schema,
            columns,
            self.inputs.text,
            scratch,
            build::Written {
                offsets: &mut self.offsets,
                keys: &mut self.keys,
                hashes: &mut self.hashes,
            },
        )?;
        Ok(&self.hashes)
    }
}

pub(crate) use wcol_aggregate::combine::route;

#[cfg(test)]
mod tests;
