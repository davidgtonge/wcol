//! A row exchange's hashes (`RowSend::Hash`): each row's key of some columns, hashed as the
//! aggregate's tables hash a group's key ([`build::fold_keys`]), so a row goes to the partition
//! its group would. One hash, whatever the payload the exchange moves.

use wcol_aggregate::schema::Schema;
use wcol_aggregate::Fold;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::WcolResult;
use wcol_data::WcolBatch;

use super::{build, place, Columns, Inputs, Places};
use crate::tasks::reduce::schema;

/// What hashing a batch's rows holds for each row: its word, fold and hash
/// ([`RowHashes::hash`]).
pub const ROW_HASH_BYTES: usize = 2 * size_of::<u64>() + size_of::<Fold>();

/// The keys of `keys`' columns, and room to hash a batch's.
pub(crate) struct RowHashes {
    schema: Schema,
    inputs: Inputs,
    places: Places,
    words: Vec<u64>,
    folds: Vec<Fold>,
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
            words: Vec::new(),
            folds: Vec::new(),
            hashes: Vec::new(),
        })
    }

    /// The hash of each of `rows`' keys in `batch`, in order.
    pub(crate) fn hash(&mut self, batch: &WcolBatch<'_>, rows: &[u32]) -> WcolResult<&[u64]> {
        place(&mut self.places, &self.inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places: &self.places,
        };
        self.words.resize(rows.len(), 0);
        self.folds.resize(rows.len(), Fold::START);
        let scratch = build::Scratch {
            heads: rows,
            words: &mut self.words,
            folds: &mut self.folds,
        };
        build::fold_keys(&self.schema, columns, scratch)?;
        self.hashes.clear();
        self.hashes
            .extend(self.folds.iter().map(|fold| fold.finish()));
        Ok(&self.hashes)
    }
}

pub(crate) use wcol_aggregate::combine::route;

#[cfg(test)]
mod tests;
