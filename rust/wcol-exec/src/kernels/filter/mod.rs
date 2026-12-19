//! `WHERE` predicates as packed row masks over [`WcolBatch`] columns: predicates evaluated once
//! per dictionary entry, so the filter knows nothing about the source format.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::mask::{clear_tail, words_for};
use wcol_data::WcolBatch;
use wcol_predicate::{ColumnMeta, DictScratch, Filter, Predicate};

/// `WHERE` predicates as packed masks.
pub struct BatchFilter {
    filters: Vec<Filter>,
    scratch: Vec<DictScratch>,
    /// The rows of the last batch [`Self::select`] marked, mask words over its rows: room for
    /// one batch, kept from batch to batch, so marking one allocates nothing.
    mask: Vec<u32>,
}

impl BatchFilter {
    /// `Ok(None)` means the predicates are valid but use a shape these kernels do not run. Its
    /// mask has room for a batch of `batch_rows`, what its owner's floor counts for it.
    pub fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> Result<Option<Self>, String> {
        reject_unsupported_predicates(predicates, catalog)?;
        let columns: Vec<ColumnMeta> = catalog.iter().map(ColumnMeta::of).collect();
        Ok(
            wcol_predicate::compile(predicates, &columns).map(|filters| Self {
                scratch: wcol_predicate::scratch_for(&filters),
                filters,
                mask: Vec::with_capacity(words_for(batch_rows)),
            }),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    /// Mark the rows of `batch` that `selected` keeps (mask words over its rows; all without)
    /// and every predicate holds on: its mask, which [`Self::mask`] gives until the next
    /// batch. A word `selected` lacks keeps no row.
    pub fn select(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> Result<&[u32], String> {
        let rows = batch.row_count;
        let words = words_for(rows);
        self.mask.clear();
        // Exact, as a floor counts one batch's words: none for a batch that fits.
        self.mask.reserve_exact(words);
        match selected {
            Some(selected) => {
                self.mask
                    .extend_from_slice(&selected[..selected.len().min(words)]);
                self.mask.resize(words, 0);
            }
            None => self.mask.resize(words, u32::MAX),
        }
        clear_tail(&mut self.mask, rows);
        wcol_predicate::evaluate_conjunction(
            &self.filters,
            &mut self.scratch,
            batch,
            &mut self.mask,
        )?;
        Ok(&self.mask)
    }

    /// The rows of the last batch [`Self::select`] marked.
    pub fn mask(&self) -> &[u32] {
        &self.mask
    }
}

/// `LIKE` compares strings; on a numeric column it is an error when the filter is built.
pub fn reject_unsupported_predicates(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
) -> Result<(), String> {
    for predicate in predicates {
        if let Predicate::Like { column, .. } = predicate {
            if catalog.get(*column as usize).map(|c| c.kind) != Some(ColumnKind::Text) {
                return Err("LIKE needs a text column".to_string());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod conjunction_tests;
