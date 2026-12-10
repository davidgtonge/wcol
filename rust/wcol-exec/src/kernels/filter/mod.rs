//! `WHERE` predicates as packed row masks over [`WcolBatch`] columns: predicates evaluated once
//! per dictionary entry, so the filter knows nothing about the source format.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::mask::{clear_tail, full_mask, words_for};
use wcol_data::{SelectionMask, WcolBatch};
use wcol_predicate::{ColumnMeta, DictScratch, Filter, Predicate};

/// `WHERE` predicates as packed masks.
pub struct BatchFilter {
    filters: Vec<Filter>,
    scratch: Vec<DictScratch>,
}

impl BatchFilter {
    /// `Ok(None)` means the predicates are valid but use a shape these kernels do not run.
    pub fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
    ) -> Result<Option<Self>, String> {
        reject_unsupported_predicates(predicates, catalog)?;
        let columns: Vec<ColumnMeta> = catalog.iter().map(ColumnMeta::of).collect();
        Ok(
            wcol_predicate::compile(predicates, &columns).map(|filters| Self {
                scratch: wcol_predicate::scratch_for(&filters),
                filters,
            }),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn selection(&mut self, batch: &WcolBatch<'_>) -> Result<SelectionMask, String> {
        let rows = batch.row_count;
        if self.filters.is_empty() {
            return Ok(SelectionMask::all(rows));
        }
        let mut mask = full_mask(rows);
        wcol_predicate::evaluate_conjunction(&self.filters, &mut self.scratch, batch, &mut mask)?;
        Ok(SelectionMask::from_words(rows, mask))
    }

    /// AND these predicates onto an existing packed mask (partial fusion: fused bits first).
    pub fn and_words(
        &mut self,
        batch: &WcolBatch<'_>,
        words: &[u32],
    ) -> Result<SelectionMask, String> {
        self.and_owned_words(batch, words.to_vec())
    }

    /// [`Self::and_words`] taking ownership of the fused mask so it is not copied again.
    pub fn and_owned_words(
        &mut self,
        batch: &WcolBatch<'_>,
        mut words: Vec<u32>,
    ) -> Result<SelectionMask, String> {
        let rows = batch.row_count;
        if self.filters.is_empty() {
            return Ok(SelectionMask::from_words(rows, words));
        }
        words.resize(words_for(rows), 0);
        clear_tail(&mut words, rows);
        wcol_predicate::evaluate_conjunction(&self.filters, &mut self.scratch, batch, &mut words)?;
        Ok(SelectionMask::from_words(rows, words))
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
