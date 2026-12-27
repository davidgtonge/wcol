//! `WHERE` predicates as packed row masks over [`WcolBatch`] columns: predicates evaluated once
//! per dictionary entry, so the filter knows nothing about the source format.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::WcolResult;
use wcol_data::mask::{clear_tail, is_zero, words_for};
use wcol_data::WcolBatch;
use wcol_predicate::{ColumnMeta, DictScratch, Filter, Predicate, Tested};

use crate::kernels::compute::{Regex, REGEX_BYTES};

/// `WHERE` predicates as packed masks.
pub(crate) struct BatchFilter {
    filters: Vec<Filter>,
    scratch: Vec<DictScratch>,
    /// Each OR among the predicates: a filter for each of its branches, run after `filters`.
    any: Vec<Vec<BatchFilter>>,
    /// Each regular expression among them, run last: they cost the most a row.
    matching: Vec<Matching>,
    /// The rows of the last batch [`Self::select`] marked, mask words over its rows: room for
    /// one batch, kept from batch to batch, so marking one allocates nothing.
    mask: Vec<u32>,
}

impl BatchFilter {
    /// `Ok(None)` means the predicates are valid but use a shape these kernels do not run. Its
    /// mask has room for a batch of `batch_rows`, what its owner's floor counts for it
    /// ([`Self::bytes_for`]).
    pub(crate) fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> WcolResult<Option<Self>> {
        reject_unsupported_predicates(predicates, catalog)?;
        let (mut any, mut matching) = (Vec::new(), Vec::new());
        for predicate in predicates {
            match predicate {
                Predicate::Or(branches) => {
                    let branches = (branches.iter())
                        .map(|branch| Self::from_predicates(branch, catalog, batch_rows))
                        .collect::<WcolResult<Option<_>>>()?;
                    let Some(branches) = branches else {
                        return Ok(None);
                    };
                    any.push(branches);
                }
                Predicate::Regex {
                    column,
                    pattern,
                    negated,
                } => matching.push(Matching {
                    column: *column,
                    regex: Regex::new(pattern)?,
                    negated: *negated,
                    tested: Tested::default(),
                }),
                _ => {}
            }
        }
        let columns: Vec<ColumnMeta> = catalog.iter().map(ColumnMeta::of).collect();
        let tests = (predicates.iter())
            .filter(|p| !matches!(p, Predicate::Or(_) | Predicate::Regex { .. }));
        Ok(
            wcol_predicate::compile(tests, &columns).map(|filters| Self {
                scratch: wcol_predicate::scratch_for(&filters),
                filters,
                any,
                matching,
                mask: Vec::with_capacity(words_for(batch_rows)),
            }),
        )
    }

    /// What a filter of `predicates` holds over batches of `batch_rows` rows: itself, and each
    /// predicate compiled; its mask, room for a batch's words; a byte for each of `entries`
    /// entries of the dictionary each predicate last tested; each regular expression's
    /// [`REGEX_BYTES`]; each IN's compiled list ([`wcol_predicate::in_bytes`]); and each OR's
    /// branches' own.
    pub(crate) fn bytes_for(predicates: &[Predicate], batch_rows: usize, entries: usize) -> usize {
        let own = size_of::<Self>() + words_for(batch_rows) * size_of::<u32>();
        predicates.iter().fold(own, |bytes, predicate| {
            let held = match predicate {
                Predicate::Or(branches) => (branches.iter())
                    .map(|branch| Self::bytes_for(branch, batch_rows, entries))
                    .fold(size_of::<Vec<Self>>(), usize::saturating_add),
                Predicate::Regex { .. } => {
                    entries.saturating_add(REGEX_BYTES + size_of::<Matching>())
                }
                Predicate::In { values, .. } => {
                    entries.saturating_add(wcol_predicate::in_bytes(values))
                }
                _ => entries,
            };
            bytes
                .saturating_add(held)
                .saturating_add(size_of::<Filter>() + size_of::<DictScratch>())
        })
    }

    /// Mark the rows of `batch` that `selected` keeps (mask words over its rows; all without)
    /// and every predicate holds on: its mask, which [`Self::mask`] gives until the next
    /// batch. A word `selected` lacks keeps no row.
    pub(crate) fn select(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<&[u32]> {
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
        for branches in &mut self.any {
            keep_any(branches, batch, &mut self.mask)?;
        }
        for matching in &mut self.matching {
            matching.retain(batch, &mut self.mask)?;
        }
        Ok(&self.mask)
    }

    /// The rows of the last batch [`Self::select`] marked.
    pub(crate) fn mask(&self) -> &[u32] {
        &self.mask
    }
}

/// A regular expression's predicate: the rows whose text in `column` it finds a match in, or
/// when `negated` none; NULL in neither.
struct Matching {
    column: u32,
    regex: Regex,
    negated: bool,
    /// Whether each entry of the dictionary last tested matches.
    tested: Tested<Option<bool>>,
}

impl Matching {
    fn retain(&mut self, batch: &WcolBatch<'_>, mask: &mut [u32]) -> WcolResult<()> {
        let (regex, negated) = (&mut self.regex, self.negated);
        wcol_predicate::retain_text_by(&mut self.tested, batch, self.column, mask, |text| {
            regex.is_match(text) != negated
        })
    }
}

/// Clear the rows of `mask` that no filter of `branches` keeps, an OR's: a row its branches
/// are all FALSE or NULL on is dropped, as SQL's OR is NULL there. Each branch tests only the
/// rows no branch before it kept, which `mask` holds as they go.
fn keep_any(
    branches: &mut [BatchFilter],
    batch: &WcolBatch<'_>,
    mask: &mut [u32],
) -> WcolResult<()> {
    let mut tested = 0;
    while tested < branches.len() && !is_zero(mask) {
        let kept = branches[tested].select(batch, Some(mask))?;
        mask.iter_mut()
            .zip(kept)
            .for_each(|(row, kept)| *row &= !kept);
        tested += 1;
    }
    // The branches' masks hold the rows kept, each once; any not tested hold an older batch's.
    mask.fill(0);
    for branch in &branches[..tested] {
        (mask.iter_mut().zip(branch.mask())).for_each(|(row, kept)| *row |= kept);
    }
    Ok(())
}

/// `LIKE` and a regular expression test strings; on a numeric column each is an error when the
/// filter is built.
fn reject_unsupported_predicates(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
) -> WcolResult<()> {
    for predicate in predicates {
        if let Predicate::Like { column, .. } | Predicate::Regex { column, .. } = predicate {
            if catalog.get(*column as usize).map(|c| c.kind) != Some(ColumnKind::Text) {
                return Err("LIKE and regular expressions need a text column".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod conjunction_tests;
