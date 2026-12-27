//! `WHERE` predicates as packed row masks over [`WcolBatch`] columns: predicates evaluated once
//! per dictionary entry, so the filter knows nothing about the source format.

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::WcolResult;
use wcol_data::mask::{clear_tail, is_zero, words_for};
use wcol_data::WcolBatch;
use wcol_predicate::{ColumnMeta, DictScratch, Filter, Predicate, Tested};

use crate::kernels::compute::{Regex, REGEX_BYTES};

/// `WHERE` predicates, which clear the rows they do not hold on in their caller's mask.
pub(crate) struct BatchFilter {
    filters: Vec<Filter>,
    scratch: Vec<DictScratch>,
    /// Each OR among the predicates, run after `filters`.
    any: Vec<Or>,
    /// Each regular expression among them, run last: they cost the most a row.
    matching: Vec<Matching>,
}

/// The mask words of `batch_rows` rows, which a filter's caller has room for: kept from batch
/// to batch, so filtering one allocates nothing.
pub(crate) fn mask_room(batch_rows: usize) -> Vec<u32> {
    Vec::with_capacity(words_for(batch_rows))
}

/// Mark in `mask` the rows of `rows` that `selected` keeps (mask words; all without): a word
/// `selected` lacks keeps none.
pub(crate) fn mark_selected(mask: &mut Vec<u32>, selected: Option<&[u32]>, rows: usize) {
    let words = words_for(rows);
    mask.clear();
    // Exact, as a floor counts one batch's words: none for a batch that fits.
    mask.reserve_exact(words);
    match selected {
        Some(selected) => {
            mask.extend_from_slice(&selected[..selected.len().min(words)]);
            mask.resize(words, 0);
        }
        None => mask.resize(words, u32::MAX),
    }
    clear_tail(mask, rows);
}

impl BatchFilter {
    /// For batches of up to `batch_rows` rows. `Ok(None)` means the predicates are valid but
    /// use a shape these kernels do not run.
    pub(crate) fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> WcolResult<Option<Self>> {
        reject_unsupported_predicates(predicates, catalog)?;
        // Exact, as a floor counts them.
        let count = |of: fn(&Predicate) -> bool| predicates.iter().filter(|p| of(p)).count();
        let mut any = Vec::with_capacity(count(|p| matches!(p, Predicate::Or(_))));
        let mut matching = Vec::with_capacity(count(|p| matches!(p, Predicate::Regex { .. })));
        for predicate in predicates {
            match predicate {
                Predicate::Or(branches) => {
                    let mut tests = Vec::with_capacity(branches.len());
                    for branch in branches {
                        let Some(test) = Self::from_predicates(branch, catalog, batch_rows)? else {
                            return Ok(None);
                        };
                        tests.push(test);
                    }
                    any.push(Or {
                        branches: tests,
                        rest: mask_room(batch_rows),
                        took: mask_room(batch_rows),
                    });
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
            }),
        )
    }

    /// What a filter of `predicates` holds over batches of `batch_rows` rows: itself, and each
    /// predicate compiled; a byte for each of `entries` entries of the dictionary each
    /// predicate last tested; each regular expression's [`REGEX_BYTES`]; each IN's compiled
    /// list ([`wcol_predicate::in_bytes`]); and each OR's two masks and its branches' own.
    pub(crate) fn bytes_for(predicates: &[Predicate], batch_rows: usize, entries: usize) -> usize {
        predicates
            .iter()
            .fold(size_of::<Self>(), |bytes, predicate| {
                let held = match predicate {
                    Predicate::Or(branches) => (branches.iter())
                        .map(|branch| Self::bytes_for(branch, batch_rows, entries))
                        .fold(
                            size_of::<Or>() + 2 * mask_bytes(batch_rows),
                            usize::saturating_add,
                        ),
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

    /// Clear the rows of `mask`, words over `batch`'s rows, that not every predicate holds on.
    pub(crate) fn retain(&mut self, batch: &WcolBatch<'_>, mask: &mut [u32]) -> WcolResult<()> {
        wcol_predicate::evaluate_conjunction(&self.filters, &mut self.scratch, batch, mask)?;
        for or in &mut self.any {
            or.retain(batch, mask)?;
        }
        for matching in &mut self.matching {
            matching.retain(batch, mask)?;
        }
        Ok(())
    }

    /// Move the rows of `rest` that every predicate holds on into `took`, a branch's of an OR
    /// or a `CASE`: `took`'s last rows go.
    pub(crate) fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        rest: &mut [u32],
        took: &mut Vec<u32>,
    ) -> WcolResult<()> {
        took.clear();
        took.extend_from_slice(rest);
        self.retain(batch, took)?;
        (rest.iter_mut().zip(took)).for_each(|(rest, took)| *rest &= !*took);
        Ok(())
    }
}

/// What the mask of [`mask_room`] holds.
pub(crate) fn mask_bytes(batch_rows: usize) -> usize {
    words_for(batch_rows) * size_of::<u32>()
}

/// An OR: a filter for each of its branches.
struct Or {
    branches: Vec<BatchFilter>,
    /// The rows no branch has kept, and those the last one did, while it runs.
    rest: Vec<u32>,
    took: Vec<u32>,
}

impl Or {
    /// Clear the rows of `mask` that no branch keeps: a row its branches are all FALSE or NULL
    /// on is dropped, as SQL's OR is NULL there. Each branch tests only the rows no branch
    /// before it kept.
    fn retain(&mut self, batch: &WcolBatch<'_>, mask: &mut [u32]) -> WcolResult<()> {
        let Self {
            branches,
            rest,
            took,
        } = self;
        rest.clear();
        rest.extend_from_slice(mask);
        for branch in branches {
            if is_zero(rest) {
                break;
            }
            branch.take(batch, rest, took)?;
        }
        mask.iter_mut()
            .zip(rest)
            .for_each(|(row, rest)| *row &= !*rest);
        Ok(())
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
