//! `WHERE` predicates as packed row masks over [`WcolBatch`] columns: predicates evaluated once
//! per dictionary entry, so the engine knows nothing about the source format.

mod filter;
pub use filter::{to_meta, to_spec};
mod profile;
pub use profile::{
    clear_spill_boundaries, last_resident_group_bytes, last_resident_groups,
    last_spill_groups_flushed, last_spill_peak_interner_bytes, last_spill_peak_live_bytes,
    last_spill_runs, publish_reducer_v2_spill, spill_boundary_wire, SpillBoundary,
};
use profile::{phase, PHASE_FILTER_NS};

mod mask;

use std::sync::Arc;

use super::{reject_unsupported_predicates, CatalogColumn};
use crate::ir::Predicate;
use crate::stream::{SelectionMask, WcolBatch, WcolColumn};
use filter::PredColumnFilter as ColumnFilter;

/// One input column of a batch, by catalog id.
#[derive(Clone, Copy)]
pub(crate) enum ColRef<'a> {
    I64 {
        values: &'a [i64],
        nulls: &'a [u8],
    },
    Dict {
        ids: &'a [u32],
        nulls: &'a [u8],
        entries: &'a Arc<Vec<i64>>,
    },
    DictBytes {
        ids: &'a [u32],
        nulls: &'a [u8],
        offsets: &'a Arc<Vec<u32>>,
        bytes: &'a Arc<Vec<u8>>,
    },
    Utf8 {
        offsets: &'a [u32],
        lengths: Option<&'a [u32]>,
        bytes: &'a [u8],
        nulls: &'a [u8],
    },
    F64 {
        values: &'a [f64],
        nulls: &'a [u8],
    },
    DictF64 {
        ids: &'a [u32],
        nulls: &'a [u8],
        entries: &'a Arc<Vec<f64>>,
    },
}

impl ColRef<'_> {}

pub(crate) type Cols<'a> = Vec<Option<ColRef<'a>>>;

fn cols_of<'a>(batch: &WcolBatch<'a>, width: usize) -> Result<Cols<'a>, String> {
    let rows = batch.row_count;
    let mut cols: Cols<'a> = vec![None; width];
    for col in batch.columns {
        let (column, col_ref, len, nulls_len) = match *col {
            WcolColumn::I64 {
                column,
                values,
                nulls,
            } => (
                column,
                ColRef::I64 { values, nulls },
                values.len(),
                nulls.len(),
            ),
            WcolColumn::DictId {
                column,
                ids,
                nulls,
                dictionary,
            } => {
                if let Some(entries) = dictionary.int_entries() {
                    if ids.iter().any(|id| *id as usize >= entries.len()) {
                        return Err("dictionary index out of range".to_string());
                    }
                    (
                        column,
                        ColRef::Dict {
                            ids,
                            nulls,
                            entries,
                        },
                        ids.len(),
                        nulls.len(),
                    )
                } else if let Some((offsets, bytes)) = dictionary.byte_entries() {
                    let n = dictionary.entry_count();
                    if ids.iter().any(|id| *id as usize >= n) {
                        return Err("dictionary index out of range".to_string());
                    }
                    (
                        column,
                        ColRef::DictBytes {
                            ids,
                            nulls,
                            offsets,
                            bytes,
                        },
                        ids.len(),
                        nulls.len(),
                    )
                } else if let Some(entries) = dictionary.float_entries() {
                    if ids.iter().any(|id| *id as usize >= entries.len()) {
                        return Err("dictionary index out of range".to_string());
                    }
                    (
                        column,
                        ColRef::DictF64 {
                            ids,
                            nulls,
                            entries,
                        },
                        ids.len(),
                        nulls.len(),
                    )
                } else {
                    return Err("dictionary column has no entries".to_string());
                }
            }
            WcolColumn::F64 {
                column,
                values,
                nulls,
            } => (
                column,
                ColRef::F64 { values, nulls },
                values.len(),
                nulls.len(),
            ),
            WcolColumn::Utf8 {
                column,
                offsets,
                lengths,
                bytes,
                nulls,
            } => {
                let expect = match lengths {
                    None => rows + 1,
                    Some(_) => rows,
                };
                if offsets.len() != expect {
                    return Err("utf8 offsets length mismatch".to_string());
                }
                if lengths.is_some_and(|len| len.len() != rows) {
                    return Err("utf8 lengths length mismatch".to_string());
                }
                (
                    column,
                    ColRef::Utf8 {
                        offsets,
                        lengths,
                        bytes,
                        nulls,
                    },
                    nulls.len(),
                    nulls.len(),
                )
            }
        };
        if len != rows || nulls_len != rows {
            return Err("decoded columns have different lengths".to_string());
        }
        if let Some(slot) = cols.get_mut(column as usize) {
            *slot = Some(col_ref);
        }
    }
    Ok(cols)
}

/// `WHERE` predicates as packed masks.
pub struct BatchFilter {
    filters: Vec<ColumnFilter>,
    scratch: Vec<wcol_predicate::DictScratch>,
    /// Each filter's scratch dictionary, held while its table is cached.
    held: Vec<filter::Held>,
    width: usize,
}

impl BatchFilter {
    /// `Ok(None)` means the predicates are valid but use a shape these kernels do not run.
    pub fn from_predicates(
        predicates: &[Predicate],
        catalog: &[CatalogColumn],
    ) -> Result<Option<Self>, String> {
        reject_unsupported_predicates(predicates, catalog)?;
        Ok(filter::compile(predicates, catalog).map(|filters| {
            let scratch = wcol_predicate::scratch_for(&filters);
            Self {
                held: vec![filter::Held::default(); filters.len()],
                filters,
                scratch,
                width: catalog.len(),
            }
        }))
    }

    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn selection(&mut self, batch: &WcolBatch<'_>) -> Result<SelectionMask, String> {
        let rows = batch.row_count;
        if self.filters.is_empty() {
            return Ok(SelectionMask::all(rows));
        }
        let _phase = phase(&PHASE_FILTER_NS);
        let cols = cols_of(batch, self.width)?;
        let mut mask = mask::full_mask(rows);
        filter::evaluate_conjunction(
            &self.filters,
            &mut self.scratch,
            &mut self.held,
            &cols,
            &mut mask,
        )?;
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
        let _phase = phase(&PHASE_FILTER_NS);
        let cols = cols_of(batch, self.width)?;
        words.resize(mask::words_for(rows), 0);
        mask::clear_tail(&mut words, rows);
        filter::evaluate_conjunction(
            &self.filters,
            &mut self.scratch,
            &mut self.held,
            &cols,
            &mut words,
        )?;
        Ok(SelectionMask::from_words(rows, words))
    }
}

/// Deterministic 64-bit hash of a text value (fixed-key SipHash). Two equal strings always get
/// the same key within one build; distinct strings collide with probability about n^2 / 2^65.
pub fn text_hash(bytes: &[u8]) -> i64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish() as i64
}

#[cfg(test)]
mod conjunction_tests;
