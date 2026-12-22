//! Resumable page kernel: selected once when a data page opens, matched on each resume.

use wcol_predicate::integer::IntPred;
use wcol_predicate::spec::{CmpOp, ColumnMeta, Literal, Predicate};
use wcol_predicate::CompiledPredicate;

use crate::encoding::{Encoding, Physical};

/// How a planned column is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnRole {
    Materialize,
    FilterMask,
    Both,
}

impl ColumnRole {
    /// Independent output vs filter use. Unused columns materialize (the scan default).
    pub fn from_usage(materialize: bool, filter: bool) -> Self {
        match (materialize, filter) {
            (true, true) => Self::Both,
            (false, true) => Self::FilterMask,
            _ => Self::Materialize,
        }
    }

    pub fn materialize(self) -> bool {
        matches!(self, Self::Materialize | Self::Both)
    }

    pub fn filter(self) -> bool {
        matches!(self, Self::FilterMask | Self::Both)
    }
}

/// Filter fusion settings. Empty specs mean no fused filter (materialize only).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Fusion {
    /// One role per planned column. Empty: every column materializes.
    pub roles: Vec<ColumnRole>,
    /// Predicates; `column` is the planned column index.
    pub specs: Vec<Predicate>,
    /// The only rows to keep, by row group of the footer: each the indexes of its rows,
    /// ascending. Every other row is dropped before any column reads it. `None` keeps all.
    pub rows: Option<Vec<Vec<u64>>>,
}

/// What a scan does with one planned column, decided once when its filters are compiled: whether
/// its values are kept for the caller, and the predicates, a conjunction, that every page of it
/// evaluates whole. Several on one column are its one predicate, as compiling merged them.
#[derive(Clone, Debug)]
pub struct ColumnPlan {
    pub materialize: bool,
    pub preds: Vec<CompiledPredicate>,
}

impl ColumnPlan {
    /// A column kept and not filtered: the plan of every column of a scan without filters.
    pub fn keep() -> Self {
        Self {
            materialize: true,
            preds: Vec::new(),
        }
    }
}

/// Which predicates this scanner will evaluate, and which remain for the caller.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FusionPlan {
    pub accepted: Vec<Predicate>,
    /// Indexes into the specs slice that the scanner will not evaluate.
    pub residual: Vec<usize>,
}

/// Split `specs` into those this scanner evaluates and those it leaves to the caller.
/// `columns` is planned-column metadata; each spec's `column` is a planned index.
pub fn plan_fusion(specs: &[Predicate], columns: &[ColumnMeta]) -> FusionPlan {
    let mut accepted = Vec::new();
    let mut residual = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        if fusable(spec, columns) {
            accepted.push(spec.clone());
        } else {
            residual.push(i);
        }
    }
    FusionPlan { accepted, residual }
}

fn fusable(spec: &Predicate, columns: &[ColumnMeta]) -> bool {
    let Some(meta) = columns.get(spec.column() as usize) else {
        return false;
    };
    can_evaluate(spec, meta.physical)
        && wcol_predicate::compile(std::slice::from_ref(spec), columns).is_some()
}

/// Plan-time capability: encodings are chosen per page; unsupported pages still evaluate
/// these shapes against that page's values.
fn can_evaluate(spec: &Predicate, physical: i32) -> bool {
    match physical {
        1 | 2 => matches!(
            spec,
            Predicate::Compare {
                value: Literal::Int(_),
                ..
            }
        ),
        6 => matches!(
            spec,
            Predicate::Like { .. }
                | Predicate::Compare {
                    op: CmpOp::Eq | CmpOp::NotEq,
                    value: Literal::Text(_),
                    ..
                }
        ),
        _ => false,
    }
}

/// Kernel selected for the current data page. Parameters live in the variant. A fused kernel only
/// filters, reading no values; a page of a column that keeps its values is filtered as they are
/// read ([`Self::Materialize`]), but for dictionary ids, which do for both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageKernel {
    /// PLAIN INT32 values within `lo..=hi`, tested where they lie in the page.
    PlainInt32 { lo: i32, hi: i32 },
    /// PLAIN INT64 values within `lo..=hi`.
    PlainInt64 { lo: i64, hi: i64 },
    /// Dictionary ids: acceptance is filled once from the dictionary, then each id or run
    /// updates the mask. The compiled predicate lives on the column.
    DictFilter,
    /// PLAIN BYTE_ARRAY: borrowed page slices, no string-buffer copy for the filter.
    PlainBytes,
    /// Existing [`crate::page::DataPage::read`] path.
    Materialize,
}

impl PageKernel {
    /// The kernel for a data page of a column planned as `plan`. A fused kernel evaluates the
    /// column's whole predicate; any other page is decoded into the column's values and
    /// evaluated there ([`Self::Materialize`]), so no page leaves a predicate unevaluated.
    pub fn select(physical: Physical, encoding: Encoding, plan: &ColumnPlan) -> Self {
        let preds = plan.preds.as_slice();
        let int = |p: &CompiledPredicate| matches!(p, CompiledPredicate::Int { .. });
        let text = |p: &CompiledPredicate| matches!(p, CompiledPredicate::Text(_));
        if preds.is_empty() {
            return Self::Materialize;
        }
        match (encoding, physical) {
            // Each entry's acceptance is filled from every predicate, then ids update the mask.
            (Encoding::Dictionary, Physical::Int32 | Physical::Int64 | Physical::Boolean)
                if preds.iter().all(int) =>
            {
                Self::DictFilter
            }
            (Encoding::Dictionary, Physical::ByteArray) if preds.iter().all(text) => {
                Self::DictFilter
            }
            (Encoding::Plain, Physical::ByteArray)
                if !plan.materialize && preds.iter().all(text) =>
            {
                Self::PlainBytes
            }
            (Encoding::Plain, Physical::Int32 | Physical::Int64) if !plan.materialize => {
                plain_range(preds, physical).unwrap_or(Self::Materialize)
            }
            _ => Self::Materialize,
        }
    }
}

/// The PLAIN kernel that evaluates `preds` whole, if one does: a single range, as `=`, `<`, `>=`
/// and BETWEEN compile to, and two comparisons of a column merge into.
fn plain_range(preds: &[CompiledPredicate], physical: Physical) -> Option<PageKernel> {
    let [CompiledPredicate::Int {
        pred: IntPred::Range { lo, hi },
        negated: false,
    }] = *preds
    else {
        return None;
    };
    Some(match physical {
        // Compiling narrows an INT32 column's ranges to its type.
        Physical::Int32 => PageKernel::PlainInt32 {
            lo: lo.try_into().ok()?,
            hi: hi.try_into().ok()?,
        },
        _ => PageKernel::PlainInt64 { lo, hi },
    })
}
