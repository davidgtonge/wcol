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

/// Kernel selected for the current data page. Parameters live in the variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageKernel {
    PlainInt32Eq {
        target: i64,
        optional: bool,
        materialize: bool,
    },
    PlainInt32Gt {
        target: i64,
        optional: bool,
        materialize: bool,
    },
    PlainInt64Eq {
        target: i64,
        optional: bool,
        materialize: bool,
    },
    PlainInt64Gt {
        target: i64,
        optional: bool,
        materialize: bool,
    },
    /// Dictionary ids: acceptance is filled once from the dictionary, then each id or run
    /// updates the mask. The compiled predicate lives on the column.
    DictFilter { optional: bool, materialize: bool },
    /// PLAIN BYTE_ARRAY: borrowed page slices, no string-buffer copy for the filter.
    PlainBytes { optional: bool, materialize: bool },
    /// Existing [`crate::page::DataPage::read`] path.
    Materialize,
}

impl PageKernel {
    pub fn materialize(self) -> bool {
        match self {
            Self::PlainInt32Eq { materialize, .. }
            | Self::PlainInt32Gt { materialize, .. }
            | Self::PlainInt64Eq { materialize, .. }
            | Self::PlainInt64Gt { materialize, .. }
            | Self::DictFilter { materialize, .. }
            | Self::PlainBytes { materialize, .. } => materialize,
            Self::Materialize => true,
        }
    }

    /// The kernel for a data page of a column planned as `plan`. A fused kernel evaluates the
    /// column's whole predicate; any other page is decoded into the column's values and
    /// evaluated there ([`Self::Materialize`]), so no page leaves a predicate unevaluated.
    pub fn select(
        physical: Physical,
        encoding: Encoding,
        optional: bool,
        plan: &ColumnPlan,
    ) -> Self {
        let materialize = plan.materialize;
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
                Self::DictFilter {
                    optional,
                    materialize,
                }
            }
            (Encoding::Dictionary, Physical::ByteArray) if preds.iter().all(text) => {
                Self::DictFilter {
                    optional,
                    materialize,
                }
            }
            // A column kept goes through the read path, which packs or lends its values.
            (Encoding::Plain, Physical::ByteArray) if !materialize && preds.iter().all(text) => {
                Self::PlainBytes {
                    optional,
                    materialize,
                }
            }
            (Encoding::Plain, Physical::Int32 | Physical::Int64) => {
                match (physical, plain_int(preds, physical)) {
                    (Physical::Int32, Some(IntKernel::Eq(target))) => Self::PlainInt32Eq {
                        target,
                        optional,
                        materialize,
                    },
                    (Physical::Int32, Some(IntKernel::Gt(target))) => Self::PlainInt32Gt {
                        target,
                        optional,
                        materialize,
                    },
                    (Physical::Int64, Some(IntKernel::Eq(target))) => Self::PlainInt64Eq {
                        target,
                        optional,
                        materialize,
                    },
                    (Physical::Int64, Some(IntKernel::Gt(target))) => Self::PlainInt64Gt {
                        target,
                        optional,
                        materialize,
                    },
                    _ => Self::Materialize,
                }
            }
            _ => Self::Materialize,
        }
    }
}

/// The comparison a PLAIN integer kernel runs.
enum IntKernel {
    Eq(i64),
    Gt(i64),
}

/// The PLAIN integer kernel that evaluates `preds` whole, if one does: a single range that is
/// one value, or bounded only below. Compiling narrows an INT32 column's ranges to its type,
/// so its upper bound is then `i32::MAX`.
fn plain_int(preds: &[CompiledPredicate], physical: Physical) -> Option<IntKernel> {
    let [CompiledPredicate::Int {
        pred: IntPred::Range { lo, hi },
        negated: false,
    }] = preds
    else {
        return None;
    };
    let top = match physical {
        Physical::Int32 => i64::from(i32::MAX),
        _ => i64::MAX,
    };
    match (*lo, *hi) {
        (lo, hi) if lo == hi => Some(IntKernel::Eq(lo)),
        (lo, hi) if hi == top => lo.checked_sub(1).map(IntKernel::Gt),
        _ => None,
    }
}
