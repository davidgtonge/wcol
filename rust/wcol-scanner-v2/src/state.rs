//! Resumable page kernel: selected once when a data page opens, matched on each resume.

use wcol_predicate::spec::{CmpOp, ColumnMeta, PredicateSpec, ScalarSpec};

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

    /// True when this page did not evaluate the fused predicate itself.
    /// Unsupported encodings evaluate the predicate on this page's rows immediately
    /// ([`crate::predicate`] page-local), not via a whole-batch rematerialize.
    pub fn needs_scan_fallback(self, kernel: PageKernel) -> bool {
        self.filter() && !kernel.evaluates_filter()
    }

    /// Whether this page writes decoded values into the batch output.
    ///
    /// Fused [`FilterMask`](Self::FilterMask) kernels do not: the predicate is already
    /// on the selection. Unsupported pages still materialize *this page* so the
    /// predicate can run against those rows. `WCOL_SCAN_KEEP_FILTER_VALUES=1`
    /// restores storing every filter column (the old whole-batch fallback).
    pub fn keep_decoded_values(self, kernel: PageKernel, extra_preds: bool) -> bool {
        if keep_filter_values() {
            return kernel.materialize() || self.filter();
        }
        kernel.materialize()
            || (extra_preds
                && self.filter()
                && kernel.evaluates_filter()
                && !matches!(
                    kernel,
                    PageKernel::DictFilter { .. } | PageKernel::PlainBytes { .. }
                ))
    }
}

fn keep_filter_values() -> bool {
    match std::env::var("WCOL_SCAN_KEEP_FILTER_VALUES") {
        Ok(value) => matches!(value.as_str(), "1" | "on" | "true" | "yes"),
        Err(_) => false,
    }
}

/// Filter fusion settings. Empty specs mean no fused filter (materialize only).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Fusion {
    /// One role per planned column. Empty: every column materializes.
    pub roles: Vec<ColumnRole>,
    /// Predicates; `column` is the planned column index.
    pub specs: Vec<PredicateSpec>,
}

/// Which predicates this scanner will evaluate, and which remain for the caller.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FusionPlan {
    pub accepted: Vec<PredicateSpec>,
    /// Indexes into the specs slice that the scanner will not evaluate.
    pub residual: Vec<usize>,
}

/// Split `specs` into those this scanner evaluates and those it leaves to the caller.
/// `columns` is planned-column metadata; each spec's `column` is a planned index.
pub fn plan_fusion(specs: &[PredicateSpec], columns: &[ColumnMeta]) -> FusionPlan {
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

fn fusable(spec: &PredicateSpec, columns: &[ColumnMeta]) -> bool {
    let Some(meta) = columns.get(spec.column() as usize) else {
        return false;
    };
    can_evaluate(spec, meta.physical)
        && wcol_predicate::compile(std::slice::from_ref(spec), columns).is_some()
}

/// Plan-time capability: encodings are chosen per page; unsupported pages still evaluate
/// these shapes against that page's values.
fn can_evaluate(spec: &PredicateSpec, physical: i32) -> bool {
    match physical {
        1 | 2 => matches!(
            spec,
            PredicateSpec::Compare {
                value: ScalarSpec::Int(_),
                ..
            }
        ),
        6 => matches!(
            spec,
            PredicateSpec::Like { .. }
                | PredicateSpec::Compare {
                    op: CmpOp::Eq | CmpOp::Ne,
                    value: ScalarSpec::Text(_),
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

    /// True when this kernel itself AND-ed the fused predicate onto the selection.
    pub fn evaluates_filter(self) -> bool {
        !matches!(self, Self::Materialize)
    }

    pub fn select(
        physical: Physical,
        encoding: Encoding,
        optional: bool,
        role: ColumnRole,
        spec: Option<&PredicateSpec>,
    ) -> Self {
        let materialize = role.materialize();
        let filter = role.filter();
        if !filter || spec.is_none() {
            return Self::Materialize;
        }
        if encoding == Encoding::Dictionary {
            return match (physical, spec) {
                (
                    Physical::Int32 | Physical::Int64 | Physical::Boolean,
                    Some(
                        PredicateSpec::Compare {
                            value: ScalarSpec::Int(_),
                            ..
                        }
                        | PredicateSpec::In { .. },
                    ),
                )
                | (
                    Physical::ByteArray,
                    Some(
                        PredicateSpec::Compare {
                            value: ScalarSpec::Text(_),
                            ..
                        }
                        | PredicateSpec::Like { .. }
                        | PredicateSpec::In { .. },
                    ),
                ) => Self::DictFilter {
                    optional,
                    materialize,
                },
                _ => Self::Materialize,
            };
        }
        if encoding != Encoding::Plain {
            return Self::Materialize;
        }
        if physical == Physical::ByteArray
            && !materialize
            && matches!(
                spec,
                Some(
                    PredicateSpec::Compare {
                        value: ScalarSpec::Text(_),
                        op: CmpOp::Eq | CmpOp::Ne,
                        ..
                    } | PredicateSpec::Like { .. }
                )
            )
        {
            // FilterMask only: borrowed page slices, no string-buffer copy.
            // Both still materializes (existing read path) so SELECT of the filtered
            // column keeps its values; scan fallback re-evaluates the predicate.
            return Self::PlainBytes {
                optional,
                materialize: false,
            };
        }
        match (physical, spec) {
            (
                Physical::Int32,
                Some(PredicateSpec::Compare {
                    op: CmpOp::Eq,
                    value: ScalarSpec::Int(t),
                    ..
                }),
            ) => Self::PlainInt32Eq {
                target: *t,
                optional,
                materialize,
            },
            (
                Physical::Int32,
                Some(PredicateSpec::Compare {
                    op: CmpOp::Gt,
                    value: ScalarSpec::Int(t),
                    ..
                }),
            ) => Self::PlainInt32Gt {
                target: *t,
                optional,
                materialize,
            },
            (
                Physical::Int64,
                Some(PredicateSpec::Compare {
                    op: CmpOp::Eq,
                    value: ScalarSpec::Int(t),
                    ..
                }),
            ) => Self::PlainInt64Eq {
                target: *t,
                optional,
                materialize,
            },
            (
                Physical::Int64,
                Some(PredicateSpec::Compare {
                    op: CmpOp::Gt,
                    value: ScalarSpec::Int(t),
                    ..
                }),
            ) => Self::PlainInt64Gt {
                target: *t,
                optional,
                materialize,
            },
            _ => Self::Materialize,
        }
    }
}
