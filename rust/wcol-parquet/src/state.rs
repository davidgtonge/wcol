//! Resumable page kernel: selected once when a data page opens, matched on each resume.

use std::sync::Arc;

use wcol_data::catalog::PhysicalType;
use wcol_predicate::integer::IntPred;
use wcol_predicate::{CmpOp, ColumnMeta, CompiledPredicate, Literal, Predicate, TextPred};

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
}

/// Filter fusion settings. Empty specs mean no fused filter (materialize only).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Fusion {
    /// One role per planned column. Empty: every column materializes.
    pub roles: Vec<ColumnRole>,
    /// Predicates; `column` is the planned column index.
    pub specs: Vec<Predicate>,
    pub rows: Listed,
}

/// The rows to keep, listed by row group of the footer: each the indexes of its rows, ascending.
/// The others are dropped before any column reads them.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Listed {
    #[default]
    All,
    Only(Vec<Vec<u64>>),
    /// Shared: a table's deleted rows, which its plan holds too.
    AllBut(Vec<Arc<[u32]>>),
}

impl Listed {
    /// Whether it lists rows of `row_groups`, given by their rows, in order.
    pub(crate) fn fits(&self, row_groups: &[u64]) -> bool {
        fn within<T: Copy + Into<u64>>(lists: &[impl AsRef<[T]>], row_groups: &[u64]) -> bool {
            lists.len() == row_groups.len()
                && lists.iter().zip(row_groups).all(|(rows, &total)| {
                    let rows = rows.as_ref();
                    rows.windows(2).all(|w| w[0].into() < w[1].into())
                        && rows.last().is_none_or(|&last| last.into() < total)
                })
        }
        match self {
            Self::All => true,
            Self::Only(rows) => within(rows, row_groups),
            Self::AllBut(rows) => within(rows, row_groups),
        }
    }
}

/// An integer predicate, or, `negated`, what it does not pass: a NULL passes neither.
#[derive(Clone, Debug)]
pub struct IntTest {
    pub pred: IntPred,
    pub negated: bool,
}

/// The predicates on one column, a conjunction that every page of it evaluates whole, of the type
/// its values have. Several on one column are its one predicate, as compiling merged them.
#[derive(Clone, Debug, Default)]
pub enum ColumnPreds {
    #[default]
    None,
    Ints(Vec<IntTest>),
    Texts(Vec<TextPred>),
}

impl ColumnPreds {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Those of `compiled`, all on one column; `None` if one is of another type than the rest, or
    /// is one no page evaluates ([`evaluates`]).
    pub fn of(compiled: impl IntoIterator<Item = CompiledPredicate>) -> Option<Self> {
        let mut preds = Self::None;
        for pred in compiled {
            match (&mut preds, pred) {
                (Self::None, CompiledPredicate::Int { pred, negated }) => {
                    preds = Self::Ints(vec![IntTest { pred, negated }]);
                }
                (Self::Ints(tests), CompiledPredicate::Int { pred, negated }) => {
                    tests.push(IntTest { pred, negated });
                }
                (Self::None, CompiledPredicate::Text(pred)) => preds = Self::Texts(vec![pred]),
                (Self::Texts(preds), CompiledPredicate::Text(pred)) => preds.push(pred),
                _ => return None,
            }
        }
        Some(preds)
    }
}

/// What a scan does with one planned column, decided once when its filters are compiled: whether
/// its values are kept for the caller, and its predicates.
#[derive(Clone, Debug)]
pub struct ColumnPlan {
    pub materialize: bool,
    pub preds: ColumnPreds,
}

impl ColumnPlan {
    /// A column kept and not filtered: the plan of every column of a scan without filters.
    pub fn keep() -> Self {
        Self {
            materialize: true,
            preds: ColumnPreds::None,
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
    evaluates(spec, columns)
        && wcol_predicate::compile(std::slice::from_ref(spec), columns).is_some()
}

/// Whether the scanner evaluates `spec` on every page of its column, whatever the encoding.
/// An integer `IN` takes the paths `<>` does: a dictionary page's acceptance, or another
/// page's decoded values.
pub(crate) fn evaluates(spec: &Predicate, columns: &[ColumnMeta]) -> bool {
    let column = spec
        .column()
        .and_then(|column| columns.get(column as usize));
    let Some(meta) = column else {
        return false;
    };
    match meta.physical {
        PhysicalType::Int32 | PhysicalType::Int64 => matches!(
            spec,
            Predicate::Compare {
                value: Literal::Int(_),
                ..
            } | Predicate::In { .. }
        ),
        PhysicalType::ByteArray => matches!(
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
        match (encoding, physical, &plan.preds) {
            // Each entry's acceptance is filled from every predicate, then ids update the mask.
            (
                Encoding::Dictionary,
                Physical::Int32 | Physical::Int64 | Physical::Boolean,
                ColumnPreds::Ints(_),
            )
            | (Encoding::Dictionary, Physical::ByteArray, ColumnPreds::Texts(_)) => {
                Self::DictFilter
            }
            (Encoding::Plain, Physical::ByteArray, ColumnPreds::Texts(_)) if !plan.materialize => {
                Self::PlainBytes
            }
            (Encoding::Plain, Physical::Int32 | Physical::Int64, ColumnPreds::Ints(tests))
                if !plan.materialize =>
            {
                plain_range(tests, physical).unwrap_or(Self::Materialize)
            }
            _ => Self::Materialize,
        }
    }
}

/// The PLAIN kernel that evaluates `tests` whole, if one does: a single range, as `=`, `<`, `>=`
/// and BETWEEN compile to, and two comparisons of a column merge into.
fn plain_range(tests: &[IntTest], physical: Physical) -> Option<PageKernel> {
    let [IntTest {
        pred: IntPred::Range { lo, hi },
        negated: false,
    }] = *tests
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
