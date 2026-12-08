//! Column-at-a-time filter kernels: adapter from engine IR to [`wcol_predicate`].

use super::{ColRef, Cols};
use crate::ir::{CatalogColumn, CmpOp, Predicate, Scalar};
use wcol_predicate::batch::{ColView, DictScratch, Filter};
use wcol_predicate::spec::{
    CmpOp as SpecOp, ColumnKind as SpecKind, ColumnMeta, PredicateSpec, ScalarSpec,
};

pub(crate) use wcol_predicate::batch::Filter as PredColumnFilter;

/// Compile plan filters. `None` means a filter shape this engine does not run.
pub(crate) fn compile(predicates: &[Predicate], catalog: &[CatalogColumn]) -> Option<Vec<Filter>> {
    let specs: Vec<PredicateSpec> = predicates.iter().map(to_spec).collect();
    let columns: Vec<ColumnMeta> = catalog.iter().map(to_meta).collect();
    wcol_predicate::compile(&specs, &columns)
}

/// AND the predicates onto `mask`. Each one tests only rows that are still selected.
pub(crate) fn evaluate_conjunction(
    filters: &[Filter],
    scratch: &mut [DictScratch],
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    let views = cols_to_views(cols);
    wcol_predicate::evaluate_conjunction(filters, scratch, &views, mask)
}

pub fn to_spec(predicate: &Predicate) -> PredicateSpec {
    match predicate {
        Predicate::Compare { column, op, value } => PredicateSpec::Compare {
            column: *column,
            op: to_op(*op),
            value: to_scalar(value),
        },
        Predicate::In {
            column,
            values,
            negated,
        } => PredicateSpec::In {
            column: *column,
            values: values.iter().map(to_scalar).collect(),
            negated: *negated,
        },
        Predicate::Like {
            column,
            pattern,
            negated,
        } => PredicateSpec::Like {
            column: *column,
            pattern: pattern.clone(),
            negated: *negated,
        },
    }
}

pub fn to_meta(column: &CatalogColumn) -> ColumnMeta {
    ColumnMeta {
        kind: match column.kind {
            crate::ir::ColumnKind::Number => SpecKind::Number,
            crate::ir::ColumnKind::Text => SpecKind::Text,
        },
        physical: column.physical,
    }
}

fn to_op(op: CmpOp) -> SpecOp {
    match op {
        CmpOp::Eq => SpecOp::Eq,
        CmpOp::Ne => SpecOp::Ne,
        CmpOp::Lt => SpecOp::Lt,
        CmpOp::Le => SpecOp::Le,
        CmpOp::Gt => SpecOp::Gt,
        CmpOp::Ge => SpecOp::Ge,
    }
}

fn to_scalar(value: &Scalar) -> ScalarSpec {
    match value {
        Scalar::Int(v) => ScalarSpec::Int(*v),
        Scalar::Number(v) => ScalarSpec::Number(*v),
        Scalar::Text(t) => ScalarSpec::Text(t.clone()),
    }
}

fn cols_to_views<'a>(cols: &Cols<'a>) -> Vec<Option<ColView<'a>>> {
    cols.iter().map(|col| col.as_ref().map(col_view)).collect()
}

fn col_view<'a>(col: &ColRef<'a>) -> ColView<'a> {
    match *col {
        ColRef::I64 { values, nulls } => ColView::I64 { values, nulls },
        ColRef::Dict {
            ids,
            nulls,
            entries,
        } => ColView::Dict {
            ids,
            nulls,
            entries,
        },
        ColRef::DictBytes {
            ids,
            nulls,
            offsets,
            bytes,
        } => ColView::DictBytes {
            ids,
            nulls,
            offsets,
            bytes,
        },
        ColRef::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
        } => ColView::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
        },
        ColRef::F64 { values, nulls } => ColView::F64 { values, nulls },
        ColRef::DictF64 {
            ids,
            nulls,
            entries,
        } => ColView::DictF64 {
            ids,
            nulls,
            entries,
        },
    }
}
