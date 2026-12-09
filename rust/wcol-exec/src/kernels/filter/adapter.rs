//! Column-at-a-time filter kernels: adapter from plan predicates to [`wcol_predicate`].

use std::sync::Arc;

use super::{ColRef, Cols};
use crate::program::types::{CmpOp, Compare, Literal, Predicate};
use wcol_data::catalog::CatalogColumn;
use wcol_predicate::batch::{ColView, DictScratch, Filter};
use wcol_predicate::spec::{
    CmpOp as SpecOp, ColumnKind as SpecKind, ColumnMeta, PredicateSpec, ScalarSpec,
};

pub(crate) use wcol_predicate::batch::Filter as PredColumnFilter;

/// Compile plan filters. `Ok(None)` means a filter shape this engine does not run.
pub(crate) fn compile(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
) -> Result<Option<Vec<Filter>>, String> {
    let specs = predicates
        .iter()
        .map(to_spec)
        .collect::<Result<Vec<_>, _>>()?;
    let columns: Vec<ColumnMeta> = catalog.iter().map(to_meta).collect();
    Ok(wcol_predicate::compile(&specs, &columns))
}

/// The dictionary a filter's scratch table was computed from. The scratch knows a dictionary
/// by its address, and each row group brings a new one: holding the last keeps its address
/// from being the next one's while the table is cached.
#[derive(Clone, Default)]
pub(crate) enum Held {
    #[default]
    Nothing,
    Int(Arc<Vec<i64>>),
    Float(Arc<Vec<f64>>),
    Bytes(Arc<Vec<u32>>, Arc<Vec<u8>>),
}

impl Held {
    /// Hold `col`'s dictionary, unless it is the one already held.
    fn hold(&mut self, col: Option<&ColRef<'_>>) {
        let held = match (col, &*self) {
            (Some(ColRef::Dict { entries, .. }), Held::Int(h)) if Arc::ptr_eq(entries, h) => return,
            (Some(ColRef::DictF64 { entries, .. }), Held::Float(h)) if Arc::ptr_eq(entries, h) => {
                return
            }
            (Some(ColRef::DictBytes { offsets, bytes, .. }), Held::Bytes(o, b))
                if Arc::ptr_eq(offsets, o) && Arc::ptr_eq(bytes, b) =>
            {
                return
            }
            (Some(ColRef::Dict { entries, .. }), _) => Held::Int(Arc::clone(entries)),
            (Some(ColRef::DictF64 { entries, .. }), _) => Held::Float(Arc::clone(entries)),
            (Some(ColRef::DictBytes { offsets, bytes, .. }), _) => {
                Held::Bytes(Arc::clone(offsets), Arc::clone(bytes))
            }
            _ => return,
        };
        *self = held;
    }
}

/// AND the predicates onto `mask`. Each one tests only rows that are still selected.
pub(crate) fn evaluate_conjunction(
    filters: &[Filter],
    scratch: &mut [DictScratch],
    held: &mut [Held],
    cols: &Cols<'_>,
    mask: &mut [u32],
) -> Result<(), String> {
    for (filter, held) in filters.iter().zip(held.iter_mut()) {
        held.hold(cols.get(filter.column() as usize).and_then(Option::as_ref));
    }
    let views = cols_to_views(cols);
    wcol_predicate::evaluate_conjunction(filters, scratch, &views, mask)
}

pub fn to_spec(predicate: &Predicate) -> Result<PredicateSpec, String> {
    Ok(match predicate {
        Predicate::Compare(Compare { column, op, value }) => PredicateSpec::Compare {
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
        Predicate::IsNull { .. } | Predicate::IsNotNull { .. } => {
            return Err("null predicates are not supported by the batch filter".to_string());
        }
    })
}

pub fn to_meta(column: &CatalogColumn) -> ColumnMeta {
    ColumnMeta {
        kind: match column.kind {
            wcol_data::catalog::ColumnKind::Number => SpecKind::Number,
            wcol_data::catalog::ColumnKind::Text => SpecKind::Text,
        },
        physical: column.physical,
    }
}

fn to_op(op: CmpOp) -> SpecOp {
    match op {
        CmpOp::Eq => SpecOp::Eq,
        CmpOp::NotEq => SpecOp::Ne,
        CmpOp::Lt => SpecOp::Lt,
        CmpOp::LtEq => SpecOp::Le,
        CmpOp::Gt => SpecOp::Gt,
        CmpOp::GtEq => SpecOp::Ge,
    }
}

fn to_scalar(value: &Literal) -> ScalarSpec {
    match value {
        Literal::Int(v) => ScalarSpec::Int(*v),
        Literal::Float(bits) => ScalarSpec::Number(f64::from_bits(*bits)),
        Literal::Text(t) => ScalarSpec::Text(t.clone()),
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
