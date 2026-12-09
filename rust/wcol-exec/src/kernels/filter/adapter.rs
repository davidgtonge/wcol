//! What [`wcol_predicate`] needs of the engine's columns: their kinds, and views of a batch's
//! columns. Both go once there is one column view and one `ColumnKind`.

use std::sync::Arc;

use super::{ColRef, Cols};
use wcol_data::catalog::CatalogColumn;
use wcol_predicate::batch::{ColView, DictScratch, Filter};
use wcol_predicate::spec::{ColumnKind as SpecKind, ColumnMeta};
use wcol_predicate::Predicate;

pub(crate) use wcol_predicate::batch::Filter as PredColumnFilter;

/// Compile plan filters. `None` means a filter shape this engine does not run.
pub(crate) fn compile(predicates: &[Predicate], catalog: &[CatalogColumn]) -> Option<Vec<Filter>> {
    let columns: Vec<ColumnMeta> = catalog.iter().map(to_meta).collect();
    wcol_predicate::compile(predicates, &columns)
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

fn to_meta(column: &CatalogColumn) -> ColumnMeta {
    ColumnMeta {
        kind: match column.kind {
            wcol_data::catalog::ColumnKind::Number => SpecKind::Number,
            wcol_data::catalog::ColumnKind::Text => SpecKind::Text,
        },
        physical: column.physical,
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
