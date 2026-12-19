//! Compile [`Predicate`] into [`Filter`].

use crate::batch::{CompiledPredicate, Filter};
use crate::float as float_pred;
use crate::integer as int_pred;
use crate::integer::IntPred;
use crate::spec::{ColumnMeta, Literal, Predicate};
use crate::text::{compile_like, compile_text_compare, compile_text_in, TextPred};
use wcol_data::catalog::ColumnKind;

/// Compile plan filters. `None` means a filter shape these kernels do not run.
pub fn compile<'a>(
    predicates: impl IntoIterator<Item = &'a Predicate>,
    columns: &[ColumnMeta],
) -> Option<Vec<Filter>> {
    let mut filters: Vec<Filter> = predicates
        .into_iter()
        .map(|predicate| compile_one(predicate, columns))
        .collect::<Option<_>>()?;
    merge_int_predicates(&mut filters);
    filters.sort_by_key(predicate_rank);
    Some(filters)
}

fn predicate_rank(filter: &Filter) -> u8 {
    match &filter.pred {
        CompiledPredicate::Text(TextPred::Like { .. }) => 2,
        CompiledPredicate::Text(_) => 1,
        CompiledPredicate::Int { .. }
        | CompiledPredicate::Float { .. }
        | CompiledPredicate::Null { .. } => 0,
    }
}

fn compile_one(filter: &Predicate, columns: &[ColumnMeta]) -> Option<Filter> {
    match filter {
        Predicate::Compare { column, op, value } => {
            let meta = *columns.get(*column as usize)?;
            if meta.kind == ColumnKind::Text {
                // No kernel compares text with a number, which DuckDB casts; the planner refuses it.
                let Literal::Text(text) = value else {
                    return None;
                };
                Some(text_filter(*column, compile_text_compare(*op, text)?))
            } else if meta.is_float() {
                Some(float_filter(
                    *column,
                    float_pred::compile_compare(*op, value)?,
                    false,
                ))
            } else {
                Some(int_filter(
                    *column,
                    int_pred::compile_compare(*op, value)?,
                    false,
                    meta.physical,
                ))
            }
        }
        Predicate::In {
            column,
            values,
            negated,
        } => {
            let meta = *columns.get(*column as usize)?;
            if meta.kind == ColumnKind::Text {
                if *negated {
                    return None;
                }
                let strings: Vec<&str> = values
                    .iter()
                    .map(|v| match v {
                        Literal::Text(s) => Some(s.as_str()),
                        Literal::Int(_) | Literal::Float(_) => None,
                    })
                    .collect::<Option<_>>()?;
                Some(text_filter(*column, compile_text_in(&strings)))
            } else if meta.is_float() {
                Some(float_filter(
                    *column,
                    float_pred::compile_in(values),
                    *negated,
                ))
            } else {
                Some(int_filter(
                    *column,
                    int_pred::compile_in(values),
                    *negated,
                    meta.physical,
                ))
            }
        }
        Predicate::Like {
            column,
            pattern,
            negated,
        } => {
            if columns.get(*column as usize)?.kind != ColumnKind::Text {
                return None;
            }
            Some(text_filter(*column, compile_like(pattern, *negated)))
        }
        Predicate::IsNull { column, negated } => {
            columns.get(*column as usize)?;
            Some(Filter {
                column: *column,
                pred: CompiledPredicate::Null { negated: *negated },
            })
        }
        // A kernel tests one column: an OR's caller filters by each branch and joins their rows.
        // A regular expression is the executor's, with its regex engine.
        Predicate::Or(_) | Predicate::Regex { .. } => None,
    }
}

fn int_filter(column: u32, pred: IntPred, negated: bool, physical: i32) -> Filter {
    let pred = if physical == 1 {
        pred.narrow_i32()
    } else {
        pred
    };
    Filter {
        column,
        pred: CompiledPredicate::Int { pred, negated },
    }
}

fn float_filter(column: u32, pred: float_pred::FloatPred, negated: bool) -> Filter {
    Filter {
        column,
        pred: CompiledPredicate::Float { pred, negated },
    }
}

fn text_filter(column: u32, pred: TextPred) -> Filter {
    Filter {
        column,
        pred: CompiledPredicate::Text(pred),
    }
}

fn merge_int_predicates(filters: &mut Vec<Filter>) {
    let mut i = 0;
    while i < filters.len() {
        let mut j = i + 1;
        while j < filters.len() {
            match intersect_filters(&filters[i], &filters[j]) {
                Some(merged) => {
                    filters[i] = merged;
                    filters.remove(j);
                }
                None => j += 1,
            }
        }
        i += 1;
    }
}

fn intersect_filters(a: &Filter, b: &Filter) -> Option<Filter> {
    if a.column != b.column {
        return None;
    }
    match (&a.pred, &b.pred) {
        (
            CompiledPredicate::Int {
                pred: left,
                negated: false,
            },
            CompiledPredicate::Int {
                pred: right,
                negated: false,
            },
        ) => {
            let pred = int_pred::intersect(left, right)?;
            Some(Filter {
                column: a.column,
                pred: CompiledPredicate::Int {
                    pred,
                    negated: false,
                },
            })
        }
        _ => None,
    }
}
