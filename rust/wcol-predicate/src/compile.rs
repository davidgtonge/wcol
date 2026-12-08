//! Compile [`PredicateSpec`] into [`Filter`].

use crate::batch::{CompiledPredicate, Filter};
use crate::float as float_pred;
use crate::integer as int_pred;
use crate::integer::IntPred;
use crate::spec::{CmpOp, ColumnKind, ColumnMeta, PredicateSpec, ScalarSpec};
use crate::text::{compile_like, compile_text_compare, compile_text_in, TextPred};

/// Compile plan filters. `None` means a filter shape these kernels do not run.
pub fn compile(predicates: &[PredicateSpec], columns: &[ColumnMeta]) -> Option<Vec<Filter>> {
    let mut filters: Vec<Filter> = predicates
        .iter()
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
        CompiledPredicate::Int { .. } | CompiledPredicate::Float { .. } => 0,
    }
}

fn compile_one(filter: &PredicateSpec, columns: &[ColumnMeta]) -> Option<Filter> {
    match filter {
        PredicateSpec::Compare { column, op, value } => {
            let meta = *columns.get(*column as usize)?;
            if meta.kind == ColumnKind::Text {
                let pred = match value {
                    ScalarSpec::Text(text) => compile_text_compare(*op, text)?,
                    ScalarSpec::Int(_) | ScalarSpec::Number(_) => match op {
                        CmpOp::Ne => TextPred::AnyValid,
                        _ => TextPred::Never,
                    },
                };
                Some(text_filter(*column, pred))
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
        PredicateSpec::In {
            column,
            values,
            negated,
        } => {
            let meta = *columns.get(*column as usize)?;
            if meta.kind == ColumnKind::Text {
                let strings: Vec<&str> = values
                    .iter()
                    .filter_map(|v| match v {
                        ScalarSpec::Text(s) => Some(s.as_str()),
                        _ => None,
                    })
                    .collect();
                if *negated {
                    return None;
                }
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
        PredicateSpec::Like {
            column,
            pattern,
            negated,
        } => {
            if columns.get(*column as usize)?.kind != ColumnKind::Text {
                return None;
            }
            Some(text_filter(*column, compile_like(pattern, *negated)))
        }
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
