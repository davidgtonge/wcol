//! Compile [`Predicate`] into [`Filter`].

use crate::batch::{CompiledPredicate, Filter};
use crate::float as float_pred;
use crate::integer as int_pred;
use crate::integer::IntPred;
use crate::spec::{ColumnMeta, Literal, Predicate};
use crate::text::{compile_like, compile_text_compare, compile_text_in, TextPred};
use wcol_data::catalog::{ColumnKind, PhysicalType};

/// Compile plan filters. `None` means a filter shape these kernels do not run: a column past
/// `columns`; a text compared with a number, ordered against a text, or in a list with a
/// number; a LIKE of a number; an OR or a regular expression, which their callers run. Every
/// caller takes `None` as that one answer and evaluates the filter another way, or refuses it.
pub fn compile<'a>(
    predicates: impl IntoIterator<Item = &'a Predicate>,
    columns: &[ColumnMeta],
) -> Option<Vec<Filter>> {
    let predicates = predicates.into_iter();
    // Exact, as a floor counts them.
    let mut filters: Vec<Filter> = Vec::with_capacity(predicates.size_hint().1.unwrap_or(0));
    for predicate in predicates {
        filters.push(compile_one(predicate, columns)?);
    }
    merge_int_predicates(&mut filters);
    filters.sort_by_key(predicate_rank);
    Some(filters)
}

/// The most compiling an IN holds for each number of its list: two hash tables of the numbers
/// at once, as intersecting it with another predicate on its column builds a second from the
/// first, each up to 16/7 of a bucket a number (a load of at most 7/8, buckets a power of two)
/// of 9 bytes, the number and its control byte; and a vector of them grown by doubling, up to
/// 16 bytes a number. 57 bytes, and room for the tables' fixed parts.
const IN_NUMBER_BYTES: usize = 64;
/// The most compiling an IN holds for each text of its list besides the text's bytes: a vector
/// of the texts grown by doubling (32 bytes a text), a vector of their shared copies (16), each
/// copy's header and padding (23), and a hash table of the copies, up to 16/7 of a bucket a
/// text of 17 bytes (39).
const IN_TEXT_BYTES: usize = 112;

/// What compiling an IN holds at its most for one value of its list ([`compile`]): a number's
/// (`None`), or `Some` text's.
pub const fn in_value_bytes(text: Option<&str>) -> usize {
    match text {
        Some(text) => IN_TEXT_BYTES.saturating_add(text.len()),
        None => IN_NUMBER_BYTES,
    }
}

/// What compiling an IN of `values` holds at its most ([`in_value_bytes`]).
pub fn in_bytes(values: &[Literal]) -> usize {
    (values.iter())
        .map(|value| match value {
            Literal::Text(text) => in_value_bytes(Some(text)),
            Literal::Int(_) | Literal::Float(_) => in_value_bytes(None),
        })
        .fold(0, usize::saturating_add)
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
                let strings: Vec<&str> = values
                    .iter()
                    .map(|v| match v {
                        Literal::Text(s) => Some(s.as_str()),
                        Literal::Int(_) | Literal::Float(_) => None,
                    })
                    .collect::<Option<_>>()?;
                Some(text_filter(*column, compile_text_in(&strings, *negated)))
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

fn int_filter(column: u32, pred: IntPred, negated: bool, physical: PhysicalType) -> Filter {
    let pred = if physical == PhysicalType::Int32 {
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
