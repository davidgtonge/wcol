//! Compile [`Predicate`] into [`Filter`].

use crate::batch::{CompiledPredicate, Filter};
use crate::float;
use crate::integer;
use crate::list::{BITS_BYTES, FEW};
use crate::spec::{CmpOp, Literal, Predicate};
use crate::text::{compile_like, compile_text_compare, compile_text_in, TextPred};
use wcol_data::catalog::PhysicalType::{self, *};

/// Compile plan filters, each on the column of `columns` it names. `None` means a filter shape
/// these kernels do not run: a column past `columns`; a text compared with a number, but for one
/// that names a float (`'NaN'`, `'inf'`) and a float column; a text ordered against a text; a
/// LIKE of a number; an OR or a regular expression, which their callers run. Every caller takes
/// `None` as that one answer and evaluates the filter another way, or refuses it.
pub fn compile<'a>(
    predicates: impl IntoIterator<Item = &'a Predicate>,
    columns: &[PhysicalType],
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

/// The most compiling an IN holds for each number of its list, past [`IN_BITS_BYTES`]: two hash
/// tables of the numbers at once, as intersecting it with another predicate on its column builds a second from the
/// first, each up to 16/7 of a bucket a number (a load of at most 7/8, buckets a power of two)
/// of 9 bytes, the number and its control byte; and a vector of them grown by doubling, up to
/// 16 bytes a number. 57 bytes, and room for the tables' fixed parts.
const IN_NUMBER_BYTES: usize = 64;
/// What compiling an IN may hold however few its numbers are: two lists' bits at once.
const IN_BITS_BYTES: usize = 2 * BITS_BYTES;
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

/// What compiling an IN of `values` holds at its most: [`in_value_bytes`] of each, and the bits
/// that more than a few numbers may be held as ([`IN_BITS_BYTES`]).
pub fn in_bytes(values: &[Literal]) -> usize {
    let text = |value: &Literal| matches!(value, Literal::Text(_));
    let bits = match values.iter().filter(|value| !text(value)).count() {
        0..=FEW => 0,
        _ => IN_BITS_BYTES,
    };
    (values.iter())
        .map(|value| match value {
            Literal::Text(text) => in_value_bytes(Some(text)),
            Literal::Int(_) | Literal::Float(_) => in_value_bytes(None),
        })
        .fold(bits, usize::saturating_add)
}

fn predicate_rank(filter: &Filter) -> u8 {
    match &filter.pred {
        CompiledPredicate::Text(TextPred::Like { .. }) => 2,
        CompiledPredicate::Text(_) => 1,
        CompiledPredicate::Int(_)
        | CompiledPredicate::Float(_)
        | CompiledPredicate::Null
        | CompiledPredicate::NotNull => 0,
    }
}

fn compile_one(predicate: &Predicate, columns: &[PhysicalType]) -> Option<Filter> {
    let physical = |column: u32| columns.get(column as usize).copied();
    let (column, pred) = match predicate {
        Predicate::Compare { column, op, value } => {
            (column, compile_compare(physical(*column)?, *op, value)?)
        }
        Predicate::In {
            column,
            values,
            negated,
        } => (column, compile_in(physical(*column)?, values, *negated)?),
        Predicate::Like {
            column,
            pattern,
            negated,
        } => {
            if !physical(*column)?.is_bytes() {
                return None;
            }
            let like = compile_like(pattern, *negated);
            (column, CompiledPredicate::Text(like))
        }
        Predicate::IsNull { column, negated } => {
            physical(*column)?;
            let pred = match negated {
                true => CompiledPredicate::NotNull,
                false => CompiledPredicate::Null,
            };
            (column, pred)
        }
        // A kernel tests one column: an OR's caller filters by each branch and joins their rows.
        // A regular expression is the executor's, with its regex engine.
        Predicate::Or(_) | Predicate::Regex { .. } => return None,
    };
    Some(Filter {
        column: *column,
        pred,
    })
}

fn compile_compare(
    physical: PhysicalType,
    op: CmpOp,
    value: &Literal,
) -> Option<CompiledPredicate> {
    Some(match physical {
        ByteArray | FixedLenByteArray => {
            // No kernel compares text with a number, which DuckDB casts; the planner refuses it.
            let Literal::Text(text) = value else {
                return None;
            };
            CompiledPredicate::Text(compile_text_compare(op, text)?)
        }
        Float | Double => CompiledPredicate::Float(float::compile_compare(op, value)?),
        Int32 => CompiledPredicate::Int(integer::compile_compare(op, value)?.narrow_i32()),
        Boolean | Int64 | Int96 => CompiledPredicate::Int(integer::compile_compare(op, value)?),
    })
}

fn compile_in(
    physical: PhysicalType,
    values: &[Literal],
    negated: bool,
) -> Option<CompiledPredicate> {
    Some(match physical {
        ByteArray | FixedLenByteArray => {
            let texts = values.iter().map(|value| match value {
                Literal::Text(text) => Some(text.as_str()),
                Literal::Int(_) | Literal::Float(_) => None,
            });
            let texts: Vec<&str> = texts.collect::<Option<_>>()?;
            CompiledPredicate::Text(compile_text_in(&texts, negated))
        }
        Float | Double => CompiledPredicate::Float(float::compile_in(values, negated)?),
        Int32 => CompiledPredicate::Int(integer::compile_in(values, negated)?.narrow_i32()),
        Boolean | Int64 | Int96 => CompiledPredicate::Int(integer::compile_in(values, negated)?),
    })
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
    let (CompiledPredicate::Int(left), CompiledPredicate::Int(right)) = (&a.pred, &b.pred) else {
        return None;
    };
    Some(Filter {
        column: a.column,
        pred: CompiledPredicate::Int(integer::intersect(left, right)?),
    })
}
