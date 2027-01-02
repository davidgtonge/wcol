//! A condition as the predicates the scan tests.

use super::guard::Rows;
use super::literal::{column_literal, ColumnLiteral};
use super::pattern::{like, matching};
use super::{Columns, PlanError};
use crate::plan::sql_parser::fold::is_constant;
use crate::plan::sql_parser::lower::between;
use crate::plan::sql_parser::{Expr, Function};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// The conditions `pred` is an AND of.
pub(super) fn terms<'q, 'a>(pred: &'q Expr<'a>) -> Vec<&'q Expr<'a>> {
    chain(pred, |pred| match pred {
        Expr::And(left, right) => Some((left, right)),
        _ => None,
    })
}

/// The terms of the chain `first` is, in order: `link` gives the two sides of a link. The
/// parser builds one left-deep, so it is walked in a loop.
pub(super) fn chain<'e, 'a>(
    first: &'e Expr<'a>,
    link: impl Fn(&'e Expr<'a>) -> Option<(&'e Expr<'a>, &'e Expr<'a>)>,
) -> Vec<&'e Expr<'a>> {
    let mut terms = Vec::new();
    let mut rest = first;
    while let Some((left, right)) = link(rest) {
        terms.push(right);
        rest = left;
    }
    terms.push(rest);
    terms.reverse();
    terms
}

/// `pred`'s conjunction: predicates on the columns, a table's or computed ones, that `cols`
/// resolves its operands to.
pub(super) fn collect_filters(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<Vec<Predicate>, PlanError> {
    let terms = terms(pred);
    cols.within(Rows::default(), |cols| {
        let mut out = Vec::with_capacity(terms.len());
        for term in terms {
            let before = out.len();
            collect_filter(term, cols, &mut out)?;
            cols.keep(&out[before..]);
        }
        Ok(out)
    })
}

pub(super) fn collect_filter(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    out: &mut Vec<Predicate>,
) -> Result<(), PlanError> {
    match pred {
        Expr::And(..) => out.extend(collect_filters(pred, cols)?),
        Expr::Between {
            left,
            low,
            high,
            negated,
        } => {
            let (low, high) = ((**low).clone(), (**high).clone());
            collect_filter(&between(cols.once(left)?, low, high, *negated), cols, out)?
        }
        Expr::Compare { op, left, right } => out.extend(cols.comparison(*op, left, right)?),
        Expr::Distinct {
            left,
            right,
            negated,
        } => {
            let (left, right) = (cols.once(left)?, cols.once(right)?);
            collect_filter(&distinct(left, right, *negated), cols, out)?
        }
        Expr::In {
            left,
            values,
            negated,
        } => {
            // A value that is worked out, and no constant, is compared as `=` compares it.
            if values.iter().any(worked_out) {
                let any = any_of(&cols.once(left)?, values, *negated);
                return collect_filter(&any, cols, out);
            }
            let column = cols.resolve(left)?;
            // A subquery's rows may be none or hold a NULL. As SQL has it, IN of none holds for
            // no row and NOT IN of none for every row, NULL's too; with a NULL among them, IN
            // holds only where a value matches, and NOT IN for no row.
            // Nor is NULL itself in any, or not in it.
            let of_null = left.is_null_literal() && !values.is_empty();
            let null = of_null || values.iter().any(Expr::is_null_literal);
            match (values.is_empty(), null, *negated || of_null) {
                (true, _, false) | (_, true, true) => {
                    out.extend(no_row(column));
                    return Ok(());
                }
                (true, _, true) => {
                    let [null, not_null] = no_row(column);
                    out.push(Predicate::Or(vec![vec![null], vec![not_null]]));
                    return Ok(());
                }
                _ => {}
            }
            // A value the column cannot hold matches no row.
            let values = (values.iter())
                .filter(|value| !value.is_null_literal())
                .map(|value| match column_literal(value, column, cols)? {
                    ColumnLiteral::Plain(value) => Ok(Some(value)),
                    ColumnLiteral::Scaled(value) => Ok(value.value().map(Literal::Int)),
                })
                .filter_map(Result::transpose)
                .collect::<Result<Vec<_>, PlanError>>()?;
            out.push(Predicate::In {
                column,
                values,
                negated: *negated,
            });
        }
        Expr::Like {
            left,
            pattern,
            negated,
        } => out.extend(like(left, pattern, *negated, cols)?),
        Expr::IsNull { left, negated } => {
            out.push(Predicate::IsNull {
                column: cols.resolve(left)?,
                negated: *negated,
            });
        }
        Expr::Or(..) => out.extend(disjunction(pred, cols)?),
        Expr::Call { function, .. } if function.is_some_and(Function::matches) => {
            out.push(matching(pred, false, cols)?);
        }
        // Any other function's number or truth, true where it is not 0.
        Expr::Call { .. } => out.extend(cols.comparison(CmpOp::NotEq, pred, &Expr::Int(0))?),
        // NOT of a function, NULL on NULL as the function is.
        Expr::Not(call) => match call.as_ref() {
            Expr::Call { function, .. } if !function.is_some_and(Function::matches) => {
                out.extend(cols.comparison(CmpOp::Eq, call, &Expr::Int(0))?);
            }
            call => out.push(matching(call, true, cols)?),
        },
        // Anything else (functions, arithmetic, bare columns) is not a predicate we can run;
        // dropping it would silently widen the result.
        _ => return Err(PlanError::Unsupported("predicate")),
    }
    Ok(())
}

/// `left [NOT] IN values` as what it is of `values`, some worked out: IN the others, or equal to
/// one of those; NOT IN them, and unequal to each.
fn any_of<'a>(left: &Expr<'a>, values: &[Expr<'a>], negated: bool) -> Expr<'a> {
    let (op, link): (_, fn(Expr<'a>, Expr<'a>) -> Expr<'a>) = match negated {
        true => (CmpOp::NotEq, both),
        false => (CmpOp::Eq, either),
    };
    let (constant, worked_out): (Vec<_>, Vec<_>) =
        values.iter().cloned().partition(|value| !worked_out(value));
    let listed = (!constant.is_empty()).then(|| Expr::In {
        left: Box::new(left.clone()),
        values: constant,
        negated,
    });
    let compared = worked_out
        .into_iter()
        .map(|value| Expr::compare(op, left.clone(), value));
    listed
        .into_iter()
        .chain(compared)
        .reduce(link)
        .unwrap_or(Expr::Null)
}

/// Whether `value` of an IN list is worked out: neither a constant nor NULL.
fn worked_out(value: &Expr<'_>) -> bool {
    !value.is_null_literal() && !is_constant(value)
}

/// What holds where `left IS DISTINCT FROM right` does, or its opposite if `negated`: a comparison,
/// and where NULLs settle it, those of the sides that may be one.
fn distinct<'a>(left: Expr<'a>, right: Expr<'a>, negated: bool) -> Expr<'a> {
    let null = |expr: &Expr<'a>, negated: bool| Expr::IsNull {
        left: Box::new(expr.clone()),
        negated,
    };
    let (column, other) = match (&left, &right) {
        (one, other) | (other, one) if one.is_null_literal() => return null(other, !negated),
        (left, right) if is_constant(left) => (right, None),
        (left, right) => (left, Some(right).filter(|right| !is_constant(right))),
    };
    let op = match negated {
        true => CmpOp::Eq,
        false => CmpOp::NotEq,
    };
    let settled = match (other, negated) {
        (None, true) => None,
        (None, false) => Some(null(column, false)),
        (Some(other), true) => Some(both(null(column, false), null(other, false))),
        (Some(other), false) => Some(either(
            both(null(column, false), null(other, true)),
            both(null(column, true), null(other, false)),
        )),
    };
    let compared = Expr::compare(op, left.clone(), right.clone());
    match settled {
        Some(settled) => either(compared, settled),
        None => compared,
    }
}

fn both<'a>(left: Expr<'a>, right: Expr<'a>) -> Expr<'a> {
    Expr::And(Box::new(left), Box::new(right))
}

fn either<'a>(left: Expr<'a>, right: Expr<'a>) -> Expr<'a> {
    Expr::Or(Box::new(left), Box::new(right))
}

/// The two predicates of `column` no row passes together: it is NULL, and it is not. Each
/// alone, as an OR's branch, is one every row passes.
pub(super) fn no_row(column: u32) -> [Predicate; 2] {
    [false, true].map(|negated| Predicate::IsNull { column, negated })
}

/// An OR chain as one predicate, each of its terms a branch, and a term that is an OR its own
/// branches. `None` where a term holds for every row.
fn disjunction(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<Option<Predicate>, PlanError> {
    let terms = chain(pred, |pred| match pred {
        Expr::Or(left, right) => Some((left, right)),
        _ => None,
    });
    cols.within(Rows::default(), |cols| {
        let mut branches = Vec::with_capacity(terms.len());
        for term in terms {
            let mut branch = collect_filters(term, cols)?;
            cols.take(&branch);
            match branch.as_mut_slice() {
                [] => return Ok(None),
                [Predicate::Or(inner)] => branches.append(inner),
                _ => branches.push(branch),
            }
        }
        Ok(Some(one_list(&branches).unwrap_or(Predicate::Or(branches))))
    })
}

/// An OR of equalities and IN lists on one column, as one IN list of their values, which one
/// kernel runs: `x = 1 OR x IN (2, 3)` is `x IN (1, 2, 3)`, NULL where they all are.
fn one_list(branches: &[Vec<Predicate>]) -> Option<Predicate> {
    let mut list: Option<(u32, Vec<Literal>)> = None;
    for branch in branches {
        let (column, values) = match branch.as_slice() {
            [Predicate::Compare {
                column,
                op: CmpOp::Eq,
                value,
            }] => (*column, std::slice::from_ref(value)),
            [Predicate::In {
                column,
                values,
                negated: false,
            }] if !matches!(values[..], [Literal::Ints(_)]) => (*column, values.as_slice()),
            _ => return None,
        };
        let (listed, all) = list.get_or_insert_with(|| (column, Vec::new()));
        if *listed != column {
            return None;
        }
        all.extend_from_slice(values);
    }
    let (column, values) = list?;
    Some(Predicate::In {
        column,
        values,
        negated: false,
    })
}
