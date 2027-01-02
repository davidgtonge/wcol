//! What a grouped or aggregate query reads of each group: its aggregates, the values computed
//! from them, and its HAVING.

use super::columns::find_column;
use super::exact::{decimal, Exact, Scaled};
use super::filter::chain;
use super::literal::expr_to_literal;
use super::output::{output_name, unfiltered};
use super::scaled::{exact_constant, literal, Groups, Held};
use super::truth::NO_NUMBER;
use super::{Column, Columns, NotNumbers, Numbers, PlanError, TYPED};
use crate::plan::logical::Having;
use crate::plan::sql_parser::unnest::reads;
use crate::plan::sql_parser::walk::{children, visit_mut};
use crate::plan::sql_parser::{
    AggFn, BinOp, CastKind, Expr, Function, Ident, Name, Over, SpreadOf,
};
use wcol_aggregate::Bound;
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::{AddMultiple, AggExpr, AggKind, GroupValue, Operand, ValueOp};
use wcol_predicate::{CmpOp, Literal};

const NOT_OVER_GROUPS: &str = "an expression over aggregates WCOL cannot compute";

/// Whether `expr` aggregates: a SELECT item that does is a value of the one group of an
/// aggregate without GROUP BY. A window's function is no aggregate of the rows.
pub(in crate::plan::sql_parser) fn has_aggregate(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Agg { .. } => true,
        Expr::Window(_) => false,
        _ => children(expr).into_iter().any(has_aggregate),
    }
}

/// Put a grouped query's HAVING in `groups`: a bound on a count or a whole-number sum, which a
/// task of whole groups drops the others by, or the value that keeps a group.
pub(super) fn plan_having(
    having: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<(), PlanError> {
    let (mut bounded, mut with) = (cols.clone(), groups.clone());
    let bound = match bound_of(having, &mut bounded, &mut with) {
        // A sum's leaves out 0, which a group of no values holds too, and SQL has as NULL.
        Ok(bound) if with.agg.aggregates[bound.aggregate].is_count() || !bound.holds(0) => {
            (*cols, *groups) = (bounded, with);
            Some(bound)
        }
        Ok(_)
        | Err(
            PlanError::Unsupported(_) | PlanError::UnsupportedFor(..) | PlanError::NotNumbers(_),
        ) => None,
        Err(other) => return Err(other),
    };
    // Any other HAVING keeps a group by its truth, once the group's values are final. So
    // does one beside a COUNT(DISTINCT), whose partials are pairs that no bound applies to.
    groups.agg.having = match bound {
        Some(bound) if !groups.agg.has_distinct() => Having::Bound(bound),
        _ => {
            let Operand::Computed(truth) = group_operand(having, cols, groups)? else {
                return Err(PlanError::Unsupported("HAVING is not a comparison"));
            };
            match bound {
                Some(bound) => Having::BoundOfPairs { bound, truth },
                None => Having::Truth(truth),
            }
        }
    };
    Ok(())
}

/// The bound that keeps the groups HAVING `expr` does: a conjunction of comparisons of one COUNT,
/// or SUM of whole numbers or DECIMALs, with numbers. Its aggregate joins `groups`' if it is not
/// among them.
fn bound_of(
    expr: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Bound, PlanError> {
    const OTHER: PlanError = PlanError::Unsupported("HAVING that is no bound on a count or a sum");
    let (value, op, number) = match expr {
        Expr::And(left, right) => {
            let left = bound_of(left, cols, groups)?;
            let right = bound_of(right, cols, groups)?;
            return match left.aggregate == right.aggregate {
                true => Ok(Bound {
                    aggregate: left.aggregate,
                    min: left.min.max(right.min),
                    max: left.max.min(right.max),
                }),
                false => Err(OTHER),
            };
        }
        Expr::Compare { op, left, right } => match (left.as_ref(), right.as_ref()) {
            (value @ Expr::Agg { .. }, number) => (value, *op, number),
            (number, value @ Expr::Agg { .. }) => (value, op.mirror(), number),
            _ => return Err(OTHER),
        },
        _ => return Err(OTHER),
    };
    let Expr::Agg {
        func,
        arg,
        distinct,
    } = value
    else {
        return Err(OTHER);
    };
    let number = match expr_to_literal(number) {
        Some(Literal::Int(number)) => Exact::integer(number),
        _ => decimal(number).ok_or(OTHER)?,
    };
    let aggregate = aggregate_of(*func, arg, *distinct, cols)?;
    let whole_sum = matches!(
        aggregate,
        AggExpr::Of {
            kind: AggKind::Sum,
            offset: 0,
            ..
        }
    );
    if !(aggregate.is_count() || whole_sum && !distinct) {
        return Err(OTHER);
    }
    let aggregate = add_new(&mut groups.agg.aggregates, aggregate);
    let scale = match groups.held(Operand::Aggregate(aggregate), cols)? {
        Held::Int => 0,
        Held::Decimal(scale) => scale,
        Held::Float | Held::Date | Held::Truth => return Err(OTHER),
    };
    let (min, max) = whole_where(op, number.at(scale)).ok_or(OTHER)?;
    Ok(Bound {
        aggregate: aggregate as usize,
        min,
        max,
    })
}

/// The whole numbers `x op number` holds for, the least and the greatest: `(1, 0)`, none, when no
/// number does. `None` for `<>`, which leaves numbers on both sides.
fn whole_where(op: CmpOp, number: Scaled) -> Option<(i128, i128)> {
    let Scaled { floor, exact } = number;
    let (above, below) = (floor.saturating_add(1), floor.saturating_sub(1));
    Some(match (op, exact) {
        (CmpOp::Gt, _) | (CmpOp::GtEq, false) => (above, i128::MAX),
        (CmpOp::GtEq, true) => (floor, i128::MAX),
        (CmpOp::Lt, true) => (i128::MIN, below),
        (CmpOp::Lt, false) | (CmpOp::LtEq, _) => (i128::MIN, floor),
        (CmpOp::Eq, true) => (floor, floor),
        (CmpOp::Eq, false) => (1, 0),
        (CmpOp::NotEq, _) => return None,
    })
}

/// What a grouped query's `expr` reads of each group: a key, an aggregate, a number, or a
/// value computed from them ([`Apply`]), its aggregates and values joining `agg` if new.
pub(super) fn group_operand(
    expr: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    if let Expr::Agg {
        func,
        arg,
        distinct,
    } = expr
    {
        let planned = groups.agg.aggregates.len();
        let operand = aggregate_operand(*func, arg, *distinct, cols, groups);
        // Asked only of one that failed or reads a text, as asking copies the columns.
        let of_text = |added: &AggExpr| {
            let kind = added.column().and_then(|id| cols.kind(id));
            kind == Some(ColumnKind::Text)
        };
        if operand.is_err() || groups.agg.aggregates[planned..].iter().any(of_text) {
            reads_numbers(*func, arg, cols)?;
        }
        return operand;
    }
    if let Some(key) =
        (cols.find(expr)).and_then(|id| groups.agg.group_by.iter().position(|&k| k == id))
    {
        return Ok(Operand::Key(key as u32));
    }
    if let Some((units, held)) = exact_constant(expr) {
        return Ok(groups.constant(units, held));
    }
    match expr_to_literal(expr) {
        Some(Literal::Int(value)) => return Ok(Operand::Int(value)),
        Some(Literal::Float(bits)) => return Ok(Operand::Float(bits)),
        Some(_) => {
            return Err(PlanError::Unsupported(
                "text in an expression over aggregates",
            ))
        }
        None => {}
    }
    let (op, left, right) = match expr {
        // NULL where 0 is 0.
        null if null.is_null_literal() => {
            let of = match null {
                Expr::Cast { to, .. } => to.kind,
                _ => CastKind::Int64,
            };
            let (zero, held) = match of {
                CastKind::Double => (Operand::Float(0), Held::Float),
                CastKind::Boolean => (Operand::Int(0), Held::Truth),
                CastKind::Decimal { scale, .. } => (Operand::Int(0), Held::Decimal(scale)),
                _ => (Operand::Int(0), Held::Int),
            };
            return Ok(groups.apply(ValueOp::NullIf, zero, zero, held));
        }
        Expr::Binary {
            op: BinOp::Neg,
            right,
            ..
        } if cols.number_kind(right).has_signed_zero() => {
            return groups.compute(ValueOp::Mul, right, &Expr::Int(-1), cols);
        }
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Add => ValueOp::Add,
                BinOp::Sub | BinOp::Neg => ValueOp::Sub,
                BinOp::Mul => ValueOp::Mul,
                BinOp::Div => ValueOp::Div,
                BinOp::Rem => return Err(PlanError::Unsupported("% over aggregates")),
                BinOp::Concat | BinOp::Pair => {
                    return Err(PlanError::Unsupported("|| over aggregates"))
                }
            };
            (op, left, right)
        }
        Expr::Cast { to, .. } if to.kind == CastKind::Boolean => return Err(NO_NUMBER),
        Expr::Cast { expr: value, to } => {
            if to.kind != CastKind::Double {
                return Err(PlanError::Unsupported(
                    "a cast over aggregates but to DOUBLE",
                ));
            }
            let value = group_operand(value, cols, groups)?;
            return groups.cast_float(value, cols);
        }
        Expr::Compare { op, left, right } => (ValueOp::Compare(*op), left, right),
        Expr::And(..) | Expr::Or(..) => return connected(expr, cols, groups),
        Expr::Call { function, args, .. } => return called(*function, args, cols, groups),
        Expr::Name(_) => {
            return Err(PlanError::Unsupported(
                "selected column is neither a key nor an aggregate",
            ))
        }
        _ => return Err(PlanError::Unsupported(NOT_OVER_GROUPS)),
    };
    groups.compute(op, left, right, cols)
}

/// Refuse `func` of `arg` if it takes numbers and `arg` holds none. One of a column WCOL does not
/// read is left to be refused by that column's type.
pub(super) fn reads_numbers(
    func: AggFn,
    arg: &Expr<'_>,
    cols: &Columns<'_, '_>,
) -> Result<(), PlanError> {
    let read = match func {
        AggFn::Count
        | AggFn::Min
        | AggFn::Max
        | AggFn::AnyValue
        | AggFn::Quantile(_)
        | AggFn::Truths(_) => return Ok(()),
        AggFn::Spread(spread) if spread.of_pairs() => sides(arg).to_vec(),
        AggFn::Sum | AggFn::Avg | AggFn::ApproxDistinct | AggFn::Spread(_) => vec![arg.clone()],
    };
    // A copy resolves it, as a spread reads other columns than its argument's own. What it does
    // not resolve is refused where the aggregate is planned.
    let mut cols = cols.clone();
    for value in &read {
        let Ok(id) = cols.resolve(value) else {
            continue;
        };
        if cols.kind(id) == Some(ColumnKind::Text) && !reads(value, &|expr| cols.unread(expr)) {
            return Err(PlanError::NotNumbers(Box::new(NotNumbers {
                aggregate: output_name(&Expr::aggregate(func, unfiltered(arg).clone())),
                value: output_name(unfiltered(value)),
                is: no_number(id, &cols),
            })));
        }
    }
    Ok(())
}

/// What column `id`, which holds no numbers, is of.
fn no_number(id: u32, cols: &Columns<'_, '_>) -> &'static str {
    match cols.print(id) {
        Print::Date => "a DATE",
        Print::Time { .. } => "a TIME",
        Print::Timestamp { .. } => "a TIMESTAMP",
        Print::Uuid => "a UUID",
        Print::Boolean => "a BOOLEAN",
        Print::Plain | Print::Decimal { .. } => "text",
    }
}

/// [`group_operand`] of `function` of `args`, one of the few that the finaliser computes.
fn called(
    function: Option<Function>,
    args: &[Expr<'_>],
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    match (function, args) {
        (Some(Function::Round), _) => {
            let (value, places) = cols.rounded(args)?;
            let value = group_operand(value, cols, groups)?;
            groups.round(value, places, cols)
        }
        (Some(Function::NullIf), [value, other]) => {
            groups.compute(ValueOp::NullIf, value, other, cols)
        }
        (Some(Function::NullIf), _) => Err(PlanError::Invalid("NULLIF of other than two values")),
        (Some(Function::Coalesce), _) => coalesced(args, cols, groups),
        (Some(Function::Between), _) => between(args, cols, groups),
        (Some(Function::High), _) => high(args, cols, groups),
        _ => Err(PlanError::Unsupported(NOT_OVER_GROUPS)),
    }
}

/// [`group_operand`] of the aggregate `func(arg)`, of distinct values when `distinct`.
fn aggregate_operand(
    func: AggFn,
    arg: &Expr<'_>,
    distinct: bool,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    if let AggFn::Spread(spread) = func {
        return spread_operand(spread.of, arg, cols, groups);
    }
    let func = cols.of_numbers(func, arg)?;
    if let Some((column, offset)) = sum_plus(func, arg, cols.table) {
        let [base, times] = sum_and_count(column).map(|a| add_new(&mut groups.agg.aggregates, a));
        let value = GroupValue::AddMultiple(AddMultiple {
            base,
            times,
            factor: offset.into(),
        });
        return Ok(groups.add(value, Held::Int));
    }
    let aggregate = aggregate_of(func, arg, distinct, cols)?;
    let operand = Operand::Aggregate(add_new(&mut groups.agg.aggregates, aggregate));
    // The average of a DECIMAL's units is a double, and so is that of its values.
    match (func, aggregate.column().and_then(|id| cols.scale(id))) {
        (AggFn::Avg, Some(scale @ 1..)) => groups.float(operand, Held::Decimal(scale)),
        _ => Ok(operand),
    }
}

/// [`group_operand`] of the spread `of` of `arg`'s numbers, or its pairs of them. A pair's
/// covariance is over both sides' deviations: the correlation, over the rows that hold both.
fn spread_operand(
    of: SpreadOf,
    arg: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    match of {
        SpreadOf::Variance(over) => variance(over, ValueOp::Div, arg, cols, groups),
        SpreadOf::Deviation(over) => variance(over, ValueOp::RootDiv, arg, cols, groups),
        SpreadOf::Covariance(over) => {
            let pairs = cols.resolve(arg)?;
            Ok(variance_of(pairs, over, groups))
        }
        SpreadOf::Correlation => {
            let mut of = |spread: fn(Over) -> SpreadOf, arg: &Expr<'_>| {
                spread_operand(spread(Over::Population), arg, cols, groups)
            };
            let covariance = of(SpreadOf::Covariance, arg)?;
            let [left, right] = sides(arg);
            let left = of(SpreadOf::Deviation, &left)?;
            let right = of(SpreadOf::Deviation, &right)?;
            let deviations = groups.apply(ValueOp::Mul, left, right, Held::Float);
            Ok(groups.apply(ValueOp::Div, covariance, deviations, Held::Float))
        }
    }
}

/// The variance of `arg`'s numbers, `op` its division by the square of a DECIMAL's units: its
/// square root is the deviation.
fn variance(
    over: Over,
    op: ValueOp,
    arg: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    let numbers = cols.operand(arg)?;
    let squares = variance_of(numbers, over, groups);
    let units = 10f64.powi(2 * i32::from(cols.scale(numbers).unwrap_or(0)));
    if op == ValueOp::Div && units == 1.0 {
        return Ok(squares);
    }
    let units = Operand::Float(units.to_bits());
    Ok(groups.apply(op, squares, units, Held::Float))
}

/// The variance of `column`, or the covariance of its pairs, as an aggregate of `groups`.
fn variance_of(column: u32, over: Over, groups: &mut Groups) -> Operand {
    let kind = match over {
        Over::Population => AggKind::VarPop,
        Over::Sample => AggKind::VarSamp,
    };
    let aggregate = AggExpr::of(kind, column);
    Operand::Aggregate(add_new(&mut groups.agg.aggregates, aggregate))
}

/// Each side's numbers of `pairs`, an aggregate's argument, where the other side has one too.
fn sides<'a>(pairs: &Expr<'a>) -> [Expr<'a>; 2] {
    [0, 1].map(|side| {
        let mut numbers = pairs.clone();
        visit_mut(&mut numbers, &mut |expr| {
            let Expr::Binary {
                op: BinOp::Pair,
                left,
                right,
            } = expr
            else {
                return true;
            };
            let both = [left, right];
            let there = Expr::IsNull {
                left: both[1 - side].clone(),
                negated: true,
            };
            *expr = Expr::Case {
                branches: vec![(there, (**both[side]).clone())],
                otherwise: None,
            };
            false
        });
        numbers
    })
}

/// [`group_operand`] of `expr`, an AND or OR: in a loop, as a HAVING may have a thousand terms.
fn connected(
    expr: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    let and = matches!(expr, Expr::And(..));
    let terms = chain(expr, |expr| match expr {
        Expr::And(left, right) if and => Some((left, right)),
        Expr::Or(left, right) if !and => Some((left, right)),
        _ => None,
    });
    let op = if and { ValueOp::And } else { ValueOp::Or };
    let mut all = group_operand(terms[0], cols, groups)?;
    for term in &terms[1..] {
        let operands = [all, group_operand(term, cols, groups)?];
        all = groups.combine(op, operands, [None; 2], cols)?;
    }
    Ok(all)
}

/// [`group_operand`] of COALESCE of `args`: COALESCE(a, b, c) is COALESCE(a, COALESCE(b, c)).
fn coalesced(
    args: &[Expr<'_>],
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    let Some((last, values)) = args.split_last() else {
        return Err(PlanError::Invalid("COALESCE of no value"));
    };
    let (mut rest, mut written) = (group_operand(last, cols, groups)?, literal(last));
    for value in values.iter().rev() {
        let operands = [group_operand(value, cols, groups)?, rest];
        let literals = [literal(value), written.take()];
        rest = groups.combine(ValueOp::Coalesce, operands, literals, cols)?;
    }
    Ok(rest)
}

/// [`group_operand`] of a QUANTILE_CONT's `args` ([`Expr::between`]): two values around its place,
/// and how far past the first it is of what is between them. In doubles, but a DECIMAL's is one of
/// its own scale, what is past that dropped, as DuckDB has them.
fn between(
    args: &[Expr<'_>],
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    let [first, second, past, Expr::Str(quantile), Expr::Str(value)] = args else {
        return Err(PlanError::Bug("a quantile between other than two values"));
    };
    let operands = [
        group_operand(first, cols, groups)?,
        group_operand(second, cols, groups)?,
    ];
    let past = group_operand(past, cols, groups)?;
    let column = match operands[0] {
        Operand::Aggregate(at) => groups.agg.aggregates[at as usize].column(),
        _ => None,
    };
    let truth = column.is_some_and(|id| cols.print(id) == Print::Boolean);
    let decimal = match groups.held(operands[0], cols) {
        Ok(held @ Held::Decimal(_)) => Some(held),
        Ok(Held::Int | Held::Float) if !truth => None,
        _ => {
            return Err(PlanError::NotNumbers(Box::new(NotNumbers {
                aggregate: quantile.to_string(),
                value: value.to_string(),
                is: column.map_or("text", |id| no_number(id, cols)),
            })));
        }
    };
    let [first, second] = match decimal {
        Some(_) => operands,
        None => {
            let [first, second] = operands.map(|operand| groups.cast_float(operand, cols));
            [first?, second?]
        }
    };
    // NULL where they are equal, two infinities too, whose difference is no number.
    let other = groups.apply(
        ValueOp::NullIf,
        second,
        first,
        decimal.unwrap_or(Held::Float),
    );
    let apart = groups.apply(ValueOp::Sub, other, first, decimal.unwrap_or(Held::Float));
    let step = groups.apply(ValueOp::Mul, apart, past, Held::Float);
    let (add, held) = match decimal {
        Some(held) => (ValueOp::AddWhole, held),
        None => (ValueOp::Add, Held::Float),
    };
    let value = groups.apply(add, first, step, held);
    Ok(groups.apply(ValueOp::Coalesce, value, first, held))
}

/// [`group_operand`] of the 2^32s in the SUM `args` is: near the whole number of them, as the
/// double nearest the SUM has it, so that it and the rest each fit 64 bits. None in a float's.
fn high(
    args: &[Expr<'_>],
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    let [sum] = args else {
        return Err(PlanError::Bug("a part of other than one SUM"));
    };
    let sum = group_operand(sum, cols, groups)?;
    let held = groups.held(sum, cols)?;
    if held == Held::Float {
        return Ok(groups.add(GroupValue::Constant(0), Held::Int));
    }
    let of = groups.apply(ValueOp::Div, sum, Operand::Int(1 << 32), Held::Float);
    Ok(groups.apply(ValueOp::AddWhole, of, Operand::Int(0), held))
}

/// The aggregate `func(arg)`, of distinct values when `distinct`.
fn aggregate_of(
    func: AggFn,
    arg: &Expr,
    distinct: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<AggExpr, PlanError> {
    if matches!((func, arg), (AggFn::Count, Expr::Star)) {
        return Ok(AggExpr::CountStar);
    }
    // DuckDB's mean of a DATE is a TIMESTAMP, and so NULL's is NULL.
    let mean_of_null = func == AggFn::Avg && arg.written_null().is_some();
    let arg = if mean_of_null { &Expr::Null } else { arg };
    let (column, offset) =
        agg_arg(arg, cols)?.ok_or(PlanError::Unsupported("aggregate argument is not a column"))?;
    let kind = if distinct && matches!(func, AggFn::Count) {
        AggKind::CountDistinct
    } else {
        agg_kind(func)?
    };
    // A sum of dates means nothing its integer does.
    match (cols.print(column), kind) {
        (Print::Plain | Print::Boolean, _) => {}
        (Print::Decimal { .. }, _) | (_, AggKind::Min | AggKind::Max) => {}
        (_, AggKind::Sum | AggKind::Avg) => return Err(PlanError::Unsupported(TYPED)),
        (_, AggKind::Count | AggKind::CountDistinct) => {}
        (_, AggKind::ApproxDistinct | AggKind::VarPop | AggKind::VarSamp) => {}
    }
    Ok(AggExpr::Of {
        kind,
        column,
        offset,
    })
}

/// The one aggregate `func` is, but for a spread, which [`spread_operand`] computes from its own.
fn agg_kind(func: AggFn) -> Result<AggKind, PlanError> {
    Ok(match func {
        AggFn::Count => AggKind::Count,
        AggFn::Sum => AggKind::Sum,
        AggFn::Avg => AggKind::Avg,
        // The least is one of them.
        AggFn::Min | AggFn::AnyValue => AggKind::Min,
        AggFn::Max => AggKind::Max,
        AggFn::ApproxDistinct => AggKind::ApproxDistinct,
        AggFn::Quantile(_) => return Err(PlanError::Unsupported("a quantile as one aggregate")),
        AggFn::Spread(_) => return Err(PlanError::Unsupported("a spread as one aggregate")),
        AggFn::Truths(truths) => agg_kind(truths.of_numbers())?,
    })
}

/// Adds `item` to `items` if it is new; its index there.
fn add_new<T: PartialEq>(items: &mut Vec<T>, item: T) -> u32 {
    let index = items.iter().position(|have| *have == item);
    let index = index.unwrap_or_else(|| {
        items.push(item);
        items.len() - 1
    });
    index as u32
}

/// `SUM(x + k)`, `SUM(k + x)` or `SUM(x - k)` of an integer column `x` and an integer `k`
/// that is not 0 and that an offset holds ([`offset_arg`]), as `x` and `k`. Its offset adds
/// `k` once per value to the sum, which is `SUM(x) + k * COUNT(x)` in `i128`, NULL where
/// `SUM(x)` is: every such sum of one `x` shares its SUM and COUNT ([`AddMultiple`]). A larger
/// `k` stays a computed column, whose sums fail where `x + k` passes `x`'s width.
fn sum_plus(func: AggFn, arg: &Expr<'_>, columns: &[Column<'_>]) -> Option<(u32, i8)> {
    let (column, offset) = offset_arg(arg, columns)?;
    let column_of = columns.get(column as usize)?;
    let integer = column_of.numbers.is_some_and(Numbers::is_integer);
    let plain_integer = integer && column_of.print == Print::Plain;
    (func == AggFn::Sum && plain_integer && offset != 0).then_some((column, offset))
}

/// `SUM(x)` and `COUNT(x)` of column `x`.
fn sum_and_count(column: u32) -> [AggExpr; 2] {
    [AggKind::Sum, AggKind::Count].map(|kind| AggExpr::of(kind, column))
}

/// The column an aggregate reads, and the small integer it adds to each value (`MIN(x + 1)`,
/// or `SUM(x + 1)` of a float `x`, adds it to the result, where a computed column per offset
/// would not): a computed column, added if new, when it is any other expression.
fn agg_arg(expr: &Expr, cols: &mut Columns<'_, '_>) -> Result<Option<(u32, i8)>, PlanError> {
    if let Some((column, offset)) = offset_arg(expr, cols.table) {
        if offset == 0 || cols.print(column).is_stored() {
            return Ok(Some((column, offset)));
        }
    }
    match expr {
        Expr::Star => Ok(None),
        _ => cols.resolve(expr).map(|id| Some((id, 0))),
    }
}

fn offset_arg(expr: &Expr, columns: &[Column<'_>]) -> Option<(u32, i8)> {
    match expr {
        Expr::Name(Name::Bare(_)) => expr_to_col_id(expr, columns).map(|id| (id, 0)),
        Expr::Binary { op, left, right } => {
            let (id, offset) = match (op, left.as_ref(), right.as_ref()) {
                (BinOp::Add, Expr::Name(Name::Bare(_)), Expr::Int(k)) => {
                    (expr_to_col_id(left, columns)?, *k)
                }
                (BinOp::Sub, Expr::Name(Name::Bare(_)), Expr::Int(k)) => {
                    (expr_to_col_id(left, columns)?, -*k)
                }
                (BinOp::Add, Expr::Int(k), Expr::Name(Name::Bare(_))) => {
                    (expr_to_col_id(right, columns)?, *k)
                }
                _ => return None,
            };
            if offset < i8::MIN as i64 || offset > i8::MAX as i64 {
                return None;
            }
            Some((id, offset as i8))
        }
        _ => None,
    }
}

fn expr_to_col_id(expr: &Expr, columns: &[Column<'_>]) -> Option<u32> {
    find_column(expr_to_col_name(expr)?, columns).ok()
}

fn expr_to_col_name<'a>(expr: &'a Expr<'a>) -> Option<&'a str> {
    match expr {
        Expr::Name(Name::Bare(Ident(name))) => Some(*name),
        _ => None,
    }
}
