//! MEDIAN, QUANTILE_CONT and QUANTILE_DISC, as aggregates and windows the engine runs. The rows
//! are grouped by the query's keys and each value a quantile is of, so that a table that spills
//! counts them, and that value's running count within its keys' groups is a window over those
//! groups. A quantile is then the least value whose running count reaches its place, a MIN over
//! the query's own groups. The query's other aggregates are taken over both groupings: a MIN is
//! a MIN of MINs, and a COUNT(DISTINCT) one of a value more that the rows are grouped by. A pure
//! rewrite of the syntax tree, which [`super::unnest`] applies once every query stands alone.

use super::constants::constant;
use super::lower::same_name;
use super::over_groups::{ungrouped_ordinals, Groups};
use super::plan::output_name;
use super::split::{is_alias, nest};
use super::union::named;
use super::walk::{children, children_mut, exprs, nested_mut};
use super::{
    AggFn, BinOp, Expr, Fraction, Ident, Names, Number, NumberKind, OrderItem, PlanError, Quantile,
    QuantileOf, Query, SelectItem, Window, Written,
};
use wcol_predicate::CmpOp;

/// The function a QUANTILE_CONT ends as, of a group's two values around its place and how far
/// between them it is, which the finaliser computes. No query can write its name.
pub(super) const BETWEEN: &str = "#between";

/// The function that gives the multiple of 2^32 an integer SUM is past what 32 bits hold, over
/// 2^32, and 0 of a float's, which the finaliser computes. No query can write its name either.
pub(super) const HIGH: &str = "#high";

const UNGROUPED: PlanError =
    PlanError::Unsupported("selected column is neither a key nor an aggregate");

/// Whether `expr` is a call of [`BETWEEN`], a group's value as an aggregate is.
pub(super) fn is_between(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Call { name, .. } if name.0 == BETWEEN)
}

/// `query`, and each query nested in it, with its quantiles [`counted`].
pub(super) fn quantiles_counted<'a>(
    query: &mut Written<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    for (_, nested) in nested_mut(query) {
        quantiles_counted(nested, names)?;
    }
    if exprs(query).into_iter().any(has_quantile) {
        *query = counted(query, names)?;
    }
    Ok(())
}

fn has_quantile(expr: &Expr<'_>) -> bool {
    let quantile = |expr: &Expr<'_>| {
        matches!(
            expr,
            Expr::Agg {
                func: AggFn::Quantile(_),
                ..
            }
        )
    };
    match expr {
        // The planner refuses it.
        Expr::Window(_) => false,
        _ => quantile(expr) || children(expr).into_iter().any(has_quantile),
    }
}

/// `query` over the running counts of the values its quantiles are of.
fn counted<'a>(query: &Written<'a>, names: &'a Names) -> Result<Written<'a>, PlanError> {
    let mut rows = Counted {
        groups: Groups::of(query, names).ok_or(UNGROUPED)?,
        keys: Vec::new(),
        group_by: ungrouped_ordinals(query),
        values: Vec::new(),
        names,
    };
    for key in &rows.group_by {
        let key = key_of(key, &query.select);
        let column = rows.groups.column(&key).ok_or(UNGROUPED)?;
        rows.keys.push((key, column));
    }
    let mut select = query.select.clone();
    for item in &mut select {
        let name = item.name();
        item.alias = Some(name.unwrap_or_else(|| names.add(output_name(&item.expr))));
        rows.read(&mut item.expr)?;
    }
    let mut order = query.order_by.clone();
    for item in &mut order {
        if !is_alias(&item.expr, &query.select) {
            item.expr = rows.groups.spelled_out(item.expr.clone());
            rows.read(&mut item.expr)?;
        }
    }
    let mut having = (query.having.clone()).map(|having| rows.groups.spelled_out(having));
    if let Some(having) = &mut having {
        rows.read(having)?;
    }

    let keys: Vec<_> = (rows.keys.iter())
        .map(|(_, name)| Expr::Ident(*name))
        .collect();
    let mut running: Vec<_> = (rows.groups.inner.iter().filter_map(SelectItem::name))
        .map(named)
        .collect();
    running.extend(rows.values.iter().flat_map(|value| value.running(&keys)));
    let groups = Query {
        distinct: false,
        group_by: rows.group_by,
        having: None,
        order_by: Vec::new(),
        limit: None,
        offset: None,
        ..query.clone()
    };
    let counts = nest(groups, rows.groups.inner, running.clone(), Vec::new());
    Ok(Query {
        distinct: query.distinct,
        group_by: keys,
        having,
        limit: query.limit,
        offset: query.offset,
        ..nest(counts, running, select, order)
    })
}

/// What `key` of a GROUP BY is: the item of `select` whose alias it names, but for one that reads
/// a column of that name, which is then the key.
fn key_of<'a>(key: &Expr<'a>, select: &[SelectItem<'a>]) -> Expr<'a> {
    let Expr::Ident(name) = *key else {
        return key.clone();
    };
    let alias = |item: &&SelectItem<'a>| item.alias.is_some_and(|a| same_name(a, name));
    let item = (select.iter().find(alias)).filter(|item| !reads(&item.expr, name));
    item.map_or_else(|| key.clone(), |item| item.expr.clone())
}

/// The rows of a query, grouped by its keys and the values its quantiles are of.
struct Counted<'q, 'a> {
    groups: Groups<'q, 'a>,
    /// Each key, and its column of the groups.
    keys: Vec<(Expr<'a>, Ident<'a>)>,
    group_by: Vec<Expr<'a>>,
    values: Vec<Value<'a>>,
    names: &'a Names,
}

/// A value quantiles are of: the columns of it, of how many rows hold it, of how many of its
/// keys' hold it or one before it, and of how many hold any.
#[derive(Clone, Copy, PartialEq)]
struct Value<'a> {
    value: Ident<'a>,
    count: Ident<'a>,
    upto: Ident<'a>,
    all: Ident<'a>,
}

impl<'a> Counted<'_, 'a> {
    /// `expr` over the counted groups: each key in it its column, and each aggregate one of them.
    fn read(&mut self, expr: &mut Expr<'a>) -> Result<(), PlanError> {
        let key = |(key, _): &&(Expr<'a>, Ident<'a>)| self.groups.same(key, expr);
        if let Some((_, name)) = self.keys.iter().find(key) {
            *expr = Expr::Ident(*name);
            return Ok(());
        }
        match expr {
            Expr::Agg {
                func,
                arg,
                distinct,
            } => *expr = self.aggregate(*func, arg, *distinct)?,
            Expr::Ident(_) | Expr::Qualified { .. } | Expr::Star => return Err(UNGROUPED),
            _ => {
                for part in children_mut(expr) {
                    self.read(part)?;
                }
            }
        }
        Ok(())
    }

    /// `func(arg)` of the rows, from those the counted groups have of it.
    fn aggregate(
        &mut self,
        func: AggFn,
        arg: &Expr<'a>,
        distinct: bool,
    ) -> Result<Expr<'a>, PlanError> {
        Ok(match func {
            AggFn::Quantile(quantile) => self.quantile(quantile, arg)?,
            AggFn::Count if !distinct => {
                let count = self.over_parts(AggFn::Sum, agg(func, arg.clone()))?;
                call("coalesce", vec![count, Expr::Int(0)])
            }
            AggFn::Sum => self.sum(arg)?,
            AggFn::Min | AggFn::Max => self.over_parts(func, agg(func, arg.clone()))?,
            AggFn::Avg => {
                let count = self.over_parts(AggFn::Sum, agg(AggFn::Count, arg.clone()))?;
                binary(BinOp::Div, self.sum(arg)?, count)
            }
            AggFn::Count | AggFn::ApproxDistinct if constant(arg) => {
                return Err(PlanError::Unsupported(
                    "a COUNT(DISTINCT) of a constant beside a MEDIAN or quantile",
                ))
            }
            AggFn::Count | AggFn::ApproxDistinct => Expr::Agg {
                func,
                distinct,
                arg: Box::new(Expr::Ident(self.grouped(arg)?)),
            },
        })
    }

    /// `func` over the counted groups' `part`.
    fn over_parts(&mut self, func: AggFn, part: Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let column = self.groups.column(&part).ok_or(UNGROUPED)?;
        Ok(agg(func, Expr::Ident(column)))
    }

    /// `SUM(arg)`, from the counted groups' sums. One of integers may pass the 64 bits a column
    /// holds, so it is two columns: the 2^32s in it ([`HIGH`]), none in a float's, and the rest.
    fn sum(&mut self, arg: &Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let times = |high| binary(BinOp::Mul, high, Expr::Int(1 << 32));
        let sum = agg(AggFn::Sum, arg.clone());
        let high = call(HIGH, vec![sum.clone()]);
        let low = binary(BinOp::Sub, sum, times(high.clone()));
        let high = self.over_parts(AggFn::Sum, high)?;
        let low = self.over_parts(AggFn::Sum, low)?;
        Ok(binary(BinOp::Add, times(high), low))
    }

    /// The column of `expr`, by which the rows are grouped too.
    fn grouped(&mut self, expr: &Expr<'a>) -> Result<Ident<'a>, PlanError> {
        let same = |key: &Expr<'a>| self.groups.same(key, expr);
        if !self.group_by.contains(expr) && !self.keys.iter().any(|(key, _)| same(key)) {
            self.group_by.push(expr.clone());
        }
        self.groups.column(expr).ok_or(UNGROUPED)
    }

    /// The value at `quantile`'s place among `arg`'s, in order. With `n` rows, a QUANTILE_DISC's
    /// is the `f * n`th, rounded up, by the digits of `f`; a QUANTILE_CONT's lies between two,
    /// `f * (n - 1)` past the first, in doubles, as DuckDB has them.
    fn quantile(&mut self, quantile: Quantile, arg: &Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let value = self.value(arg)?;
        let [of, upto, all] = [value.value, value.upto, value.all].map(Expr::Ident);
        // The least value whose running count, `upto`, is far enough.
        let least = |left, op, right| {
            let reached = Expr::Compare {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
            let value = Expr::Case {
                branches: vec![(reached, of.clone())],
                otherwise: None,
            };
            agg(AggFn::Min, value)
        };
        let Fraction { units, scale } = quantile.fraction;
        let one = 10i64.pow(scale.into());
        if quantile.of == QuantileOf::Discrete {
            // Its place is compared in 64 bits, which a group of 9e9 rows and 9 digits fit.
            if scale > 9 {
                return Err(PlanError::Unsupported(
                    "a QUANTILE_DISC of a fraction with more than 9 digits after its point",
                ));
            }
            let upto = binary(BinOp::Mul, upto, Expr::Int(one));
            let place = binary(BinOp::Mul, all, Expr::Int(units));
            return Ok(least(upto, CmpOp::GtEq, place));
        }
        let fraction = Number::Double(units as f64 / one as f64, NumberKind::Double);
        let before = |count| binary(BinOp::Sub, count, Expr::Int(1));
        let place = binary(BinOp::Mul, before(all), Expr::Number(fraction));
        let whole = call("floor", vec![place.clone()]);
        let past = agg(AggFn::Min, binary(BinOp::Sub, place.clone(), whole));
        let first = least(upto.clone(), CmpOp::Gt, place.clone());
        let second = least(before(upto), CmpOp::GtEq, place);
        Ok(call(BETWEEN, vec![first, second, past]))
    }

    /// The columns of `arg` as a value quantiles are of.
    fn value(&mut self, arg: &Expr<'a>) -> Result<Value<'a>, PlanError> {
        if constant(arg) {
            return Err(PlanError::Unsupported("a MEDIAN or quantile of a constant"));
        }
        let value = self.grouped(arg)?;
        if let Some(had) = self.values.iter().find(|had| had.value == value) {
            return Ok(*had);
        }
        let name = |of: &str| self.names.add(format!("#{of}{}", self.values.len()));
        let (upto, all) = (name("upto"), name("all"));
        let count = agg(AggFn::Count, arg.clone());
        let count = self.groups.column(&count).ok_or(UNGROUPED)?;
        let value = Value {
            value,
            count,
            upto,
            all,
        };
        self.values.push(value);
        Ok(value)
    }
}

impl<'a> Value<'a> {
    /// Its running count within each of `keys`' groups, and its whole count there.
    fn running(self, keys: &[Expr<'a>]) -> [SelectItem<'a>; 2] {
        let by_value = OrderItem {
            expr: Expr::Ident(self.value),
            desc: false,
            nulls_first: false,
        };
        [(vec![by_value], self.upto), (Vec::new(), self.all)].map(|(order, name)| SelectItem {
            expr: Expr::Window(Box::new(Window {
                function: agg(AggFn::Sum, Expr::Ident(self.count)),
                partition: keys.to_vec(),
                order,
                frame: None,
                at_most: None,
                alias: None,
            })),
            alias: Some(name),
        })
    }
}

/// Whether `expr` reads a column named `name`, of whichever table.
fn reads(expr: &Expr<'_>, name: Ident<'_>) -> bool {
    match expr {
        Expr::Ident(own) | Expr::Qualified { column: own, .. } => same_name(*own, name),
        _ => children(expr).into_iter().any(|part| reads(part, name)),
    }
}

fn agg(func: AggFn, arg: Expr<'_>) -> Expr<'_> {
    Expr::Agg {
        func,
        distinct: false,
        arg: Box::new(arg),
    }
}

fn binary<'a>(op: BinOp, left: Expr<'a>, right: Expr<'a>) -> Expr<'a> {
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    }
}

fn call<'a>(name: &'static str, args: Vec<Expr<'a>>) -> Expr<'a> {
    Expr::Call {
        name: Ident(name),
        args,
    }
}
