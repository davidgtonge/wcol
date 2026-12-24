//! MEDIAN, QUANTILE_CONT and QUANTILE_DISC, as aggregates and windows the engine runs. The rows
//! are grouped by the query's keys and each value a quantile is of, so that a table that spills
//! counts them, and that value's running count within its keys' groups is a window over those
//! groups. A quantile is then the least value whose running count reaches its place, a MIN over
//! the query's own groups. The query's other aggregates are taken over both groupings: a SUM is
//! a SUM of SUMs, and a COUNT(DISTINCT) one of a value more that the rows are grouped by. A pure
//! rewrite of the syntax tree, which [`super::unnest`] applies once every query stands alone.

use super::constants::constant;
use super::lower::same_name;
use super::over_groups::{bare, ungrouped_ordinals};
use super::plan::output_name;
use super::split::nest;
use super::walk::{children, children_mut, exprs, nested_mut};
use super::{
    AggFn, BinOp, Expr, Fraction, Ident, Names, Number, NumberKind, OrderItem, PlanError, Quantile,
    QuantileOf, Query, SelectItem, Source, Window, Written,
};
use wcol_predicate::CmpOp;

/// The function a QUANTILE_CONT ends as, of a group's two values around its place and how far
/// between them it is, which the finaliser computes. No query can write its name.
pub(super) const BETWEEN: &str = "#between";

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
        query,
        keys: Vec::new(),
        group_by: ungrouped_ordinals(query),
        select: Vec::new(),
        values: Vec::new(),
        names,
    };
    for key in rows.group_by.clone() {
        let (written, alias) = rows.key(&key);
        let name = rows.column(&written, alias);
        rows.keys.push((written, name));
    }
    let mut select = query.select.clone();
    for item in &mut select {
        let name = item.name();
        item.alias = Some(name.unwrap_or_else(|| names.add(output_name(&item.expr))));
        rows.read(&mut item.expr)?;
    }
    let mut order = query.order_by.clone();
    for item in &mut order {
        rows.read(&mut item.expr)?;
    }
    let mut having = query.having.clone();
    if let Some(having) = &mut having {
        rows.read(having)?;
    }

    let keys: Vec<_> = (rows.keys.iter())
        .map(|(_, name)| Expr::Ident(*name))
        .collect();
    let mut running: Vec<_> = (rows.select.iter().filter_map(SelectItem::name))
        .map(|name| plain(Expr::Ident(name)))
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
    let counts = nest(groups, rows.select, running.clone(), Vec::new());
    Ok(Query {
        distinct: query.distinct,
        group_by: keys,
        having,
        limit: query.limit,
        offset: query.offset,
        ..nest(counts, running, select, order)
    })
}

/// The rows of `query`, grouped by its keys and the values its quantiles are of.
struct Counted<'q, 'a> {
    query: &'q Written<'a>,
    /// Each key as the query's expressions write it, and its column.
    keys: Vec<(Expr<'a>, Ident<'a>)>,
    group_by: Vec<Expr<'a>>,
    select: Vec<SelectItem<'a>>,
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
    /// What `key` of a GROUP BY is, and the alias it is by: the SELECT item it names, but for one
    /// that reads a column of that name, which is then the key.
    fn key(&self, key: &Expr<'a>) -> (Expr<'a>, Option<Ident<'a>>) {
        let Expr::Ident(name) = *key else {
            return (key.clone(), None);
        };
        let alias = |item: &&SelectItem<'a>| item.alias.is_some_and(|a| same_name(a, name));
        let named = self.query.select.iter().find(alias);
        match named.filter(|item| !reads(&item.expr, name)) {
            Some(item) => (item.expr.clone(), Some(name)),
            None => (key.clone(), None),
        }
    }

    /// The column that is `expr`, added if none is, by the name `alias` where it must have one.
    fn column(&mut self, expr: &Expr<'a>, alias: Option<Ident<'a>>) -> Ident<'a> {
        let had = self.select.iter().find(|item| item.expr == *expr);
        if let Some(name) = had.and_then(SelectItem::name) {
            return name;
        }
        let name = || self.names.add(format!("#q{}", self.select.len()));
        let name = alias.unwrap_or_else(name);
        self.select.push(SelectItem {
            expr: expr.clone(),
            alias: Some(name),
        });
        name
    }

    /// Whether `key` and `expr` are one column, by its table's name or not, or are written alike.
    fn same(&self, key: &Expr<'a>, expr: &Expr<'a>) -> bool {
        let joined = matches!(self.query.from.source, Source::Join(_));
        match (key, expr) {
            _ if key == expr => true,
            // Two sides' columns of one name differ by their table's name alone.
            _ if joined => false,
            _ => match (bare(key), bare(expr)) {
                (Expr::Ident(key), Expr::Ident(name)) => same_name(key, name),
                (key, expr) => key == expr,
            },
        }
    }

    /// `expr` over the counted groups: each key in it its column, and each aggregate one of them.
    fn read(&mut self, expr: &mut Expr<'a>) -> Result<(), PlanError> {
        if let Some((_, name)) = self.keys.iter().find(|(key, _)| self.same(key, expr)) {
            *expr = Expr::Ident(*name);
            return Ok(());
        }
        let is_alias = |name| {
            let mut items = self.query.select.iter();
            items.any(|item| item.alias.is_some_and(|alias| same_name(alias, name)))
        };
        match expr {
            Expr::Agg {
                func,
                arg,
                distinct,
            } => *expr = self.aggregate(*func, arg, *distinct)?,
            // An alias, whose expression is read where it stands.
            Expr::Ident(name) if is_alias(*name) => {}
            Expr::Ident(_) | Expr::Qualified { .. } | Expr::Star => {
                return Err(PlanError::Unsupported(
                    "selected column is neither a key nor an aggregate",
                ))
            }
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
        let mut part = |func| Expr::Ident(self.column(&agg(func, arg.clone()), None));
        Ok(match func {
            AggFn::Quantile(quantile) => self.quantile(quantile, arg)?,
            AggFn::Count if !distinct => {
                call("coalesce", vec![agg(AggFn::Sum, part(func)), Expr::Int(0)])
            }
            AggFn::Sum | AggFn::Min | AggFn::Max => agg(func, part(func)),
            AggFn::Avg => {
                let [sum, count] = [AggFn::Sum, AggFn::Count].map(|f| agg(AggFn::Sum, part(f)));
                binary(BinOp::Div, sum, count)
            }
            AggFn::Count | AggFn::ApproxDistinct => Expr::Agg {
                func,
                distinct,
                arg: Box::new(Expr::Ident(self.grouped(arg)?)),
            },
        })
    }

    /// The column of `expr`, by which the rows are grouped too.
    fn grouped(&mut self, expr: &Expr<'a>) -> Result<Ident<'a>, PlanError> {
        if constant(expr) {
            return Err(PlanError::Unsupported(
                "a MEDIAN or quantile of a constant, or beside a COUNT(DISTINCT) of one",
            ));
        }
        let name = self.column(expr, None);
        if !self.group_by.contains(expr) && !self.keys.iter().any(|(key, _)| self.same(key, expr)) {
            self.group_by.push(expr.clone());
        }
        Ok(name)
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
        let value = self.grouped(arg)?;
        if let Some(had) = self.values.iter().find(|had| had.value == value) {
            return Ok(*had);
        }
        let name = |of: &str| self.names.add(format!("#{of}{}", self.values.len()));
        let (upto, all) = (name("upto"), name("all"));
        let value = Value {
            value,
            count: self.column(&agg(AggFn::Count, arg.clone()), None),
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

fn plain(expr: Expr<'_>) -> SelectItem<'_> {
    SelectItem { expr, alias: None }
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
