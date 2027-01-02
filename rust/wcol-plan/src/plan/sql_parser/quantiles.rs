//! MEDIAN, QUANTILE_CONT and QUANTILE_DISC, as aggregates and windows the engine runs. The rows
//! are grouped by the query's keys and each value a quantile is of, so that a table that spills
//! counts them, and that value's running count within its keys' groups is a window over those
//! groups. A quantile is then the least value whose running count reaches its place, a MIN over
//! the query's own groups. The query's other aggregates are taken over both groupings: a MIN is
//! a MIN of MINs, and a COUNT(DISTINCT) one of a value more that the rows are grouped by. Rows
//! grouped by several values may be as many groups as rows, so each value has a grouping of its
//! own where it can ([`apart`]). A pure rewrite of the syntax tree, which [`super::unnest`] applies
//! once every query stands alone.

use super::constants::constant;
use super::grouping_sets::share_source;
use super::inline::merges;
use super::lower::same_name;
use super::over_groups::{ungrouped_ordinals, Groups};
use super::plan::{has_aggregate, output_name, unfiltered};
use super::split::{is_alias, nest};
use super::union::named;
use super::unnest::{derived, nests, reads};
use super::walk::{children, children_mut, exprs, nested_mut};
use super::{
    AggFn, BinOp, Expr, Fraction, Function, Ident, Name, Names, Number, NumberKind, OrderItem,
    PlanError, Quantile, QuantileOf, Query, SelectItem, SetOp, SetOpKind, Source, Stem, Subquery,
    TableShape, TruthsOf, Window, Written,
};
use wcol_data::catalog::MAX_GROUP_KEYS;
use wcol_exec::program::types::KeyOrder;
use wcol_predicate::CmpOp;

const UNGROUPED: PlanError =
    PlanError::Unsupported("selected column is neither a key nor an aggregate");

/// Whether `expr` is a call of [`Function::Between`], a group's value as an aggregate is.
pub(super) fn is_between(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Call {
            function: Some(Function::Between),
            ..
        }
    )
}

/// Whether `expr` is a call of [`Function::High`], half of a sum.
pub(super) fn is_high(expr: &Expr<'_>) -> bool {
    matches!(
        expr,
        Expr::Call {
            function: Some(Function::High),
            ..
        }
    )
}

/// The WITH queries in scope, by name, and whether each [`joins`].
type Scope<'a> = Vec<(Ident<'a>, bool)>;

/// The most rows of a job's tables that are grouped by several values at once. Of so few, a
/// grouping for each value ([`apart`]) costs more in planning and steps than it can save.
const FEW_ROWS: u64 = 100_000;

/// `query`, and each query nested in it, with its quantiles [`counted`], [`apart`] where they are
/// of several values. `tables` are those of the job.
pub(super) fn quantiles_counted<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
) -> Result<(), PlanError> {
    let rows = (tables.iter()).fold(0u64, |rows, table| rows.saturating_add(table.rows));
    counted_within(query, &Vec::new(), rows <= FEW_ROWS, names)
}

/// [`quantiles_counted`] of `query`, `outer` the WITH queries around it, `few` if the job's tables
/// have [`FEW_ROWS`].
fn counted_within<'a>(
    query: &mut Written<'a>,
    outer: &Scope<'a>,
    few: bool,
    names: &'a Names,
) -> Result<(), PlanError> {
    let scope = scope(query, outer);
    if exprs(query).into_iter().any(has_quantile) {
        *query = match apart(query, &scope, few, names)? {
            Some(apart) => apart,
            None => counted(query, names)?,
        };
    }
    for (_, nested) in nested_mut(query) {
        counted_within(nested, &scope, few, names)?;
    }
    Ok(())
}

/// `outer`, and the WITH queries of `query`.
fn scope<'a>(query: &Written<'a>, outer: &Scope<'a>) -> Scope<'a> {
    let mut scope = outer.clone();
    for cte in &query.from.with {
        let joins = joins(&cte.query, &scope);
        scope.push((cte.name, joins));
    }
    scope
}

/// Whether `query`, which each of its readers may merge into itself, reads a join, which each
/// would then run.
fn joins<'a>(query: &Written<'a>, outer: &Scope<'a>) -> bool {
    let merges = !query.distinct && merges(query);
    merges && source_joins(&query.from.source, &scope(query, outer))
}

fn source_joins<'a>(source: &Source<'a>, scope: &Scope<'a>) -> bool {
    match source {
        Source::Named(name) => {
            let named = scope.iter().rfind(|(cte, _)| same_name(*cte, *name));
            named.is_some_and(|(_, joins)| *joins)
        }
        Source::Nested { query, .. } => joins(query, scope),
        Source::Join(_) => true,
        Source::SetOp(_) | Source::Made(_) | Source::OneRow => false,
    }
}

/// Whether `expr` has a quantile of its query's rows.
pub(super) fn has_quantile(expr: &Expr<'_>) -> bool {
    aggregates(expr, |func| matches!(func, AggFn::Quantile(_)))
}

/// Whether `expr` has a STDDEV of its query's rows, or its like, which no query computes beside a
/// quantile.
pub(super) fn has_spread(expr: &Expr<'_>) -> bool {
    aggregates(expr, |func| matches!(func, AggFn::Spread(_)))
}

/// Whether `expr` has an aggregate of its query's rows that is one `of` takes.
pub(super) fn aggregates(expr: &Expr<'_>, of: fn(AggFn) -> bool) -> bool {
    match expr {
        // The planner refuses it.
        Expr::Window(_) => false,
        Expr::Agg { func, .. } if of(*func) => true,
        _ => (children(expr).into_iter()).any(|part| aggregates(part, of)),
    }
}

/// `query` over the running counts of the values its quantiles are of.
fn counted<'a>(query: &Written<'a>, names: &'a Names) -> Result<Written<'a>, PlanError> {
    let (parts, reader) = read(query, Of::Values, names)?;
    let mut running: Vec<_> = columns(&parts.groups.inner).collect();
    let values = parts.values.iter();
    running.extend(values.flat_map(|value| value.running(&reader.group_by)));
    let groups = groups_by(query, parts.group_by);
    let counts = nest(groups, parts.groups.inner, running.clone(), Vec::new());
    Ok(reader.over(query, nest(counts, running, Vec::new(), Vec::new())))
}

/// `query` over a UNION ALL of a grouping for each value its quantiles are of, which are then of
/// one value each, and a grouping for its other aggregates, the rows of each NULL in the others'
/// columns: a key's rows come together again as GROUP BY has them. `None` where one grouping
/// will do, as it does for `few` rows if it can compute them all, and where each would run a join
/// or a subquery again: they read the source again, but for a query there ([`share_source`]).
fn apart<'a>(
    query: &Written<'a>,
    scope: &Scope<'a>,
    few: bool,
    names: &'a Names,
) -> Result<Option<Written<'a>>, PlanError> {
    let source = &query.from.source;
    let again = |expr: &Expr<'a>| reads(expr, &nests);
    if !matches!(source, Source::Named(_) | Source::Nested { .. })
        || source_joins(source, scope)
        || exprs(query).into_iter().any(again)
    {
        return Ok(None);
    }
    let (parts, reader) = read(query, Of::Aggregates, names)?;
    let inner = &parts.groups.inner;
    let same = |a: &Expr<'a>, b: &Expr<'a>| parts.groups.same(a, b);
    let mut values: Vec<&Expr<'a>> = Vec::new();
    for item in inner.iter().filter(|item| has_quantile(&item.expr)) {
        if let Some(value) = value_of(&item.expr) {
            if !values.iter().any(|had| same(had, value)) {
                values.push(value);
            }
        }
    }
    // Which grouping has each column, but for a key, which all have: its value's, any of them if
    // that is a key, or the last.
    let grouping = |item: &SelectItem<'a>| {
        let own = value_of(&item.expr).and_then(|value| {
            let is_key = parts.keys.iter().any(|(key, _)| same(key, value));
            let own = values.iter().position(|own| same(own, value));
            own.or(is_key.then_some(0))
        });
        has_aggregate(&item.expr).then(|| own.unwrap_or(values.len()))
    };
    let columns_of: Vec<_> = inner.iter().map(|item| (item, grouping(item))).collect();
    let others: Vec<_> = (columns_of.iter())
        .filter(|(_, at)| *at == Some(values.len()))
        .collect();
    if values.len() == 1 && others.iter().all(|(item, _)| folds(&item.expr)) {
        return Ok(None);
    }
    if few && one_grouping_can(parts.group_by.len(), inner) {
        return Ok(None);
    }

    let mut from = Written::plain(Vec::new(), Source::OneRow);
    from.from.with.clone_from(&query.from.with);
    let mut groups = groups_by(query, parts.group_by.clone());
    share_source(&mut from, &mut groups, names);
    let operand = |at| {
        let own = |(item, of): &(&SelectItem<'a>, Option<usize>)| match of {
            Some(of) if *of != at => SelectItem {
                expr: Expr::Null,
                alias: item.name(),
            },
            _ => (*item).clone(),
        };
        Subquery::made(Query {
            select: columns_of.iter().map(own).collect(),
            ..groups.clone()
        })
    };
    let rows = Source::SetOp(SetOp {
        op: SetOpKind::UnionAll,
        operands: (0..values.len() + usize::from(!others.is_empty()))
            .map(operand)
            .collect(),
    });
    from.from.source = derived(Query {
        select: columns(inner).collect(),
        ..Written::plain(Vec::new(), rows)
    });
    Ok(Some(reader.over(query, from)))
}

/// The value whose different ones `aggregate` is computed from, if it is.
fn value_of<'e, 'a>(aggregate: &'e Expr<'a>) -> Option<&'e Expr<'a>> {
    match aggregate {
        Expr::Agg {
            func: AggFn::Quantile(_) | AggFn::ApproxDistinct,
            arg,
            ..
        }
        | Expr::Agg {
            func: AggFn::Count,
            distinct: true,
            arg,
        } => Some(arg),
        _ => None,
    }
}

/// Whether rows grouped by `keys` keys and every value that `aggregates` are computed from have
/// all of those ([`Parts::aggregate`]).
fn one_grouping_can(keys: usize, aggregates: &[SelectItem<'_>]) -> bool {
    let values = || aggregates.iter().filter_map(|item| value_of(&item.expr));
    let spread = |item: &SelectItem<'_>| has_spread(&item.expr);
    keys + values().count() <= MAX_GROUP_KEYS
        && !values().any(is_value)
        && !aggregates.iter().any(spread)
}

/// Whether `aggregate` of the rows is one of the same of any parts of them.
fn folds(aggregate: &Expr<'_>) -> bool {
    value_of(aggregate).is_none() && !has_spread(aggregate)
}

/// The columns of a query that selects `inner`, by name.
fn columns<'e, 'a>(inner: &'e [SelectItem<'a>]) -> impl Iterator<Item = SelectItem<'a>> + 'e {
    inner.iter().filter_map(SelectItem::name).map(named)
}

/// The rows `query` groups, grouped by `group_by`, all of them kept.
fn groups_by<'a>(query: &Written<'a>, group_by: Vec<Expr<'a>>) -> Written<'a> {
    Query {
        distinct: false,
        group_by,
        having: None,
        order_by: Vec::new(),
        limit: None,
        offset: None,
        ..query.clone()
    }
}

/// The parts of `query`'s groups that its clauses read, and those clauses as they read them.
fn read<'q, 'a>(
    query: &'q Written<'a>,
    of: Of,
    names: &'a Names,
) -> Result<(Parts<'q, 'a>, Reader<'a>), PlanError> {
    let group_by = ungrouped_ordinals(query);
    // The parts would read it as a position of theirs.
    if (group_by.iter()).any(|key| matches!(key, Expr::Int(_))) {
        return Err(PlanError::Unsupported(
            "a GROUP BY of a whole number that is no column's position, beside a MEDIAN or quantile",
        ));
    }
    let mut parts = Parts {
        of,
        groups: Groups::of(query, names).ok_or(UNGROUPED)?,
        keys: Vec::new(),
        group_by,
        values: Vec::new(),
        names,
    };
    for key in &parts.group_by {
        let column = parts.groups.column(key).ok_or(UNGROUPED)?;
        parts.keys.push((key.clone(), column));
    }
    let mut select = query.select.clone();
    for item in &mut select {
        let name = item.name();
        item.alias = Some(name.unwrap_or_else(|| names.add(output_name(&item.expr))));
        parts.read(&mut item.expr)?;
    }
    let mut order_by = query.order_by.clone();
    for item in &mut order_by {
        if !is_alias(&item.expr, &query.select) {
            item.expr = parts.groups.spelled_out(item.expr.clone());
            parts.read(&mut item.expr)?;
        }
    }
    let mut having = (query.having.clone()).map(|having| parts.groups.spelled_out(having));
    if let Some(having) = &mut having {
        parts.read(having)?;
    }
    let keys = parts
        .keys
        .iter()
        .map(|(_, name)| Expr::Name(Name::Bare(*name)));
    let reader = Reader {
        select,
        group_by: keys.collect(),
        having,
        order_by,
    };
    Ok((parts, reader))
}

/// A query's clauses, as they read the parts of its groups.
struct Reader<'a> {
    select: Vec<SelectItem<'a>>,
    group_by: Vec<Expr<'a>>,
    having: Option<Expr<'a>>,
    order_by: Vec<OrderItem<'a>>,
}

impl<'a> Reader<'a> {
    /// `query`, reading the parts that `from` reads.
    fn over(self, query: &Written<'a>, from: Written<'a>) -> Written<'a> {
        Query {
            distinct: query.distinct,
            select: self.select,
            group_by: self.group_by,
            having: self.having,
            order_by: self.order_by,
            limit: query.limit,
            offset: query.offset,
            ..from
        }
    }
}

/// The groups of a query in parts, which its own grouping brings together.
struct Parts<'q, 'a> {
    of: Of,
    groups: Groups<'q, 'a>,
    /// Each key, and its column of the parts.
    keys: Vec<(Expr<'a>, Ident<'a>)>,
    group_by: Vec<Expr<'a>>,
    values: Vec<Value<'a>>,
    names: &'a Names,
}

/// What a part of a group has.
#[derive(Clone, Copy)]
enum Of {
    /// Its rows of one value of each its quantiles are of: `values`.
    Values,
    /// All its rows, for some of its aggregates: the others are NULL.
    Aggregates,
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

impl<'a> Parts<'_, 'a> {
    /// `expr` over the parts: each key in it its column, and each aggregate one of them.
    fn read(&mut self, expr: &mut Expr<'a>) -> Result<(), PlanError> {
        let key = |(key, _): &&(Expr<'a>, Ident<'a>)| self.groups.same(key, expr);
        if let Some((_, name)) = self.keys.iter().find(key) {
            *expr = Expr::Name(Name::Bare(*name));
            return Ok(());
        }
        match expr {
            Expr::Agg {
                func,
                arg,
                distinct,
            } => *expr = self.aggregate(*func, arg, *distinct)?,
            Expr::Name(_) | Expr::Star => return Err(UNGROUPED),
            _ => {
                for part in children_mut(expr) {
                    self.read(part)?;
                }
            }
        }
        Ok(())
    }

    /// `func(arg)` of the rows, from those the parts have of it.
    fn aggregate(
        &mut self,
        func: AggFn,
        arg: &Expr<'a>,
        distinct: bool,
    ) -> Result<Expr<'a>, PlanError> {
        let whole = Expr::Agg {
            func,
            distinct,
            arg: Box::new(arg.clone()),
        };
        if matches!(self.of, Of::Aggregates) && !folds(&whole) {
            return self.over_parts(AggFn::Max, whole);
        }
        Ok(match func {
            AggFn::Quantile(quantile) => self.quantile(quantile, arg)?,
            AggFn::Count if !distinct => {
                let count = self.over_parts(AggFn::Sum, Expr::aggregate(func, arg.clone()))?;
                Expr::coalesce([count, Expr::Int(0)])
            }
            AggFn::Sum => self.sum(func, arg)?,
            AggFn::Truths(truths) if truths.of == TruthsOf::Count => self.sum(func, arg)?,
            AggFn::Truths(_) | AggFn::Min | AggFn::Max | AggFn::AnyValue => {
                self.over_parts(func, Expr::aggregate(func, arg.clone()))?
            }
            AggFn::Avg => {
                let count =
                    self.over_parts(AggFn::Sum, Expr::aggregate(AggFn::Count, arg.clone()))?;
                Expr::binary(BinOp::Div, self.sum(AggFn::Sum, arg)?, count)
            }
            // Its running mean of the rows is no sum of the parts'.
            AggFn::Spread(_) => {
                return Err(PlanError::Unsupported(
                    "a STDDEV, VARIANCE, COVAR or CORR beside a MEDIAN or quantile",
                ))
            }
            AggFn::Count | AggFn::ApproxDistinct if is_value(arg) => {
                return Err(PlanError::Unsupported(
                    "a COUNT(DISTINCT) of a constant beside a MEDIAN or quantile",
                ))
            }
            AggFn::Count | AggFn::ApproxDistinct => Expr::Agg {
                func,
                distinct,
                arg: Box::new(Expr::Name(Name::Bare(self.grouped(arg)?))),
            },
        })
    }

    /// `func` over the parts' `part`.
    fn over_parts(&mut self, func: AggFn, part: Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let column = self.groups.column(&part).ok_or(UNGROUPED)?;
        Ok(Expr::aggregate(func, Expr::Name(Name::Bare(column))))
    }

    /// `func(arg)`, a sum, from the parts' sums. One of integers may pass the 64 bits a column
    /// holds, so it is two columns: the 2^32s in it ([`Function::High`]), none in a float's, and
    /// the rest.
    fn sum(&mut self, func: AggFn, arg: &Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let times = |high| Expr::binary(BinOp::Mul, high, Expr::Int(1 << 32));
        let sum = Expr::aggregate(func, arg.clone());
        let high = Expr::high(sum.clone());
        let low = Expr::binary(BinOp::Sub, sum, times(high.clone()));
        let high = self.over_parts(AggFn::Sum, high)?;
        let low = self.over_parts(AggFn::Sum, low)?;
        Ok(Expr::binary(BinOp::Add, times(high), low))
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
        let [of, upto, all] = [value.value, value.upto, value.all].map(Expr::bare);
        // The least value whose running count, `upto`, is far enough.
        let least = |left, op, right| {
            let reached = Expr::compare(op, left, right);
            let value = Expr::Case {
                branches: vec![(reached, of.clone())],
                otherwise: None,
            };
            Expr::aggregate(AggFn::Min, value)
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
            let upto = Expr::binary(BinOp::Mul, upto, Expr::Int(one));
            let place = Expr::binary(BinOp::Mul, all, Expr::Int(units));
            return Ok(least(upto, CmpOp::GtEq, place));
        }
        let fraction = Number::Double(units as f64 / one as f64, NumberKind::Double);
        let before = |count| Expr::binary(BinOp::Sub, count, Expr::Int(1));
        let place = Expr::binary(BinOp::Mul, before(all), Expr::Number(fraction));
        let whole = Expr::floor(place.clone());
        let past = Expr::aggregate(AggFn::Min, Expr::binary(BinOp::Sub, place.clone(), whole));
        let first = least(upto.clone(), CmpOp::Gt, place.clone());
        let second = least(before(upto), CmpOp::GtEq, place);
        let of = unfiltered(arg);
        let written = output_name(&Expr::aggregate(AggFn::Quantile(quantile), of.clone()));
        let written = [written, output_name(of)];
        Ok(Expr::between(written, first, second, past))
    }

    /// The columns of `arg` as a value quantiles are of.
    fn value(&mut self, arg: &Expr<'a>) -> Result<Value<'a>, PlanError> {
        if is_value(arg) {
            return Err(PlanError::Unsupported("a MEDIAN or quantile of a constant"));
        }
        let value = match arg.written_null() {
            Some(_) => self.grouped(&Expr::Null)?,
            None => self.grouped(arg)?,
        };
        if let Some(had) = self.values.iter().find(|had| had.value == value) {
            return Ok(*had);
        }
        let name = |stem| self.names.made_up(stem, self.values.len());
        let (upto, all) = (name(Stem::UpTo), name(Stem::All));
        let count = Expr::aggregate(AggFn::Count, arg.clone());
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
            expr: Expr::Name(Name::Bare(self.value)),
            order: KeyOrder::ASCENDING,
        };
        [(vec![by_value], self.upto), (Vec::new(), self.all)].map(|(order, name)| SelectItem {
            expr: Expr::Window(Box::new(Window::new(
                Expr::aggregate(AggFn::Sum, Expr::Name(Name::Bare(self.count))),
                keys.to_vec(),
                order,
            ))),
            alias: Some(name),
        })
    }
}

/// Whether `arg` is one value for all rows. NULL is none to count or to take a quantile of.
fn is_value(arg: &Expr<'_>) -> bool {
    constant(arg) && !arg.is_null_literal()
}

#[cfg(test)]
mod tests;
