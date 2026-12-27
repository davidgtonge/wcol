//! A grouped query's expressions over its keys and aggregates that the finaliser does not compute
//! (`CASE WHEN COUNT(*) > 1 ...`, `LENGTH(key)`, `a || b`), or constants beside aggregates alone,
//! rewritten as if a row query had been written over the groups: it reads the keys and aggregates
//! from the grouped query nested in it and computes everything over them as a scan computes any
//! row's expressions. Nested in a reader, that row query merges into it, so a CTE's or derived
//! table's expressions cost no step more than its groups do. A pure rewrite of the syntax tree,
//! which [`super::unnest`] applies last, so that every other rewrite reads a grouped query as
//! written. A query that reads anything but its keys and aggregates is left as it is, which the
//! planner refuses.

use super::constants::constant;
use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::plan::{cast_to, output_name};
use super::quantiles::{is_between, BETWEEN, HIGH};
use super::split::{is_alias, nest};
use super::walk::{children, children_mut, nested_mut, visit_mut};
use super::{AggFn, BinOp, Expr, Ident, Names, OrderItem, Query, SelectItem, Source, Written};
use wcol_exec::program::compute::CastTo;

/// `query`, and each query nested in it, with its groups [`apart`] where they must be.
pub(super) fn expressions_apart<'a>(query: &mut Written<'a>, names: &'a Names) {
    if let Some(apart) = apart(query, names) {
        *query = apart;
    }
    for (_, nested) in nested_mut(query) {
        expressions_apart(nested, names);
    }
}

/// `query`'s groups, its keys and aggregates, nested in the row query that computes its SELECT
/// list, its ORDER BY, and a HAVING the finaliser does not compute, or of no key, as a WHERE. Its LIMIT cuts
/// the groups where their order alone decides which it keeps. `None` where the finaliser
/// computes them all, or they read no group.
fn apart<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
    if !grouped(query) || query.distinct || query.select.iter().any(|i| has_window(&i.expr)) {
        return None;
    }
    let mut groups = Groups::of(query, names)?;
    let having = (query.having.clone()).map(|having| groups.spelled_out(having));
    // The finaliser keeps groups by their keys: one without a key is its reader's to keep.
    let kept = having
        .as_ref()
        .is_none_or(|having| !query.group_by.is_empty() && groups.finalised(having));
    // Beside keys a constant is one more of them ([`super::constants`]), which an aggregate's one
    // group, there even of no rows, cannot have.
    let selected = |item: &SelectItem<'a>| match constant(&item.expr) {
        true => !query.group_by.is_empty(),
        false => groups.finalised(&item.expr),
    };
    let ordered =
        |item: &OrderItem<'a>| matches!(item.expr, Expr::Str(_)) || groups.finalised(&item.expr);
    if kept && query.select.iter().all(selected) && query.order_by.iter().all(ordered) {
        return None;
    }

    let mut outer = query.select.clone();
    for item in &mut outer {
        // Its result is named as it would have been where it stood.
        let name = item.name();
        let name = name.unwrap_or_else(|| names.add(output_name(&item.expr)));
        groups.read(&mut item.expr)?;
        if item.name() != Some(name) {
            item.alias = Some(name);
        }
    }
    let mut order = query.order_by.clone();
    for item in &mut order {
        if !is_alias(&item.expr, &query.select) {
            item.expr = groups.spelled_out(item.expr.clone());
            groups.read(&mut item.expr)?;
        }
    }
    let (within, over) = match (having, kept) {
        (Some(mut having), false) => {
            groups.read(&mut having)?;
            (None, Some(having))
        }
        (having, _) => (having, None),
    };
    if groups.inner.is_empty() {
        return None;
    }
    let cut = kept.then(|| groups.total_order(&order, &outer)).flatten();
    let grouping = Query {
        group_by: ungrouped_ordinals(query),
        having: within,
        ..query.clone()
    };
    let mut nested = nest(grouping, groups.inner, outer, order);
    nested.where_ = over;
    if let (Some(order), Source::Nested { query: inner, .. }) = (cut, &mut nested.from.source) {
        inner.order_by = order;
        (inner.limit, inner.offset) = (nested.limit.take(), nested.offset.take());
    }
    Some(nested)
}

/// A grouped query's keys and aggregates, and the query that holds those read so far.
pub(super) struct Groups<'q, 'a> {
    keys: Vec<Expr<'a>>,
    joined: bool,
    select: &'q [SelectItem<'a>],
    pub(super) inner: Vec<SelectItem<'a>>,
    names: &'a Names,
}

impl<'q, 'a> Groups<'q, 'a> {
    /// The groups of `query`, none of their columns read; `None` where a key is an ordinal past
    /// its SELECT list.
    pub(super) fn of(query: &'q Written<'a>, names: &'a Names) -> Option<Self> {
        Some(Self {
            keys: keys(query)?,
            // Two sides' columns of one name differ by their table's name alone.
            joined: matches!(query.from.source, Source::Join(_)),
            select: &query.select,
            inner: Vec::new(),
            names,
        })
    }

    /// Whether the finaliser computes `expr` from each group's keys and aggregates, as
    /// `group_operand` plans it. A name that is no key is the planner's to refuse, or an alias.
    fn finalised(&self, expr: &Expr<'a>) -> bool {
        let parts = |expr: &Expr<'a>| (children(expr).into_iter()).all(|part| self.finalised(part));
        self.is_key(expr)
            || match expr {
                Expr::Agg { .. }
                | Expr::Star
                | Expr::Ident(_)
                | Expr::Qualified { .. }
                | Expr::Int(_)
                | Expr::Number(_)
                | Expr::Subquery(_) => true,
                Expr::Binary {
                    op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div,
                    ..
                }
                | Expr::Compare { .. }
                | Expr::And(..)
                | Expr::Or(..)
                | Expr::Not(_)
                | Expr::Between { .. } => parts(expr),
                // A key, or the least or most of a column, may be text, which the finaliser reads
                // no number from: only the table says.
                Expr::Cast { expr: value, to } => {
                    let extreme = matches!(
                        **value,
                        Expr::Agg {
                            func: AggFn::Min | AggFn::Max,
                            ..
                        }
                    );
                    cast_to(*to) == Some(CastTo::Float)
                        && !(self.is_key(value) || extreme)
                        && self.finalised(value)
                }
                Expr::Call { name, .. } => {
                    let finalised = ["round", "nullif", "coalesce", BETWEEN, HIGH];
                    finalised.iter().any(|f| name.0.eq_ignore_ascii_case(f)) && parts(expr)
                }
                _ => false,
            }
    }

    fn is_key(&self, expr: &Expr<'a>) -> bool {
        self.keys.iter().any(|key| self.same(key, expr))
    }

    /// Whether `key` and `expr` are written alike, but for the name of the one table read.
    pub(super) fn same(&self, key: &Expr<'a>, expr: &Expr<'a>) -> bool {
        key == expr || !self.joined && bare(key) == bare(expr)
    }

    /// The SELECT item whose alias `name` is, unless the query groups by a column so named,
    /// which an expression reads first.
    fn aliased(&self, name: Ident<'a>) -> Option<&SelectItem<'a>> {
        let grouped = self.keys.iter().any(|key| bare(key) == Expr::Ident(name));
        (self.select.iter())
            .find(|item| item.alias.is_some_and(|alias| same_name(alias, name)))
            .filter(|_| !grouped)
    }

    /// `expr`, each alias in it outside its aggregates the expression it names.
    pub(super) fn spelled_out(&self, mut expr: Expr<'a>) -> Expr<'a> {
        visit_mut(&mut expr, &mut |expr| {
            let named = match *expr {
                Expr::Ident(name) => self.aliased(name),
                _ => None,
            };
            if let Some(item) = named {
                *expr = item.expr.clone();
                return false;
            }
            !matches!(expr, Expr::Agg { .. })
        });
        expr
    }

    /// `expr` as the row query computes it: each key and aggregate in it a column of the
    /// groups, read by name. `None` where it reads another column, or a name that may be an
    /// alias's or a column's, which only the table says.
    fn read(&mut self, expr: &mut Expr<'a>) -> Option<()> {
        if matches!(expr, Expr::Ident(name) if self.hidden(*name, expr)) {
            return None;
        }
        if self.is_key(expr) || matches!(expr, Expr::Agg { .. }) || is_between(expr) {
            *expr = Expr::Ident(self.column(expr)?);
            return Some(());
        }
        match expr {
            Expr::Ident(_) | Expr::Qualified { .. } | Expr::Star | Expr::Exists { .. } => None,
            _ => (children_mut(expr).into_iter()).try_for_each(|part| self.read(part)),
        }
    }

    /// Whether a SELECT item other than `expr` has the alias `name`.
    fn hidden(&self, name: Ident<'a>, expr: &Expr<'a>) -> bool {
        (self.select.iter())
            .filter(|item| item.expr != *expr)
            .any(|item| item.alias.is_some_and(|alias| same_name(alias, name)))
    }

    /// The name of the groups' column that is `expr`, added if none is: the alias of the SELECT
    /// item that is it, by which GROUP BY may name it, else its own, else `#k0`, `#k1`... where
    /// it has none or another has it.
    pub(super) fn column(&mut self, expr: &Expr<'a>) -> Option<Ident<'a>> {
        if let Some(item) = self.inner.iter().find(|item| item.expr == *expr) {
            return item.name();
        }
        let selected = self.select.iter().find(|item| item.expr == *expr);
        let mut item = SelectItem {
            expr: expr.clone(),
            alias: selected.and_then(|item| item.alias),
        };
        let taken = |name| {
            let mut names = self.inner.iter().filter_map(SelectItem::name);
            self.hidden(name, expr) || names.any(|other| same_name(other, name))
        };
        if item.name().is_none_or(taken) {
            item.alias = Some(self.names.add(format!("#k{}", self.inner.len())));
        }
        self.inner.push(item);
        self.inner.last()?.name()
    }

    /// `order` as the groups' own, where it orders by every key, so that no two groups tie and a
    /// LIMIT of them keeps the rows it would keep of the row query's. `outer` is what an alias
    /// or an ordinal in it names.
    fn total_order(
        &self,
        order: &[OrderItem<'a>],
        outer: &[SelectItem<'a>],
    ) -> Option<Vec<OrderItem<'a>>> {
        let column = |item: &OrderItem<'a>| {
            let read = match &item.expr {
                Expr::Int(at) => &outer.get(usize::try_from(*at).ok()?.checked_sub(1)?)?.expr,
                Expr::Ident(name) => (outer.iter())
                    .find(|item| item.alias.is_some_and(|alias| same_name(alias, *name)))
                    .map_or(&item.expr, |item| &item.expr),
                _ => return None,
            };
            let group =
                |item: &&SelectItem<'a>| item.name().map(Expr::Ident).as_ref() == Some(read);
            self.inner.iter().find(group)
        };
        let columns = order.iter().map(column).collect::<Option<Vec<_>>>()?;
        let ordered = |key: &Expr<'a>| columns.iter().any(|item| item.expr == *key);
        (self.keys.iter().all(ordered)).then(|| {
            let expr = |item: &SelectItem<'a>| item.expr.clone();
            (columns.into_iter().zip(order))
                .map(|(item, order)| OrderItem {
                    expr: expr(item),
                    desc: order.desc,
                    nulls_first: order.nulls_first,
                })
                .collect()
        })
    }
}

/// What `query` groups by: each expression, the SELECT item an ordinal counts to, and what an
/// alias names, beside the name, which is a column's where the table has one.
fn keys<'a>(query: &Written<'a>) -> Option<Vec<Expr<'a>>> {
    let mut keys = ungrouped_ordinals(query);
    let named: Vec<_> = (keys.iter())
        .filter_map(|key| {
            let Expr::Ident(name) = key else {
                return None;
            };
            let named = |item: &&SelectItem<'a>| item.alias.is_some_and(|a| same_name(a, *name));
            Some(query.select.iter().find(named)?.expr.clone())
        })
        .collect();
    keys.extend(named);
    (!keys.iter().any(|key| matches!(key, Expr::Int(_)))).then_some(keys)
}

/// `query`'s GROUP BY, each ordinal in it the SELECT item it counts to, if there is one.
pub(super) fn ungrouped_ordinals<'a>(query: &Written<'a>) -> Vec<Expr<'a>> {
    let item = |at: i64| query.select.get(usize::try_from(at).ok()?.checked_sub(1)?);
    let key = |key: &Expr<'a>| match *key {
        Expr::Int(at) => item(at).map_or_else(|| key.clone(), |item| item.expr.clone()),
        _ => key.clone(),
    };
    query.group_by.iter().map(key).collect()
}

/// `expr` without the names of the table its columns are named with.
pub(super) fn bare<'a>(expr: &Expr<'a>) -> Expr<'a> {
    let mut expr = expr.clone();
    visit_mut(&mut expr, &mut |expr| {
        if let Expr::Qualified { column, .. } = *expr {
            *expr = Expr::Ident(column);
        }
        true
    });
    expr
}

#[cfg(test)]
mod tests;
