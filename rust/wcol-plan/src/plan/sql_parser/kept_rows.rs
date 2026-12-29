//! `QUALIFY p`, which keeps rows once their windows are computed, as if written so: a query
//! nested in the one that has it computes its SELECT list and what `p` and the ORDER BY read
//! besides, and `p` is its reader's WHERE. The rows a `SELECT DISTINCT` tells apart are kept so
//! too, by its reader, which groups by its windows' values. A pure rewrite of the syntax tree, which
//! [`super::unnest`] applies first, so that the nested query's windows are nested apart in turn
//! ([`super::split`], [`super::lift`]) and its ranks cut to what `p` keeps ([`super::cut`]).

use super::inline::{grouped, has_window};
use super::lift::window_inside;
use super::lower::same_name;
use super::nest_join::{nests_reader, tables_of};
use super::plan::output_name;
use super::split::{is_alias, nest};
use super::walk::{children_mut, visit_mut};
use super::{Expr, Ident, Names, PlanError, SelectItem, Stem, Written};

/// `query` with its QUALIFY the WHERE of a reader of its rows, whose DISTINCT is its own; `None`
/// where it has no QUALIFY, and no DISTINCT of a window.
pub(super) fn kept_rows<'a>(
    query: &Written<'a>,
    names: &'a Names,
) -> Result<Option<Written<'a>>, PlanError> {
    let mut keep = query.qualify.clone();
    let windowed = query.select.iter().any(|item| has_window(&item.expr));
    if keep.is_none() && !(windowed && distinct_apart(query)) {
        return Ok(None);
    }
    if !windowed && !keep.as_ref().is_some_and(has_window) {
        return Err(PlanError::Invalid("a QUALIFY without a window function"));
    }
    // What they read of the row would be the reader's columns, not the table's.
    let tables = tables_of(&query.from.source, query.alias);
    let ordered = query.order_by.iter().map(|item| &item.expr);
    if (ordered.chain(&keep)).any(|expr| nests_reader(expr, &tables)) {
        return Err(PlanError::Unsupported(
            "an EXISTS, or a subquery that reads the outer row, in QUALIFY or in the ORDER BY \
             beside one",
        ));
    }
    let mut select = query.select.clone();
    let star = select.iter().any(|item| item.expr == Expr::Star);
    let mut named: Vec<_> = select
        .iter_mut()
        .filter(|item| item.expr != Expr::Star)
        .collect();
    let name = |item: &SelectItem<'a>| {
        item.name()
            .unwrap_or_else(|| names.add(output_name(&item.expr)))
    };
    let written: Vec<Ident<'a>> = named.iter().map(|item| name(item)).collect();
    for (at, (item, name)) in named.iter_mut().zip(&written).enumerate() {
        // The reader tells two of one name apart, and its ORDER BY too, which reads an alias first.
        let alike = written.iter().filter(|other| same_name(**other, *name));
        if !star && alike.count() > 1 {
            item.alias = Some(names.made_up(Stem::Subquery, at));
        } else if item.name().is_none() {
            item.alias = Some(*name);
        }
    }
    let mut rows = Rows {
        query,
        select,
        windows: Vec::new(),
        names,
    };
    if let Some(keep) = &mut keep {
        rows.read(keep)?;
    }
    let mut order = query.order_by.clone();
    for item in &mut order {
        match item.expr {
            Expr::Int(place) => {
                let upto = usize::try_from(place).ok();
                let upto = upto.and_then(|place| query.select.get(..place));
                let star = |upto: &&[SelectItem<'_>]| upto.iter().any(|i| i.expr == Expr::Star);
                if let Some([before @ .., _]) = upto.filter(|upto| !star(upto)) {
                    let name = rows.select[before.len()].name();
                    item.expr = name.map_or(Expr::Int(place), Expr::Ident);
                }
            }
            // The name alone is the alias's before a column's.
            _ if is_alias(&item.expr, &query.select) => {}
            _ => rows.read(&mut item.expr)?,
        }
    }
    let inner = rows.finish();
    let (own, added) = inner.split_at(query.select.len());
    let outer = match star {
        true => vec![SelectItem {
            expr: Expr::StarBut(added.len()),
            alias: None,
        }],
        false => (own.iter().filter_map(SelectItem::name))
            .zip(written)
            .map(|(name, written)| SelectItem {
                expr: Expr::Ident(name),
                alias: (name != written).then_some(written),
            })
            .collect(),
    };
    let mut reader = nest(query.clone(), inner, outer, order);
    reader.where_ = keep;
    Ok(Some(reader))
}

/// Whether `query`, which selects a window, is a DISTINCT that nothing else nests its windows
/// for: [`super::lift`] does where one stands inside an expression over a table's rows.
fn distinct_apart(query: &Written<'_>) -> bool {
    let inside = query.select.iter().any(|item| window_inside(&item.expr));
    query.distinct && (grouped(query) || !inside)
}

/// The rows a QUALIFY's reader reads: the SELECT list of `query`, each item named, then each
/// value read of it besides, named `#q0`, `#q1`...
struct Rows<'q, 'a> {
    query: &'q Written<'a>,
    select: Vec<SelectItem<'a>>,
    /// The windows of `query`'s SELECT list read by their aliases, by their places.
    windows: Vec<usize>,
    names: &'a Names,
}

impl<'a> Rows<'_, 'a> {
    /// `expr` over the rows: each window, aggregate, key and column in it read by name.
    fn read(&mut self, expr: &mut Expr<'a>) -> Result<(), PlanError> {
        let aliased = |item: &SelectItem<'a>| match (item.alias, &*expr) {
            (Some(alias), Expr::Ident(name)) => same_name(alias, *name),
            _ => false,
        };
        if let Some(at) = self.query.select.iter().position(aliased) {
            return self.read_alias(at);
        }
        let whole = matches!(
            expr,
            Expr::Window(_) | Expr::Agg { .. } | Expr::Ident(_) | Expr::Qualified { .. }
        );
        if whole || self.query.group_by.contains(expr) {
            *expr = Expr::Ident(self.column(expr));
            return Ok(());
        }
        (children_mut(expr).into_iter()).try_for_each(|part| self.read(part))
    }

    /// Whether the item at `at` may be read by its alias, which DuckDB reads only where no column
    /// has that name. The planner, which knows a table's columns, refuses a window's
    /// ([`super::Window::alias`]); of other items, only groups say what their columns are.
    fn read_alias(&mut self, at: usize) -> Result<(), PlanError> {
        let item = &self.query.select[at];
        let named = |expr: &Expr<'a>| match *expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => {
                item.alias.is_some_and(|alias| same_name(alias, name))
            }
            _ => false,
        };
        let grouped = grouped(self.query);
        let hides = !named(&item.expr) && self.query.group_by.iter().any(named);
        if hides || !(grouped || named(&item.expr) || matches!(item.expr, Expr::Window(_))) {
            return Err(PlanError::Unsupported(
                "a QUALIFY by an alias of other than a window or a group's value, or one that is \
                 a key's name too: write out what it names",
            ));
        }
        if !grouped {
            self.windows.push(at);
        }
        Ok(())
    }

    /// The name of the column that is `expr`, added where none is.
    fn column(&mut self, expr: &Expr<'a>) -> Ident<'a> {
        let own = self.select.iter().find(|item| item.expr == *expr);
        if let Some(name) = own.and_then(SelectItem::name) {
            return name;
        }
        let added = self.select.len() - self.query.select.len();
        let name = self.names.made_up(Stem::Qualify, added);
        self.select.push(SelectItem {
            expr: expr.clone(),
            alias: Some(name),
        });
        name
    }

    /// The nested query's SELECT list, each window read by its alias told so.
    fn finish(mut self) -> Vec<SelectItem<'a>> {
        for at in self.windows {
            let item = &mut self.select[at];
            let alias = item.alias.map(Expr::Ident);
            visit_mut(&mut item.expr, &mut |expr| {
                if let Expr::Window(window) = expr {
                    window.alias = alias.clone();
                }
                false
            });
        }
        self.select
    }
}

#[cfg(test)]
mod tests;
