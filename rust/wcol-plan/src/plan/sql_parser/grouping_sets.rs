//! GROUPING SETS, ROLLUP and CUBE as a UNION ALL of a grouped query a set, each of its own keys, a
//! key it lacks the NULL of the key's type. Each groups the rows of the source itself, so a query
//! of three sets scans its table three times. A pure rewrite of the syntax tree, which
//! [`super::unnest`] applies once a query's windows are nested apart from its groups.

use super::fuse::unalias;
use super::inline::has_window;
use super::over_groups::bare;
use super::split::is_alias;
use super::unnest::{derived, keep_names};
use super::walk::visit_mut;
use super::{
    AggFn, Cte, Expr, Ident, Names, OrderItem, PlanError, SelectItem, SetOp, SetOpKind, Source,
    Subquery, Written,
};
use wcol_predicate::CmpOp;

/// `query` reading a grouped query for each of its sets, where it has any. What its ORDER BY reads
/// besides its SELECT list is a column more of each, named as every one is in `names`.
pub(super) fn grouping_sets<'a>(
    query: &mut Written<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let sets = std::mem::take(&mut query.sets);
    if sets.is_empty() {
        return Ok(());
    }
    if query.select.iter().any(|item| has_window(&item.expr)) {
        return Err(PlanError::Unsupported(
            "a window over GROUPING SETS, ROLLUP or CUBE without an alias, or beside DISTINCT",
        ));
    }
    keep_names(&mut query.select, names);
    let written = query.select.clone();
    let mut groups = query.clone();
    (groups.distinct, groups.offset, groups.limit) = (false, None, None);
    groups.order_by.clear();
    let column = |at: usize| names.add(format!("#r{at}"));
    for (at, item) in groups.select.iter_mut().enumerate() {
        item.alias = Some(column(at));
    }
    query.select = (groups.select.iter().zip(&written))
        .filter_map(|(item, written)| {
            Some(SelectItem {
                expr: Expr::Ident(item.alias?),
                alias: written.alias,
            })
        })
        .collect();
    for OrderItem { expr, .. } in &mut query.order_by {
        let selected = |item: &SelectItem<'a>| item.expr == *expr;
        // An ordinal counts, and an alias names, the same items as before.
        if matches!(expr, Expr::Int(_)) || is_alias(expr, &written) {
            continue;
        }
        let at = groups.select.iter().position(selected).unwrap_or_else(|| {
            groups.select.push(SelectItem {
                expr: expr.clone(),
                alias: Some(column(groups.select.len())),
            });
            groups.select.len() - 1
        });
        if let Some(name) = groups.select[at].alias {
            *expr = Expr::Ident(name);
        }
    }
    if let Some(having) = &mut groups.having {
        unalias(having, &written, &query.group_by);
    }
    share_source(query, &mut groups, names);
    let mut operands = Vec::with_capacity(sets.len());
    for set in sets {
        operands.push(of_set(&groups, &set)?);
    }
    query.from.source = match <[Written<'a>; 1]>::try_from(operands) {
        Ok([only]) => derived(only),
        Err(operands) => {
            let operands = operands.into_iter().map(|query| Subquery {
                id: 0,
                query: Box::new(query),
            });
            let rows = Source::SetOp(SetOp {
                op: SetOpKind::UnionAll,
                operands: operands.collect(),
            });
            derived(Written::plain(vec![Expr::Star], rows))
        }
    };
    (query.alias, query.where_, query.having) = (None, None, None);
    query.group_by.clear();
    Ok(())
}

/// A query `groups` reads in its FROM made one of `query`'s WITH, which every set then reads.
fn share_source<'a>(query: &mut Written<'a>, groups: &mut Written<'a>, names: &'a Names) {
    groups.from.with.clear();
    if !matches!(groups.from.source, Source::Nested { .. }) {
        return;
    }
    let name = names.add(format!("#s{}", names.len()));
    let source = std::mem::replace(&mut groups.from.source, Source::Named(name));
    if let Source::Nested {
        id,
        query: read,
        columns,
    } = source
    {
        query.from.with.push(Cte {
            id,
            name,
            columns,
            query: *read,
        });
    }
}

/// `groups` of the keys at the places `set` has alone.
fn of_set<'a>(groups: &Written<'a>, set: &[usize]) -> Result<Written<'a>, PlanError> {
    let joined = matches!(groups.from.source, Source::Join(_));
    let same = |a: &Expr<'a>, b: &Expr<'a>| a == b || !joined && bare(a) == bare(b);
    let mut query = groups.clone();
    query.group_by.clear();
    for &at in set {
        let key = &groups.group_by[at];
        if !query.group_by.iter().any(|kept| same(kept, key)) {
            query.group_by.push(key.clone());
        }
    }
    let kept = &query.group_by;
    let mut read = Ok(());
    let items = query.select.iter_mut().map(|item| &mut item.expr);
    for expr in items.chain(&mut query.having) {
        visit_mut(expr, &mut |expr| {
            if let Some(key) = groups.group_by.iter().find(|key| same(key, expr)) {
                if !kept.iter().any(|kept| same(kept, key)) {
                    *expr = null_of(key);
                }
                return false;
            }
            match expr {
                Expr::Call { name, args } if is_grouping(*name) => {
                    let mut bits = 0;
                    for arg in args.iter() {
                        if !groups.group_by.iter().any(|key| same(key, arg)) {
                            read = Err(PlanError::Invalid("GROUPING of other than a key"));
                        }
                        bits = bits << 1 | i64::from(!kept.iter().any(|kept| same(kept, arg)));
                    }
                    *expr = Expr::Int(bits);
                    false
                }
                Expr::Agg { .. } => false,
                _ => true,
            }
        });
    }
    read.map(|()| query)
}

/// Whether `name` is GROUPING's: of its keys, a bit each, the first the highest, set of one that
/// the row's set lacks.
pub(super) fn is_grouping(name: Ident<'_>) -> bool {
    ["grouping", "grouping_id"]
        .iter()
        .any(|own| name.0.eq_ignore_ascii_case(own))
}

/// The NULL of `key`'s type, which a group has whatever its rows: its least value among none.
fn null_of<'a>(key: &Expr<'a>) -> Expr<'a> {
    let never = Expr::Compare {
        op: CmpOp::Eq,
        left: Box::new(Expr::Int(0)),
        right: Box::new(Expr::Int(1)),
    };
    Expr::Agg {
        func: AggFn::Min,
        distinct: false,
        arg: Box::new(Expr::Case {
            branches: vec![(never, key.clone())],
            otherwise: None,
        }),
    }
}

#[cfg(test)]
mod tests;
