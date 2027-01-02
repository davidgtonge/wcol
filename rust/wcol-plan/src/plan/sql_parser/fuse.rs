//! Fusion: grouped queries of one source, combined on their group keys by a join, a set
//! operation, EXISTS or IN, as one grouped query of that source, which reads it once. Each
//! query's aggregates count only the rows its own filter keeps, and HAVING keeps the groups the
//! combination keeps. A pure rewrite of the syntax tree, which [`super::unnest`] applies where
//! it fits.

use super::lower::same_name;
use super::plan::has_aggregate;
use super::quantiles::{has_quantile, has_spread};
use super::walk::{children, visit_mut};
use super::{AggFn, Expr, Function, Ident, Name, OrderItem, Query, SelectItem, Source, Written};
use wcol_predicate::CmpOp;

/// A grouped query of one source, its names unqualified: what fusion combines.
#[derive(Debug, Clone)]
pub(super) struct Branch<'a> {
    /// The table or WITH query it reads.
    pub source: Ident<'a>,
    /// Its WHERE's conjuncts.
    pub filter: Vec<Expr<'a>>,
    pub keys: Vec<Expr<'a>>,
    pub having: Option<Expr<'a>>,
    pub select: Vec<SelectItem<'a>>,
    pub order_by: Vec<OrderItem<'a>>,
}

impl<'a> Branch<'a> {
    /// `query` as a branch: a query of a table or WITH query that groups by expressions, or by its
    /// SELECT list as DISTINCT does, neither cut nor windowed, and nesting no query; `None`
    /// otherwise. A HAVING's name of a SELECT alias is the aliased expression, as planning reads
    /// it.
    pub fn of(query: Written<'a>) -> Option<Self> {
        let Query {
            distinct,
            mut select,
            from,
            alias,
            where_,
            group_by: mut keys,
            sets,
            mut having,
            qualify,
            mut order_by,
            offset,
            limit,
        } = query;
        let Source::Named(source) = from.source else {
            return None;
        };
        let cut = limit.is_some() || offset.is_some();
        let ordinal = keys.iter().any(|key| matches!(key, Expr::Int(_)));
        if cut || ordinal || !sets.is_empty() || qualify.is_some() || !from.with.is_empty() {
            return None;
        }
        if distinct {
            let keyless = |item: &SelectItem<'_>| item.expr.is_star() || has_aggregate(&item.expr);
            if !keys.is_empty() || having.is_some() || select.iter().any(keyless) {
                return None;
            }
            keys = select.iter().map(|item| item.expr.clone()).collect();
        }
        if let Some(having) = &mut having {
            unalias(having, &select, &keys);
        }
        let mut filter = where_.map_or_else(Vec::new, conjuncts);
        let name = alias.unwrap_or(source);
        let exprs = (select.iter_mut().map(|item| &mut item.expr))
            .chain(&mut filter)
            .chain(&mut keys)
            .chain(&mut having)
            .chain(order_by.iter_mut().map(|item| &mut item.expr));
        for expr in exprs {
            if !unqualify(expr, name) {
                return None;
            }
        }
        (!keys.is_empty()).then_some(Self {
            source,
            filter,
            keys,
            having,
            select,
            order_by,
        })
    }
}

/// Which groups of a branch the fused query keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Keep {
    /// Those it has: INTERSECT, an inner join, EXISTS, IN.
    Present,
    /// Those it has not: EXCEPT, NOT EXISTS.
    Absent,
    /// Either: a LEFT join's right side, which has made its values NULL where it has none
    /// ([`null_where_absent`]).
    Either,
}

/// Whether a NULL key matches a NULL key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Nulls {
    /// As a set operation compares rows.
    Equal,
    /// As `=` has it, in a join, EXISTS or IN: a NULL key matches nothing.
    Unmatched,
}

/// Each fused part's SELECT list.
pub(super) type Selects<'a> = Vec<Vec<SelectItem<'a>>>;

/// `parts` fused, the first the one whose groups are read (a join's left side, the outer query),
/// each kept as its [`Keep`] says: one grouped query of their source, and each part's SELECT list
/// over its own rows. Its WHERE is what they share, what those kept where present ask of the keys,
/// and any of their own filters; its HAVING is the combination's, and its SELECT list and ORDER BY
/// the first part's. `None` where they do not fuse: their sources or keys differ, one has a
/// quantile and one a STDDEV or its like, a part kept where absent has a HAVING that may be NULL
/// or keeps every group, or a part kept either way has a HAVING.
pub(super) fn fuse<'a>(
    parts: Vec<(Branch<'a>, Keep)>,
    nulls: Nulls,
) -> Option<(Written<'a>, Selects<'a>)> {
    let (first, _) = parts.first()?;
    let (source, keys) = (first.source, first.keys.clone());
    let alike = |branch: &Branch<'a>| {
        let same_keys =
            branch.keys.len() == keys.len() && keys.iter().all(|key| branch.keys.contains(key));
        same_name(branch.source, source) && same_keys
    };
    let some = |has: fn(&Expr<'_>) -> bool| {
        (parts.iter()).any(|(part, _)| {
            let items = part.select.iter().map(|item| &item.expr);
            items.chain(&part.having).any(has)
        })
    };
    let apart = some(has_quantile) && some(has_spread);
    if apart || !parts.iter().all(|(branch, _)| alike(branch)) {
        return None;
    }
    let (where_, owns) = filters(&parts, &keys, nulls);
    let mut having = Vec::new();
    let mut selects = Vec::with_capacity(parts.len());
    let mut order_by = Vec::new();
    for (at, ((branch, keep), own)) in parts.into_iter().zip(owns).enumerate() {
        let filter = conjunction(own);
        let own_rows = |mut expr: Expr<'a>| {
            if let Some(filter) = &filter {
                filter_aggregates(&mut expr, filter);
            }
            expr
        };
        if keep == Keep::Either && branch.having.is_some() {
            return None;
        }
        let mut select = branch.select;
        for item in &mut select {
            item.expr = own_rows(std::mem::replace(&mut item.expr, Expr::Null));
        }
        if at == 0 {
            let order = branch.order_by.into_iter();
            order_by = order
                .map(|item| OrderItem {
                    expr: own_rows(item.expr),
                    ..item
                })
                .collect();
        }
        let present = filter.clone().map(present);
        let passes = conjunction(
            present
                .into_iter()
                .chain(branch.having.map(own_rows))
                .collect(),
        );
        match (keep, passes) {
            (Keep::Present, passes) => having.extend(passes),
            (Keep::Absent, Some(passes)) if never_null(&passes) => {
                having.push(Expr::Not(Box::new(passes)))
            }
            (Keep::Absent, _) => return None,
            (Keep::Either, _) => {}
        }
        selects.push(select);
    }
    let query = Query {
        select: selects[0].clone(),
        where_: conjunction(where_),
        group_by: keys,
        having: conjunction(having),
        order_by,
        ..Written::plain(Vec::new(), Source::Named(source))
    };
    Some((query, selects))
}

/// The WHERE of `parts` fused by `keys`, and the filter of each's own rows, which its aggregates
/// count alone: together, for each part, all that it asks of a row.
fn filters<'a>(
    parts: &[(Branch<'a>, Keep)],
    keys: &[Expr<'a>],
    nulls: Nulls,
) -> (Vec<Expr<'a>>, Vec<Vec<Expr<'a>>>) {
    let in_all = |conjunct: &Expr<'a>| parts.iter().all(|(part, _)| part.filter.contains(conjunct));
    // A part each group must have rows of keeps none of a group whose keys fail its filter.
    let mut where_: Vec<Expr<'a>> = Vec::new();
    for (part, keep) in parts {
        let of_group = |conjunct: &&Expr<'a>| {
            in_all(conjunct) || *keep == Keep::Present && of_keys(conjunct, keys)
        };
        for conjunct in part.filter.iter().filter(of_group) {
            if !where_.contains(conjunct) {
                where_.push(conjunct.clone());
            }
        }
    }
    let mut owns: Vec<Vec<_>> = (parts.iter())
        .map(|(part, _)| {
            (part.filter.iter())
                .filter(|c| !where_.contains(c))
                .cloned()
                .collect()
        })
        .collect();
    let not_null: Vec<_> = match nulls {
        Nulls::Equal => Vec::new(),
        Nulls::Unmatched => (keys.iter())
            .map(|key| Expr::not_null(key.clone()))
            .collect(),
    };
    // A NULL key matches nothing: no group of one holds a row of a part that must match it,
    // and none of another part's rows is counted as matching it.
    let all_present = parts.iter().all(|(_, keep)| *keep == Keep::Present);
    if !all_present {
        owns[1..]
            .iter_mut()
            .for_each(|own| own.extend(not_null.iter().cloned()));
    }
    // A part of no filter of its own reads every row the others' share.
    if owns.iter().all(|own| !own.is_empty()) {
        let each = owns.iter().filter_map(|own| conjunction(own.clone()));
        where_.extend(each.reduce(|left, right| Expr::Or(Box::new(left), Box::new(right))));
    }
    if all_present {
        where_.extend(not_null);
    }
    (where_, owns)
}

/// `predicate`'s conjuncts, its ANDs flattened.
pub(super) fn conjuncts(predicate: Expr<'_>) -> Vec<Expr<'_>> {
    match predicate {
        Expr::And(left, right) => [conjuncts(*left), conjuncts(*right)].concat(),
        predicate => vec![predicate],
    }
}

/// The AND of `predicates`' conjuncts, left-deep as the parser builds it; `None` of none.
pub(super) fn conjunction(predicates: Vec<Expr<'_>>) -> Option<Expr<'_>> {
    (predicates.into_iter().flat_map(conjuncts))
        .reduce(|left, right| Expr::And(Box::new(left), Box::new(right)))
}

/// `COUNT(CASE WHEN filter THEN 1 END) > 0`: whether a group holds a row `filter` keeps.
fn present(filter: Expr<'_>) -> Expr<'_> {
    let count = Expr::aggregate(
        AggFn::Count,
        Expr::Case {
            branches: vec![(filter, Expr::Int(1))],
            otherwise: None,
        },
    );
    Expr::compare(CmpOp::Gt, count, Expr::Int(0))
}

/// Each aggregate of `expr` of the rows `filter` keeps: its argument NULL elsewhere, which no
/// aggregate counts. A CASE of one branch and no ELSE takes `filter` into its condition.
fn filter_aggregates<'a>(expr: &mut Expr<'a>, filter: &Expr<'a>) {
    visit_mut(expr, &mut |expr| {
        let Expr::Agg { arg, .. } = expr else {
            return true;
        };
        let (when, value) = match std::mem::replace(&mut **arg, Expr::Null) {
            Expr::Star => (filter.clone(), Expr::Int(1)),
            Expr::Case {
                mut branches,
                otherwise: None,
            } if branches.len() == 1 => {
                let (own, value) = branches.remove(0);
                (Expr::And(Box::new(filter.clone()), Box::new(own)), value)
            }
            value => (filter.clone(), value),
        };
        **arg = Expr::Case {
            branches: vec![(when, value)],
            otherwise: None,
        };
        false
    });
}

/// `expr`, a value of a group of a LEFT join's right side, as NULL where the group has no row of
/// that side, as the join gives it; false where it may not be. An aggregate of no row is NULL,
/// COUNT(*) once it is SUM(1), but no other count; so is what is computed of one, but for a
/// COALESCE, a CASE or a comparison; and a key is not.
pub(super) fn null_where_absent(expr: &mut Expr<'_>) -> bool {
    match expr {
        Expr::Agg {
            func: func @ AggFn::Count,
            distinct: false,
            arg,
        } if **arg == Expr::Star => {
            (*func, **arg) = (AggFn::Sum, Expr::Int(1));
            true
        }
        Expr::Agg { func, .. } => !matches!(func, AggFn::Count | AggFn::ApproxDistinct),
        Expr::Binary { left, right, .. } => null_where_absent(left) | null_where_absent(right),
        Expr::Cast { expr, .. } => null_where_absent(expr),
        Expr::Call {
            function: Some(Function::Round | Function::NullIf),
            args,
            ..
        } => args.first_mut().is_some_and(null_where_absent),
        _ => false,
    }
}

/// Whether `predicate` over a group's values is never NULL: it reads counts and constants only.
fn never_null(predicate: &Expr<'_>) -> bool {
    match predicate {
        Expr::Agg { func, .. } => matches!(func, AggFn::Count | AggFn::ApproxDistinct),
        Expr::Int(_) | Expr::Number(_) | Expr::Str(_) => true,
        Expr::Compare { left, right, .. } | Expr::And(left, right) | Expr::Or(left, right) => {
            never_null(left) && never_null(right)
        }
        Expr::Not(predicate) => never_null(predicate),
        _ => false,
    }
}

/// Whether `expr` reads nothing of a row but what `keys` are of it.
pub(super) fn of_keys<'a>(expr: &Expr<'a>, keys: &[Expr<'a>]) -> bool {
    let column = matches!(expr, Expr::Name(_));
    keys.contains(expr) || !column && children(expr).into_iter().all(|part| of_keys(part, keys))
}

/// Whether `name` is one of the group `keys`: a HAVING reads that key before an alias.
pub(super) fn names_key(keys: &[Expr<'_>], name: Ident<'_>) -> bool {
    keys.iter().any(|key| match key {
        Expr::Name(Name::Bare(column)) | Expr::Name(Name::Column { column, .. }) => {
            same_name(*column, name)
        }
        _ => false,
    })
}

/// A HAVING's names of `select`'s aliases, as the expressions they alias, but for a key's. An
/// aggregate reads the rows, whose columns no alias names.
pub(super) fn unalias<'a>(expr: &mut Expr<'a>, select: &[SelectItem<'a>], keys: &[Expr<'a>]) {
    visit_mut(expr, &mut |expr| {
        let Expr::Name(Name::Bare(name)) = *expr else {
            return !matches!(expr, Expr::Agg { .. });
        };
        let aliases =
            |item: &&SelectItem<'a>| item.alias.is_some_and(|alias| same_name(alias, name));
        if let Some(item) = select
            .iter()
            .find(aliases)
            .filter(|_| !names_key(keys, name))
        {
            *expr = item.expr.clone();
        }
        false
    });
}

/// `expr`'s names qualified by `name` unqualified; false where it names another or nests a window or
/// a query, but for a set that a join implies, which reads no row of the query around it.
fn unqualify<'a>(expr: &mut Expr<'a>, name: Ident<'a>) -> bool {
    let mut plain = true;
    visit_mut(expr, &mut |expr| match *expr {
        Expr::Name(Name::Column { table, column }) if same_name(table, name) => {
            *expr = Expr::Name(Name::Bare(column));
            false
        }
        Expr::InQuery { ref query, .. } if query.most.is_some() => true,
        Expr::Name(Name::Column { .. })
        | Expr::Subquery(_)
        | Expr::InQuery { .. }
        | Expr::Exists { .. }
        | Expr::Window(_) => {
            plain = false;
            false
        }
        _ => true,
    });
    plain
}
