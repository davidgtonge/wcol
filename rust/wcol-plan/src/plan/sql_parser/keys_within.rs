//! A value's correlated subquery beside the query that reads it, as one join of both's tables. Of
//! `FROM big b, small s WHERE b.k = s.k AND s.x = 1 AND b.v < (SELECT AVG(v) FROM big WHERE k = s.k)`
//! the average is asked of no key but those that `s.x = 1` keeps, and the join of the two implies
//! that ([`super::implied`]), as it would of any tables.

use super::fuse::{conjunction, conjuncts};
use super::lower::same_name;
use super::nest_join::{named, tables_of};
use super::unnest::reads;
use super::walk::visit_mut;
use super::{Expr, Ident, Join, JoinKind, Joined, Names, Source, Stem, Written};
use wcol_predicate::CmpOp;

/// The tables of `inner`, a subquery in the WHERE of `outer`, joined to those of `outer`, on what
/// both ask in their WHEREs: every row of `inner`'s that a row of `outer`'s reads is in it. The
/// outer tables come last, each under a name of its own, as both may read one table. So does the
/// table of a set that `outer` tests a key for: `inner`'s equal key is in it too. `None` where a
/// name in `inner` may be of its own WITH.
pub(super) fn joined<'a>(
    inner: &Written<'a>,
    outer: &Written<'a>,
    names: &'a Names,
) -> Option<Written<'a>> {
    if !inner.from.with.is_empty() {
        return None;
    }
    let own = tables_of(&inner.from.source, inner.alias);
    let mut source = read(&inner.from.source, inner.alias);
    let mut asked = Vec::new();
    let mut renamed = Vec::new();
    for (table, name) in inner_joined(&outer.from.source, outer.alias, &mut asked) {
        let new = names.fresh(Stem::Outer);
        renamed.push((name, new));
        source = beside(source, read(&Source::Named(table), Some(new)));
    }
    let mut tests = inner.where_.clone().map_or_else(Vec::new, conjuncts);
    for test in &mut tests {
        rename(test, &own, &renamed, inner.name());
    }
    let inner_tests = tests.len();
    // A column that names no table is the only one's.
    let single = outer.name().and(renamed.first()).map(|(_, new)| *new);
    asked.extend(outer.where_.clone().map_or_else(Vec::new, conjuncts));
    for mut test in asked {
        rename(&mut test, &[], &renamed, single);
        let Some((key, set, table)) = set_of(&test) else {
            tests.push(test);
            continue;
        };
        let equal = tests[..inner_tests].iter().find_map(|on| equal_to(on, key));
        let Some(equal) = equal.cloned() else {
            continue;
        };
        let new = names.fresh(Stem::Outer);
        let renamed: Vec<_> = set.name().map(|name| (name, new)).into_iter().collect();
        let mut of_set = set.where_.clone().map_or_else(Vec::new, conjuncts);
        let mut value = set.select[0].expr.clone();
        for expr in of_set.iter_mut().chain([&mut value]) {
            rename(expr, &[], &renamed, Some(new));
        }
        tests.append(&mut of_set);
        tests.push(Expr::Compare {
            op: CmpOp::Eq,
            left: Box::new(equal),
            right: Box::new(value),
        });
        source = beside(source, read(&Source::Named(table), Some(new)));
    }
    Some(Written {
        where_: conjunction(tests),
        ..Written::plain(Vec::new(), source.source)
    })
}

/// Whether an EXISTS of `inner` finds its keys by themselves, in a graph a set may spare rows of:
/// all it asks of `outer` is that columns are equal, and the two read no table in common, as one
/// read of it then finds both's rows.
pub(super) fn finds_keys_apart(inner: &Written<'_>, outer: &Written<'_>) -> bool {
    let [read, read_by_outer] =
        [inner, outer].map(|query| inner_joined(&query.from.source, None, &mut Vec::new()));
    let shared = |(table, _): &(Ident<'_>, _)| {
        (read_by_outer.iter()).any(|(other, _)| same_name(*table, *other))
    };
    if read.iter().any(shared) {
        return false;
    }
    let own = tables_of(&inner.from.source, inner.alias);
    let of_outer =
        |expr: &Expr<'_>| matches!(expr, Expr::Qualified { table, .. } if !named(*table, &own));
    let tests = inner.where_.clone().map_or_else(Vec::new, conjuncts);
    tests.iter().all(|test| {
        !reads(test, &of_outer)
            || matches!(test, Expr::Compare { op: CmpOp::Eq, left, right } if of_outer(left) != of_outer(right))
    })
}

fn read<'a>(source: &Source<'a>, alias: Option<Ident<'a>>) -> Joined<'a> {
    Joined {
        source: source.clone(),
        alias,
    }
}

fn beside<'a>(left: Joined<'a>, right: Joined<'a>) -> Joined<'a> {
    let join = Join {
        kind: JoinKind::Inner,
        left,
        right,
        on: None,
        using: Vec::new(),
        swapped: false,
        looked_up: false,
    };
    read(&Source::Join(Box::new(join)), None)
}

/// The tables that `source` INNER JOINs, or the one it is, and what each is called; its ONs onto
/// `asked`. What is neither, as an outer join, is passed over.
fn inner_joined<'a>(
    source: &Source<'a>,
    alias: Option<Ident<'a>>,
    asked: &mut Vec<Expr<'a>>,
) -> Vec<(Ident<'a>, Ident<'a>)> {
    match source {
        Source::Named(table) => vec![(*table, alias.unwrap_or(*table))],
        Source::Join(join) if join.kind == JoinKind::Inner => {
            asked.extend(join.on.clone().map_or_else(Vec::new, conjuncts));
            let mut tables = inner_joined(&join.left.source, join.left.alias, asked);
            tables.extend(inner_joined(&join.right.source, join.right.alias, asked));
            tables
        }
        _ => Vec::new(),
    }
}

/// Names each column in `expr` that is of a table of `renamed`, and not of `own`, by the table's
/// new name, and one named alone as of `single`.
fn rename<'a>(
    expr: &mut Expr<'a>,
    own: &[Ident<'a>],
    renamed: &[(Ident<'a>, Ident<'a>)],
    single: Option<Ident<'a>>,
) {
    visit_mut(expr, &mut |expr| {
        match expr {
            Expr::Ident(column) => {
                if let Some(table) = single {
                    *expr = Expr::Qualified {
                        table,
                        column: *column,
                    };
                }
            }
            Expr::Qualified { table, .. } if !named(*table, own) => {
                if let Some((_, new)) = renamed.iter().find(|(old, _)| named(*old, &[*table])) {
                    *table = *new;
                }
            }
            _ => {}
        }
        true
    });
}

/// `test` as a key's in a set of one table's rows: the key, the set's query and its table.
fn set_of<'e, 'a>(test: &'e Expr<'a>) -> Option<(&'e Expr<'a>, &'e Written<'a>, Ident<'a>)> {
    let Expr::InQuery {
        left,
        query,
        negated: false,
    } = test
    else {
        return None;
    };
    let set = &*query.query;
    let ([_], Source::Named(table)) = (&set.select[..], &set.from.source) else {
        return None;
    };
    let every_row = set.group_by.is_empty()
        && set.having.is_none()
        && set.limit.is_none()
        && set.offset.is_none();
    (every_row && set.from.with.is_empty()).then_some((&**left, set, *table))
}

/// The side of `on` that it equates `key` with.
fn equal_to<'e, 'a>(on: &'e Expr<'a>, key: &Expr<'a>) -> Option<&'e Expr<'a>> {
    match on {
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } if **left == *key => Some(right),
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } if **right == *key => Some(left),
        _ => None,
    }
}
