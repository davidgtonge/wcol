//! The parsed query in the forms the planner runs, before it plans: one pass over its
//! syntax, which knows nothing of the table's columns. Each rewrite gives what the query asked,
//! NULLs included, in a form the planner already runs: no rewrite adds work per row.

use super::fold::{cast, condition, is_number, joined, operand};
use super::fuse::names_key;
use super::walk::visit_mut;
use super::{
    AggFn, Answer, BinOp, Expr, Ident, JoinKind, JoinReads, OrderItem, PlanError, Query, Reads,
    SelectItem, Subquery, Window,
};
use wcol_predicate::CmpOp;

/// What a query reads, as its names name it.
pub(super) enum Read<'s, 'a> {
    /// Table `table`, named `name`: its alias, else itself.
    Table { table: Ident<'a>, name: Ident<'a> },
    /// A nested query merged into its reader ([`super::inline`]), named `name` if it has one.
    Nested {
        name: Option<Ident<'a>>,
        nested: &'s Nested<'a>,
    },
    /// The two reads a JOIN reads, each under its name, which rows it keeps, and its ON.
    Join {
        sides: &'s [(Ident<'a>, Read<'s, 'a>); 2],
        kind: JoinKind,
        on: Option<&'s Expr<'a>>,
    },
}

/// A query another reads, lowered, its own reads merged into it: its rows are its table's
/// that pass its filter, each its SELECT list.
pub(super) struct Nested<'a> {
    pub query: Query<'a>,
    /// Its SELECT list as written, which names its result columns ([`lower`]).
    pub written: Vec<SelectItem<'a>>,
    /// The name each SELECT item answers to, if any.
    pub names: Vec<Option<Ident<'a>>>,
    /// Where its SELECT list has a `*`, by which any column of its table is one of its own.
    pub star: Option<usize>,
}

impl Nested<'_> {
    /// The SELECT item its column `name` is, if one is named so: the first of several, as
    /// DuckDB takes it, which names the later ones apart.
    fn column(&self, name: Ident<'_>) -> Option<usize> {
        (self.names.iter()).position(|own| own.is_some_and(|own| same_name(own, name)))
    }
}

/// Where a clause's names may name the query's SELECT aliases, its items lowered.
#[derive(Clone, Copy)]
enum Aliases<'s, 'a> {
    /// Nowhere: SELECT and WHERE.
    None,
    /// For a name no column has: GROUP BY, and a name in an ORDER BY key.
    Last(&'s [SelectItem<'a>]),
    /// Before any column but these group keys: HAVING, and a name that is an ORDER BY key, for
    /// which there are none.
    First(&'s [SelectItem<'a>], &'s [Expr<'a>]),
}

/// How one clause's names resolve, and what its subqueries answered.
#[derive(Clone, Copy)]
struct Names<'s, 'a> {
    read: &'s Read<'s, 'a>,
    aliases: Aliases<'s, 'a>,
    answers: &'a [Answer],
}

impl<'a> Names<'_, 'a> {
    /// The literals `subquery` answered, by row; `None` before it runs.
    fn answer(self, subquery: &Subquery<'a>) -> Option<Vec<Expr<'a>>> {
        match self.answers.get(subquery.id)? {
            Answer::Values(values) => Some(values.iter().map(|value| value.expr()).collect()),
            Answer::Table(_) | Answer::Merged => None,
        }
    }

    /// What `qualifier.name`, or `name`, is: a column ([`Self::column`]), or the expression an
    /// alias names, before or after one.
    fn resolve(self, qualifier: Option<Ident<'a>>, name: Ident<'a>) -> Result<Expr<'a>, PlanError> {
        let alias = match self.aliases {
            Aliases::None => None,
            Aliases::First(items, _) | Aliases::Last(items) => (items.iter())
                .find(|item| item.alias.is_some_and(|own| same_name(own, name)))
                .filter(|_| qualifier.is_none())
                .map(|item| item.expr.clone()),
        };
        let column = |alias| self.column(qualifier, name, alias);
        // A key is the column alone where GROUP BY qualifies it or gives its ordinal. In a join it
        // may be qualified, where this name is not.
        let is_key = |keys: &[Expr<'a>]| {
            let mut forms = [alias.clone(), None].into_iter().map(column);
            let named = |form: &Expr<'a>| *form == Expr::Ident(name) && names_key(keys, name);
            forms.any(|form| form.is_ok_and(|form| keys.contains(&form) || named(&form)))
        };
        match (self.aliases, &alias) {
            (Aliases::First(_, keys), Some(alias)) if !is_key(keys) => Ok(alias.clone()),
            _ => column(alias),
        }
    }

    /// The column `qualifier.name`, or `name`: a table's own, else the expression a nested query
    /// selects under that name, or a column of its table that its `*` passes on; `alias` where
    /// there is none. Which of a table's column and another it is, only the table says
    /// ([`Expr::ColumnOr`]).
    fn column(
        self,
        qualifier: Option<Ident<'a>>,
        name: Ident<'a>,
        alias: Option<Expr<'a>>,
    ) -> Result<Expr<'a>, PlanError> {
        let column_or = |otherwise| column_or(Expr::Ident(name), otherwise);
        let (own, nested) = match self.read {
            Read::Table { name, .. } => (Some(*name), None),
            Read::Nested { name, nested } => (*name, Some(nested)),
            Read::Join { sides, .. } => return self.joined(sides, qualifier, name, alias),
        };
        if qualifier.is_some_and(|qualifier| !own.is_some_and(|own| same_name(own, qualifier))) {
            return Err(PlanError::UnknownTable);
        }
        let Some(nested) = nested else {
            return Ok(column_or(alias));
        };
        let selected = |at: usize| nested.query.select[at].expr.clone();
        match (nested.column(name), nested.star) {
            (Some(at), Some(star)) if star < at => Ok(column_or(Some(selected(at)))),
            (Some(at), _) => Ok(selected(at)),
            (None, Some(_)) => Ok(column_or(alias)),
            (None, None) => alias.ok_or(PlanError::UnknownColumn),
        }
    }

    /// [`Self::column`] in a join of `sides`: a side's column, qualified with its side's
    /// name ([`qualified`]). Which of two tables an unqualified name is of, only the planner,
    /// which knows their columns, says.
    fn joined(
        self,
        sides: &[(Ident<'a>, Read<'_, 'a>); 2],
        qualifier: Option<Ident<'a>>,
        name: Ident<'a>,
        alias: Option<Expr<'a>>,
    ) -> Result<Expr<'a>, PlanError> {
        let of_side = |at: usize| {
            let (own, read) = &sides[at];
            let names = Names { read, ..self };
            Ok(qualified(names.column(None, name, None)?, *own))
        };
        if let Some(qualifier) = qualifier {
            let at = (sides.iter()).position(|(own, _)| same_name(*own, qualifier));
            return of_side(at.ok_or(PlanError::UnknownTable)?);
        }
        let selects = |nested: &Nested<'a>| nested.column(name).is_some();
        let which = |has: &dyn Fn(&Read<'_, 'a>) -> bool| -> Vec<usize> {
            (0..2).filter(|&at| has(&sides[at].1)).collect()
        };
        let sure = which(&|read| matches!(read, Read::Nested { nested, .. } if selects(nested)));
        let may = which(&|read| match read {
            Read::Table { .. } => true,
            Read::Nested { nested, .. } => selects(nested) || nested.star.is_some(),
            Read::Join { .. } => false,
        });
        match (&sure[..], &may[..]) {
            ([at], _) => of_side(*at),
            ([], [at]) => Ok(column_or(of_side(*at)?, alias)),
            ([], []) => alias.ok_or(PlanError::UnknownColumn),
            ([], _) => Ok(column_or(Expr::Ident(name), alias)),
            _ => alias.ok_or(PlanError::AmbiguousColumn),
        }
    }
}

/// `column`, or `otherwise`, if any, where the table has no such column.
fn column_or<'a>(column: Expr<'a>, otherwise: Option<Expr<'a>>) -> Expr<'a> {
    match otherwise {
        None => column,
        Some(otherwise) => Expr::ColumnOr {
            column: Box::new(column),
            otherwise: Box::new(otherwise),
        },
    }
}

/// `expr`, a side's, each column it names qualified with the side's `name`.
pub(super) fn qualified<'a>(mut expr: Expr<'a>, name: Ident<'a>) -> Expr<'a> {
    visit_mut(&mut expr, &mut |expr| match *expr {
        Expr::Ident(column) => {
            *expr = Expr::Qualified {
                table: name,
                column,
            };
            false
        }
        _ => true,
    });
    expr
}

/// Whether two names are one: SQL names in either case of ASCII letters.
pub(super) fn same_name(a: Ident<'_>, b: Ident<'_>) -> bool {
    a.0.eq_ignore_ascii_case(b.0)
}

/// `query`, which reads `read`, rewritten as a query of one table, with its SELECT list as
/// written, which names its result columns:
/// - a name is what it names in `read` ([`Names::resolve`]): over a nested query, the
///   expression that query selects, whose filter joins the query's and whose table it reads,
///   and whose `*` it selects for its own; and an alias or an ordinal is the SELECT item's
///   expression, so that a number left in GROUP BY or ORDER BY is a constant;
/// - `COUNT` of a constant that is not NULL is `COUNT(*)`;
/// - `x BETWEEN a AND b` is `x >= a AND x <= b`, and `NOT BETWEEN` its negation;
/// - `NOT p` is pushed into `p` ([`negate`]);
/// - `SELECT DISTINCT` groups by each item of the SELECT list ([`distinct_keys`]).
pub(super) fn lower<'a, From>(
    query: &Query<'a, From>,
    read: &Read<'_, 'a>,
    answers: &'a [Answer],
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    let names = |aliases| Names {
        read,
        aliases,
        answers,
    };
    if query.qualify.is_some() {
        return Err(PlanError::Unsupported("QUALIFY outside a query job"));
    }
    let mut select = Vec::with_capacity(query.select.len());
    let mut written = Vec::with_capacity(query.select.len());
    for item in &query.select {
        if item.expr.is_star() && matches!(read, Read::Join { .. }) {
            return Err(PlanError::Unsupported("SELECT * of a JOIN"));
        }
        if let Read::Nested { nested, .. } = read {
            if let Some(items) = item.expr.star_of(&nested.query.select) {
                select.extend(items.iter().map(|item| SelectItem {
                    expr: item.expr.clone(),
                    alias: None,
                }));
                written.extend(nested.written.iter().take(items.len()).cloned());
                continue;
            }
        }
        select.push(SelectItem {
            expr: lower_expr(&item.expr, names(Aliases::None))?,
            alias: item.alias,
        });
        written.push(written_item(item, read));
    }
    let lowered = |expr: &Expr<'a>, aliases| lower_expr(expr, names(aliases));
    let truth = |expr: &Expr<'a>, aliases| lowered(expr, aliases).map(condition);
    let key = |expr: &Expr<'a>, aliases| match expr {
        Expr::Int(ordinal) => select_ordinal(*ordinal, &select),
        expr => lowered(expr, aliases),
    };
    let group_by = match query.distinct {
        true => distinct_keys(query, &select)?,
        false => (query.group_by.iter())
            .map(|expr| key(expr, Aliases::Last(&select)))
            .collect::<Result<_, _>>()?,
    };
    let order_by = query.order_by.iter().map(|item| {
        let aliases = match item.expr {
            Expr::Ident(_) => Aliases::First(&select, &[]),
            _ => Aliases::Last(&select),
        };
        Ok(OrderItem {
            expr: key(&item.expr, aliases)?,
            desc: item.desc,
            nulls_first: item.nulls_first,
        })
    });
    let order_by = order_by.collect::<Result<_, PlanError>>()?;
    let having = (query.having.as_ref())
        .map(|expr| truth(expr, Aliases::First(&select, &group_by)))
        .transpose()?;
    let where_ = (query.where_.as_ref())
        .map(|expr| truth(expr, Aliases::None))
        .transpose()?;
    let and = |inner: Option<Expr<'a>>, outer: Option<Expr<'a>>| match (inner, outer) {
        (Some(inner), Some(outer)) => Some(Expr::And(Box::new(inner), Box::new(outer))),
        (inner, outer) => inner.or(outer),
    };
    let (from, alias, where_) = match read {
        Read::Table { table, .. } => (Reads::Table(*table), query.alias, where_),
        Read::Nested { nested, .. } => {
            let inner = &nested.query;
            (
                inner.from.clone(),
                inner.alias,
                and(inner.where_.clone(), where_),
            )
        }
        // A merged side's filter is its own, and its table the join's: the left side's joins
        // the WHERE, the right side's the ON, which a join that keeps unmatched rows applies
        // before it pairs them.
        Read::Join { sides, kind, on } => {
            let on = on.map(|on| truth(on, Aliases::None)).transpose()?;
            let mut filters = [where_, on];
            let mut tables = [(Ident(""), Ident("")); 2];
            for (at, ((name, read), table)) in sides.iter().zip(&mut tables).enumerate() {
                let side = match read {
                    Read::Table { table, .. } => Some(*table),
                    Read::Nested { nested, .. } => {
                        let filter = nested.query.where_.clone();
                        let filter = filter.map(|filter| qualified(filter, *name));
                        filters[at] = and(filter, filters[at].take());
                        nested.query.from.table()
                    }
                    Read::Join { .. } => None,
                };
                let side = side.ok_or(PlanError::Unsupported("a JOIN of a JOIN"))?;
                *table = (side, *name);
            }
            let [where_, on] = filters;
            let join = JoinReads {
                kind: *kind,
                sides: tables,
                on,
            };
            (Reads::Join(Box::new(join)), None, where_)
        }
    };
    let query = Query {
        distinct: false,
        select,
        from,
        alias,
        where_,
        group_by,
        sets: Vec::new(),
        having,
        qualify: None,
        order_by,
        offset: query.offset,
        limit: query.limit,
    };
    Ok((query, written))
}

/// `item` as written, which names its result column: a nested query's column is named as
/// that query names it, unless aliased.
fn written_item<'a>(item: &SelectItem<'a>, read: &Read<'_, 'a>) -> SelectItem<'a> {
    if let (Read::Join { sides, .. }, None, Expr::Qualified { table, .. }) =
        (read, item.alias, &item.expr)
    {
        if let Some((_, read)) = sides.iter().find(|(own, _)| same_name(*own, *table)) {
            return written_item(item, read);
        }
    }
    if let (Read::Nested { nested, .. }, None) = (read, item.alias) {
        if let Expr::Ident(name) | Expr::Qualified { column: name, .. } = item.expr {
            if let Some(at) = nested.column(name) {
                return nested.written[at].clone();
            }
        }
    }
    item.clone()
}

/// The expression of the SELECT item `ordinal` names, from 1 on. From a `*` on, only the table
/// says which that is, and it is refused.
fn select_ordinal<'a>(ordinal: i64, select: &[SelectItem<'a>]) -> Result<Expr<'a>, PlanError> {
    let upto = usize::try_from(ordinal).ok().and_then(|n| select.get(..n));
    let Some(items @ [.., item]) = upto else {
        return Err(PlanError::Unsupported(
            "ordinal out of range of the SELECT list",
        ));
    };
    if items.iter().any(|item| item.expr.is_star()) {
        return Err(PlanError::Unsupported("an ordinal from a * on"));
    }
    Ok(item.expr.clone())
}

/// The GROUP BY of a `SELECT DISTINCT`: each item of its SELECT list, `select` lowered, so
/// that a group is a distinct row, with ORDER BY and LIMIT as written. DISTINCT of
/// aggregates, of `*`, or with GROUP BY or HAVING of its own is not a grouping by the list, and
/// is refused.
fn distinct_keys<'a, From>(
    query: &Query<'a, From>,
    select: &[SelectItem<'a>],
) -> Result<Vec<Expr<'a>>, PlanError> {
    let refused = |what| Err(PlanError::Unsupported(what));
    if !query.group_by.is_empty() || query.having.is_some() {
        return refused("SELECT DISTINCT with GROUP BY or HAVING");
    }
    for item in select {
        match item.expr {
            Expr::Agg { .. } => return refused("SELECT DISTINCT of an aggregate"),
            Expr::Star | Expr::StarBut(_) => return refused("SELECT DISTINCT *"),
            _ => {}
        }
    }
    Ok(select.iter().map(|item| item.expr.clone()).collect())
}

/// `expr` rewritten, its names resolved as `names` resolves them. The parser builds AND, OR and
/// arithmetic left-deep, a link for each node it reads: their left sides are walked in a loop,
/// so a long chain takes the stack of its deepest term rather than a frame a link.
fn lower_expr<'a>(expr: &Expr<'a>, names: Names<'_, 'a>) -> Result<Expr<'a>, PlanError> {
    let lower = |right: &Expr<'a>| lower_expr(right, names).map(Box::new);
    let mut links = Vec::new();
    let mut first = expr;
    while let Some((link, left)) = link(first) {
        links.push(link);
        first = left;
    }
    let truth = |side: Box<Expr<'a>>| Box::new(condition(*side));
    let first = lower_term(first, names)?;
    links.into_iter().rev().try_fold(first, |left, link| {
        let left = Box::new(left);
        Ok(match link {
            Link::And(right) => Expr::And(truth(left), truth(lower(right)?)),
            Link::Or(right) => Expr::Or(truth(left), truth(lower(right)?)),
            Link::Binary(op, right) => {
                let right = lower(right)?;
                let text = (op == BinOp::Concat).then(|| joined(&left, &right));
                (text.flatten()).unwrap_or(Expr::Binary { op, left, right })
            }
        })
    })
}

/// A link of a left-deep chain: its operation, with its right side.
enum Link<'e, 'a> {
    And(&'e Expr<'a>),
    Or(&'e Expr<'a>),
    Binary(BinOp, &'e Expr<'a>),
}

/// `expr` as a link of a chain, with the left side it continues to; `None` for a term.
fn link<'e, 'a>(expr: &'e Expr<'a>) -> Option<(Link<'e, 'a>, &'e Expr<'a>)> {
    match expr {
        Expr::And(left, right) => Some((Link::And(right), left)),
        Expr::Or(left, right) => Some((Link::Or(right), left)),
        Expr::Binary { op, left, right } => Some((Link::Binary(*op, right), left)),
        _ => None,
    }
}

/// The one value of a subquery used as a value, `None` of no row: more are the query's mistake.
pub fn one_value<T>(values: &[T]) -> Result<Option<&T>, PlanError> {
    match values {
        [] => Ok(None),
        [value] => Ok(Some(value)),
        _ => Err(PlanError::Invalid(
            "a subquery used as a value has more than one row",
        )),
    }
}

/// [`lower_expr`] of what is not a link of a chain.
fn lower_term<'a>(expr: &Expr<'a>, names: Names<'_, 'a>) -> Result<Expr<'a>, PlanError> {
    let lower = |expr: &Expr<'a>| lower_expr(expr, names);
    let boxed = |expr: &Expr<'a>| lower(expr).map(Box::new);
    let all = |exprs: &[Expr<'a>]| exprs.iter().map(lower).collect::<Result<Vec<_>, _>>();
    Ok(match expr {
        Expr::Ident(name) => names.resolve(None, *name)?,
        Expr::Qualified { table, column } => names.resolve(Some(*table), *column)?,
        Expr::Star
        | Expr::StarBut(_)
        | Expr::Int(_)
        | Expr::Number(_)
        | Expr::Str(_)
        | Expr::Null
        | Expr::ColumnOr { .. } => expr.clone(),
        Expr::StarOf(_) => return Err(PlanError::Unsupported("a t.* but as a SELECT item")),
        // A subquery not yet answered stays, for the planner to refuse.
        Expr::Subquery(subquery) => match names.answer(subquery) {
            None => expr.clone(),
            Some(values) => one_value(&values)?.cloned().unwrap_or(Expr::Null),
        },
        Expr::InQuery {
            left,
            query,
            negated,
        } => match names.answer(query) {
            None => expr.clone(),
            Some(values) => Expr::In {
                left: boxed(left)?,
                values,
                negated: *negated,
            },
        },
        Expr::Exists { .. } => {
            return Err(PlanError::Unsupported("an EXISTS WCOL does not rewrite"))
        }
        Expr::Agg {
            func: AggFn::Count,
            distinct: false,
            arg,
        } if matches!(**arg, Expr::Int(_) | Expr::Number(_) | Expr::Str(_)) => Expr::Agg {
            func: AggFn::Count,
            distinct: false,
            arg: Box::new(Expr::Star),
        },
        Expr::Agg {
            func,
            distinct,
            arg,
        } => {
            // It reads the rows, not what the SELECT list makes of them.
            let rows = Names {
                aliases: Aliases::None,
                ..names
            };
            Expr::Agg {
                func: *func,
                distinct: *distinct,
                arg: Box::new(lower_expr(arg, rows)?),
            }
        }
        Expr::And(..) | Expr::Or(..) | Expr::Binary { .. } => lower(expr)?,
        Expr::NotDistinct { left, right } => Expr::NotDistinct {
            left: boxed(left)?,
            right: boxed(right)?,
        },
        Expr::Compare { op, left, right } => Expr::Compare {
            op: *op,
            left: Box::new(operand(lower(left)?)),
            right: Box::new(operand(lower(right)?)),
        },
        Expr::Like {
            left,
            pattern,
            negated,
        } => Expr::Like {
            left: boxed(left)?,
            pattern: boxed(pattern)?,
            negated: *negated,
        },
        Expr::IsNull { left, negated } => Expr::IsNull {
            left: boxed(left)?,
            negated: *negated,
        },
        Expr::Between {
            left,
            low,
            high,
            negated,
        } => between(lower(left)?, lower(low)?, lower(high)?, *negated),
        Expr::Not(negated) => negate(lower(negated)?),
        Expr::Call { name, args } => Expr::Call {
            name: *name,
            args: all(args)?,
        },
        Expr::In {
            left,
            values,
            negated,
        } => Expr::In {
            left: boxed(left)?,
            values: all(values)?,
            negated: *negated,
        },
        Expr::Case {
            branches,
            otherwise,
        } => Expr::Case {
            branches: (branches.iter())
                .map(|(when, then)| Ok((condition(lower(when)?), lower(then)?)))
                .collect::<Result<_, PlanError>>()?,
            otherwise: otherwise.as_deref().map(boxed).transpose()?,
        },
        Expr::Window(window) => Expr::Window(Box::new(Window {
            function: lower(&window.function)?,
            partition: all(&window.partition)?,
            order: (window.order.iter())
                .map(|item| {
                    Ok(OrderItem {
                        expr: lower(&item.expr)?,
                        desc: item.desc,
                        nulls_first: item.nulls_first,
                    })
                })
                .collect::<Result<_, PlanError>>()?,
            frame: window.frame,
            at_most: window.at_most,
            // What a column of that name is, if what the query reads may have one.
            alias: match window.alias {
                Some(Expr::Ident(name)) => names.column(None, name, None).ok(),
                _ => None,
            },
        })),
        Expr::Cast { expr, to } => cast(lower(expr)?, *to),
    })
}

/// `left BETWEEN low AND high`, its two bounds, negated by [`negate`] for `NOT BETWEEN`.
fn between<'a>(left: Expr<'a>, low: Expr<'a>, high: Expr<'a>, negated: bool) -> Expr<'a> {
    let bound = |op, right| Expr::Compare {
        op,
        left: Box::new(left.clone()),
        right: Box::new(right),
    };
    let between = Expr::And(
        Box::new(bound(CmpOp::GtEq, low)),
        Box::new(bound(CmpOp::LtEq, high)),
    );
    match negated {
        true => negate(between),
        false => between,
    }
}

/// `NOT predicate`, pushed into it as far as SQL's three-valued logic lets it go: a comparison
/// is its opposite, LIKE, IN and IS NULL are negated, and De Morgan's laws turn AND into OR and
/// back, as they hold for NULL as for TRUE and FALSE. A number is its comparison with 0. Any
/// other stays `NOT`, for the planner: of a pattern's function, such as `regexp_matches`, it
/// plans the match negated.
fn negate<'a>(predicate: Expr<'a>) -> Expr<'a> {
    let not = |predicate: Box<Expr<'a>>| Box::new(negate(*predicate));
    match predicate {
        Expr::Compare { op, left, right } => Expr::Compare {
            op: op.negated(),
            left,
            right,
        },
        Expr::Like {
            left,
            pattern,
            negated,
        } => Expr::Like {
            left,
            pattern,
            negated: !negated,
        },
        Expr::In {
            left,
            values,
            negated,
        } => Expr::In {
            left,
            values,
            negated: !negated,
        },
        Expr::IsNull { left, negated } => Expr::IsNull {
            left,
            negated: !negated,
        },
        Expr::And(left, right) => Expr::Or(not(left), not(right)),
        Expr::Or(left, right) => Expr::And(not(left), not(right)),
        Expr::Not(predicate) => *predicate,
        number if is_number(&number) => negate(condition(number)),
        other => Expr::Not(Box::new(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::{inline, parse_sql_v0};

    fn lowered(sql: &str) -> Result<Query<'_>, PlanError> {
        inline(&parse_sql_v0(sql).unwrap(), &[]).map(|(query, _)| query)
    }

    /// A subquery answered is its literals: IN's its values, a value's its one row, and NULL
    /// without one; a number's says how it is held. More than one row for a value is the
    /// request's mistake, as DuckDB has it.
    #[test]
    fn a_subquery_answered_is_its_literals() {
        use crate::plan::sql_parser::{Answer, Number, NumberKind, Value};
        let answers_of = |values: [Vec<Value>; 2]| values.map(Answer::Values);
        let written = parse_sql_v0(
            "SELECT COUNT(*) FROM hits WHERE x IN (SELECT x FROM hits WHERE y > 0) AND y > \
             (SELECT AVG(y) FROM hits)",
        )
        .unwrap();
        let text = Value::Text("a'b".into());
        let answers = answers_of([
            vec![Value::Int(1), text],
            vec![Value::Float(-2.5, NumberKind::Double)],
        ]);
        let mut literals =
            lowered("SELECT COUNT(*) FROM hits WHERE x IN (1, 'a''b') AND y > 0").unwrap();
        if let Some(Expr::And(_, compared)) = &mut literals.where_ {
            if let Expr::Compare { right, .. } = &mut **compared {
                **right = Expr::Number(Number::Double(-2.5, NumberKind::Double));
            }
        }
        let answered = inline(&written, &answers).map(|(query, _)| query);
        assert_eq!(answered, Ok(literals));
        let answers = answers_of([vec![Value::Null], vec![]]);
        let (query, _) = inline(&written, &answers).unwrap();
        let Some(Expr::And(listed, value)) = query.where_ else {
            panic!("{query:?}");
        };
        assert!(matches!(*listed, Expr::In { ref values, .. } if values == &[Expr::Null]));
        assert!(matches!(*value, Expr::Compare { ref right, .. } if **right == Expr::Null));
        let answers = answers_of([vec![], vec![Value::Int(1), Value::Int(2)]]);
        assert_eq!(
            inline(&written, &answers).map(|_| ()),
            Err(PlanError::Invalid(
                "a subquery used as a value has more than one row"
            ))
        );
    }

    /// A column named with the table, or with its alias once it has one, in any case, is the
    /// column; any other table is the request's mistake.
    #[test]
    fn a_column_named_with_its_table_is_the_column() {
        for (sql, plain) in [
            (
                "SELECT hits.URL, COUNT(*) FROM hits WHERE hits.CounterID = 38 GROUP BY hits.URL \
                 ORDER BY HITS.URL",
                "SELECT URL, COUNT(*) FROM hits WHERE CounterID = 38 GROUP BY URL ORDER BY URL",
            ),
            (
                "SELECT COUNT(*) FROM hits h WHERE h.AdvEngineID <> 0",
                "SELECT COUNT(*) FROM hits h WHERE AdvEngineID <> 0",
            ),
            (
                "SELECT SUM(\"h\".\"Income\") FROM hits AS h",
                "SELECT SUM(Income) FROM hits AS h",
            ),
        ] {
            assert_eq!(lowered(sql), lowered(plain), "{sql}");
        }
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE users.CounterID = 38",
            "SELECT hits.URL FROM hits h",
            "SELECT COUNT(*) FROM hits h HAVING COUNT(x.a) > 1",
        ] {
            assert_eq!(lowered(sql), Err(PlanError::UnknownTable), "{sql}");
        }
    }

    /// NOT goes into the predicate it negates, through AND and OR by De Morgan's laws, and a
    /// number is a condition that is its comparison with 0.
    #[test]
    fn not_is_pushed_into_its_predicate() {
        for (sql, pushed) in [
            ("NOT a = 1", "a <> 1"),
            ("NOT (a <> 1)", "a = 1"),
            ("NOT a < 1 AND NOT a <= 2", "a >= 1 AND a > 2"),
            ("NOT (a > 1)", "a <= 1"),
            ("NOT a >= 1", "a < 1"),
            ("NOT NOT a = 1", "a = 1"),
            ("NOT (a = 1 AND b LIKE 'x%')", "a <> 1 OR b NOT LIKE 'x%'"),
            (
                "NOT (a IN (1, 2) OR b NOT IN (3))",
                "a NOT IN (1, 2) AND b IN (3)",
            ),
            (
                "NOT a IS NULL AND NOT b IS NOT NULL",
                "a IS NOT NULL AND b IS NULL",
            ),
            (
                "NOT (a = 1 AND (b = 2 OR NOT c = 3))",
                "a <> 1 OR (b <> 2 AND c = 3)",
            ),
            (
                "NOT a AND NOT (b OR a - 1)",
                "a = 0 AND (b = 0 AND a - 1 = 0)",
            ),
            ("a = TRUE OR FALSE <> b", "a = 1 OR 0 <> b"),
            ("NOT TRUE", "1 = 0"),
            ("a AND (b + 1 OR c = 2)", "a <> 0 AND (b + 1 <> 0 OR c = 2)"),
            (
                "a = 1 GROUP BY a HAVING MAX(b) AND a",
                "a = 1 GROUP BY a HAVING MAX(b) <> 0 AND a <> 0",
            ),
        ] {
            let query = |predicate| format!("SELECT COUNT(*) FROM t WHERE {predicate}");
            let (sql, pushed) = (query(sql), query(pushed));
            assert_eq!(lowered(&sql), lowered(&pushed), "{sql}");
        }
    }

    /// BETWEEN is its two bounds, and NOT BETWEEN either bound's opposite.
    #[test]
    fn between_is_its_bounds() {
        for (sql, bounds) in [
            ("a BETWEEN 1 AND 2", "a >= 1 AND a <= 2"),
            ("a NOT BETWEEN 1 AND 2", "a < 1 OR a > 2"),
            ("NOT a BETWEEN -1 AND b + 1", "a < -1 OR a > b + 1"),
            ("NOT a NOT BETWEEN 'x' AND 'y'", "a >= 'x' AND a <= 'y'"),
            (
                "a BETWEEN 1 AND 2 AND b = 3",
                "(a >= 1 AND a <= 2) AND b = 3",
            ),
        ] {
            let query = |predicate| format!("SELECT COUNT(*) FROM t WHERE {predicate}");
            let (sql, bounds) = (query(sql), query(bounds));
            assert_eq!(lowered(&sql), lowered(&bounds), "{sql}");
        }
    }

    /// SELECT DISTINCT groups by its list, by ordinal, keeping ORDER BY and LIMIT; one that is
    /// no grouping by its list is refused.
    #[test]
    fn distinct_groups_by_the_select_list() {
        assert_eq!(
            lowered("SELECT DISTINCT a, b + 1 AS c FROM t WHERE d = 1 ORDER BY c DESC LIMIT 5"),
            lowered(
                "SELECT a, b + 1 AS c FROM t WHERE d = 1 GROUP BY 1, 2 ORDER BY c DESC LIMIT 5"
            ),
        );
        for sql in [
            "SELECT DISTINCT COUNT(*) FROM t",
            "SELECT DISTINCT a, SUM(b) FROM t",
            "SELECT DISTINCT * FROM t",
            "SELECT DISTINCT a FROM t GROUP BY a",
            "SELECT DISTINCT a FROM t HAVING COUNT(*) > 1",
        ] {
            assert!(
                matches!(lowered(sql), Err(PlanError::Unsupported(_))),
                "{sql}"
            );
        }
    }

    /// `COUNT` of a constant counts every row, as `COUNT(*)` does; `COUNT(DISTINCT 1)` is 1 and
    /// stays as written, as does a count of a column or an expression.
    #[test]
    fn a_count_of_a_constant_counts_rows() {
        let star = lowered("SELECT COUNT(*) FROM t WHERE a = 1 GROUP BY b HAVING COUNT(*) > 2");
        for sql in [
            "SELECT COUNT(1) FROM t WHERE a = 1 GROUP BY b HAVING COUNT(1) > 2",
            "SELECT COUNT('x') FROM t WHERE a = 1 GROUP BY b HAVING COUNT(2.5) > 2",
        ] {
            assert_eq!(lowered(sql), star, "{sql}");
        }
        for sql in [
            "SELECT COUNT(DISTINCT 1) FROM t",
            "SELECT COUNT(a) FROM t",
            "SELECT COUNT(a + 1) FROM t",
            "SELECT SUM(1) FROM t",
        ] {
            let select = parse_sql_v0(sql).unwrap().select;
            assert_eq!(lowered(sql).unwrap().select, select, "{sql}");
        }
    }
}
