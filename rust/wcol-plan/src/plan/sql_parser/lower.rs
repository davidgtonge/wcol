//! The parsed query in the forms the planner runs, before it plans: one pass over its
//! syntax, which knows nothing of the table's columns. Each rewrite gives what the query asked,
//! NULLs included, in a form the planner already runs: no rewrite adds work per row.

use super::fold::{cast, condition, is_number, joined, operand};
use super::fuse::{conjunction, names_key};
use super::looked_up::LookupTable;
use super::plan::Miss;
use super::walk::{children_mut, visit_mut};
use super::{
    AggFn, Answer, BinOp, Expr, Ident, JoinKind, JoinReads, Name, OrderItem, PlanError, Query,
    Reads, SelectItem, Subquery,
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
    /// What `left` reads, each of its rows with the one of `table`, named `name`, whose key is `key`,
    /// an expression of `left`'s columns, lowered: those that have one and pass `rest` beside.
    Found {
        left: &'s Read<'s, 'a>,
        key: &'s Expr<'a>,
        name: Option<Ident<'a>>,
        table: &'a LookupTable,
        rest: &'s [Expr<'a>],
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
            Answer::Ints(bits) => Some(vec![Expr::Ints(bits.clone())]),
            Answer::Table(_) | Answer::Merged | Answer::Lookup(_) => None,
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
            let named =
                |form: &Expr<'a>| *form == Expr::Name(Name::Bare(name)) && names_key(keys, name);
            forms.any(|form| form.is_ok_and(|form| keys.contains(&form) || named(&form)))
        };
        match (self.aliases, &alias) {
            (Aliases::First(_, keys), Some(alias)) if !is_key(keys) => Ok(alias.clone()),
            _ => Ok(column(alias)?),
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
    ) -> Result<Expr<'a>, Miss<'a>> {
        let column_or = |otherwise| column_or(Expr::Name(Name::Bare(name)), otherwise);
        let (own, nested) = match self.read {
            Read::Table { name, .. } => (Some(*name), None),
            Read::Nested { name, nested } => (*name, Some(nested)),
            Read::Join { sides, .. } => return self.joined(sides, qualifier, name, alias),
            Read::Found {
                left,
                key,
                name: own,
                table,
                ..
            } => {
                let is_own = match (qualifier, own) {
                    (Some(qualifier), Some(own)) => same_name(qualifier, *own),
                    (qualifier, _) => qualifier.is_none(),
                };
                let named = |(own, _): &&(String, _)| same_name(Ident(own), name);
                let found = table.columns.iter().find(named).filter(|_| is_own);
                return match found {
                    Some((_, None)) => Ok((*key).clone()),
                    Some((_, Some(column))) => Ok(Expr::Found {
                        key: Box::new((*key).clone()),
                        rows: table.rows.clone(),
                        column: *column,
                    }),
                    None => Names { read: left, ..self }.column(qualifier, name, alias),
                };
            }
        };
        if let Some(qualifier) = qualifier {
            if !own.is_some_and(|own| same_name(own, qualifier)) {
                return Err(Miss::Table(qualifier.0));
            }
        }
        let Some(nested) = nested else {
            return Ok(column_or(alias));
        };
        let selected = |at: usize| nested.query.select[at].expr.clone();
        match (nested.column(name), nested.star) {
            (Some(at), Some(star)) if star < at => Ok(column_or(Some(selected(at)))),
            (Some(at), _) => Ok(selected(at)),
            (None, Some(_)) => Ok(column_or(alias)),
            (None, None) => alias.ok_or(Miss::Column(name.0)),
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
    ) -> Result<Expr<'a>, Miss<'a>> {
        let of_side = |at: usize| {
            let (own, read) = &sides[at];
            let names = Names { read, ..self };
            Ok(qualified(names.column(None, name, None)?, *own))
        };
        if let Some(qualifier) = qualifier {
            let at = (sides.iter()).position(|(own, _)| same_name(*own, qualifier));
            return of_side(at.ok_or(Miss::Table(qualifier.0))?);
        }
        let selects = |nested: &Nested<'a>| nested.column(name).is_some();
        let which = |has: &dyn Fn(&Read<'_, 'a>) -> bool| -> Vec<usize> {
            (0..2).filter(|&at| has(&sides[at].1)).collect()
        };
        let sure = which(&|read| matches!(read, Read::Nested { nested, .. } if selects(nested)));
        let may = which(&|read| match read {
            Read::Table { .. } => true,
            Read::Nested { nested, .. } => selects(nested) || nested.star.is_some(),
            Read::Join { .. } | Read::Found { .. } => false,
        });
        match (&sure[..], &may[..]) {
            ([at], _) => of_side(*at),
            ([], [at]) => Ok(column_or(of_side(*at)?, alias)),
            ([], []) => alias.ok_or(Miss::Column(name.0)),
            ([], _) => Ok(column_or(Expr::Name(Name::Bare(name)), alias)),
            _ => alias.ok_or(Miss::Ambiguous {
                name: name.0,
                could_be: [0, 1].map(|at| (Some(sides[at].0 .0), name.0)),
            }),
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
        Expr::Name(Name::Bare(column)) => {
            *expr = Expr::Name(Name::Column {
                table: name,
                column,
            });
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
        if item.expr.is_star() && matches!(read, Read::Join { .. } | Read::Found { .. }) {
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
    let truth = |expr: &Expr<'a>, aliases| lowered(expr, aliases).map(condition).map(compared);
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
            Expr::Name(Name::Bare(_)) => Aliases::First(&select, &[]),
            _ => Aliases::Last(&select),
        };
        Ok(OrderItem {
            expr: key(&item.expr, aliases)?,
            order: item.order,
        })
    });
    let order_by = order_by.collect::<Result<_, PlanError>>()?;
    let having = (query.having.as_ref())
        .map(|expr| truth(expr, Aliases::First(&select, &group_by)))
        .transpose()?;
    let where_ = (query.where_.as_ref())
        .map(|expr| truth(expr, Aliases::None))
        .transpose()?;
    let on = match read {
        Read::Join { on: Some(on), .. } => Some(truth(on, Aliases::None)?),
        Read::Found { rest, .. } => {
            let rest = rest.iter().map(|one| truth(one, Aliases::None));
            conjunction(rest.collect::<Result<_, _>>()?)
        }
        _ => None,
    };
    let (from, alias, where_) = reads(read, query.alias, where_, on)?;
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

/// `expr`, a clause's of a query that reads `read`, as [`lower`] has it.
pub(super) fn lower_one<'a>(
    expr: &Expr<'a>,
    read: &Read<'_, 'a>,
    answers: &'a [Answer],
) -> Result<Expr<'a>, PlanError> {
    let names = Names {
        read,
        aliases: Aliases::None,
        answers,
    };
    lower_expr(expr, names)
}

/// What a query of `read` named `alias` reads, under what name, and its WHERE: `where_` and the
/// filters of the queries merged into it, but for those that a join asks in its ON, with `on`.
fn reads<'a>(
    read: &Read<'_, 'a>,
    alias: Option<Ident<'a>>,
    where_: Option<Expr<'a>>,
    on: Option<Expr<'a>>,
) -> Result<(Reads<'a>, Option<Ident<'a>>, Option<Expr<'a>>), PlanError> {
    let and = |inner: Option<Expr<'a>>, outer: Option<Expr<'a>>| match (inner, outer) {
        (Some(inner), Some(outer)) => Some(Expr::And(Box::new(inner), Box::new(outer))),
        (inner, outer) => inner.or(outer),
    };
    Ok(match read {
        Read::Table { table, .. } => (Reads::Table(*table), alias, where_),
        Read::Nested { nested, .. } => {
            let inner = &nested.query;
            (
                inner.from.clone(),
                inner.alias,
                and(inner.where_.clone(), where_),
            )
        }
        // A row without a match is dropped before what else is asked of it.
        Read::Found {
            left, key, table, ..
        } => {
            let found = Expr::In {
                left: Box::new((*key).clone()),
                values: vec![Expr::Ints(table.rows.keys().clone())],
                negated: false,
            };
            return reads(left, alias, and(Some(found), and(on, where_)), None);
        }
        // A merged side's filter is its own, and its table the join's: the left side's joins
        // the WHERE, the right side's the ON, which a join that keeps unmatched rows applies
        // before it pairs them.
        Read::Join { sides, kind, .. } => {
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
                    Read::Join { .. } | Read::Found { .. } => None,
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
    })
}

/// `item` as written, which names its result column: a nested query's column is named as
/// that query names it, unless aliased.
fn written_item<'a>(item: &SelectItem<'a>, read: &Read<'_, 'a>) -> SelectItem<'a> {
    if let (Read::Join { sides, .. }, None, Expr::Name(Name::Column { table, .. })) =
        (read, item.alias, &item.expr)
    {
        if let Some((_, read)) = sides.iter().find(|(own, _)| same_name(*own, *table)) {
            return written_item(item, read);
        }
    }
    if let (Read::Nested { nested, .. }, None) = (read, item.alias) {
        if let Expr::Name(Name::Bare(name)) | Expr::Name(Name::Column { column: name, .. }) =
            item.expr
        {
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
    // What is computed of its parts, whatever they are.
    let of_parts = || -> Result<_, PlanError> {
        let mut lowered = expr.clone();
        for part in children_mut(&mut lowered) {
            *part = lower(part)?;
        }
        Ok(lowered)
    };
    Ok(match expr {
        Expr::Name(Name::Bare(name)) => names.resolve(None, *name)?,
        Expr::Name(Name::Column { table, column }) => names.resolve(Some(*table), *column)?,
        Expr::Star
        | Expr::StarBut(_)
        | Expr::Int(_)
        | Expr::Ints(_)
        | Expr::Number(_)
        | Expr::Str(_)
        | Expr::Param(_)
        | Expr::Null
        | Expr::Resolved { .. }
        | Expr::Found { .. }
        | Expr::ColumnOr { .. } => expr.clone(),
        Expr::StarOf { .. } => return Err(PlanError::Unsupported("a t.* but as a SELECT item")),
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
                values: values.into_iter().map(operand).collect(),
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
        } if matches!(**arg, Expr::Int(_) | Expr::Number(_) | Expr::Str(_)) => {
            Expr::aggregate(AggFn::Count, Expr::Star)
        }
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
        Expr::Compare { op, left, right } => {
            Expr::compare(*op, operand(lower(left)?), operand(lower(right)?))
        }
        Expr::Not(negated) => negate(lower(negated)?),
        Expr::Case {
            branches,
            otherwise,
        } => Expr::Case {
            branches: (branches.iter())
                .map(|(when, then)| Ok((condition(lower(when)?), lower(then)?)))
                .collect::<Result<_, PlanError>>()?,
            otherwise: otherwise.as_deref().map(boxed).transpose()?,
        },
        Expr::Window(_) => {
            let mut lowered = of_parts()?;
            if let Expr::Window(window) = &mut lowered {
                // What a column of that name is, if what the query reads may have one.
                window.alias = match window.alias {
                    Some(Expr::Name(Name::Bare(name))) => names.column(None, name, None).ok(),
                    _ => None,
                };
            }
            lowered
        }
        Expr::Distinct {
            left,
            right,
            negated,
        } => Expr::distinct(operand(lower(left)?), operand(lower(right)?), *negated),
        Expr::Like { .. } | Expr::IsNull { .. } | Expr::Between { .. } | Expr::Call { .. } => {
            of_parts()?
        }
        Expr::In {
            left,
            values,
            negated,
        } => Expr::In {
            left: boxed(left)?,
            values: (values.iter())
                .map(|value| lower(value).map(operand))
                .collect::<Result<_, _>>()?,
            negated: *negated,
        },
        Expr::Cast { expr, to } => cast(lower(expr)?, *to),
    })
}

/// `condition`, each BETWEEN that is a term of it as its two comparisons, which a join may test
/// on either side. One in a value stays whole: its value copied for each comparison would double
/// at each level of nesting, so the planner resolves it once.
fn compared(condition: Expr<'_>) -> Expr<'_> {
    match condition {
        Expr::And(left, right) => Expr::And(Box::new(compared(*left)), Box::new(compared(*right))),
        Expr::Or(left, right) => Expr::Or(Box::new(compared(*left)), Box::new(compared(*right))),
        Expr::Between {
            left,
            low,
            high,
            negated,
        } => between(*left, *low, *high, negated),
        other => other,
    }
}

/// `left BETWEEN low AND high`, its two bounds, negated by [`negate`] for `NOT BETWEEN`.
pub(super) fn between<'a>(
    left: Expr<'a>,
    low: Expr<'a>,
    high: Expr<'a>,
    negated: bool,
) -> Expr<'a> {
    let bound = |op, right| Expr::compare(op, left.clone(), right);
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
/// is its opposite, LIKE, IN, IS NULL and IS DISTINCT FROM are negated, and De Morgan's laws
/// turn AND into OR and back, as they hold for NULL as for TRUE and FALSE. A number is its
/// comparison with 0. Any other stays `NOT`, for the planner: of a pattern's function, such as
/// `regexp_matches`, it plans the match negated.
pub(super) fn negate<'a>(predicate: Expr<'a>) -> Expr<'a> {
    let not = |predicate: Box<Expr<'a>>| Box::new(negate(*predicate));
    match predicate {
        Expr::Compare { op, left, right } => Expr::Compare {
            op: op.negated(),
            left,
            right,
        },
        Expr::Distinct {
            left,
            right,
            negated,
        } => Expr::Distinct {
            left,
            right,
            negated: !negated,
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
        Expr::Between {
            left,
            low,
            high,
            negated,
        } => Expr::Between {
            left,
            low,
            high,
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
mod tests;
