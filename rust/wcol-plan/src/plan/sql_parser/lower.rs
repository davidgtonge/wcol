//! The parsed query in the forms the planner runs, before it plans: one pass over its
//! syntax, which knows nothing of the table's columns. Each rewrite gives what the query asked,
//! NULLs included, in a form the planner already runs: no rewrite adds work per row.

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
        on: &'s Expr<'a>,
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
    /// Whether it selects `*`, by which any column of its table is one of its own.
    pub star: bool,
}

impl Nested<'_> {
    /// The SELECT item its column `name` is, if it has one: the first of several, as DuckDB
    /// takes it, which names the later ones apart.
    fn column(&self, name: Ident<'_>) -> Option<usize> {
        (self.names.iter()).position(|own| own.is_some_and(|own| same_name(own, name)))
    }
}

/// Where a clause's names may name the query's SELECT aliases, its items lowered.
#[derive(Clone, Copy)]
enum Aliases<'s, 'a> {
    /// Nowhere: SELECT and WHERE.
    None,
    /// For a name no column has: GROUP BY.
    Last(&'s [SelectItem<'a>]),
    /// Before any column, left for the planner, which takes an alias first: ORDER BY, HAVING.
    First(&'s [SelectItem<'a>]),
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

    /// What `qualifier.name`, or `name`, is: a table's column itself, else the expression a
    /// nested query selects under that name, or a column of its table that its `*` passes on.
    fn resolve(self, qualifier: Option<Ident<'a>>, name: Ident<'a>) -> Result<Expr<'a>, PlanError> {
        let column = Expr::Ident(name);
        let (named, nested) = match self.read {
            Read::Table { name: table, .. } => {
                return match qualifier {
                    Some(qualifier) if !same_name(qualifier, *table) => {
                        Err(PlanError::UnknownTable)
                    }
                    _ => Ok(column),
                }
            }
            Read::Nested { name, nested } => (name, nested),
            Read::Join { sides, .. } => return self.joined(sides, qualifier, name),
        };
        if qualifier.is_some_and(|qualifier| !named.is_some_and(|own| same_name(own, qualifier))) {
            return Err(PlanError::UnknownTable);
        }
        let alias = |items: &'_ [SelectItem<'a>]| {
            let named = |item: &&SelectItem| item.alias.is_some_and(|own| same_name(own, name));
            items
                .iter()
                .find(named)
                .filter(|_| qualifier.is_none())
                .cloned()
        };
        if let Aliases::First(items) = self.aliases {
            if alias(items).is_some() {
                return Ok(column);
            }
        }
        if let Some(at) = nested.column(name) {
            return Ok(nested.query.select[at].expr.clone());
        }
        match self.aliases {
            _ if nested.star => Ok(column),
            Aliases::Last(items) => alias(items)
                .map(|item| item.expr)
                .ok_or(PlanError::UnknownColumn),
            Aliases::None | Aliases::First(_) => Err(PlanError::UnknownColumn),
        }
    }

    /// What `qualifier.name`, or `name`, is in a join of `sides`: a side's column, qualified
    /// with its side's name ([`qualified`]). A name no merged side selects, unqualified, is
    /// left for the planner, which knows the tables' columns: a table side's column, or an
    /// alias.
    fn joined(
        self,
        sides: &[(Ident<'a>, Read<'_, 'a>); 2],
        qualifier: Option<Ident<'a>>,
        name: Ident<'a>,
    ) -> Result<Expr<'a>, PlanError> {
        let side = |(own, read): &(Ident<'a>, Read<'_, 'a>)| {
            let names = Names {
                read,
                aliases: Aliases::None,
                ..self
            };
            Ok(qualified(names.resolve(None, name)?, *own))
        };
        if let Some(qualifier) = qualifier {
            let found = sides.iter().find(|(own, _)| same_name(*own, qualifier));
            return side(found.ok_or(PlanError::UnknownTable)?);
        }
        let aliased = |items: &[SelectItem<'a>]| {
            (items.iter()).any(|item| item.alias.is_some_and(|own| same_name(own, name)))
        };
        if matches!(self.aliases, Aliases::First(items) if aliased(items)) {
            return Ok(Expr::Ident(name));
        }
        let selects = |(_, read): &&(Ident<'a>, Read<'_, 'a>)| matches!(read, Read::Nested { nested, .. } if nested.column(name).is_some());
        match sides.iter().filter(selects).collect::<Vec<_>>()[..] {
            [found] => side(found),
            [] => Ok(Expr::Ident(name)),
            _ => Err(PlanError::AmbiguousColumn),
        }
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
///   and whose `*` it selects for its own;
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
    let mut select = Vec::with_capacity(query.select.len());
    let mut written = Vec::with_capacity(query.select.len());
    for item in &query.select {
        if let (Expr::Star, Read::Join { .. }) = (&item.expr, read) {
            return Err(PlanError::Unsupported("SELECT * of a JOIN"));
        }
        if let (Expr::Star, Read::Nested { nested, .. }) = (&item.expr, read) {
            let items = nested.query.select.iter().map(|item| SelectItem {
                expr: item.expr.clone(),
                alias: None,
            });
            select.extend(items);
            written.extend(nested.written.iter().cloned());
            continue;
        }
        select.push(SelectItem {
            expr: lower_expr(&item.expr, names(Aliases::None))?,
            alias: item.alias,
        });
        written.push(written_item(item, read));
    }
    let lowered = |expr: &Expr<'a>, aliases| lower_expr(expr, names(aliases));
    let group_by = match query.distinct {
        true => distinct_keys(query, &select)?,
        false => (query.group_by.iter())
            .map(|expr| lowered(expr, Aliases::Last(&select)))
            .collect::<Result<_, _>>()?,
    };
    let order_by = query.order_by.iter().map(|item| {
        Ok(OrderItem {
            expr: lowered(&item.expr, Aliases::First(&select))?,
            desc: item.desc,
        })
    });
    let order_by = order_by.collect::<Result<_, PlanError>>()?;
    let having = (query.having.as_ref())
        .map(|expr| lowered(expr, Aliases::First(&select)))
        .transpose()?;
    let where_ = (query.where_.as_ref())
        .map(|expr| lowered(expr, Aliases::None))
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
            let mut filters = [where_, Some(lowered(on, Aliases::None)?)];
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
                on: on.ok_or(PlanError::Invalid("a JOIN without its ON"))?,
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
        having,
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

/// The GROUP BY of a `SELECT DISTINCT`: each item of its SELECT list, `select` lowered, by its
/// ordinal, so that a group is a distinct row, with ORDER BY and LIMIT as written. DISTINCT of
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
            Expr::Star => return refused("SELECT DISTINCT *"),
            _ => {}
        }
    }
    Ok((1..=select.len() as i64).map(Expr::Int).collect())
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
    let first = lower_term(first, names)?;
    links.into_iter().rev().try_fold(first, |left, link| {
        let left = Box::new(left);
        Ok(match link {
            Link::And(right) => Expr::And(left, lower(right)?),
            Link::Or(right) => Expr::Or(left, lower(right)?),
            Link::Binary(op, right) => Expr::Binary {
                op,
                left,
                right: lower(right)?,
            },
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

/// [`lower_expr`] of what is not a link of a chain.
fn lower_term<'a>(expr: &Expr<'a>, names: Names<'_, 'a>) -> Result<Expr<'a>, PlanError> {
    let lower = |expr: &Expr<'a>| lower_expr(expr, names);
    let boxed = |expr: &Expr<'a>| lower(expr).map(Box::new);
    let all = |exprs: &[Expr<'a>]| exprs.iter().map(lower).collect::<Result<Vec<_>, _>>();
    Ok(match expr {
        Expr::Ident(name) => names.resolve(None, *name)?,
        Expr::Qualified { table, column } => names.resolve(Some(*table), *column)?,
        Expr::Star | Expr::Int(_) | Expr::Number(_) | Expr::Str(_) | Expr::Null => expr.clone(),
        // A subquery not yet answered stays, for the planner to refuse.
        Expr::Subquery(subquery) => match names.answer(subquery).as_deref() {
            None => expr.clone(),
            Some([]) => Expr::Null,
            Some([value]) => value.clone(),
            Some(_) => {
                return Err(PlanError::Invalid(
                    "a subquery used as a value has more than one row",
                ))
            }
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
        } => Expr::Agg {
            func: *func,
            distinct: *distinct,
            arg: boxed(arg)?,
        },
        Expr::And(..) | Expr::Or(..) | Expr::Binary { .. } => lower(expr)?,
        Expr::NotDistinct { left, right } => Expr::NotDistinct {
            left: boxed(left)?,
            right: boxed(right)?,
        },
        Expr::Compare { op, left, right } => Expr::Compare {
            op: *op,
            left: boxed(left)?,
            right: boxed(right)?,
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
                .map(|(when, then)| Ok((lower(when)?, lower(then)?)))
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
                    })
                })
                .collect::<Result<_, PlanError>>()?,
            frame: window.frame,
        })),
        Expr::Cast { expr, to } => Expr::Cast {
            expr: boxed(expr)?,
            to: *to,
        },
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
/// back, as they hold for NULL as for TRUE and FALSE. Any other stays `NOT`, for the planner:
/// of a pattern's function, such as `regexp_matches`, it plans the match negated.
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
    /// without one. More than one row for a value is the request's mistake, as DuckDB has it.
    #[test]
    fn a_subquery_answered_is_its_literals() {
        use crate::plan::sql_parser::{Answer, Value};
        let answers_of = |values: [Vec<Value>; 2]| values.map(Answer::Values);
        let written = parse_sql_v0(
            "SELECT COUNT(*) FROM hits WHERE x IN (SELECT x FROM hits WHERE y > 0) AND y > \
             (SELECT AVG(y) FROM hits)",
        )
        .unwrap();
        let text = Value::Text("a'b".into());
        let answers = answers_of([
            vec![Value::Int(1), text],
            Value::float(-2.5).into_iter().collect(),
        ]);
        let literals = "SELECT COUNT(*) FROM hits WHERE x IN (1, 'a''b') AND y > 0 - 2.5";
        let answered = inline(&written, &answers).map(|(query, _)| query);
        assert_eq!(answered, lowered(literals));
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

    /// NOT goes into the predicate it negates, through AND and OR by De Morgan's laws.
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
