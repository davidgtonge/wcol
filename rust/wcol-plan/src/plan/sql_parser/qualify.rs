//! Columns named without their table, named with it: in a query of several tables, the one that
//! has the column, and in a subquery, the table of a query around it where its own have none of
//! the name; and each `t.*`, and `*` of several tables, spelled out as its columns. A pure
//! rewrite of the syntax tree as parsed, before [`super::unnest`], whose rewrites tell a join's
//! sides and a subquery's outer columns by those names.

use super::lower::same_name;
use super::over_groups::ungrouped_ordinals;
use super::plan::output_name;
use super::quantiles::{aggregates, has_quantile};
use super::split::is_alias;
use super::unnest::nests;
use super::walk::{children, exprs, visit_mut};
use super::{
    is_with_schema, own_name, Expr, Ident, JoinKind, Name, Names, OrderItem, PlanError, SelectItem,
    SetOpKind, Source, Stem, TableShape, Written,
};
use wcol_predicate::CmpOp;

/// The names of a table's or query's columns: `None` where they are not known.
type Columns<'t> = Option<Vec<Ident<'t>>>;

/// The tables and WITH queries a FROM may name, a later one hiding an earlier of its name.
type Known<'t> = Vec<(Ident<'t>, Columns<'t>)>;

/// A table or query a FROM reads, by the name that qualifies its columns.
struct Side<'a, 't> {
    name: Option<Ident<'a>>,
    columns: Columns<'t>,
    /// Those of its columns that a USING joins, each with whose it is where the query names it
    /// without a table.
    shared: Vec<(Ident<'a>, Owner<'a>)>,
}

/// Whose a column is that a USING joins.
#[derive(Clone, Copy)]
enum Owner<'a> {
    /// The side's own, whose rows the JOIN keeps.
    Own,
    /// The table's of this name, which is its `Own`.
    Table(Ident<'a>),
    /// Of a FULL JOIN, either side's: the one that is not NULL.
    Either,
}

impl<'a, 't> Side<'a, 't> {
    fn new(name: Option<Ident<'a>>, columns: Columns<'t>) -> Self {
        Self {
            name,
            columns,
            shared: Vec::new(),
        }
    }

    /// Whether the query may call it `table`: one in a schema by its own name too.
    fn is(&self, table: Ident<'_>) -> bool {
        (self.name).is_some_and(|name| same_name(name, table) || same_name(own_name(name), table))
    }

    fn has(&self, column: Ident<'_>) -> bool {
        has(self.columns.as_deref().unwrap_or_default(), column)
    }

    fn owner(&self, column: Ident<'_>) -> Option<Owner<'a>> {
        let mut shared = self.shared.iter();
        shared.find_map(|(own, owner)| same_name(*own, column).then_some(*owner))
    }

    fn set_owner(&mut self, column: Ident<'a>, owner: Owner<'a>) {
        self.shared.retain(|(own, _)| !same_name(*own, column));
        self.shared.push((column, owner));
    }

    /// Whether `column` is one that a FULL JOIN's USING joins.
    fn is_either(&self, column: Ident<'_>) -> bool {
        matches!(self.owner(column), Some(Owner::Either))
    }

    /// Whether it has `column`, or may, as its own where the query names it without a table.
    fn may_own(&self, column: Ident<'_>) -> bool {
        (self.columns.is_none() || self.has(column))
            && !matches!(self.owner(column), Some(Owner::Table(_)))
    }
}

/// The sides whose `column` may be where the query names it without a table: those that a USING
/// joins by it, and only where there is none, any that has it.
fn owners<'s, 'a, 't>(sides: &'s [Side<'a, 't>], column: Ident<'_>) -> Vec<&'s Side<'a, 't>> {
    let mut owners: Vec<_> = sides.iter().filter(|side| side.may_own(column)).collect();
    if owners.iter().any(|side| side.owner(column).is_some()) {
        owners.retain(|side| side.owner(column).is_some());
    }
    owners
}

/// What a query's expressions may name columns of: its own sides, then the queries' around it.
struct Scope<'s, 'a, 't> {
    sides: Vec<Side<'a, 't>>,
    /// Whether it reads a JOIN, whose columns are named with their table: a SEMI JOIN has one side.
    joined: bool,
    outer: Option<&'s Scope<'s, 'a, 't>>,
}

/// `query`, a job's, of `tables`, each column named with its table where that says more than its
/// name does; the names of its result columns, as written, kept in `names`.
pub(super) fn qualify<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
) -> Result<(), PlanError> {
    let known: Known<'_> = (tables.iter())
        .map(|table| {
            let columns = table.columns.iter().map(|&name| Ident(name)).collect();
            (Ident(table.name), Some(columns))
        })
        .collect();
    qualify_in(query, &known, None, names).map(|_| ())
}

/// [`qualify`] of `query`, `outer` the query around it: the sides it reads.
fn qualify_in<'a: 't, 't>(
    query: &mut Written<'a>,
    known: &Known<'t>,
    outer: Option<&Scope<'_, 'a, 't>>,
    names: &'a Names,
) -> Result<Vec<Side<'a, 't>>, PlanError> {
    let mut known = known.clone();
    for cte in &mut query.from.with {
        let sides = qualify_in(&mut cte.query, &known, outer, names)?;
        let own = output(&mut cte.query.select, &sides, names);
        let own = told_apart(&mut cte.query.select, own, &cte.columns, names);
        known.push((cte.name, own));
    }
    // A subquery's column of it has no other name to be told by.
    let unnamed = query.alias.is_none() && query.from.source.name().is_none();
    let rows = !matches!(query.from.source, Source::Join(_) | Source::OneRow);
    if unnamed && rows && exprs(query).into_iter().any(holds_query) {
        query.alias = Some(names.fresh(Stem::Unnamed));
    }
    let sides = sides(&mut query.from.source, query.alias, &known, outer, names)?;
    let joined = matches!(query.from.source, Source::Join(_));
    let scope = Scope {
        sides,
        joined,
        outer,
    };
    spell_out(query, &scope, names)?;
    let naming = Naming {
        scope: &scope,
        known: &known,
        names,
    };
    // A name an alias has is the alias's in ORDER BY and HAVING, and in GROUP BY and QUALIFY where
    // no table has it.
    let aliases: Vec<_> = query.select.iter().filter_map(|item| item.alias).collect();
    // An alias given twice names its last item, which the query's reader knows by another name
    // ([`told_apart`]): it is spelled out over one table too, where it is no column's.
    let twice = (1..aliases.len()).any(|at| has(&aliases[..at], aliases[at]));
    let is_column = |name| !joined && scope.sides.iter().any(|side| side.has(name));
    if joined {
        for item in &mut query.select {
            let column = matches!(item.expr, Expr::Star | Expr::Name(_));
            if item.alias.is_none() && !column {
                item.alias = Some(names.add(output_name(&item.expr)));
            }
        }
    }
    for item in &mut query.select {
        naming.name(&mut item.expr, &[], false)?;
    }
    if let Some(expr) = &mut query.where_ {
        naming.name(expr, &[], false)?;
    }
    let sets = !query.sets.is_empty();
    let spelled_out = joined || sets || exprs(query).into_iter().any(has_quantile);
    for expr in &mut query.group_by {
        naming.name(expr, &aliases, false)?;
        // A key of a JOIN, of one of several sets or beside a quantile, that no table has a column
        // of is the item of its name, which their rewrites could not tell from a column.
        let known = scope.sides.iter().all(|side| side.columns.is_some());
        if let (Expr::Int(at), true) = (&*expr, sets) {
            let item = usize::try_from(*at).ok().and_then(|at| at.checked_sub(1));
            let item = item.and_then(|at| query.select.get(at));
            let past = PlanError::Invalid("GROUP BY a position that SELECT does not have");
            *expr = item.ok_or(past)?.expr.clone();
        } else if let (Expr::Name(Name::Bare(name)), true, true) = (&*expr, known, spelled_out) {
            if side_of(&scope, *name)?.is_some() {
                continue;
            }
            let of_name = |(_, item): &(i64, &SelectItem<'a>)| {
                item.alias.is_some_and(|alias| same_name(alias, *name))
            };
            let mut named = (1..).zip(&query.select).filter(of_name);
            // Of two, the last that is no aggregate. Of one set either gives the same groups, and
            // more queries are planned by the first.
            let item = if sets {
                named.max_by_key(|(_, item)| !aggregates(&item.expr, |_| true))
            } else {
                named.next()
            };
            if let Some((at, item)) = item {
                *expr = match item.expr {
                    // Of one set, a whole number would be a position.
                    Expr::Int(_) if !sets => Expr::Int(at),
                    _ => item.expr.clone(),
                };
            }
        }
    }
    if let Some(expr) = &mut query.qualify {
        naming.name(expr, &aliases, false)?;
        if twice {
            spell_aliases(expr, &query.select, &[], &is_column);
        }
    }
    let keys = ungrouped_ordinals(query);
    if let Some(having) = &mut query.having {
        naming.name(having, &aliases, true)?;
        if joined || twice {
            spell_aliases(having, &query.select, &keys, &|_| false);
        }
    }
    // A UNION ALL of two columns of one name keeps its `*`, which has no places to order by.
    let set_op = match &query.from.source {
        Source::SetOp(set_op) if set_op.op != SetOpKind::UnionAll => scope.sides.first(),
        _ => None,
    };
    for OrderItem { expr, .. } in &mut query.order_by {
        if let Some(place) = place_of(expr, &query.select, set_op) {
            *expr = Expr::Int(place);
            continue;
        }
        match selected(expr, &query.select).filter(|_| joined) {
            Some(column) => *expr = column.clone(),
            // Within a key, a name is a column's before it is an alias's.
            None if (joined || twice) && !matches!(expr, Expr::Name(Name::Bare(_))) => {
                naming.name(expr, &aliases, false)?;
                spell_aliases(expr, &query.select, &[], &is_column);
            }
            None => naming.name(expr, &aliases, true)?,
        }
    }
    Ok(scope.sides)
}

/// Each name in `expr`, a clause's after its groups, that is an alias of `select` and no column's,
/// spelled out as the last item of that alias, or as the one of `keys` that is a column of the
/// name: a JOIN's rewrites could not tell it from a column. An item that holds a query stays, for
/// that to run once, but where a second has its alias.
fn spell_aliases<'a>(
    expr: &mut Expr<'a>,
    select: &[SelectItem<'a>],
    keys: &[Expr<'a>],
    is_column: &dyn Fn(Ident<'a>) -> bool,
) {
    visit_mut(expr, &mut |expr| {
        if let Expr::Name(Name::Bare(name)) = *expr {
            let is_key = |key: &&Expr<'a>| matches!(key, Expr::Name(Name::Bare(column)) | Expr::Name(Name::Column { column, .. }) if same_name(*column, name));
            let of_name =
                |item: &&SelectItem<'a>| item.alias.is_some_and(|alias| same_name(alias, name));
            let mut named = select.iter().filter(of_name);
            let last = named.next_back().map(|item| &item.expr);
            let once = named.next().is_none();
            let spelled = keys.iter().find(is_key).or(last);
            let spelled = spelled.filter(|expr| !(once && holds_query(expr)));
            if let Some(spelled) = spelled.filter(|_| !is_column(name)) {
                *expr = spelled.clone();
            }
            return false;
        }
        !matches!(expr, Expr::Agg { .. })
    });
}

/// The place among the results of the one that `expr`, an ORDER BY key, names: of the last item of
/// `select` with that alias, or of the first column of that name of `set_op`, which its query reads.
/// A rewrite may give other items that alias, their own names ([`super::unnest::keep_names`]), but
/// none moves an item. `None` after a `*` whose columns are not known.
fn place_of(
    expr: &Expr<'_>,
    select: &[SelectItem<'_>],
    set_op: Option<&Side<'_, '_>>,
) -> Option<i64> {
    let Expr::Name(Name::Bare(name)) = *expr else {
        return None;
    };
    let at = match set_op {
        Some(Side { columns, .. }) => {
            let columns = columns.as_deref()?;
            columns.iter().position(|own| same_name(*own, name))?
        }
        None => {
            let is_it = |item: &SelectItem<'_>| is_alias(expr, std::slice::from_ref(item));
            let at = select.iter().rposition(is_it)?;
            let has_star = select[..at].iter().any(|item| item.expr.is_star());
            (!has_star).then_some(at)?
        }
    };
    Some(at as i64 + 1)
}

/// The column that name `expr`, an ORDER BY key, is where one item of `select` alone has it, and as
/// no alias: that one, though two tables have a column of it.
fn selected<'s, 'a>(expr: &Expr<'a>, select: &'s [SelectItem<'a>]) -> Option<&'s Expr<'a>> {
    let Expr::Name(Name::Bare(name)) = *expr else {
        return None;
    };
    let named = |item: &&SelectItem<'a>| item.name().is_some_and(|own| same_name(own, name));
    let mut found = select.iter().filter(named);
    match (found.next(), found.next()) {
        (Some(item), None) if item.alias.is_none() => Some(&item.expr),
        _ => None,
    }
}

/// Spells out each `t.*` of `query`, which reads `scope`, as the columns of `t`, and each `*` as
/// those of every side, where the query's rewrites or its other clauses need to know them: of a
/// JOIN or a VALUES, in a query with a subquery, or whose SELECT items it groups by or counts, as
/// for an alias in ORDER BY ([`place_of`]); and each that excludes some. Of one table, `t.*` is
/// else the `*` it is. A star of a JOIN of a side whose columns are not known stays.
fn spell_out<'a: 't, 't>(
    query: &mut Written<'a>,
    scope: &Scope<'_, 'a, 't>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let counted = |item: &OrderItem<'a>| {
        matches!(item.expr, Expr::Int(_)) || is_alias(&item.expr, &query.select)
    };
    // Their reader may rename them.
    let written = matches!(&query.from.source, Source::Nested { query, .. }
        if matches!(query.from.source, Source::Made(_)));
    let told = written
        || scope.joined
        || query.distinct
        || !query.group_by.is_empty()
        || query.order_by.iter().any(counted)
        || exprs(query).into_iter().any(holds_query);
    let mut select = Vec::with_capacity(query.select.len());
    for item in std::mem::take(&mut query.select) {
        let (table, exclude): (_, &[_]) = match &item.expr {
            Expr::Star => (None, &[]),
            Expr::StarOf { table, exclude } => (*table, exclude),
            _ => {
                select.push(item);
                continue;
            }
        };
        let side = table.map(|table| side_named(scope, table)).transpose()?;
        let all = || match side {
            Some(side) => columns_of(side, scope, names),
            None => columns_of_all(scope, names),
        };
        let columns = match exclude {
            [] if told => all()?,
            [] => None,
            _ => Some(without(all()?, exclude)?),
        };
        match columns {
            Some(columns) => select.extend(columns),
            None if scope.joined => select.push(item),
            None => select.push(SelectItem {
                expr: Expr::Star,
                alias: None,
            }),
        }
    }
    query.select = select;
    Ok(())
}

/// `columns`, those of a `*`, but for those named in `exclude`, each of which is one of them.
fn without<'a>(
    columns: Option<Vec<SelectItem<'a>>>,
    exclude: &[Ident<'a>],
) -> Result<Vec<SelectItem<'a>>, PlanError> {
    let mut columns = columns.ok_or(PlanError::Unsupported(
        "a * EXCLUDE of a table or query whose columns WCOL does not know apart",
    ))?;
    for &name in exclude {
        let all = columns.len();
        columns.retain(|item| item.name().is_none_or(|own| !same_name(own, name)));
        if columns.len() == all {
            return Err(PlanError::UnknownColumn(name.0.into()));
        }
    }
    match columns.is_empty() {
        true => Err(PlanError::Invalid("a * that EXCLUDE leaves no column")),
        false => Ok(columns),
    }
}

/// The side of `scope` named `table`, which no other has the name of.
fn side_named<'s, 'a, 't>(
    scope: &'s Scope<'_, 'a, 't>,
    table: Ident<'_>,
) -> Result<&'s Side<'a, 't>, PlanError> {
    let mut sides = scope.sides.iter().filter(|side| side.is(table));
    match (sides.next(), sides.next()) {
        (Some(side), None) => Ok(side),
        (None, _) => Err(PlanError::UnknownTable(table.0.into())),
        (Some(_), Some(_)) => Err(PlanError::Invalid("a * of two tables of one name")),
    }
}

/// The columns of every side of `scope`, as [`columns_of`] each: one that a USING joins is there
/// once, where the first side has it, and is its owner's.
fn columns_of_all<'a: 't, 't>(
    scope: &Scope<'_, 'a, 't>,
    names: &'a Names,
) -> Result<Option<Vec<SelectItem<'a>>>, PlanError> {
    let mut items = Vec::new();
    for side in &scope.sides {
        let Some(columns) = columns_of(side, scope, names)? else {
            return Ok(None);
        };
        for mut item in columns {
            match item.name().and_then(|column| side.owner(column)) {
                None | Some(Owner::Own) => {}
                Some(Owner::Table(table)) => {
                    let own = columns_of(side_named(scope, table)?, scope, names)?;
                    let same = |own: &SelectItem<'a>| match (own.name(), item.name()) {
                        (Some(own), Some(column)) => same_name(own, column),
                        _ => false,
                    };
                    item = own.into_iter().flatten().find(same).unwrap_or(item);
                }
                Some(Owner::Either) => {
                    return Err(PlanError::Unsupported("a * of a FULL JOIN with USING"))
                }
            }
            if !items.contains(&item) {
                items.push(item);
            }
        }
    }
    Ok(Some(items))
}

/// The columns of `side`, of `scope`, as SELECT items: `None` where they are not known, or it is
/// one table alone whose names do not tell its columns apart.
fn columns_of<'a: 't, 't>(
    side: &Side<'a, 't>,
    scope: &Scope<'_, 'a, 't>,
    names: &'a Names,
) -> Result<Option<Vec<SelectItem<'a>>>, PlanError> {
    let Some(columns) = &side.columns else {
        return Ok(None);
    };
    let table = match side.name.filter(|_| scope.joined) {
        Some(name) => side_named(scope, name)?.name,
        None => None,
    };
    let twice = |(at, name): (usize, &Ident<'t>)| has(&columns[..at], *name);
    if columns.iter().enumerate().any(twice) {
        return match scope.joined {
            true => Err(PlanError::Unsupported(
                "a * of a JOIN of a table or query with two columns of one name",
            )),
            false => Ok(None),
        };
    }
    let items = names.add_all(columns).map(|column| SelectItem {
        expr: match table {
            Some(table) => Expr::Name(Name::Column { table, column }),
            None => Expr::Name(Name::Bare(column)),
        },
        alias: None,
    });
    Ok(Some(items.collect()))
}

/// The names of the columns `select` gives of `sides`: an expression without an alias gets
/// DuckDB's name for it as one.
fn output<'a: 't, 't>(
    select: &mut [SelectItem<'a>],
    sides: &[Side<'a, 't>],
    names: &'a Names,
) -> Columns<'t> {
    let mut columns = Vec::new();
    for item in select {
        if item.expr.is_star() {
            for side in sides {
                columns.extend(side.columns.as_ref()?);
            }
            continue;
        }
        let name = (item.name()).unwrap_or_else(|| {
            let name = names.add(output_name(&item.expr));
            item.alias = Some(name);
            name
        });
        columns.push(name);
    }
    Some(columns)
}

/// `columns`, those a query's `select` gives its reader: the first of them under the names
/// `given`, and any other of a name before it as `name_1`, `name_2`..., which DuckDB calls it. The
/// columns of a `*` have no item to name so, and keep theirs.
fn told_apart<'a: 't, 't>(
    select: &mut [SelectItem<'a>],
    columns: Columns<'t>,
    given: &[Ident<'a>],
    names: &'a Names,
) -> Columns<'t> {
    let columns = columns?;
    let items = select.len() == columns.len() && !select.iter().any(|item| item.expr.is_star());
    let mut apart: Vec<Ident<'t>> = given.to_vec();
    for (at, name) in columns.into_iter().enumerate().skip(given.len()) {
        if !items || !has(&apart, name) {
            apart.push(name);
            continue;
        }
        let mut others = (1..).map(|nth| format!("{}_{nth}", name.0));
        let free = others.find(|other| !has(&apart, Ident(other)));
        let own = names.add(free.unwrap_or_default());
        select[at].alias = Some(own);
        apart.push(own);
    }
    Some(apart)
}

/// Whether `expr` is a subquery, or holds one.
fn holds_query(expr: &Expr<'_>) -> bool {
    nests(expr) || children(expr).into_iter().any(holds_query)
}

/// Whether `columns` has one named `name`.
fn has(columns: &[Ident<'_>], name: Ident<'_>) -> bool {
    columns.iter().any(|own| same_name(*own, name))
}

/// The sides `source`, named `alias`, gives its reader, each query in it qualified, and each ON,
/// which reads the sides of its own JOIN alone.
fn sides<'a: 't, 't>(
    source: &mut Source<'a>,
    alias: Option<Ident<'a>>,
    known: &Known<'t>,
    outer: Option<&Scope<'_, 'a, 't>>,
    names: &'a Names,
) -> Result<Vec<Side<'a, 't>>, PlanError> {
    let side = match source {
        Source::OneRow => return Ok(Vec::new()),
        Source::Made(made) => {
            let columns = made.names().into_iter().map(|name| names.add(name));
            let columns = columns.collect();
            Side::new(alias, Some(columns))
        }
        Source::Named(name) => {
            let columns = known.iter().rfind(|(own, _)| same_name(*own, *name));
            let columns = columns.and_then(|(_, columns)| columns.clone());
            Side::new(Some(alias.unwrap_or(*name)), columns)
        }
        Source::Nested { query, columns, .. } => {
            let sides = qualify_in(query, known, outer, names)?;
            let own = output(&mut query.select, &sides, names);
            Side::new(alias, told_apart(&mut query.select, own, columns, names))
        }
        Source::SetOp(set_op) => {
            let mut first = None;
            for operand in &mut set_op.operands {
                let sides = qualify_in(&mut operand.query, known, outer, names)?;
                if first.is_none() {
                    first = Some(output(&mut operand.query.select, &sides, names));
                }
            }
            Side::new(alias, first.flatten())
        }
        Source::Join(join) => {
            let (left, right) = (&mut join.left, &mut join.right);
            for side in [&mut *left, &mut *right] {
                if side.alias.is_none() && matches!(side.source, Source::Nested { .. }) {
                    side.alias = Some(names.fresh(Stem::Unnamed));
                }
            }
            let mut both = sides(&mut left.source, left.alias, known, outer, names)?;
            let kept = both.len();
            both.extend(sides(&mut right.source, right.alias, known, outer, names)?);
            let mut scope = Scope {
                sides: both,
                joined: true,
                outer,
            };
            for column in std::mem::take(&mut join.using) {
                let equal = joined_by(&mut scope.sides, kept, column, join.kind)?;
                join.on = Some(match join.on.take() {
                    Some(on) => Expr::And(Box::new(on), Box::new(equal)),
                    None => equal,
                });
            }
            if let Some(on) = &mut join.on {
                let naming = Naming {
                    scope: &scope,
                    known,
                    names,
                };
                naming.name(on, &[], false)?;
            }
            if matches!(join.kind, JoinKind::Semi | JoinKind::Anti) {
                scope.sides.truncate(kept);
            }
            if join.swapped {
                scope.sides.rotate_left(kept);
            }
            return Ok(scope.sides);
        }
    };
    Ok(vec![side])
}

/// The equality that `USING (column)` is of a JOIN of `sides`, the first `left` of them its left
/// ones. Its column is then the left side's alone where it is named without a table: a FULL JOIN's
/// is either's, so there it must be named with one.
fn joined_by<'a: 't, 't>(
    sides: &mut [Side<'a, 't>],
    left: usize,
    column: Ident<'a>,
    kind: JoinKind,
) -> Result<Expr<'a>, PlanError> {
    let (left, right) = sides.split_at_mut(left);
    let table_of = |sides: &[Side<'a, 't>]| match owners(sides, column)[..] {
        [Side {
            name: Some(table), ..
        }] => Ok(*table),
        ref sides if sides.iter().any(|side| side.is_either(column)) => Err(
            PlanError::Unsupported("USING a column that a FULL JOIN with USING before it joins by"),
        ),
        _ => Err(PlanError::Invalid(
            "USING a column that not just one table on each side of its JOIN has",
        )),
    };
    let tables = [table_of(left)?, table_of(right)?];
    let (kept, joined) = match kind {
        JoinKind::Full => (Owner::Either, Owner::Either),
        JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti => {
            (Owner::Own, Owner::Table(tables[0]))
        }
    };
    let is = |side: &Side<'a, 't>, table| side.name.is_some_and(|name| same_name(name, table));
    for side in left.iter_mut().filter(|side| is(side, tables[0])) {
        side.set_owner(column, kept);
    }
    // What a USING within the right side made this table's is now the left one's too.
    for side in right {
        let was = matches!(side.owner(column), Some(Owner::Table(_)));
        if was || is(side, tables[1]) {
            side.set_owner(column, joined);
        }
    }
    let [left, right] = tables.map(|table| Box::new(Expr::Name(Name::Column { table, column })));
    Ok(Expr::Compare {
        op: CmpOp::Eq,
        left,
        right,
    })
}

/// What names the columns of a query's expressions.
struct Naming<'s, 'a, 't> {
    scope: &'s Scope<'s, 'a, 't>,
    known: &'s Known<'t>,
    names: &'a Names,
}

impl<'a: 't, 't> Naming<'_, 'a, 't> {
    /// Names the columns in `expr`, and in the queries it nests, with their tables. A name of
    /// `aliases` is a column only where `scope`'s own sides have one, and not where `first`, but
    /// in an aggregate, which reads no alias.
    fn name(
        &self,
        expr: &mut Expr<'a>,
        aliases: &[Ident<'a>],
        first: bool,
    ) -> Result<(), PlanError> {
        let mut named = Ok(());
        visit_mut(expr, &mut |expr| {
            if named.is_err() {
                return false;
            }
            match expr {
                Expr::Name(Name::Bare(column)) => {
                    let alias = aliases.iter().any(|alias| same_name(*alias, *column));
                    if alias && first {
                        return false;
                    }
                    match table_of(self.scope, *column, alias) {
                        Ok(Some(table)) => {
                            let column = *column;
                            *expr = Expr::Name(Name::Column { table, column });
                        }
                        Ok(None) => {}
                        Err(err) => named = Err(err),
                    }
                    false
                }
                Expr::Name(Name::Column { table, column }) => {
                    match called(self.scope, *table, *column) {
                        Ok(name) => *table = name,
                        Err(err) => named = Err(err),
                    }
                    false
                }
                Expr::Agg { arg, .. } if !aliases.is_empty() => {
                    named = self.name(arg, &[], false);
                    false
                }
                Expr::Subquery(query)
                | Expr::InQuery { query, .. }
                | Expr::Exists { query, .. } => {
                    let outer = Some(self.scope);
                    named = qualify_in(&mut query.query, self.known, outer, self.names).map(|_| ());
                    true
                }
                _ => true,
            }
        });
        named
    }
}

/// What names the table that `column` is said to be of: the nearest that the query may call
/// `table`, if either has a schema's name, and else `table`.
fn called<'a>(
    scope: &Scope<'_, 'a, '_>,
    table: Ident<'a>,
    column: Ident<'a>,
) -> Result<Ident<'a>, PlanError> {
    let mut next = Some(scope);
    while let Some(scope) = next {
        let mut names = (scope.sides.iter().filter(|side| side.is(table))).filter_map(|s| s.name);
        let in_schema = |name: &Ident<'_>| is_with_schema(name.0);
        match (names.next(), names.next()) {
            (None, _) => next = scope.outer,
            (Some(name), None) => return Ok(Some(name).filter(in_schema).unwrap_or(table)),
            (Some(name), Some(other)) if in_schema(&name) || in_schema(&other) => {
                return Err(PlanError::AmbiguousColumn {
                    name: format!("{}.{}", table.0, column.0).into(),
                    could_be: format!("of {} or {}", name.0, other.0).into(),
                });
            }
            (Some(_), Some(_)) => return Ok(table),
        }
    }
    match is_with_schema(table.0) {
        true => Err(PlanError::UnknownTable(table.0.into())),
        false => Ok(table),
    }
}

/// The table to name `column` with: `None` where its name says as much, as that of a query's one
/// table does, or no table is known to have it. `own` looks in the query's own tables alone.
fn table_of<'a>(
    scope: &Scope<'_, 'a, '_>,
    column: Ident<'_>,
    own: bool,
) -> Result<Option<Ident<'a>>, PlanError> {
    let known = |scope: &Scope<'_, '_, '_>| scope.sides.iter().all(|side| side.columns.is_some());
    if !known(scope) {
        return Ok(None);
    }
    if let Some(side) = side_of(scope, column)? {
        return Ok(side.name.filter(|_| scope.joined));
    }
    let mut hidden: Vec<Ident<'a>> = Vec::new();
    let mut inner = scope;
    while let Some(outer) = inner.outer.filter(|outer| !own && known(outer)) {
        hidden.extend(inner.sides.iter().filter_map(|side| side.name));
        if let Some(side) = side_of(outer, column)? {
            // A table of the name nearer than it would be read in its place.
            let reached = |name: &Ident<'a>| !hidden.iter().any(|own| same_name(*own, *name));
            return Ok(side.name.filter(reached));
        }
        inner = outer;
    }
    Ok(None)
}

/// The side of `scope` whose `column` is, named without a table: refused where it is two's.
fn side_of<'s, 'a, 't>(
    scope: &'s Scope<'_, 'a, 't>,
    column: Ident<'_>,
) -> Result<Option<&'s Side<'a, 't>>, PlanError> {
    match owners(&scope.sides, column)[..] {
        [] => Ok(None),
        [side] => Ok(Some(side)),
        ref sides if sides.iter().any(|side| side.is_either(column)) => {
            Err(PlanError::Unsupported(
                "a column of a FULL JOIN with USING, named without its table: write \
                 COALESCE(a.k, b.k)",
            ))
        }
        _ => Err(PlanError::Invalid(
            "a column named without its table, which two tables the query reads have",
        )),
    }
}

#[cfg(test)]
mod tests;
