//! Query planning against a column list. No file format, dictionaries, or execution state.

use std::ops::Range;

use super::fold;
use super::inline::has_window;
use super::lower::same_name;
use super::walk::{children, visit_all, visit_mut};
#[cfg(feature = "iceberg")]
use super::JoinKind;
use super::{AggFn, BinOp, Expr, Ident, Number, Query, Reads};
use crate::plan::logical::{Body, Limit, WcolLogicalPlan};
use wcol_aggregate::CountBound;
use wcol_exec::kernels::compute::{parses, Regex, Replace};
use wcol_exec::program::compute::{
    ArithOp, CastTo, ColumnExpr, Computed, DateField, TextMap, Ticks, Type, Value,
};
use wcol_exec::program::types::{self, AggExpr, AggKind, SortKey, SortTarget};
use wcol_exec::tasks::finalise::json::Print;
use wcol_predicate::float_key::float_text_literal;
use wcol_predicate::{CmpOp, Literal, Predicate};

pub use decimal::NumberKind;
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_data::date::days_from_text;

mod case;
mod compare;
mod day;
mod decimal;
mod function;
mod scaled;
#[cfg(feature = "native")]
pub(super) use {
    function::expression,
    scaled::{literal as decimal_literal, result_scale},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column<'a> {
    pub name: &'a str,
    pub kind: ColumnKind,
    /// Whether it holds integers, whose sums are exact.
    pub integer: bool,
    /// Whether those integers are of 32 bits, in which two of them are computed.
    pub narrow: bool,
    /// What DuckDB computes the floats it holds as, which arithmetic reads as they are: a
    /// file's as a DOUBLE, a step's as what it wrote them of. `None` of other than floats.
    pub float: Option<NumberKind>,
    /// How its values print, which says too what a literal compared with them means. Any
    /// other than plain is a type that no function, and no aggregate but a count, MIN or
    /// MAX, takes; but a DECIMAL is a number ([`scaled`]).
    pub print: Print,
    /// In a join, the name of the side whose column it is ([`super::Reads::Join`]).
    pub side: Option<&'a str>,
}

/// One result column, in `SELECT` order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputItem {
    pub name: String,
    pub source: OutputSource,
    pub print: Print,
    /// What DuckDB computes it as, where it is a number.
    pub number: NumberKind,
}

/// Where one result column comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputSource {
    /// Position in the aggregate's `group_by`.
    Key(u32),
    /// Index into the aggregate's `aggregates`, then its `computed` values.
    Aggregate(u32),
    /// Source column of a row query.
    Column(u32),
}

use scaled::{literal, Groups, Held};
use wcol_data::catalog::MAX_GROUP_KEYS;
use wcol_exec::program::types::{AddMultiple, GroupValue, Operand, ValueOp};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    #[error("unsupported sql: {0}")]
    Unsupported(&'static str),
    #[error("unknown column")]
    UnknownColumn,
    #[error("a text literal is compared with a numeric column")]
    TextForNumber,
    #[error("a number literal is compared with a text column")]
    NumberForText,
    #[error("a literal is not of its column's type: {0}")]
    LiteralType(&'static str),
    #[error("a column is named with a table the query does not read")]
    UnknownTable,
    #[error("more than one column has this name in some case")]
    AmbiguousColumn,
    /// SQL DuckDB refuses too, such as a regular expression that does not parse.
    #[error("invalid sql: {0}")]
    Invalid(&'static str),
}

/// What a column of a logical type WCOL prints its own way does not take.
const TYPED: &str = "a DATE, TIME, TIMESTAMP, DECIMAL or UUID column";

/// Plan `query`, none of whose subqueries has run, against `columns`: what it asks of its table,
/// and its result columns, named by alias or by the expression as DuckDB prints it.
#[cfg(test)]
pub fn plan_query(
    query: &super::Written<'_>,
    columns: &[Column<'_>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let (query, written) = super::inline(query, &[])?;
    plan_lowered(query, &written, columns)
}

/// `query`, each of its names that only `columns` settle ([`Expr::ColumnOr`]) settled.
fn settled<'a>(mut query: Query<'a>, columns: &[Column<'_>]) -> Query<'a> {
    let mut settle = |expr: &mut Expr<'a>| {
        while let Expr::ColumnOr { column, otherwise } = expr {
            let settled = match column_id(column, columns) {
                Err(PlanError::UnknownColumn | PlanError::UnknownTable) => otherwise,
                _ => column,
            };
            *expr = std::mem::replace(&mut **settled, Expr::Null);
        }
        true
    };
    visit_all(&mut query, &mut settle);
    if let Reads::Join(join) = &mut query.from {
        if let Some(on) = &mut join.on {
            visit_mut(on, &mut settle);
        }
    }
    query
}

/// [`plan_query`] of a query of one table in the forms [`super::inline`] gives, whose result columns
/// are named as `written`, its SELECT list before lowering, names them.
pub fn plan_lowered<'a>(
    query: Query<'a>,
    written: &[super::SelectItem<'_>],
    columns: &[Column<'a>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let (logical, output, _) = plan_lowered_join(query, written, columns)?;
    Ok((logical, output))
}

/// What a row of `table`, of `columns`, passes wherever `query` uses it: a conjunction for each
/// time `query` reads the table. A condition that is not of the table's columns alone, or that
/// does not plan, is left out, and so is one that a JOIN keeps the rows failing.
#[cfg(feature = "iceberg")]
pub fn read_filters<'a>(
    query: &Query<'a>,
    table: Ident<'_>,
    columns: &[Column<'a>],
) -> Vec<Vec<Predicate>> {
    let planned = |terms: Vec<Expr<'a>>| {
        let mut filter = Vec::new();
        for term in &terms {
            // Its own: a column computed for a term that then fails would be left behind.
            let (mut own, mut one) = (Columns::new(columns), Vec::new());
            if collect_filter(term, &mut own, &mut one).is_ok() {
                order_texts(&mut one, &own);
                filter.extend(one);
            }
        }
        filter
    };
    let join = match &query.from {
        Reads::Table(read) if same_name(*read, table) => {
            let query = settled(query.clone(), columns);
            return vec![planned(
                query.where_.iter().flat_map(terms).cloned().collect(),
            )];
        }
        Reads::Table(_) => return Vec::new(),
        Reads::Join(join) => join,
    };
    let sides = (0..2).filter(|&at| same_name(join.sides[at].0, table));
    let of_side = |at: usize| {
        let kept = (!join.kind.pads()[at]).then_some(&query.where_);
        let paired = match join.kind {
            JoinKind::Inner => true,
            JoinKind::Left | JoinKind::Semi | JoinKind::Anti => at == 1,
            JoinKind::Full => false,
        };
        let paired = paired.then_some(&join.on);
        let conditions = kept.into_iter().chain(paired).flatten();
        let own = conditions.flat_map(terms).filter_map(|term| {
            let mut term = term.clone();
            own_columns(&mut term, join.sides[at].1).then_some(term)
        });
        planned(own.collect())
    };
    sides.map(of_side).collect()
}

/// Says of a text column itself what `filter` tests of a column computed from it: that it is
/// ordered so with a literal ([`Columns::comparison`]).
#[cfg(feature = "iceberg")]
fn order_texts(filter: &mut [Predicate], cols: &Columns<'_, '_>) {
    let ordered = |truth: u32| match *cols.expr(truth)? {
        ColumnExpr::Compare { op, left, right } => match cols.expr(right)? {
            ColumnExpr::Constant(Value::Text(text)) => Some(Predicate::Compare {
                column: left,
                op,
                value: Literal::Text(text.clone()),
            }),
            _ => None,
        },
        _ => None,
    };
    for test in filter {
        match test {
            Predicate::Or(branches) => {
                (branches.iter_mut()).for_each(|branch| order_texts(branch, cols));
            }
            Predicate::Compare {
                column,
                op: CmpOp::Eq,
                value: Literal::Int(1),
            } => {
                if let Some(ordered) = ordered(*column) {
                    *test = ordered;
                }
            }
            _ => {}
        }
    }
}

/// The conditions `pred` is an AND of.
fn terms<'q, 'a>(pred: &'q Expr<'a>) -> Vec<&'q Expr<'a>> {
    chain(pred, |pred| match pred {
        Expr::And(left, right) => Some((left, right)),
        _ => None,
    })
}

/// Names each column of `term`, of a JOIN's side `side`, as the side's table alone does: `false`
/// where one is not, or may not be, of that side.
#[cfg(feature = "iceberg")]
fn own_columns(term: &mut Expr<'_>, side: Ident<'_>) -> bool {
    let mut own = true;
    visit_mut(term, &mut |expr| {
        match *expr {
            Expr::Qualified { table, column } if same_name(table, side) => {
                *expr = Expr::Ident(column);
                return false;
            }
            Expr::Qualified { .. } | Expr::Ident(_) | Expr::ColumnOr { .. } => own = false,
            _ => {}
        }
        own
    });
    own
}

/// A JOIN's ON ([`super::JoinReads`]), numbered as its plan's filter is.
#[derive(Debug, Default)]
pub struct JoinOn {
    /// Its equalities of a table column of each side, `=` or `IS NOT DISTINCT FROM`: key parts,
    /// text's too, which no predicate compares.
    pub keys: Vec<OnKey>,
    /// The rest of it.
    pub predicates: Vec<Predicate>,
}

/// An equality of two table columns, each of another side, and whether two NULLs are equal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OnKey {
    pub columns: [u32; 2],
    pub null_safe: bool,
}

/// [`plan_lowered`] of a query of a JOIN, and its ON: none for a query of one table.
pub fn plan_lowered_join<'a>(
    query: Query<'a>,
    written: &[super::SelectItem<'_>],
    columns: &[Column<'a>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>, JoinOn), PlanError> {
    let row_count = |value: u64| {
        u32::try_from(value)
            .map(u64::from)
            .map_err(|_| PlanError::Unsupported("LIMIT or OFFSET above 2^32 - 1"))
    };
    let query = &settled(query, columns);
    let fetch = query.limit.map(row_count).transpose()?;
    let skip = row_count(query.offset.unwrap_or(0))?;
    let limit = (fetch.is_some() || skip != 0).then_some(Limit { skip, fetch });
    let mut cols = Columns::new(columns);
    let on = match &query.from {
        Reads::Join(join) => join_on(join.on.as_ref(), &mut cols)?,
        Reads::Table(_) => JoinOn::default(),
    };
    let filter = match &query.where_ {
        Some(pred) => collect_filters(pred, &mut cols)?,
        None => Vec::new(),
    };
    let mut groups = Groups::new();
    for expr in &query.group_by {
        let id = cols.resolve(expr)?;
        let agg = &mut groups.agg;
        if agg.group_by.contains(&id) {
            continue;
        }
        if agg.group_by.len() >= MAX_GROUP_KEYS {
            return Err(PlanError::Unsupported("too many GROUP BY keys"));
        }
        agg.group_by.push(id);
    }

    let grouped = !groups.agg.group_by.is_empty();
    let aggregate_query = grouped || query.select.iter().any(|item| has_aggregate(&item.expr));
    if aggregate_query && query.select.iter().any(|item| has_window(&item.expr)) {
        return Err(PlanError::Unsupported(
            "a window function in a grouped or aggregate query",
        ));
    }
    // What each SELECT item, HAVING and each ORDER BY key read of a group. An aggregate's
    // index among the aggregates and values is known once every one of them has joined.
    let mut selected = Vec::new();
    // A row query's windows, and the columns each SELECT item is.
    let mut windows = Vec::new();
    let mut picked = Vec::with_capacity(query.select.len());
    for item in &query.select {
        if aggregate_query {
            selected.push(group_operand(&item.expr, &mut cols, &mut groups)?);
            continue;
        }
        picked.push(match &item.expr {
            star if star.is_star() => {
                let given = star.star_of(columns);
                Picked::First(given.map_or(0, <[_]>::len))
            }
            Expr::Window(window) => {
                windows.push(window::plan_window(window, &mut cols)?);
                Picked::One(RowColumn::Window(windows.len() - 1))
            }
            expr => Picked::One(RowColumn::Read(cols.resolve(expr)?)),
        });
    }
    match &query.having {
        None => {}
        Some(_) if !grouped => return Err(PlanError::Unsupported("HAVING without GROUP BY")),
        Some(having) => plan_having(having, &mut cols, &mut groups)?,
    }

    // An ungrouped aggregate is one row: its ORDER BY is a no-op.
    let order_by = match aggregate_query && !grouped {
        true => &[][..],
        false => &query.order_by[..],
    };
    let mut sort = Vec::new();
    let (mut ordered, mut ordered_rows) = (Vec::new(), Vec::new());
    for item in order_by {
        if grouped {
            ordered.push((group_operand(&item.expr, &mut cols, &mut groups)?, item));
            continue;
        }
        // A SELECT item orders by its column; any other expression, by the column it is.
        let column = match (query.select.iter().zip(&picked))
            .find(|(selected, _)| selected.expr == item.expr)
        {
            Some((_, Picked::One(column))) => *column,
            _ => RowColumn::Read(cols.resolve(&item.expr)?),
        };
        ordered_rows.push((column, item));
    }
    // A window's column follows every column the query computes.
    let first_window = (columns.len() + 1 + cols.computed.len()) as u32;
    let id = |column| match column {
        RowColumn::Read(id) => id,
        RowColumn::Window(at) => first_window + at as u32,
    };
    for (at, window) in windows.iter_mut().enumerate() {
        window.column = id(RowColumn::Window(at));
    }
    sort.extend(ordered_rows.into_iter().map(|(column, item)| SortKey {
        target: SortTarget::Column(id(column)),
        descending: item.desc,
        nulls_first: item.nulls_first,
    }));
    let picked: Vec<Range<u32>> = (picked.into_iter())
        .map(|picked| match picked {
            Picked::First(columns) => 0..columns as u32,
            Picked::One(column) => id(column)..id(column) + 1,
        })
        .collect();
    let mut select = Vec::new();
    for id in picked.iter().cloned().flatten() {
        if !select.contains(&id) {
            select.push(id);
        }
    }
    let aggregates = groups.agg.aggregates.len() as u32;
    let source = |operand| match operand {
        Operand::Key(at) => Some(OutputSource::Key(at)),
        Operand::Aggregate(at) => Some(OutputSource::Aggregate(at)),
        Operand::Computed(at) => Some(OutputSource::Aggregate(aggregates + at)),
        Operand::Int(_) | Operand::Float(_) => None,
    };
    for (operand, item) in ordered {
        let target = match source(operand) {
            Some(OutputSource::Key(at)) => SortTarget::Column(groups.agg.group_by[at as usize]),
            Some(OutputSource::Aggregate(at)) => SortTarget::Aggregate(at),
            _ => return Err(PlanError::Unsupported("ORDER BY a constant")),
        };
        sort.push(SortKey {
            target,
            descending: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    let selected = aggregate_query
        .then(|| {
            let not_grouped =
                PlanError::Unsupported("selected column is neither a key nor an aggregate");
            selected
                .into_iter()
                .map(|operand| {
                    let source = source(operand).ok_or(not_grouped)?;
                    Ok((source, groups.print(source, &cols)))
                })
                .collect()
        })
        .transpose()?;
    let output = output_items(&query.select, written, &cols, selected, &picked, &windows)?;
    let mut scanned: Vec<u32> = (filter.iter().chain(&on.predicates))
        .flat_map(Predicate::columns)
        .chain(on.keys.iter().flat_map(|key| key.columns))
        .collect();
    let agg = groups.agg;
    scanned.extend(&agg.group_by);
    scanned.extend(agg.aggregates.iter().filter_map(|agg| agg.column));
    scanned.extend((cols.computed.iter()).flat_map(|(column, _)| column.expr.inputs()));
    scanned.extend(&select);
    scanned.extend(windows.iter().flat_map(types::Window::inputs));
    scanned.extend(sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        SortTarget::Aggregate(_) => None,
    }));
    // A computed column is read through its inputs, and a window's is made after the scan.
    scanned.retain(|&id| (id as usize) < columns.len());
    scanned.sort_unstable();
    scanned.dedup();
    let body = if aggregate_query {
        Body::Aggregate(agg)
    } else {
        // A row query whose SELECT list is exactly the scanned columns needs no projection.
        let project = (!select.is_empty() && select != scanned).then_some(select);
        Body::Rows { project, windows }
    };
    let computed = cols.computed.into_iter().map(|(column, _)| column);
    let logical = WcolLogicalPlan {
        table: (query.from.table()).map_or_else(String::new, |table| table.0.to_string()),
        columns: scanned,
        computed: computed.collect(),
        filter,
        body,
        sort,
        limit,
    };
    Ok((logical, output, on))
}

/// A JOIN's ON, split into the keys it equates and the rest of its conjuncts, in order.
fn join_on(on: Option<&Expr<'_>>, cols: &mut Columns<'_, '_>) -> Result<JoinOn, PlanError> {
    let mut split = JoinOn::default();
    let mut conjuncts: Vec<_> = on.into_iter().collect();
    while let Some(conjunct) = conjuncts.pop() {
        match conjunct {
            Expr::And(left, right) => conjuncts.extend([&**right, &**left]),
            _ => match on_key(conjunct, cols) {
                Some(key) => split.keys.push(key),
                None => split.predicates.extend(collect_filters(conjunct, cols)?),
            },
        }
    }
    Ok(split)
}

/// Put a grouped query's HAVING in `groups`: a bound on a count, which partial groups can be
/// held to, or the value that keeps a group.
fn plan_having(
    having: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<(), PlanError> {
    let (mut bounded, mut aggregates, mut bound) =
        (cols.clone(), groups.agg.aggregates.clone(), None);
    match count_bound(having, &mut bounded, &mut aggregates, &mut bound) {
        Ok(()) => (*cols, groups.agg.aggregates, groups.agg.having) = (bounded, aggregates, bound),
        Err(PlanError::Unsupported(_)) => {}
        Err(other) => return Err(other),
    }
    // Any other HAVING keeps a group by its truth, once the group's values are final. So
    // does one beside a COUNT(DISTINCT), whose partials are pairs that no bound applies to.
    let distinct = (groups.agg.aggregates.iter()).any(|a| a.kind == AggKind::CountDistinct);
    if groups.agg.having.is_none() || distinct {
        groups.agg.keep = match group_operand(having, cols, groups)? {
            Operand::Computed(at) => Some(at),
            _ => return Err(PlanError::Unsupported("HAVING is not a comparison")),
        };
    }
    Ok(())
}

/// `plan` ordered as its LIMIT cuts it: after the query's own ORDER BY keys, every result
/// column in `SELECT` order, ascending with NULLs last, as DuckDB orders
/// `ORDER BY …, 1, 2, …, n`. Rows tied on all of them print the same, so the LIMIT keeps the
/// same rows whichever scan arrives first. Without a LIMIT, or an ORDER BY, the plan is as
/// written. A result column that is already a key adds nothing.
pub fn break_ties_at_limit(
    mut plan: WcolLogicalPlan,
    output: &[OutputItem],
) -> Result<WcolLogicalPlan, PlanError> {
    let limited = matches!(plan.limit, Some(Limit { fetch: Some(_), .. }));
    if !limited || plan.sort.is_empty() {
        return Ok(plan);
    }
    for item in output {
        let target = match item.source {
            OutputSource::Key(position) => plan
                .aggregate()
                .and_then(|agg| agg.group_by.get(position as usize))
                .map(|&column| SortTarget::Column(column))
                .ok_or(PlanError::Unsupported("result key is not a group key"))?,
            OutputSource::Aggregate(index) => SortTarget::Aggregate(index),
            OutputSource::Column(column) => SortTarget::Column(column),
        };
        if plan.sort.iter().all(|key| key.target != target) {
            plan.sort.push(SortKey {
                target,
                descending: false,
                nulls_first: false,
            });
        }
    }
    Ok(plan)
}

/// Result columns for the `SELECT` list, named as `written` names them: an aggregate query's
/// from `grouped`, each item's key or value and how it prints; a row query's, the column
/// `picked` gives each item (`*`, none, expands to all of the table's), some of `windows`.
fn output_items(
    select: &[super::SelectItem<'_>],
    written: &[super::SelectItem<'_>],
    cols: &Columns<'_, '_>,
    grouped: Option<Vec<(OutputSource, Print)>>,
    picked: &[Range<u32>],
    windows: &[types::Window],
) -> Result<Vec<OutputItem>, PlanError> {
    let columns = cols.table;
    let mut grouped = grouped.map(Vec::into_iter);
    let mut out = Vec::with_capacity(select.len());
    for (at, (item, written)) in select.iter().zip(written).enumerate() {
        let (source, print) = if let Some(sources) = &mut grouped {
            sources
                .next()
                .ok_or(PlanError::Unsupported("a SELECT item has no value"))?
        } else if item.expr.is_star() {
            for id in picked[at].clone() {
                let column = &columns[id as usize];
                out.push(OutputItem {
                    name: column.name.to_string(),
                    source: OutputSource::Column(id),
                    print: column.print,
                    number: cols.held_as(id),
                });
            }
            continue;
        } else {
            let id = picked[at].start;
            (OutputSource::Column(id), window::print(id, windows, cols))
        };
        let name = match (written.alias, &written.expr) {
            (Some(alias), _) => alias.0.to_string(),
            // A column is named as the table names it, however the query spells it.
            (
                None,
                Expr::Ident(Ident(name))
                | Expr::Qualified {
                    column: Ident(name),
                    ..
                },
            ) => find_column(name, columns)
                .map_or(*name, |id| columns[id as usize].name)
                .to_string(),
            (None, expr) => output_name(expr),
        };
        out.push(OutputItem {
            name,
            source,
            print,
            number: cols.number_kind(&item.expr),
        });
    }
    Ok(out)
}

/// DuckDB's column name for an unaliased expression: `count_star()`, `sum(a)`,
/// `count(DISTINCT a)`, `sum((a + 1))`.
pub(super) fn output_name(expr: &Expr<'_>) -> String {
    match expr {
        Expr::Star => "*".to_string(),
        Expr::Ident(Ident(name)) => name.to_string(),
        Expr::Qualified { table, column } => format!("{}.{}", table.0, column.0),
        Expr::Int(value) => value.to_string(),
        Expr::Number(number) => number.double().unwrap_or_default().to_string(),
        Expr::Str(value) => format!("'{value}'"),
        Expr::Agg {
            func: AggFn::Count,
            arg,
            ..
        } if matches!(arg.as_ref(), Expr::Star) => "count_star()".to_string(),
        Expr::Agg {
            func,
            distinct,
            arg,
        } => {
            let name = match func {
                AggFn::Count => "count",
                AggFn::Sum => "sum",
                AggFn::Avg => "avg",
                AggFn::Min => "min",
                AggFn::Max => "max",
                AggFn::ApproxDistinct => "approx_count_distinct",
            };
            let distinct = if *distinct { "DISTINCT " } else { "" };
            format!("{name}({distinct}{})", output_name(arg))
        }
        Expr::Window(window) => window::window_name(window),
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
                BinOp::Rem => "%",
                BinOp::Concat => "||",
            };
            format!("({} {op} {})", output_name(left), output_name(right))
        }
        Expr::Call { name, args } => {
            let args: Vec<String> = args.iter().map(output_name).collect();
            format!("{}({})", name.0.to_ascii_lowercase(), args.join(", "))
        }
        _ => "?column?".to_string(),
    }
}

/// `NULLIF(value, other)` as the `CASE` the scan computes: `value` where it differs from
/// `other`, or `other` is NULL, which a literal is not; else NULL.
fn null_if<'a>(value: &Expr<'a>, other: &Expr<'a>) -> Expr<'a> {
    let boxed = |expr: &Expr<'a>| Box::new(expr.clone());
    let (left, right) = (boxed(value), boxed(other));
    let differs = Expr::Compare {
        op: CmpOp::NotEq,
        left,
        right,
    };
    let when = match expr_to_literal(other) {
        Some(_) => differs,
        None => Expr::Or(Box::new(differs), Box::new(is_null(other, false))),
    };
    Expr::Case {
        branches: vec![(when, value.clone())],
        otherwise: None,
    }
}

/// `COALESCE(values, last)` as the `CASE` the scan computes: the first of `values` not NULL,
/// else `last`.
fn coalesce<'a>(values: &[Expr<'a>], last: &Expr<'a>) -> Expr<'a> {
    let branches = values
        .iter()
        .map(|value| (is_null(value, true), value.clone()));
    let otherwise = Some(Box::new(last.clone()));
    Expr::Case {
        branches: branches.collect(),
        otherwise,
    }
}

fn is_null<'a>(value: &Expr<'a>, negated: bool) -> Expr<'a> {
    Expr::IsNull {
        left: Box::new(value.clone()),
        negated,
    }
}

/// A row query's SELECT item or ORDER BY key: a column it reads or computes, or the column
/// its window at this index adds, numbered after every column it computes once they all are.
#[derive(Clone, Copy)]
enum RowColumn {
    Read(u32),
    Window(usize),
}

/// What a row query's SELECT item picks: one column, or the table's first so many, a `*`.
enum Picked {
    One(RowColumn),
    First(usize),
}

/// The columns a query reads, and those it computes from them ([`ColumnExpr`]): one for each
/// expression, numbered after the table's columns and the row id that follows them.
#[derive(Clone)]
struct Columns<'q, 'a> {
    table: &'q [Column<'a>],
    /// Each with the scale of the DECIMAL that its arithmetic gives, if it is one.
    computed: Vec<(Computed, Option<u8>)>,
}

impl<'q, 'a> Columns<'q, 'a> {
    fn new(table: &'q [Column<'a>]) -> Self {
        Self {
            table,
            computed: Vec::new(),
        }
    }

    /// The column `expr` is, if the query has it already.
    fn find(&self, expr: &Expr<'_>) -> Option<u32> {
        let mut probe = self.clone();
        let id = probe.resolve(expr).ok()?;
        (probe.computed.len() == self.computed.len()).then_some(id)
    }

    /// The text `expr` is on every row, where planning it settles that.
    fn constant_text(&self, expr: &Expr<'_>) -> Option<String> {
        let mut probe = self.clone();
        let id = probe.resolve(expr).ok()?;
        match probe.expr(id)? {
            ColumnExpr::Constant(Value::Text(text)) => Some(text.clone()),
            _ => None,
        }
    }

    /// The column `expr` is: a table column, or the column computing it, added if new.
    fn resolve(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        if let Expr::Number(number @ Number::Scaled { .. }) = expr {
            let (units, scale) = number.scaled().ok_or(scaled::PAST)?;
            return self.add_scaled(ColumnExpr::Constant(Value::Int(units)), Some(scale));
        }
        // A negated literal is the literal: `-1` is no arithmetic on a constant column. A
        // float is DuckDB's DOUBLE; DuckDB reads one written with a point as a DECIMAL, which
        // agrees with it to about 15 digits.
        match (expr, expr_to_literal(expr)) {
            (Expr::Binary { .. }, Some(Literal::Int(value))) => {
                return self.resolve(&Expr::Int(value))
            }
            (Expr::Binary { .. } | Expr::Number(_), Some(Literal::Float(bits))) => {
                return match f64::from_bits(bits).is_finite() {
                    true => self.add(ColumnExpr::Constant(Value::Float(bits))),
                    false => Err(PlanError::Unsupported("a number past DOUBLE's range")),
                };
            }
            _ => {}
        }
        let computed = match expr {
            Expr::Ident(_) | Expr::Qualified { .. } => return column_id(expr, self.table),
            Expr::Int(value) => ColumnExpr::Constant(Value::Int(*value)),
            Expr::Str(text) => ColumnExpr::Constant(Value::Text(text.to_string())),
            Expr::Binary { op, left, right } => {
                let op = match op {
                    BinOp::Add => ArithOp::Add,
                    BinOp::Sub => ArithOp::Sub,
                    BinOp::Mul => ArithOp::Mul,
                    BinOp::Div => ArithOp::Div,
                    BinOp::Rem => ArithOp::Rem,
                    BinOp::Concat => return self.concat(expr),
                };
                if op == ArithOp::Rem && self.jumping([&**left, &**right])? == NumberKind::Decimal {
                    // By 0 it is NULL, of a DECIMAL held in a double too, not the double's NaN.
                    return self.arithmetic(op, left, &null_if(right, &Expr::Int(0)));
                }
                return self.arithmetic(op, left, right);
            }
            // A truth as a value: 1 or 0.
            Expr::Compare { op, left, right } => {
                let (op, (left, right)) = (*op, self.comparands(left, right)?);
                ColumnExpr::Compare { op, left, right }
            }
            // DuckDB writes an integer's digits, and text is itself.
            Expr::Cast { expr: value, to } if casts_to_text(*to) => {
                let id = self.resolve(value)?;
                if self.ty(id) == Some(Type::Text) {
                    return Ok(id);
                }
                return self.concat(expr);
            }
            Expr::Cast { expr: time, to } if to.0.eq_ignore_ascii_case("date") => {
                return self.day(expr, time)
            }
            Expr::Cast { expr, to } => {
                let to = cast_to(*to).ok_or(PlanError::Unsupported(
                    "a cast but of a number to INTEGER, BIGINT or DOUBLE",
                ))?;
                let mut column = match to {
                    CastTo::Float => self.operand(expr)?,
                    _ => self.number(expr)?,
                };
                if let scale @ Some(_) = self.scale(column) {
                    return self.float(column, scale);
                }
                // DuckDB rounds a DECIMAL's tie away from zero, a DOUBLE's to even, as a cast does.
                if to != CastTo::Float && self.jumping([&**expr])? == NumberKind::Decimal {
                    column = self.add(ColumnExpr::Round { column, places: 0 })?;
                }
                ColumnExpr::Cast { column, to }
            }
            Expr::Call { name, args } => match (name.0.to_ascii_lowercase().as_str(), &args[..]) {
                // Integer seconds since the epoch, UTC, as the table stores them.
                ("todatetime", [seconds]) => return self.resolve_kind(seconds, ColumnKind::Number),
                ("extract", [Expr::Str(field), value]) => self.date(field, value, false)?,
                ("date_trunc", [Expr::Str(field), value]) => self.date(field, value, true)?,
                // DuckDB's `length` counts characters; its `strlen`, bytes.
                ("length" | "char_length" | "character_length", [text]) => ColumnExpr::CharLength {
                    text: self.resolve_kind(text, ColumnKind::Text)?,
                },
                ("strlen", [text]) => ColumnExpr::ByteLength {
                    text: self.resolve_kind(text, ColumnKind::Text)?,
                },
                ("floor", [value]) => {
                    self.jumping([value])?;
                    ColumnExpr::Floor {
                        column: self.number(value)?,
                    }
                }
                // DuckDB's ROUND of an integer is the integer.
                ("round", args) => {
                    let (value, places) = self.rounded(args)?;
                    let column = self.operand(value)?;
                    match self.scale(column) {
                        Some(scale) if i32::from(scale) <= places => return Ok(column),
                        Some(_) => return Err(PlanError::Unsupported(scaled::ROUNDED)),
                        None if self.ty(column) == Some(Type::Int) => return Ok(column),
                        None => {}
                    }
                    ColumnExpr::Round { column, places }
                }
                ("nullif", [value, other]) => return self.resolve(&null_if(value, other)),
                ("coalesce", [values @ .., last]) => return self.resolve(&coalesce(values, last)),
                ("mod", [left, right]) => {
                    return self.resolve(&Expr::Binary {
                        op: BinOp::Rem,
                        left: Box::new(left.clone()),
                        right: Box::new(right.clone()),
                    })
                }
                ("regexp_replace", [text, Expr::Str(pattern), Expr::Str(replacement)]) => {
                    Replace::new(pattern, replacement).map_err(|_| {
                        PlanError::Unsupported(
                            "a REGEXP_REPLACE pattern or rewrite the scan cannot run as RE2 does",
                        )
                    })?;
                    self.map_text(
                        text,
                        TextMap::RegexpReplace {
                            pattern: pattern.to_string(),
                            replacement: replacement.to_string(),
                        },
                    )?
                }
                ("lower" | "lcase", [text]) => self.map_text(text, TextMap::Lower)?,
                ("upper" | "ucase", [text]) => self.map_text(text, TextMap::Upper)?,
                ("trim", [text]) => self.map_text(text, TextMap::Trim)?,
                ("replace", [text, Expr::Str(from), Expr::Str(to)]) => {
                    let (from, to) = (from.to_string(), to.to_string());
                    self.map_text(text, TextMap::Replace { from, to })?
                }
                ("substring" | "substr", [text, Expr::Int(start), length @ ..]) => {
                    // DuckDB counts a start before the first code point from the end, and a
                    // negative length back from the start.
                    let start = u32::try_from(*start).ok().filter(|&start| start >= 1);
                    let length = match length {
                        [] => Some(None),
                        [Expr::Int(length)] => u32::try_from(*length).ok().map(Some),
                        _ => None,
                    };
                    let (Some(start), Some(length)) = (start, length) else {
                        return Err(PlanError::Unsupported(
                            "SUBSTRING but from a code point on, of a length",
                        ));
                    };
                    self.map_text(text, TextMap::Substring { start, length })?
                }
                (name, args) => return self.function(name, args),
            },
            Expr::Case {
                branches,
                otherwise,
            } => self.case(branches, otherwise.as_deref())?,
            _ => {
                return Err(PlanError::Unsupported(
                    "an expression the scan cannot compute",
                ))
            }
        };
        self.add(computed)
    }

    /// The column computing `expr`, added if new.
    fn add(&mut self, expr: ColumnExpr) -> Result<u32, PlanError> {
        self.add_scaled(expr, None)
    }

    /// [`Self::add`], of integers in units of 10^-`scale` if of any.
    fn add_scaled(&mut self, expr: ColumnExpr, scale: Option<u8>) -> Result<u32, PlanError> {
        let same = |(column, has): &&(Computed, _)| column.expr == expr && *has == scale;
        if let Some((found, _)) = self.computed.iter().find(same) {
            return Ok(found.id);
        }
        let id = u32::try_from(self.table.len() + 1 + self.computed.len())
            .map_err(|_| PlanError::Unsupported("too many columns"))?;
        self.computed.push((Computed { id, expr }, scale));
        Ok(id)
    }

    /// What computes column `id`, and the scale it was added with.
    fn added(&self, id: u32) -> Option<&(Computed, Option<u8>)> {
        self.computed.iter().find(|(column, _)| column.id == id)
    }

    fn expr(&self, id: u32) -> Option<&ColumnExpr> {
        self.added(id).map(|(column, _)| &column.expr)
    }

    /// The text `expr` joins with `||`, or an integer it casts to text: one text column
    /// between constants maps its values, once a dictionary entry; others join row by row.
    fn concat(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let mut parts = Vec::new();
        self.parts(expr, &mut parts)?;
        let text = |parts: &[Part]| -> String {
            (parts.iter())
                .map(|part| match part {
                    Part::Text(text) => text.as_str(),
                    Part::Column(_) => "",
                })
                .collect()
        };
        let columns: Vec<(usize, u32)> = (parts.iter().enumerate())
            .filter_map(|(at, part)| match *part {
                Part::Column(id) => Some((at, id)),
                Part::Text(_) => None,
            })
            .collect();
        let expr = match columns[..] {
            [] => ColumnExpr::Constant(Value::Text(text(&parts))),
            [(at, column)] if self.ty(column) == Some(Type::Text) => {
                let (before, after) = (text(&parts[..at]), text(&parts[at + 1..]));
                if before.is_empty() && after.is_empty() {
                    return Ok(column);
                }
                let map = TextMap::Affix { before, after };
                ColumnExpr::MapText { text: column, map }
            }
            _ => {
                let mut ids = Vec::with_capacity(parts.len());
                for part in parts {
                    ids.push(match part {
                        Part::Column(id) => id,
                        Part::Text(text) => self.add(ColumnExpr::Constant(Value::Text(text)))?,
                    });
                }
                ColumnExpr::Concat { parts: ids }
            }
        };
        self.add(expr)
    }

    /// The parts `expr` joins onto `parts`, constants run together: each text or an integer.
    fn parts(&mut self, expr: &Expr<'_>, parts: &mut Vec<Part>) -> Result<(), PlanError> {
        match expr {
            Expr::Binary {
                op: BinOp::Concat,
                left,
                right,
            } => {
                self.parts(left, parts)?;
                self.parts(right, parts)
            }
            Expr::Cast { expr: value, to } if casts_to_text(*to) => self.parts(value, parts),
            Expr::Str(text) => {
                match parts.last_mut() {
                    Some(Part::Text(last)) => last.push_str(text),
                    _ if text.is_empty() => {}
                    _ => parts.push(Part::Text(text.to_string())),
                }
                Ok(())
            }
            _ => {
                let id = self.resolve(expr)?;
                match self.ty(id) {
                    Some(Type::Int | Type::Text) => {
                        parts.push(Part::Column(id));
                        Ok(())
                    }
                    _ => Err(PlanError::Unsupported("|| of a float, truth or date")),
                }
            }
        }
    }

    /// [`Self::resolve`] of an expression that must be of `kind`, and plain: a function of a
    /// column printing its own way would take its stored integer or bytes for its value.
    fn resolve_kind(&mut self, expr: &Expr<'_>, kind: ColumnKind) -> Result<u32, PlanError> {
        let id = self.resolve(expr)?;
        if self.kind(id) != Some(kind) {
            Err(PlanError::Unsupported("an argument of the wrong type"))
        } else if self.print(id) != Print::Plain {
            Err(PlanError::Unsupported(TYPED))
        } else {
            Ok(id)
        }
    }

    /// DuckDB's `EXTRACT(field FROM value)`, or its `DATE_TRUNC('field', value)` (`trunc`), of
    /// a DATE or TIMESTAMP; or the minute of an integer of seconds since the epoch, UTC, as
    /// ClickBench's `toDateTime` reads one.
    fn date(
        &mut self,
        field: &str,
        value: &Expr<'_>,
        trunc: bool,
    ) -> Result<ColumnExpr, PlanError> {
        let field = field.to_ascii_lowercase();
        if field == "epoch" && !trunc {
            return self.epoch(value);
        }
        let field = day::field(&field).ok_or(PlanError::Unsupported(
            "a date field but year, quarter, month, week, day, a day's number, hour, minute, \
             second and epoch",
        ))?;
        let column = self.resolve(value)?;
        let ticks = match self.print(column) {
            Print::Date => Ticks::Days,
            Print::Timestamp { unit, .. } => Ticks::Of(unit),
            Print::Plain if field == DateField::Minute && self.ty(column) == Some(Type::Int) => {
                return Ok(match trunc {
                    true => ColumnExpr::TruncMinute { seconds: column },
                    false => ColumnExpr::MinuteOfHour { seconds: column },
                });
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "a date field of other than a date or time",
                ))
            }
        };
        Ok(match trunc {
            true => ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            },
            false => ColumnExpr::DatePart {
                column,
                field,
                ticks,
            },
        })
    }

    /// [`Self::resolve`] of a number arithmetic reads: an integer or a float, not a truth.
    fn number(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let id = self.resolve_kind(expr, ColumnKind::Number)?;
        match self.ty(id) {
            Some(Type::Int | Type::Float) => Ok(id),
            _ => Err(PlanError::Unsupported(
                "arithmetic of a table's floats or truths",
            )),
        }
    }

    /// Each value of text `expr` mapped by `map`.
    fn map_text(&mut self, expr: &Expr<'_>, map: TextMap) -> Result<ColumnExpr, PlanError> {
        let text = self.resolve_kind(expr, ColumnKind::Text)?;
        Ok(ColumnExpr::MapText { text, map })
    }

    /// The type of column `id`'s values, a table's or a computed one; none for a table column
    /// that prints its own way, or of truths.
    fn ty(&self, id: u32) -> Option<Type> {
        if self.print(id) != Print::Plain {
            return None;
        }
        match self.table.get(id as usize) {
            Some(column) if column.kind == ColumnKind::Text => Some(Type::Text),
            Some(column) if column.float.is_some() => Some(Type::Float),
            Some(column) => column.integer.then_some(Type::Int),
            None => self.expr(id).map(ColumnExpr::ty),
        }
    }

    /// How column `id` prints: a table's as its type does; the start of a date or time as
    /// the TIMESTAMP DuckDB's `DATE_TRUNC` gives, in its input's unit or a DATE's seconds; a
    /// TIMESTAMP cast to a DATE as that; a `CASE` as its values, which print alike but for an
    /// always NULL one; any other computed column plain.
    fn print(&self, id: u32) -> Print {
        if let Some(column) = self.table.get(id as usize) {
            return column.print;
        }
        if let Some(&(_, Some(scale))) = self.added(id) {
            return Print::Decimal { scale };
        }
        match self.expr(id) {
            Some(&ColumnExpr::DateTrunc { column, .. }) => match self.print(column) {
                Print::Date => Print::Timestamp {
                    unit: TimeUnit::Seconds,
                    utc: false,
                },
                print => print,
            },
            Some(ColumnExpr::Cast {
                to: CastTo::Date(_),
                ..
            }) => Print::Date,
            Some(ColumnExpr::Case {
                branches,
                otherwise,
                ..
            }) => (branches.iter().map(|branch| branch.then).chain(*otherwise))
                .map(|value| self.print(value))
                .find(|&print| print != Print::Plain)
                .unwrap_or(Print::Plain),
            _ => Print::Plain,
        }
    }

    /// What column `id` holds, a table's or a computed one.
    fn kind(&self, id: u32) -> Option<ColumnKind> {
        column_kind(id, self.table).or_else(|| self.expr(id).map(ColumnExpr::kind))
    }
}

/// What DuckDB's type `to` is, of those a cast of a number makes.
/// A part of a `||`: constant text, or a column of text or integers.
enum Part {
    Text(String),
    Column(u32),
}

/// Whether a cast to type `to` is DuckDB's VARCHAR, by one of its names.
pub(super) fn casts_to_text(Ident(to): Ident<'_>) -> bool {
    ["varchar", "text", "string", "char", "bpchar"]
        .iter()
        .any(|name| to.eq_ignore_ascii_case(name))
}

pub(super) fn cast_to(Ident(to): Ident<'_>) -> Option<CastTo> {
    match to.to_ascii_lowercase().as_str() {
        "integer" | "int" | "int4" | "signed" => Some(CastTo::Int32),
        "bigint" | "int8" | "long" => Some(CastTo::Int64),
        "double" | "float8" => Some(CastTo::Float),
        _ => None,
    }
}

fn column_kind(id: u32, columns: &[Column<'_>]) -> Option<ColumnKind> {
    columns.get(id as usize).map(|column| column.kind)
}

/// How column `id` prints: a computed column, plainly.
/// The table column `name` names, as DuckDB names columns: in its own spelling or with any of
/// its ASCII letters in the other case. A name more than one column answers to is the request's
/// mistake, though one of them is spelt so: DuckDB renames the later one as it reads the file.
fn find_column(name: &str, columns: &[Column<'_>]) -> Result<u32, PlanError> {
    let mut named = (0..)
        .zip(columns)
        .filter(|(_, column)| same_name(Ident(column.name), Ident(name)));
    match (named.next(), named.next()) {
        (Some((id, _)), None) => Ok(id),
        (None, _) => Err(PlanError::UnknownColumn),
        (Some(_), Some(_)) => Err(PlanError::AmbiguousColumn),
    }
}

fn expr_to_col_name<'a>(expr: &'a Expr<'a>) -> Option<&'a str> {
    match expr {
        Expr::Ident(Ident(name)) => Some(*name),
        _ => None,
    }
}

fn expr_to_col_id(expr: &Expr, columns: &[Column<'_>]) -> Option<u32> {
    find_column(expr_to_col_name(expr)?, columns).ok()
}

/// The table column `expr` names, in a join qualified with its side's name.
fn column_id(expr: &Expr<'_>, columns: &[Column<'_>]) -> Result<u32, PlanError> {
    let (table, name) = match *expr {
        Expr::Ident(Ident(name)) => return find_column(name, columns),
        Expr::Qualified { table, column } => (table, column.0),
        _ => return Err(PlanError::UnknownColumn),
    };
    let of_side = |column: &Column<'_>| column.side.is_some_and(|own| same_name(Ident(own), table));
    let first = columns.iter().position(of_side);
    let first = first.ok_or(PlanError::UnknownTable)?;
    let count = columns[first..].iter().take_while(|c| of_side(c)).count();
    Ok(first as u32 + find_column(name, &columns[first..first + count])?)
}

/// A literal, kept exact: an integer above 2^53 must not round through `f64`.
pub(super) fn expr_to_literal(expr: &Expr<'_>) -> Option<Literal> {
    match expr {
        Expr::Int(value) => Some(Literal::Int(*value)),
        Expr::Number(number) => number.double().map(Literal::float),
        Expr::Str(value) => Some(Literal::Text(value.to_string())),
        Expr::Binary {
            op: BinOp::Sub,
            left,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Int(0), Expr::Int(value)) => value.checked_neg().map(Literal::Int),
            // A subquery's DECIMAL negated is a DECIMAL's arithmetic.
            (Expr::Int(0), Expr::Number(number)) if !matches!(number, Number::Scaled { .. }) => {
                // Only a DOUBLE's zero has a sign.
                let zero = if number.is_double() { -0.0 } else { 0.0 };
                number.double().map(|value| Literal::float(zero - value))
            }
            _ => None,
        },
        _ => None,
    }
}

fn agg_kind(func: AggFn) -> AggKind {
    match func {
        AggFn::Count => AggKind::Count,
        AggFn::Sum => AggKind::Sum,
        AggFn::Avg => AggKind::Avg,
        AggFn::Min => AggKind::Min,
        AggFn::Max => AggKind::Max,
        AggFn::ApproxDistinct => AggKind::ApproxDistinct,
    }
}

/// The aggregate `func(arg)`, of distinct values when `distinct`.
fn aggregate_of(
    func: AggFn,
    arg: &Expr,
    distinct: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<AggExpr, PlanError> {
    if matches!((func, arg), (AggFn::Count, Expr::Star)) {
        return Ok(AggExpr {
            column: None,
            kind: AggKind::CountStar,
            offset: 0,
        });
    }
    let (column, offset) =
        agg_arg(arg, cols)?.ok_or(PlanError::Unsupported("aggregate argument is not a column"))?;
    let kind = if distinct && matches!(func, AggFn::Count) {
        AggKind::CountDistinct
    } else {
        agg_kind(func)
    };
    // A sum of dates means nothing its integer does.
    match (cols.print(column), kind) {
        (Print::Plain, _) => {}
        (Print::Decimal { .. }, _) | (_, AggKind::Min | AggKind::Max) => {}
        (_, AggKind::Sum | AggKind::Avg) => return Err(PlanError::Unsupported(TYPED)),
        (_, AggKind::Count | AggKind::CountDistinct | AggKind::CountStar) => {}
        (_, AggKind::ApproxDistinct) => {}
    }
    // Text aggregates stay in the plan; executors reject what they cannot run.
    Ok(AggExpr {
        column: Some(column),
        kind,
        offset,
    })
}

/// Narrow `bound` to the groups HAVING `expr` keeps: a conjunction of comparisons of one
/// COUNT with integers. Its count joins `aggregates` if it is not among them.
fn count_bound(
    expr: &Expr,
    cols: &mut Columns<'_, '_>,
    aggregates: &mut Vec<AggExpr>,
    bound: &mut Option<CountBound>,
) -> Result<(), PlanError> {
    let (count, op, value) = match expr {
        Expr::And(left, right) => {
            count_bound(left, cols, aggregates, bound)?;
            return count_bound(right, cols, aggregates, bound);
        }
        Expr::Compare { op, left, right } => match (left.as_ref(), right.as_ref()) {
            (count @ Expr::Agg { .. }, value) => (count, *op, value),
            (value, count @ Expr::Agg { .. }) => (count, op.mirror(), value),
            _ => {
                return Err(PlanError::Unsupported(
                    "HAVING compares a count with an integer",
                ))
            }
        },
        _ => return Err(PlanError::Unsupported("HAVING is not a comparison")),
    };
    let (
        Expr::Agg {
            func,
            arg,
            distinct,
        },
        Some(Literal::Int(value)),
    ) = (count, expr_to_literal(value))
    else {
        return Err(PlanError::Unsupported(
            "HAVING compares a count with an integer",
        ));
    };
    let aggregate = aggregate_of(*func, arg, *distinct, cols)?;
    if !matches!(aggregate.kind, AggKind::Count | AggKind::CountStar) {
        return Err(PlanError::Unsupported(
            "HAVING over an aggregate other than COUNT",
        ));
    }
    let index = add_new(aggregates, aggregate) as usize;
    let (min, max) = counts_where(op, value)?;
    *bound = Some(match *bound {
        None => CountBound {
            aggregate: index,
            min,
            max,
        },
        Some(had) if had.aggregate == index => CountBound {
            min: had.min.max(min),
            max: had.max.min(max),
            ..had
        },
        Some(_) => return Err(PlanError::Unsupported("HAVING over more than one count")),
    });
    Ok(())
}

/// The counts `count op value` holds for, inclusive: `(1, 0)`, none, when no count does.
fn counts_where(op: CmpOp, value: i64) -> Result<(u64, u64), PlanError> {
    const NONE: (u64, u64) = (1, 0);
    let count = u64::try_from(value);
    Ok(match op {
        CmpOp::Gt => (count.map_or(0, |count| count + 1), u64::MAX),
        CmpOp::GtEq => (count.unwrap_or(0), u64::MAX),
        CmpOp::Lt => count
            .ok()
            .and_then(|count| count.checked_sub(1))
            .map_or(NONE, |below| (0, below)),
        CmpOp::LtEq => count.map_or(NONE, |count| (0, count)),
        CmpOp::Eq => count.map_or(NONE, |count| (count, count)),
        CmpOp::NotEq => return Err(PlanError::Unsupported("HAVING count <> n")),
    })
}

/// Adds `item` to `items` if it is new; its index there.
fn add_new<T: PartialEq>(items: &mut Vec<T>, item: T) -> u32 {
    let index = items.iter().position(|have| *have == item);
    let index = index.unwrap_or_else(|| {
        items.push(item);
        items.len() - 1
    });
    index as u32
}

/// `SUM(x + k)`, `SUM(k + x)` or `SUM(x - k)` of an integer column `x` and an integer `k`
/// that is not 0 and that an offset holds ([`offset_arg`]), as `x` and `k`. Its offset adds
/// `k` once per value to the sum, which is `SUM(x) + k * COUNT(x)` in `i128`, NULL where
/// `SUM(x)` is: every such sum of one `x` shares its SUM and COUNT ([`AddMultiple`]). A larger
/// `k` stays a computed column, whose sums fail where `x + k` passes `x`'s width.
fn sum_plus(func: AggFn, arg: &Expr<'_>, columns: &[Column<'_>]) -> Option<(u32, i8)> {
    let (column, offset) = offset_arg(arg, columns)?;
    let column_of = columns.get(column as usize)?;
    let plain_integer = column_of.integer && column_of.print == Print::Plain;
    (func == AggFn::Sum && plain_integer && offset != 0).then_some((column, offset))
}

/// `SUM(x)` and `COUNT(x)` of column `x`.
fn sum_and_count(column: u32) -> [AggExpr; 2] {
    [AggKind::Sum, AggKind::Count].map(|kind| AggExpr {
        kind,
        column: Some(column),
        offset: 0,
    })
}

/// The column an aggregate reads, and the small integer it adds to each value (`MIN(x + 1)`,
/// or `SUM(x + 1)` of a float `x`, adds it to the result, where a computed column per offset
/// would not): a computed column, added if new, when it is any other expression.
fn agg_arg(expr: &Expr, cols: &mut Columns<'_, '_>) -> Result<Option<(u32, i8)>, PlanError> {
    if let Some((column, offset)) = offset_arg(expr, cols.table) {
        if offset == 0 || cols.print(column) == Print::Plain {
            return Ok(Some((column, offset)));
        }
    }
    match expr {
        Expr::Star => Ok(None),
        _ => cols.resolve(expr).map(|id| Some((id, 0))),
    }
}

fn offset_arg(expr: &Expr, columns: &[Column<'_>]) -> Option<(u32, i8)> {
    match expr {
        Expr::Ident(_) => expr_to_col_id(expr, columns).map(|id| (id, 0)),
        Expr::Binary { op, left, right } => {
            let (id, offset) = match (op, left.as_ref(), right.as_ref()) {
                (BinOp::Add, Expr::Ident(_), Expr::Int(k)) => (expr_to_col_id(left, columns)?, *k),
                (BinOp::Sub, Expr::Ident(_), Expr::Int(k)) => (expr_to_col_id(left, columns)?, -*k),
                (BinOp::Add, Expr::Int(k), Expr::Ident(_)) => (expr_to_col_id(right, columns)?, *k),
                _ => return None,
            };
            if offset < i8::MIN as i64 || offset > i8::MAX as i64 {
                return None;
            }
            Some((id, offset as i8))
        }
        _ => None,
    }
}

/// What a grouped query's `expr` reads of each group: a key, an aggregate, a number, or a
/// value computed from them ([`Apply`]), its aggregates and values joining `agg` if new.
fn group_operand(
    expr: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    groups: &mut Groups,
) -> Result<Operand, PlanError> {
    if let Expr::Agg {
        func,
        arg,
        distinct,
    } = expr
    {
        let Some((column, offset)) = sum_plus(*func, arg, cols.table) else {
            let aggregate = aggregate_of(*func, arg, *distinct, cols)?;
            let operand = Operand::Aggregate(add_new(&mut groups.agg.aggregates, aggregate));
            // The average of a DECIMAL's units is a double, and so is that of its values.
            return match (func, aggregate.column.and_then(|id| cols.scale(id))) {
                (AggFn::Avg, Some(scale @ 1..)) => groups.float(operand, Held::Decimal(scale)),
                _ => Ok(operand),
            };
        };
        let [base, times] = sum_and_count(column).map(|a| add_new(&mut groups.agg.aggregates, a));
        let value = GroupValue::AddMultiple(AddMultiple {
            base,
            times,
            factor: offset.into(),
        });
        return Ok(groups.add(value, Held::Int));
    }
    if let Some(key) =
        (cols.find(expr)).and_then(|id| groups.agg.group_by.iter().position(|&k| k == id))
    {
        return Ok(Operand::Key(key as u32));
    }
    if let Expr::Number(number) = expr {
        if let Some((units, scale)) = number.scaled() {
            return Ok(groups.add(GroupValue::Constant(units), Held::Decimal(scale)));
        }
    }
    match expr_to_literal(expr) {
        Some(Literal::Int(value)) => return Ok(Operand::Int(value)),
        Some(Literal::Float(bits)) => return Ok(Operand::Float(bits)),
        Some(_) => {
            return Err(PlanError::Unsupported(
                "text in an expression over aggregates",
            ))
        }
        None => {}
    }
    let (op, left, right) = match expr {
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Add => ValueOp::Add,
                BinOp::Sub => ValueOp::Sub,
                BinOp::Mul => ValueOp::Mul,
                BinOp::Div => ValueOp::Div,
                BinOp::Rem => return Err(PlanError::Unsupported("% over aggregates")),
                BinOp::Concat => return Err(PlanError::Unsupported("|| over aggregates")),
            };
            (op, left, right)
        }
        Expr::Cast { expr: value, to } => {
            if cast_to(*to) != Some(CastTo::Float) {
                return Err(PlanError::Unsupported(
                    "a cast over aggregates but to DOUBLE",
                ));
            }
            let value = group_operand(value, cols, groups)?;
            return groups.cast_float(value, cols);
        }
        Expr::Compare { op, left, right } => (ValueOp::Compare(*op), left, right),
        Expr::And(..) | Expr::Or(..) => {
            // In a loop: a HAVING may have a thousand terms.
            let and = matches!(expr, Expr::And(..));
            let terms = chain(expr, |expr| match expr {
                Expr::And(left, right) if and => Some((left, right)),
                Expr::Or(left, right) if !and => Some((left, right)),
                _ => None,
            });
            let op = if and { ValueOp::And } else { ValueOp::Or };
            let mut all = group_operand(terms[0], cols, groups)?;
            for term in &terms[1..] {
                let operands = [all, group_operand(term, cols, groups)?];
                all = groups.combine(op, operands, [None; 2], cols)?;
            }
            return Ok(all);
        }
        Expr::Call { name, args } if name.0.eq_ignore_ascii_case("round") => {
            let (value, places) = cols.rounded(args)?;
            let value = group_operand(value, cols, groups)?;
            return groups.round(value, places, cols);
        }
        Expr::Call { name, args } if name.0.eq_ignore_ascii_case("nullif") => {
            let [value, other] = &args[..] else {
                return Err(PlanError::Invalid("NULLIF of other than two values"));
            };
            return groups.compute(ValueOp::NullIf, value, other, cols);
        }
        // COALESCE(a, b, c) is COALESCE(a, COALESCE(b, c)).
        Expr::Call { name, args } if name.0.eq_ignore_ascii_case("coalesce") => {
            let Some((last, values)) = args.split_last() else {
                return Err(PlanError::Invalid("COALESCE of no value"));
            };
            let (mut rest, mut written) = (group_operand(last, cols, groups)?, literal(last));
            for value in values.iter().rev() {
                let operands = [group_operand(value, cols, groups)?, rest];
                let literals = [literal(value), written.take()];
                rest = groups.combine(ValueOp::Coalesce, operands, literals, cols)?;
            }
            return Ok(rest);
        }
        Expr::Ident(_) | Expr::Qualified { .. } => {
            return Err(PlanError::Unsupported(
                "selected column is neither a key nor an aggregate",
            ))
        }
        _ => {
            return Err(PlanError::Unsupported(
                "an expression over aggregates WCOL cannot compute",
            ))
        }
    };
    groups.compute(op, left, right, cols)
}

/// Whether `expr` aggregates: a SELECT item that does is a value of the one group of an
/// aggregate without GROUP BY. A window's function is no aggregate of the rows.
pub(super) fn has_aggregate(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Agg { .. } => true,
        Expr::Window(_) => false,
        _ => children(expr).into_iter().any(has_aggregate),
    }
}

/// `conjunct` of a JOIN's ON as a key part: an equality of a table column of each side, of one
/// type, whose stored values are then equal where the values are.
fn on_key(conjunct: &Expr<'_>, cols: &Columns<'_, '_>) -> Option<OnKey> {
    let (left, right, null_safe) = match conjunct {
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } => (left, right, false),
        Expr::NotDistinct { left, right } => (left, right, true),
        _ => return None,
    };
    let column = |expr: &Expr<'_>| {
        let id = cols.find(expr)?;
        Some((id, cols.table.get(id as usize)?))
    };
    let ((left, a), (right, b)) = (column(left)?, column(right)?);
    let alike = (a.kind, a.print) == (b.kind, b.print);
    (a.side != b.side && alike).then_some(OnKey {
        columns: [left, right],
        null_safe,
    })
}

/// The terms of the chain `first` is, in order: `link` gives the two sides of a link. The
/// parser builds one left-deep, so it is walked in a loop.
fn chain<'e, 'a>(
    first: &'e Expr<'a>,
    link: impl Fn(&'e Expr<'a>) -> Option<(&'e Expr<'a>, &'e Expr<'a>)>,
) -> Vec<&'e Expr<'a>> {
    let mut terms = Vec::new();
    let mut rest = first;
    while let Some((left, right)) = link(rest) {
        terms.push(right);
        rest = left;
    }
    terms.push(rest);
    terms.reverse();
    terms
}

/// `pred`'s conjunction: predicates on the columns, a table's or computed ones, that `cols`
/// resolves its operands to.
fn collect_filters(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<Vec<Predicate>, PlanError> {
    let terms = terms(pred);
    let mut out = Vec::with_capacity(terms.len());
    for term in terms {
        collect_filter(term, cols, &mut out)?;
    }
    Ok(out)
}

fn collect_filter(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
    out: &mut Vec<Predicate>,
) -> Result<(), PlanError> {
    match pred {
        Expr::And(..) => out.extend(collect_filters(pred, cols)?),
        // NULL, a subquery's answer without a row, compares as NULL: so does its negation.
        Expr::Compare { left, right, .. } if matches!(**right, Expr::Null) => {
            out.extend(no_row(cols.resolve(left)?))
        }
        Expr::Compare { left, right, .. } if matches!(**left, Expr::Null) => {
            out.extend(no_row(cols.resolve(right)?))
        }
        Expr::Compare { op, left, right } => out.extend(cols.comparison(*op, left, right)?),
        Expr::In {
            left,
            values,
            negated,
        } => {
            let column = cols.resolve(left)?;
            // A subquery's rows may be none or hold a NULL. As SQL has it, IN of none holds for
            // no row and NOT IN of none for every row, NULL's too; with a NULL among them, IN
            // holds only where a value matches, and NOT IN for no row.
            let null = values.iter().any(|value| matches!(value, Expr::Null));
            match (values.is_empty(), null, *negated) {
                (true, _, false) | (_, true, true) => {
                    out.extend(no_row(column));
                    return Ok(());
                }
                (true, _, true) => {
                    let [null, not_null] = no_row(column);
                    out.push(Predicate::Or(vec![vec![null], vec![not_null]]));
                    return Ok(());
                }
                _ => {}
            }
            // A value the column cannot hold matches no row.
            let values = (values.iter())
                .filter(|value| !matches!(value, Expr::Null))
                .map(|value| match column_literal(value, column, cols)? {
                    ColumnLiteral::Plain(value) => Ok(Some(value)),
                    ColumnLiteral::Scaled(value) => Ok(value.value().map(Literal::Int)),
                })
                .filter_map(Result::transpose)
                .collect::<Result<Vec<_>, PlanError>>()?;
            out.push(Predicate::In {
                column,
                values,
                negated: *negated,
            });
        }
        Expr::Like {
            left,
            pattern,
            negated,
        } => out.extend(like(left, pattern, *negated, cols)?),
        Expr::IsNull { left, negated } => {
            out.push(Predicate::IsNull {
                column: cols.resolve(left)?,
                negated: *negated,
            });
        }
        Expr::Or(..) => out.extend(disjunction(pred, cols)?),
        Expr::Call { .. } => out.push(matching(pred, false, cols)?),
        // NOT of a pattern's match, NULL on NULL as the match is.
        Expr::Not(call) => out.push(matching(call, true, cols)?),
        // Anything else (functions, arithmetic, bare columns) is not a predicate we can run;
        // dropping it would silently widen the result.
        _ => return Err(PlanError::Unsupported("predicate")),
    }
    Ok(())
}

/// The two predicates of `column` no row passes together: it is NULL, and it is not. Each
/// alone, as an OR's branch, is one every row passes.
fn no_row(column: u32) -> [Predicate; 2] {
    [false, true].map(|negated| Predicate::IsNull { column, negated })
}

/// `text [NOT] LIKE pattern`, of a pattern that is one text for every row, or NULL.
fn like(
    text: &Expr<'_>,
    pattern: &Expr<'_>,
    negated: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<Vec<Predicate>, PlanError> {
    let column = text_column(text, cols)?;
    if matches!(pattern, Expr::Null) {
        return Ok(no_row(column).into());
    }
    let pattern = cols.constant_text(pattern).ok_or(PlanError::Unsupported(
        "LIKE of a pattern that differs from row to row",
    ))?;
    Ok(vec![Predicate::Like {
        column,
        pattern,
        negated,
    }])
}

/// The text column `expr` is, which a pattern tests: DuckDB tests no number, and no kernel
/// runs one. Nor does it test a column printing its own way, whose stored integer or bytes
/// are not the text it prints.
fn text_column(expr: &Expr<'_>, cols: &mut Columns<'_, '_>) -> Result<u32, PlanError> {
    let column = cols.resolve(expr)?;
    if cols.print(column) != Print::Plain {
        return Err(PlanError::Unsupported(TYPED));
    }
    match cols.kind(column) {
        Some(ColumnKind::Text) => Ok(column),
        _ => Err(PlanError::TextForNumber),
    }
}

/// A text column matching a string pattern, by DuckDB's function of it: `regexp_matches` (`~`)
/// finds a regular expression in the text, and `regexp_full_match` (SIMILAR TO) matches all of
/// it, each with DuckDB's options; `contains`, `starts_with` and `ends_with` find a text; `~~*`
/// is ILIKE, `~~~` GLOB and `like_escape` LIKE with an ESCAPE. NULL on NULL, so `negated` keeps
/// no NULL either. A pattern LIKE's kernels run is planned as LIKE, which the scan fuses. Any
/// other is a regular expression, parsed as written, since a full match's wrapping could close
/// what it leaves open, and compiled as wrapped, so that one the executor cannot run fails
/// planning.
fn matching(
    call: &Expr<'_>,
    negated: bool,
    cols: &mut Columns<'_, '_>,
) -> Result<Predicate, PlanError> {
    let Expr::Call { name, args } = call else {
        return Err(PlanError::Unsupported("predicate"));
    };
    let (text, pattern, options) = match &args[..] {
        [text, Expr::Str(pattern)] => (text, pattern.as_ref(), ""),
        [text, Expr::Str(pattern), Expr::Str(options)] => {
            (text, pattern.as_ref(), options.as_ref())
        }
        _ => return Err(PlanError::Unsupported("a function that is not a predicate")),
    };
    let name = name.0.to_ascii_lowercase();
    let full = !matches!(
        name.as_str(),
        "regexp_matches" | "contains" | "starts_with" | "prefix" | "ends_with" | "suffix"
    );
    let (pattern, flags) = match (name.as_str(), options) {
        ("contains", "") => (escaped(pattern), "(?s)"),
        ("starts_with" | "prefix", "") => (format!("^{}", escaped(pattern)), "(?s)"),
        ("ends_with" | "suffix", "") => (format!("{}$", escaped(pattern)), "(?s)"),
        ("regexp_matches" | "regexp_full_match", _) => regex_options(pattern, options)?,
        ("like_escape", _) => (escaped_like_regex(pattern, options)?, "(?s)"),
        ("~~*", "") => (like_regex(pattern), "(?is)"),
        // GLOB's `*` is LIKE's `%`; its `?`, `[` and `\` match bytes and sets LIKE has not.
        ("~~~", "") if !pattern.contains(['?', '[', '\\', '%', '_']) => {
            return Ok(Predicate::Like {
                column: text_column(text, cols)?,
                pattern: pattern.replace('*', "%"),
                negated,
            });
        }
        ("~~~", "") => {
            return Err(PlanError::Unsupported(
                "GLOB with ?, [ or \\, or LIKE's % or _",
            ))
        }
        _ => return Err(PlanError::Unsupported("a function that is not a predicate")),
    };
    let column = text_column(text, cols)?;
    if !parses(&pattern) {
        return Err(PlanError::Invalid(
            "a regular expression that does not parse",
        ));
    }
    if !flags.contains('i') {
        if let Some(pattern) = like_of(&pattern, full) {
            return Ok(Predicate::Like {
                column,
                pattern,
                negated,
            });
        }
    }
    let pattern = match full {
        true => format!("{flags}^(?:{pattern})$"),
        false => format!("{flags}{pattern}"),
    };
    Regex::new(&pattern).map_err(|_| {
        PlanError::Unsupported("a regular expression the scan cannot run as RE2 does")
    })?;
    Ok(Predicate::Regex {
        column,
        pattern,
        negated,
    })
}

/// `pattern` with DuckDB's regex `options`, and the flags they set: `i` ignores case and `c`
/// does not; `s` lets `.` match a line break and `m`, `n` and `p` do not, the last of each
/// winning; `l` reads the pattern as text, each character itself. `g` is REGEXP_REPLACE's alone.
fn regex_options(pattern: &str, options: &str) -> Result<(String, &'static str), PlanError> {
    let (mut fold, mut dot_newline, mut literal) = (false, false, false);
    for option in options.chars() {
        match option {
            'i' | 'c' => fold = option == 'i',
            's' | 'm' | 'n' | 'p' => dot_newline = option == 's',
            'l' => literal = true,
            ' ' | '\t' | '\n' => {}
            _ => return Err(PlanError::Invalid("a regex option DuckDB does not know")),
        }
    }
    let flags = match (fold, dot_newline) {
        (false, false) => "",
        (true, false) => "(?i)",
        (false, true) => "(?s)",
        (true, true) => "(?is)",
    };
    let pattern = match literal {
        true => escaped(pattern),
        false => pattern.to_string(),
    };
    Ok((pattern, flags))
}

/// `text` as a regular expression matching itself: each character one gives a meaning escaped.
fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(2 * text.len());
    for c in text.chars() {
        if "\\.+*?()|[]{}^$#&-~".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// LIKE's `pattern` as a regular expression of the whole text: `%` any run of characters, `_` one.
fn like_regex(pattern: &str) -> String {
    let part = |part: &str| part.split('_').map(escaped).collect::<Vec<_>>().join(".");
    pattern.split('%').map(part).collect::<Vec<_>>().join(".*")
}

/// [`like_regex`] of a pattern in which the character after each `escape` is itself.
fn escaped_like_regex(pattern: &str, escape: &str) -> Result<String, PlanError> {
    let mut chars = escape.chars();
    let (escape, None) = (chars.next(), chars.next()) else {
        return Err(PlanError::Invalid("an ESCAPE of more than one character"));
    };
    let mut regex = String::new();
    // What is not escaped so far, whose `%` and `_` are LIKE's.
    let mut like = String::new();
    let mut pattern = pattern.chars();
    while let Some(c) = pattern.next() {
        if Some(c) != escape {
            like.push(c);
            continue;
        }
        let itself = pattern.next().ok_or(PlanError::Invalid(
            "a LIKE pattern that ends with its ESCAPE",
        ))?;
        regex += &like_regex(&std::mem::take(&mut like));
        regex += &escaped(itself.encode_utf8(&mut [0; 4]));
    }
    Ok(regex + &like_regex(&like))
}

/// The LIKE pattern a regular expression is when it is plain text but for a leading `^` and a
/// trailing `$`, which LIKE's kernels run without a regex: `^http://` is `http://%`, and of all
/// the text (`full`) `http://`. None for any other, or for text with LIKE's own `%` or `_`.
fn like_of(pattern: &str, full: bool) -> Option<String> {
    let (start, rest) = pattern
        .strip_prefix('^')
        .map_or((full, pattern), |rest| (true, rest));
    let (end, text) = rest
        .strip_suffix('$')
        .map_or((full, rest), |text| (true, text));
    let plain = !text.contains(|c| "\\.+*?()|[]{}^$%_".contains(c));
    let any = |anchored| if anchored { "" } else { "%" };
    plain.then(|| format!("{}{text}{}", any(start), any(end)))
}

/// An OR chain as one predicate, each of its terms a branch, and a term that is an OR its own
/// branches. `None` where a term holds for every row.
fn disjunction(
    pred: &Expr<'_>,
    cols: &mut Columns<'_, '_>,
) -> Result<Option<Predicate>, PlanError> {
    let terms = chain(pred, |pred| match pred {
        Expr::Or(left, right) => Some((left, right)),
        _ => None,
    });
    let mut branches = Vec::with_capacity(terms.len());
    for term in terms {
        let mut branch = collect_filters(term, cols)?;
        match branch.as_mut_slice() {
            [] => return Ok(None),
            [Predicate::Or(inner)] => branches.append(inner),
            _ => branches.push(branch),
        }
    }
    Ok(Some(one_list(&branches).unwrap_or(Predicate::Or(branches))))
}

/// An OR of equalities and IN lists on one column, as one IN list of their values, which one
/// kernel runs: `x = 1 OR x IN (2, 3)` is `x IN (1, 2, 3)`, NULL where they all are.
fn one_list(branches: &[Vec<Predicate>]) -> Option<Predicate> {
    let mut list: Option<(u32, Vec<Literal>)> = None;
    for branch in branches {
        let (column, values) = match branch.as_slice() {
            [Predicate::Compare {
                column,
                op: CmpOp::Eq,
                value,
            }] => (*column, std::slice::from_ref(value)),
            [Predicate::In {
                column,
                values,
                negated: false,
            }] => (*column, values.as_slice()),
            _ => return None,
        };
        let (listed, all) = list.get_or_insert_with(|| (column, Vec::new()));
        if *listed != column {
            return None;
        }
        all.extend_from_slice(values);
    }
    let (column, values) = list?;
    Some(Predicate::In {
        column,
        values,
        negated: false,
    })
}

/// `value` as column `column` compares with it. A `'YYYY-MM-DD'` literal against a numeric
/// column means days since 1970-01-01, the storage of Parquet `DATE` (and ClickBench
/// `EventDate`). `'NaN'` and `'inf'` pass through for float columns. Any other text against a
/// number, and any number against text, is refused: DuckDB casts one to the other's type, or
/// refuses, and the executor compares neither.
fn literal_for_column(
    value: Literal,
    column: u32,
    cols: &Columns<'_, '_>,
) -> Result<Literal, PlanError> {
    match (&value, cols.kind(column)) {
        (Literal::Text(text), Some(ColumnKind::Number)) => {
            if float_text_literal(text).is_some() {
                return Ok(value);
            }
            days_from_text(text.as_bytes())
                .map(Literal::Int)
                .ok_or(PlanError::TextForNumber)
        }
        (Literal::Int(_) | Literal::Float(_), Some(ColumnKind::Text)) => {
            Err(PlanError::NumberForText)
        }
        _ => Ok(value),
    }
}

/// A literal as the scan compares it with a column.
enum ColumnLiteral {
    /// As [`literal_for_column`] reads it, for a plain column.
    Plain(Literal),
    /// In the units of a column printing its own way.
    Scaled(Scaled),
}

/// Literal `value` against `column`: a DECIMAL's number, or a DATE's, TIME's or TIMESTAMP's
/// text, in the column's units; for a plain column, as [`literal_for_column`] reads it. A
/// UUID's text is refused: a literal holds text, and a UUID column its raw bytes.
fn column_literal(
    value: &Expr<'_>,
    column: u32,
    cols: &Columns<'_, '_>,
) -> Result<ColumnLiteral, PlanError> {
    let text = |expected| match value {
        Expr::Str(text) => Ok(text.as_ref()),
        _ => Err(PlanError::LiteralType(expected)),
    };
    let typed = |exact: Option<Exact>, digits, expected| {
        let exact = exact.ok_or(PlanError::LiteralType(expected))?;
        Ok(ColumnLiteral::Scaled(exact.at(digits)))
    };
    let date = fold::date(value);
    match cols.print(column) {
        Print::Plain => {
            if let (Some(days), Some(ColumnKind::Number)) = (date, cols.kind(column)) {
                return Ok(ColumnLiteral::Plain(Literal::Int(days)));
            }
            let literal = expr_to_literal(value).ok_or(PlanError::Unsupported(
                "a value compared with a column is not a literal",
            ))?;
            Ok(ColumnLiteral::Plain(literal_for_column(
                literal, column, cols,
            )?))
        }
        Print::Decimal { scale } => typed(exact_number(value), scale, "a DECIMAL takes a number"),
        Print::Date => {
            const EXPECTED: &str = "a DATE takes 'YYYY-MM-DD'";
            if let Some(time) = fold::time(value, false) {
                return Ok(ColumnLiteral::Scaled(time.days()));
            }
            let days = match date {
                Some(days) => Some(days),
                None => days_from_text(text(EXPECTED)?.as_bytes()),
            };
            typed(days.map(Exact::integer), 0, EXPECTED)
        }
        Print::Time { unit, .. } => {
            const EXPECTED: &str = "a TIME takes 'HH:MM:SS' and any fraction of a second";
            let time = time_of_day(text(EXPECTED)?).map(|time| time.read_in(unit));
            typed(time, unit.digits(), EXPECTED)
        }
        Print::Timestamp { unit, utc } => {
            const EXPECTED: &str =
                "a TIMESTAMP takes 'YYYY-MM-DD HH:MM:SS', any fraction of a second, and an offset from UTC only if adjusted to UTC";
            let time = match (date, fold::time(value, utc)) {
                (Some(_), _) if utc => return Err(PlanError::Unsupported(TYPED)),
                (Some(days), _) => Some(Exact::integer(days * 86_400)),
                (None, Some(time)) => Some(time),
                (None, None) => timestamp(text(EXPECTED)?, utc).map(|time| time.read_in(unit)),
            };
            typed(time, unit.digits(), EXPECTED)
        }
        Print::Uuid => Err(PlanError::Unsupported(
            "a UUID column compared with a literal",
        )),
    }
}

/// A literal in a column's units: the integer it is, or the one just below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Scaled {
    floor: i128,
    exact: bool,
}

impl Scaled {
    /// The column value equal to it, if one can be.
    fn value(self) -> Option<i64> {
        self.exact.then(|| i64::try_from(self.floor).ok()).flatten()
    }
}

/// `column op value` as a comparison of integers. A value between two integers keeps, for `<`
/// and `<=`, those up to its floor, and for `>` and `>=`, those above it; for `=` none and for
/// `<>` every one. A value past `i64` keeps every row or none.
fn compare_scaled(op: CmpOp, value: Scaled) -> (CmpOp, i64) {
    const ALL: (CmpOp, i64) = (CmpOp::LtEq, i64::MAX);
    const NONE: (CmpOp, i64) = (CmpOp::Gt, i64::MAX);
    if let Some(value) = value.value() {
        return (op, value);
    }
    let at_most = |bound: i128| match i64::try_from(bound) {
        Ok(bound) => (CmpOp::LtEq, bound),
        Err(_) if bound < 0 => NONE,
        Err(_) => ALL,
    };
    let above = |bound: i128| match i64::try_from(bound) {
        Ok(bound) => (CmpOp::Gt, bound),
        Err(_) if bound < 0 => ALL,
        Err(_) => NONE,
    };
    let Scaled { floor, exact } = value;
    match op {
        CmpOp::Eq => NONE,
        CmpOp::NotEq => ALL,
        CmpOp::Lt if exact => at_most(floor.saturating_sub(1)),
        CmpOp::Lt | CmpOp::LtEq => at_most(floor),
        CmpOp::GtEq if exact => above(floor.saturating_sub(1)),
        CmpOp::Gt | CmpOp::GtEq => above(floor),
    }
}

/// A literal kept exact: `digits` × 10^-`frac`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Exact {
    digits: i128,
    frac: i32,
}

impl Exact {
    fn integer(value: i64) -> Self {
        Self {
            digits: value.into(),
            frac: 0,
        }
    }

    /// In units of 10^-`scale`. Past `i128` it saturates, far past any column's values.
    fn at(self, scale: u8) -> Scaled {
        let power = |n: i64| u32::try_from(n).ok().and_then(|n| 10i128.checked_pow(n));
        let shift = i64::from(scale) - i64::from(self.frac);
        if self.digits == 0 {
            return Scaled {
                floor: 0,
                exact: true,
            };
        }
        if shift >= 0 {
            let floor = power(shift).and_then(|power| self.digits.checked_mul(power));
            let saturated = if self.digits < 0 {
                i128::MIN
            } else {
                i128::MAX
            };
            return Scaled {
                floor: floor.unwrap_or(saturated),
                exact: true,
            };
        }
        match power(-shift) {
            Some(power) => Scaled {
                floor: self.digits.div_euclid(power),
                exact: self.digits % power == 0,
            },
            // Past 10^38, more than its digits: below one unit.
            None => Scaled {
                floor: if self.digits < 0 { -1 } else { 0 },
                exact: false,
            },
        }
    }

    /// These seconds as DuckDB reads them beside a column of `unit`: of all but nanoseconds it
    /// drops the digits past a microsecond, which before 1970 too is the time just below.
    pub(super) fn read_in(self, unit: TimeUnit) -> Self {
        if unit == TimeUnit::Nanos || self.frac <= 6 {
            return self;
        }
        Self {
            digits: self.digits.div_euclid(10i128.pow(self.frac as u32 - 6)),
            frac: 6,
        }
    }

    /// Seconds in days, each its midnight.
    fn days(self) -> Scaled {
        let day = 86_400 * 10i128.pow(self.frac as u32);
        Scaled {
            floor: self.digits.div_euclid(day),
            exact: self.digits % day == 0,
        }
    }

    /// How it stands to `other`; `None` where `i128` does not hold both in one unit.
    pub(super) fn order(self, other: Self) -> Option<std::cmp::Ordering> {
        let frac = self.frac.max(other.frac);
        Some(self.digits_at(frac)?.cmp(&other.digits_at(frac)?))
    }

    /// Its digits × 10^-`frac`, no smaller than its own.
    fn digits_at(self, frac: i32) -> Option<i128> {
        let power = 10i128.checked_pow(u32::try_from(frac - self.frac).ok()?)?;
        self.digits.checked_mul(power)
    }
}

/// A number literal, or a sum, difference or product of them, exact.
pub(super) fn exact_number(value: &Expr<'_>) -> Option<Exact> {
    match value {
        Expr::Int(value) => Some(Exact::integer(*value)),
        Expr::Number(number) => exact(*number),
        Expr::Binary { op, left, right } => {
            let (left, right) = (exact_number(left)?, exact_number(right)?);
            let frac = left.frac.max(right.frac);
            let (a, b) = (left.digits_at(frac)?, right.digits_at(frac)?);
            Some(match op {
                BinOp::Add => Exact {
                    digits: a.checked_add(b)?,
                    frac,
                },
                BinOp::Sub => Exact {
                    digits: a.checked_sub(b)?,
                    frac,
                },
                BinOp::Mul => Exact {
                    digits: left.digits.checked_mul(right.digits)?,
                    frac: left.frac.checked_add(right.frac)?,
                },
                BinOp::Div | BinOp::Rem | BinOp::Concat => return None,
            })
        }
        _ => None,
    }
}

/// `number` by its digits, a double's as few as tell it from the next.
fn exact(number: Number<'_>) -> Option<Exact> {
    match number {
        Number::Written(text) => number_text(text),
        Number::Scaled { units, scale } => Some(Exact {
            digits: units,
            frac: scale.into(),
        }),
        Number::Double(value, _) => {
            let Exact { digits, frac } = number_text(&format!("{:e}", value.abs()))?;
            let digits = if value < 0.0 { -digits } else { digits };
            Some(Exact { digits, frac })
        }
    }
}

/// A number token's value, its exponent applied: `None` past 36 significant digits.
fn number_text(text: &str) -> Option<Exact> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    if !digits.bytes().all(|b| b.is_ascii_digit()) || significant.len() > 36 {
        return None;
    }
    Some(Exact {
        digits: significant.parse().unwrap_or(0),
        frac: i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?,
    })
}

/// Seconds since midnight of `HH:MM:SS` and any fraction of a second, to nanoseconds;
/// `24:00:00` ends the day.
fn time_of_day(text: &str) -> Option<Exact> {
    let (clock, fraction) = match text.split_once('.') {
        Some((clock, fraction)) if (1..=9).contains(&fraction.len()) => (clock, fraction),
        Some(_) => return None,
        None => (text, ""),
    };
    let bytes = clock.as_bytes();
    let digits = |part: &str| {
        part.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| part.parse::<i128>().ok())?
    };
    if bytes.len() != 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }
    let (hours, minutes, seconds) = (
        digits(&clock[..2])?,
        digits(&clock[3..5])?,
        digits(&clock[6..])?,
    );
    let fraction_digits = if fraction.is_empty() {
        0
    } else {
        digits(fraction)?
    };
    let end_of_day = hours == 24 && minutes == 0 && seconds == 0 && fraction_digits == 0;
    if !(hours < 24 && minutes < 60 && seconds < 60 || end_of_day) {
        return None;
    }
    let frac = fraction.len() as u32;
    Some(Exact {
        digits: (hours * 3600 + minutes * 60 + seconds) * 10i128.pow(frac) + fraction_digits,
        frac: frac as i32,
    })
}

/// Seconds since 1970-01-01 00:00 of `YYYY-MM-DD`, then ` HH:MM:SS` (or with `T`) and any
/// fraction of a second. An instant's (`utc`) may end in its offset from UTC, `Z` or
/// `±HH[:MM]`; without one it is UTC.
pub(super) fn timestamp(text: &str, utc: bool) -> Option<Exact> {
    let days = days_from_text(text.as_bytes().get(..10)?)?;
    let seconds = i128::from(days) * 86_400;
    let Some(rest) = text.get(10..).filter(|rest| !rest.is_empty()) else {
        return Some(Exact {
            digits: seconds,
            frac: 0,
        });
    };
    let rest = rest.strip_prefix([' ', 'T'])?;
    let (clock, offset) = rest.split_at(rest.find(['Z', '+', '-']).unwrap_or(rest.len()));
    let offset = match offset {
        "" => 0,
        _ if !utc => return None,
        "Z" => 0,
        offset => {
            let (sign, offset) = offset.split_at(1);
            let (hours, minutes) = offset.split_once(':').unwrap_or((offset, "00"));
            let part = |part: &str| (part.len() == 2).then(|| part.parse::<i128>().ok())?;
            let seconds = part(hours)? * 3600 + part(minutes)? * 60;
            if sign == "-" {
                -seconds
            } else {
                seconds
            }
        }
    };
    let time = time_of_day(clock)?;
    let unit = 10i128.pow(time.frac as u32);
    Some(Exact {
        digits: (seconds - offset) * unit + time.digits,
        frac: time.frac,
    })
}

#[cfg(test)]
mod typed_tests;
mod window;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::logical::Aggregate;
    use crate::plan::sql_parser::parse_sql_v0;
    use wcol_exec::program::compute::Branch;
    use wcol_exec::program::types::Apply;
    use wcol_predicate::CmpOp;

    fn columns() -> Vec<Column<'static>> {
        vec![
            Column {
                name: "CounterID",
                kind: ColumnKind::Number,
                integer: true,
                float: None,
                print: Print::Plain,
                narrow: false,
                side: None,
            },
            Column {
                name: "Income",
                kind: ColumnKind::Number,
                integer: true,
                float: None,
                print: Print::Plain,
                narrow: false,
                side: None,
            },
            Column {
                name: "URL",
                kind: ColumnKind::Text,
                integer: false,
                float: None,
                print: Print::Plain,
                narrow: false,
                side: None,
            },
        ]
    }

    fn plan(sql: &str) -> Result<WcolLogicalPlan, PlanError> {
        let query = parse_sql_v0(sql).unwrap();
        plan_query(&query, &columns()).map(|(logical, _)| logical)
    }

    /// IN and comparisons of a subquery's answer hold SQL's NULL rules: IN of no value holds
    /// for no row and NOT IN of none for every row, NULL's too; with a NULL among its values IN
    /// holds only where one matches, and NOT IN for no row; a comparison with NULL, a value
    /// subquery's answer without a row, holds for none. An unanswered subquery is refused.
    #[test]
    fn a_subquery_answer_holds_sql_null_rules() {
        use crate::plan::sql_parser::{inline, Answer, Value};
        let filter = |sql: &str, values: Vec<Value>| {
            let answers = [Answer::Values(values)];
            let (query, written) = inline(&parse_sql_v0(sql).unwrap(), &answers).unwrap();
            plan_lowered(query, &written, &columns()).unwrap().0.filter
        };
        let null = |negated| Predicate::IsNull { column: 1, negated };
        let none = vec![null(false), null(true)];
        let every = vec![Predicate::Or(vec![vec![null(false)], vec![null(true)]])];
        let listed = |negated| {
            let not = if negated { "NOT " } else { "" };
            format!("SELECT COUNT(*) FROM hits WHERE Income {not}IN (SELECT Income FROM hits)")
        };
        let one_null = || vec![Value::Int(1), Value::Null];
        assert_eq!(filter(&listed(false), vec![]), none);
        assert_eq!(filter(&listed(true), vec![]), every);
        assert_eq!(filter(&listed(true), one_null()), none);
        let one = plan("SELECT COUNT(*) FROM hits WHERE Income IN (1)").unwrap();
        assert_eq!(filter(&listed(false), one_null()), one.filter);
        let compared = "SELECT COUNT(*) FROM hits WHERE (SELECT MAX(Income) FROM hits) < Income";
        assert_eq!(filter(compared, vec![Value::Null]), none);
        assert!(matches!(
            plan(&listed(false)),
            Err(PlanError::Unsupported(_))
        ));
    }

    /// LIKE of a number is the request's mistake, as DuckDB has it, when the query is planned.
    #[test]
    fn like_of_a_number_is_refused() {
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE CounterID LIKE '3%'",
            "SELECT COUNT(*) FROM hits WHERE Income NOT LIKE '%'",
        ] {
            assert_eq!(plan(sql), Err(PlanError::TextForNumber), "{sql}");
        }
    }

    /// IS NULL and IS NOT NULL test a column's validity, NOT included; of an expression they
    /// are refused.
    #[test]
    fn is_null_tests_a_column() {
        let planned =
            plan("SELECT COUNT(*) FROM hits WHERE url IS NULL AND NOT Income IS NOT NULL").unwrap();
        let null = |column| Predicate::IsNull {
            column,
            negated: false,
        };
        assert_eq!(planned.filter, vec![null(2), null(1)]);
        assert_eq!(planned.columns, vec![1, 2]);
        assert_eq!(
            plan("SELECT URL FROM hits WHERE URL IS NOT NULL")
                .unwrap()
                .filter,
            vec![Predicate::IsNull {
                column: 2,
                negated: true
            }]
        );
    }

    /// SELECT DISTINCT plans as grouping by its list, with no aggregate.
    #[test]
    fn distinct_plans_as_a_grouping() {
        assert_eq!(
            plan("SELECT DISTINCT URL, CounterID FROM hits WHERE Income > 0 ORDER BY 2 LIMIT 3"),
            plan("SELECT URL, CounterID FROM hits WHERE Income > 0 GROUP BY URL, CounterID ORDER BY 2 LIMIT 3"),
        );
    }

    /// NOT is planned as the predicate it negates, and OR as one predicate of its branches,
    /// each a conjunction, a parenthesized OR's spliced in; the scan reads every column it tests.
    #[test]
    fn not_is_its_opposite_and_or_holds_its_branches() {
        let count = |predicate| plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}"));
        assert_eq!(
            count("NOT (CounterID = 1 OR URL LIKE '%x%')"),
            count("CounterID <> 1 AND URL NOT LIKE '%x%'"),
        );
        assert_eq!(
            count("NOT (CounterID = 1 AND Income = 2)"),
            count("CounterID <> 1 OR Income <> 2"),
        );
        let planned = count(
            "Income > 0 AND (CounterID = 1 OR URL = 'a' AND Income < 9 OR (CounterID = 2 OR \
             Income IS NULL))",
        )
        .unwrap();
        let int = |column, op, value| compare(column, op, Literal::Int(value));
        let or = Predicate::Or(vec![
            vec![int(0, CmpOp::Eq, 1)],
            vec![
                compare(2, CmpOp::Eq, Literal::Text("a".into())),
                int(1, CmpOp::Lt, 9),
            ],
            vec![int(0, CmpOp::Eq, 2)],
            vec![Predicate::IsNull {
                column: 1,
                negated: false,
            }],
        ]);
        assert_eq!(planned.filter, vec![int(1, CmpOp::Gt, 0), or]);
        assert_eq!(planned.columns, vec![0, 1, 2]);
    }

    /// An OR of equalities and IN lists on one column is one IN list of their values; one on
    /// two columns, or with another test, stays an OR.
    #[test]
    fn an_or_of_equalities_on_one_column_is_its_list() {
        let count = |predicate| plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}"));
        assert_eq!(
            count("CounterID = 1 OR CounterID IN (2, 3) OR 4 = CounterID"),
            count("CounterID IN (1, 2, 3, 4)"),
        );
        for predicate in [
            "CounterID = 1 OR Income = 1",
            "CounterID = 1 OR CounterID > 5",
            "CounterID = 1 OR CounterID NOT IN (2)",
            "CounterID = 1 OR CounterID = 2 AND Income = 3",
        ] {
            let filter = count(predicate).unwrap().filter;
            assert!(matches!(filter[..], [Predicate::Or(_)]), "{predicate}");
        }
    }

    /// Lowering and planning walk a chain in a loop: the largest conjunction or disjunction the
    /// parser reads, negated or not, plans on a thread with half of Wasm's 1 MiB stack, built
    /// for debugging as for release.
    #[test]
    fn the_largest_conjunction_plans_on_half_the_wasm_stack() {
        let terms = |joint| ["CounterID = 1", "Income = 2"].repeat(500).join(joint);
        let planned = |sql: String| {
            let small = std::thread::Builder::new().stack_size(512 << 10);
            small
                .spawn(move || plan(&sql).map(|_| ()))
                .unwrap()
                .join()
                .unwrap()
        };
        let query = |predicate: &str| format!("SELECT COUNT(*) FROM hits WHERE {predicate}");
        for terms in [terms(" AND "), terms(" OR ")] {
            assert_eq!(planned(query(&terms)), Ok(()));
            assert_eq!(planned(query(&format!("NOT ({terms})"))), Ok(()));
        }
    }

    /// A query runs as lowered, and its result columns are named as written, as DuckDB names
    /// them: `count(1)` though it counts rows, and a column by its own name.
    #[test]
    fn results_are_named_as_written() {
        let query =
            parse_sql_v0("SELECT COUNT(1), h.url, SUM(h.Income) FROM hits h GROUP BY h.URL")
                .unwrap();
        let (logical, output) = plan_query(&query, &columns()).unwrap();
        let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, ["count(1)", "URL", "sum(h.Income)"]);
        let plain = plan("SELECT COUNT(*), URL, SUM(Income) FROM hits GROUP BY URL").unwrap();
        assert_eq!(logical, plain);
    }

    /// A column is named in either case of its ASCII letters, as DuckDB names columns, and so
    /// is an alias; a bare column keeps its own name in the result. A name two columns answer
    /// to is refused.
    #[test]
    fn a_column_is_named_in_any_case() {
        let exact = plan(
            "SELECT URL, COUNT(*) AS c FROM hits WHERE CounterID = 1 GROUP BY URL ORDER BY c DESC",
        );
        let other = plan(
            "select url, count(*) as c from hits where counterid = 1 group by Url order by C desc",
        );
        assert_eq!(exact, other);
        let query = parse_sql_v0("SELECT url, income AS i FROM hits").unwrap();
        let (_, output) = plan_query(&query, &columns()).unwrap();
        let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, ["URL", "i"]);

        let table = ["a", "A"].map(|name| Column {
            name,
            kind: ColumnKind::Number,
            integer: true,
            float: None,
            print: Print::Plain,
            narrow: false,
            side: None,
        });
        for sql in [
            "SELECT a FROM t",
            "SELECT COUNT(*) FROM t WHERE A = 1",
            "SELECT a, COUNT(*) FROM t GROUP BY a",
            "SELECT SUM(a) FROM t",
        ] {
            let query = parse_sql_v0(sql).unwrap();
            let planned = plan_query(&query, &table).map(|_| ());
            assert_eq!(planned, Err(PlanError::AmbiguousColumn), "{sql}");
        }
    }

    fn compare(column: u32, op: CmpOp, value: Literal) -> Predicate {
        Predicate::Compare { column, op, value }
    }

    fn sort_columns(plan: &WcolLogicalPlan) -> Vec<(u32, bool)> {
        let column = |key: &SortKey| match key.target {
            SortTarget::Column(column) => column,
            SortTarget::Aggregate(_) => panic!("{key:?}"),
        };
        plan.sort
            .iter()
            .map(|key| (column(key), key.descending))
            .collect()
    }

    /// Each expression a query groups, aggregates or orders by is one computed column,
    /// numbered after the table's columns and its row id, however often it is written; the
    /// scan reads what it is computed from.
    #[test]
    fn expressions_become_computed_columns_once_each() {
        let plan = plan(
            "SELECT 1, Income - 1, DATE_TRUNC('minute', toDateTime(CounterID)) AS m, \
             AVG(length(URL)), AVG(strlen(URL)), COUNT(*) FROM hits \
             GROUP BY 1, Income - 1, DATE_TRUNC('minute', toDateTime(CounterID)) \
             ORDER BY DATE_TRUNC('minute', toDateTime(CounterID)), Income - 1",
        )
        .unwrap();
        let computed = |id, expr| Computed { id, expr };
        assert_eq!(
            plan.computed,
            vec![
                computed(4, ColumnExpr::Constant(Value::Int(1))),
                computed(
                    5,
                    ColumnExpr::Arith {
                        op: ArithOp::Sub,
                        left: 1,
                        right: 4,
                        of: Type::Int,
                    }
                ),
                computed(6, ColumnExpr::TruncMinute { seconds: 0 }),
                computed(7, ColumnExpr::CharLength { text: 2 }),
                computed(8, ColumnExpr::ByteLength { text: 2 }),
            ]
        );
        assert_eq!(plan.columns, vec![0, 1, 2]);
        assert_eq!(plan.aggregate().unwrap().group_by, vec![4, 5, 6]);
        assert_eq!(sort_columns(&plan), vec![(6, false), (5, false)]);
    }

    #[test]
    fn a_group_by_names_a_select_alias_no_column_has() {
        let plan_of =
            |sql: &str| plan(sql).map(|plan| (plan.computed.clone(), plan.aggregate().cloned()));
        let (computed, aggregate) = plan_of(
            "SELECT CounterID, extract(minute FROM toDateTime(Income)) AS m, COUNT(*) \
             FROM hits GROUP BY CounterID, m ORDER BY COUNT(*) DESC LIMIT 10",
        )
        .unwrap();
        let minutes = ColumnExpr::MinuteOfHour { seconds: 1 };
        assert_eq!(
            computed,
            vec![Computed {
                id: 4,
                expr: minutes
            }]
        );
        assert_eq!(aggregate.unwrap().group_by, vec![0, 4]);
        // `Income` is a column: the query groups by it, which leaves `CounterID` ungrouped.
        let shadowed = "SELECT CounterID AS Income, COUNT(*) FROM hits GROUP BY Income";
        assert!(plan(shadowed).is_err());
    }

    /// A HAVING that bounds one count runs on the reducers ([`CountBound`]); any other keeps a
    /// group by a truth computed once its values are final.
    #[test]
    fn having_bounds_one_count() {
        let having = |sql: &str| {
            let plan = plan(sql)?;
            let agg = plan
                .aggregate()
                .cloned()
                .ok_or(PlanError::Unsupported("rows"))?;
            Ok::<_, PlanError>((agg.having, agg.aggregates.len()))
        };
        let q = |having: &str| {
            format!("SELECT CounterID, COUNT(*) FROM hits GROUP BY CounterID HAVING {having}")
        };
        let bound = |aggregate, min, max| {
            Some(CountBound {
                aggregate,
                min,
                max,
            })
        };
        let cases = [
            ("COUNT(*) > 100000", bound(0, 100_001, u64::MAX)),
            ("5 < COUNT(*) AND COUNT(*) <= 10", bound(0, 6, 10)),
            ("COUNT(*) = 7 AND COUNT(*) >= -3", bound(0, 7, 7)),
            ("COUNT(*) < 0", bound(0, 1, 0)),
        ];
        for (condition, expect) in cases {
            assert_eq!(having(&q(condition)), Ok((expect, 1)), "{condition}");
        }
        // A count the SELECT list lacks is aggregated for HAVING alone.
        let sql = "SELECT CounterID, SUM(Income) FROM hits GROUP BY CounterID \
                   HAVING COUNT(Income) >= 2";
        assert_eq!(having(sql), Ok((bound(1, 2, u64::MAX), 2)));
        for condition in [
            "SUM(Income) > 1",
            "COUNT(*) <> 3",
            "COUNT(*) > 1 AND COUNT(Income) > 1",
            "COUNT(*) > 1.5",
            "COUNT(DISTINCT Income) > 1",
            "COUNT(*) > 10 OR COUNT(*) = 1",
        ] {
            let plan = plan(&q(condition)).unwrap();
            let agg = plan.aggregate().unwrap();
            assert_eq!(
                (agg.having, agg.keep.is_some()),
                (None, true),
                "{condition}"
            );
        }
        let refused = [
            q("COUNT(*) IN (1, 2)"),
            q("MIN(URL) > 1"),
            "SELECT COUNT(*) FROM hits HAVING COUNT(*) > 1".into(),
        ];
        for sql in refused {
            assert!(
                matches!(plan(&sql), Err(PlanError::Unsupported(_))),
                "{sql}"
            );
        }
    }

    #[test]
    fn a_query_groups_by_at_most_max_group_keys_keys() {
        let keys = |n: usize| {
            let keys: Vec<String> = (1..=n).map(|k| format!("Income + {k}")).collect();
            let keys = keys.join(", ");
            format!("SELECT {keys}, COUNT(*) FROM hits GROUP BY {keys}")
        };
        assert_eq!(
            plan(&keys(MAX_GROUP_KEYS))
                .unwrap()
                .aggregate()
                .unwrap()
                .group_by
                .len(),
            MAX_GROUP_KEYS
        );
        assert!(plan(&keys(MAX_GROUP_KEYS + 1)).is_err());
    }

    #[test]
    fn a_computed_column_takes_arguments_of_its_type() {
        for sql in [
            "SELECT length(Income), COUNT(*) FROM hits GROUP BY length(Income)",
            "SELECT URL - 1, COUNT(*) FROM hits GROUP BY URL - 1",
            "SELECT toDateTime(URL), COUNT(*) FROM hits GROUP BY toDateTime(URL)",
            "SELECT DATE_TRUNC('hour', CounterID), COUNT(*) FROM hits \
             GROUP BY DATE_TRUNC('hour', CounterID)",
        ] {
            assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
        }
    }

    /// `CASE` is a column the scan computes from its values' columns, of their one type; the
    /// scan reads its predicates' columns too.
    #[test]
    fn a_case_becomes_a_column_of_its_values() {
        let texts = plan(
            "SELECT CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END AS Src, \
             AVG(length(CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END)) \
             FROM hits GROUP BY Src",
        )
        .unwrap();
        let computed = |id, expr| Computed { id, expr };
        let case = ColumnExpr::Case {
            branches: vec![Branch {
                when: vec![
                    compare(0, CmpOp::Eq, Literal::Int(0)),
                    compare(1, CmpOp::Gt, Literal::Int(2)),
                ],
                then: 2,
            }],
            otherwise: Some(4),
            of: Type::Text,
        };
        let empty = ColumnExpr::Constant(Value::Text(String::new()));
        let length = ColumnExpr::CharLength { text: 5 };
        assert_eq!(
            texts.computed,
            vec![computed(4, empty), computed(5, case), computed(6, length)]
        );
        assert_eq!(texts.columns, vec![0, 1, 2]);
        assert_eq!(texts.aggregate().unwrap().group_by, vec![5]);
        let numbers = plan(
            "SELECT SUM(CASE WHEN CounterID = 1 THEN 1 WHEN URL LIKE '%a' THEN Income END) \
             FROM hits",
        )
        .unwrap();
        let [.., Computed {
            expr: ColumnExpr::Case { branches, of, .. },
            ..
        }] = &numbers.computed[..]
        else {
            panic!("{:?}", numbers.computed)
        };
        assert_eq!((branches.len(), *of), (2, Type::Int));
        for sql in [
            "SELECT CASE WHEN CounterID = 1 THEN URL END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN CASE WHEN Income = 1 THEN URL END END AS s \
             FROM hits GROUP BY s",
        ] {
            assert!(plan(sql).is_ok(), "{sql}");
        }
        // Values of one type, and predicates on the table's columns.
        for sql in [
            "SELECT CASE WHEN CounterID = 1 THEN Income ELSE '' END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN URL ELSE 0 END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN 1.5 ELSE URL END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN NULL END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN Nope = 1 THEN URL END AS s FROM hits GROUP BY s",
        ] {
            assert!(plan(sql).is_err(), "{sql}");
        }
    }

    /// A CASE's predicates test expressions as they test columns, each computed before it.
    #[test]
    fn a_case_tests_expressions() {
        let planned = plan(
            "SELECT CASE WHEN LOWER(URL) LIKE '%.html%' THEN 1 WHEN length(URL) <= 10 THEN 2 \
             END AS k, COUNT(*) FROM hits GROUP BY k",
        )
        .unwrap();
        let like = Predicate::Like {
            column: 4,
            pattern: "%.html%".into(),
            negated: false,
        };
        let short = compare(5, CmpOp::LtEq, Literal::Int(10));
        let branches = vec![
            Branch {
                when: vec![like],
                then: 6,
            },
            Branch {
                when: vec![short],
                then: 7,
            },
        ];
        let case = ColumnExpr::Case {
            branches,
            otherwise: None,
            of: Type::Int,
        };
        assert_eq!(planned.computed[4], Computed { id: 8, expr: case });
        assert_eq!(planned.aggregate().unwrap().group_by, vec![8]);
    }

    /// A float literal is a constant DOUBLE column, a negated one too, and arithmetic with
    /// it a float; one past DOUBLE's range is refused.
    #[test]
    fn a_float_literal_is_a_float_constant() {
        let planned = plan("SELECT Income - 0.5 AS a, Income * -2.5 AS b FROM hits").unwrap();
        let float = |value: f64| ColumnExpr::Constant(Value::Float(value.to_bits()));
        let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
        assert_eq!(exprs[0], float(0.5));
        assert_eq!(exprs[2], float(-2.5));
        let of = |expr: &ColumnExpr| expr.ty();
        assert_eq!((of(&exprs[1]), of(&exprs[3])), (Type::Float, Type::Float));
        assert_eq!(
            plan("SELECT Income * 1e999 AS a FROM hits").err(),
            Some(PlanError::Unsupported("a number past DOUBLE's range"))
        );
    }

    /// Arithmetic, casts, FLOOR and comparisons of numbers are number columns the scan
    /// computes, a literal a constant column, a negated literal still one; `/` and a float
    /// operand make a float. A comparison of two expressions in a branch tests its column for
    /// 1. Over aggregates a cast to DOUBLE is a product with 1.0.
    #[test]
    fn arithmetic_and_casts_become_number_columns() {
        let planned = plan(
            "SELECT CASE WHEN URL = '' THEN -1 \
             ELSE CAST(FLOOR(CAST(length(URL) AS DOUBLE PRECISION) / 50) AS INTEGER) * 50 END \
             AS k, MOD(Income, 10) AS r, COUNT(*) FROM hits GROUP BY k, r",
        )
        .unwrap();
        let arith = |op, left, right, of| ColumnExpr::Arith {
            op,
            left,
            right,
            of,
        };
        let int = |value| ColumnExpr::Constant(Value::Int(value));
        let cast = |column, to| ColumnExpr::Cast { column, to };
        let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
        assert_eq!(
            exprs[..8],
            [
                ColumnExpr::CharLength { text: 2 },
                cast(4, CastTo::Float),
                int(50),
                arith(ArithOp::Div, 5, 6, Type::Float),
                ColumnExpr::Floor { column: 7 },
                cast(8, CastTo::Int32),
                arith(ArithOp::Mul, 9, 6, Type::Int),
                int(-1),
            ]
        );
        assert_eq!(exprs[9..], [int(10), arith(ArithOp::Rem, 1, 13, Type::Int)]);

        let padded = plan(
            "SELECT CounterID, SUM(CASE WHEN length(URL) <> length(TRIM(URL)) THEN 1 ELSE 0 END), \
             CAST(SUM(length(URL)) AS DOUBLE PRECISION) / COUNT(*) FROM hits GROUP BY CounterID",
        )
        .unwrap();
        let unequal = ColumnExpr::Compare {
            op: CmpOp::NotEq,
            left: 4,
            right: 6,
        };
        assert_eq!(padded.computed[3].expr, unequal);
        let ColumnExpr::Case { branches, .. } = &padded.computed[6].expr else {
            panic!("{:?}", padded.computed);
        };
        assert_eq!(branches[0].when, [compare(7, CmpOp::Eq, Literal::Int(1))]);
        let one = Operand::Float(1f64.to_bits());
        let computed = &padded.aggregate().unwrap().computed;
        assert!(matches!(
            computed[0],
            GroupValue::Apply(Apply { op: ValueOp::Mul, right, .. }) if right == one
        ));

        for sql in [
            "SELECT CAST(URL AS INTEGER), COUNT(*) FROM hits GROUP BY 1",
            "SELECT CAST(Income AS SMALLINT), COUNT(*) FROM hits GROUP BY 1",
            "SELECT CAST(SUM(Income) AS BIGINT) FROM hits",
            "SELECT SUM(Income) % 2 FROM hits",
        ] {
            assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
        }
    }

    /// A table's floats are numbers the scan computes with as they are. ROUND of a float rounds
    /// it there, and of an integer is the integer.
    #[test]
    fn a_tables_floats_compute_and_round() {
        let mut table = columns();
        table.push(Column {
            name: "share",
            kind: ColumnKind::Number,
            integer: false,
            float: Some(NumberKind::Double),
            print: Print::Plain,
            narrow: false,
            side: None,
        });
        let plan = |sql| parse_sql_v0(sql).map(|query| plan_query(&query, &table));
        let (planned, _) =
            plan("SELECT ROUND(share * 10, 1), ROUND(Income), FLOOR(share) FROM hits")
                .unwrap()
                .unwrap();
        let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
        let times = ColumnExpr::Arith {
            op: ArithOp::Mul,
            left: 3,
            right: 5,
            of: Type::Float,
        };
        assert_eq!(
            exprs,
            [
                ColumnExpr::Constant(Value::Int(10)),
                times,
                ColumnExpr::Round {
                    column: 6,
                    places: 1
                },
                ColumnExpr::Floor { column: 3 },
            ]
        );
        assert_eq!(planned.project(), Some(&[7, 1, 8][..]));
    }

    /// `||` of one text column and constants maps the column's values, the constants run
    /// together; of more columns, or an integer, it joins them row by row. An integer cast to
    /// text joins it alone, and text cast to text is itself. Of a float, or over aggregates,
    /// it is refused.
    #[test]
    fn joined_text_is_a_map_or_a_join() {
        let planned = plan(
            "SELECT 'a' || URL || 'b' || 'c' AS u, CAST(Income AS VARCHAR) || '/' || URL AS j, \
             CAST(Income AS TEXT) AS i, URL::VARCHAR || '' AS same, COUNT(*) FROM hits \
             GROUP BY u, j, i, same",
        )
        .unwrap();
        let exprs: Vec<_> = planned.computed.iter().map(|c| c.expr.clone()).collect();
        let map = TextMap::Affix {
            before: "a".into(),
            after: "bc".into(),
        };
        let concat = |parts: &[u32]| ColumnExpr::Concat {
            parts: parts.to_vec(),
        };
        assert_eq!(
            exprs,
            [
                ColumnExpr::MapText { text: 2, map },
                ColumnExpr::Constant(Value::Text("/".into())),
                concat(&[1, 5, 2]),
                concat(&[1]),
            ]
        );
        assert_eq!(planned.aggregate().unwrap().group_by, vec![4, 6, 7, 2]);
        for sql in [
            "SELECT CAST(Income / 2 AS VARCHAR), COUNT(*) FROM hits GROUP BY 1",
            "SELECT SUM(Income) || 'x' FROM hits",
        ] {
            assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
        }
    }

    /// A text function of text, a column's or an expression's, is a text column the scan
    /// computes, mapping each value; a REGEXP_REPLACE pattern or rewrite the scan cannot run as
    /// RE2 does is refused, as are a SUBSTRING counted from the end or back from its start.
    #[test]
    fn a_text_function_becomes_a_text_column() {
        let texts = plan(
            "SELECT REGEXP_REPLACE(URL, '^https?://([^/]+)/.*$', '\\1') AS k, \
             AVG(length(URL)) FROM hits GROUP BY k",
        )
        .unwrap();
        let host = ColumnExpr::MapText {
            text: 2,
            map: TextMap::RegexpReplace {
                pattern: "^https?://([^/]+)/.*$".into(),
                replacement: "\\1".into(),
            },
        };
        assert_eq!(texts.computed[0], Computed { id: 4, expr: host });
        assert_eq!(texts.aggregate().unwrap().group_by, vec![4]);
        let chained = plan(
            "SELECT LOWER(TRIM(URL)) AS k, SUBSTRING(UPPER(URL), 2, 3), SUBSTR(URL, 2), \
             REPLACE(URL, 'a', 'bc') FROM hits GROUP BY 1, 2, 3, 4",
        )
        .unwrap();
        let map = |text, map| ColumnExpr::MapText { text, map };
        let exprs: Vec<_> = chained.computed.into_iter().map(|c| c.expr).collect();
        let (from, to) = ("a".to_string(), "bc".to_string());
        assert_eq!(
            exprs,
            [
                map(2, TextMap::Trim),
                map(4, TextMap::Lower),
                map(2, TextMap::Upper),
                map(
                    6,
                    TextMap::Substring {
                        start: 2,
                        length: Some(3)
                    }
                ),
                map(
                    2,
                    TextMap::Substring {
                        start: 2,
                        length: None
                    }
                ),
                map(2, TextMap::Replace { from, to }),
            ]
        );
        for sql in [
            "SELECT REGEXP_REPLACE(Income, 'a', 'b') AS k FROM hits GROUP BY k",
            "SELECT LOWER(Income) AS k FROM hits GROUP BY k",
            "SELECT SUBSTRING(URL, 0, 2) AS k FROM hits GROUP BY k",
            "SELECT SUBSTRING(URL, -2, 2) AS k FROM hits GROUP BY k",
            "SELECT SUBSTRING(URL, 1, 0 - 1) AS k FROM hits GROUP BY k",
            "SELECT SUBSTRING(URL, Income, 1) AS k FROM hits GROUP BY k",
            "SELECT REPLACE(URL, URL, 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, URL, 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, '(', 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, 'a', '\\1') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, '\\b', 'b') AS k FROM hits GROUP BY k",
        ] {
            assert!(plan(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn date_literals_become_days_for_numeric_columns() {
        let plan = plan(
            "SELECT COUNT(*) FROM hits WHERE CounterID >= '2013-07-01' AND URL = '2013-07-01'",
        )
        .unwrap();
        assert_eq!(
            plan.filter,
            vec![
                compare(0, CmpOp::GtEq, Literal::Int(15_887)),
                compare(2, CmpOp::Eq, Literal::Text("2013-07-01".into())),
            ]
        );
    }

    #[test]
    fn other_text_against_a_number_is_refused() {
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE CounterID >= '2013-07-01 00:00:00'",
            "SELECT COUNT(*) FROM hits WHERE CounterID <> 'x'",
            "SELECT COUNT(*) FROM hits WHERE CounterID IN (1, 'x')",
        ] {
            assert_eq!(plan(sql).err(), Some(PlanError::TextForNumber), "{sql}");
        }
    }

    /// A comparison of two constants is settled as it is planned: one that holds leaves nothing
    /// to test, alone, in an AND or as an OR's term, and one that does not keeps no row.
    #[test]
    fn a_comparison_of_constants_is_settled_as_planned() {
        let filter = |predicate: &str| {
            let sql = format!("SELECT COUNT(*) FROM hits WHERE {predicate}");
            plan(&sql).unwrap().filter
        };
        for (predicate, same) in [
            ("1 = 1 AND CounterID = 5", "CounterID = 5"),
            (
                "CounterID = 5 AND ('a' < 'b' OR Income = 2)",
                "CounterID = 5",
            ),
            ("NOT 1 = 2 AND CounterID = 5", "CounterID = 5"),
            ("URL LIKE 'a' || '%'", "URL LIKE 'a%'"),
            ("URL LIKE CONCAT('a', '%')", "URL LIKE 'a%'"),
            (
                "URL LIKE 'a!bc%' ESCAPE '!'",
                "regexp_full_match(URL, 'abc.*', 's')",
            ),
        ] {
            assert_eq!(filter(predicate), filter(same), "{predicate}");
        }
        assert_eq!(filter("1 = 1 OR CounterID = 5"), []);
        for none in ["1 = 2", "URL LIKE NULL", "URL NOT LIKE 'a' || NULL"] {
            let filter = filter(none);
            let nulls = |predicate: &Predicate| match predicate {
                Predicate::IsNull { column, negated } => (*column, *negated),
                other => panic!("{none}: {other:?}"),
            };
            let [null, present] = [nulls(&filter[0]), nulls(&filter[1])];
            assert_eq!((null.0, null.1, present.1), (present.0, false, true));
        }
        for pattern in [
            "URL LIKE Title",
            "URL LIKE 'a!' ESCAPE '!'",
            "URL LIKE 'a' ESCAPE 'bc'",
        ] {
            let sql = format!("SELECT COUNT(*) FROM hits WHERE {pattern}");
            assert!(plan(&sql).is_err(), "{pattern}");
        }
    }

    /// A text is ordered with a literal as with another column, and the filters find one equal to
    /// a literal.
    #[test]
    fn a_text_is_ordered_with_a_literal_as_a_column() {
        let planned = |predicate: &str| {
            plan(&format!("SELECT COUNT(*) FROM hits WHERE {predicate}")).unwrap()
        };
        for (predicate, op) in [
            ("URL > 'a'", CmpOp::Gt),
            ("'a' > URL", CmpOp::Lt),
            ("URL >= 'a'", CmpOp::GtEq),
            ("URL <= 'a'", CmpOp::LtEq),
        ] {
            let plan = planned(predicate);
            let truth = plan.computed.iter().find_map(|column| match column.expr {
                ColumnExpr::Compare { op, .. } => Some((column.id, op)),
                _ => None,
            });
            let (column, found) = truth.unwrap();
            assert_eq!(found, op, "{predicate}");
            let (op, value) = (CmpOp::Eq, Literal::Int(1));
            assert_eq!(plan.filter, [Predicate::Compare { column, op, value }]);
        }
        for predicate in ["URL = 'a'", "URL <> 'a'"] {
            assert!(planned(predicate).computed.is_empty(), "{predicate}");
        }
    }

    /// Text functions the scan does not compute are refused as planned, wherever a query names
    /// one.
    #[test]
    fn other_text_functions_are_refused() {
        for call in [
            "left(URL, -2)",
            "right(URL, 100000)",
            "strpos(URL, Title)",
            "reverse(URL)",
            "lpad(URL, 8, '*')",
            "rpad(URL, 8, '*')",
            "length_grapheme(URL)",
            "octet_length(URL)",
            "ltrim(URL, 'a')",
            "split_part(URL, '/', 3)",
            "regexp_extract(URL, '.', 0)",
            "concat_ws(Title, URL, 'a')",
        ] {
            for sql in [
                format!("SELECT {call} AS k, COUNT(*) FROM hits GROUP BY k"),
                format!("SELECT MAX({call}) FROM hits"),
                format!("SELECT COUNT(*) FROM hits WHERE {call} = 'a'"),
            ] {
                assert!(
                    matches!(plan(&sql), Err(PlanError::Unsupported(_))),
                    "{sql}"
                );
            }
        }
    }

    /// A number against a text column is refused as text against a number is: DuckDB casts
    /// the text to a number (`'05' = 5`), or refuses a range, and WCOL compares no text with
    /// a number. Wherever a comparison is planned: a filter's, its IN lists', or a CASE's.
    #[test]
    fn a_number_against_text_is_refused() {
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE URL = 5",
            "SELECT COUNT(*) FROM hits WHERE URL <> 5",
            "SELECT COUNT(*) FROM hits WHERE URL > 5",
            "SELECT COUNT(*) FROM hits WHERE URL <= -5",
            "SELECT COUNT(*) FROM hits WHERE URL = 5.5",
            "SELECT COUNT(*) FROM hits WHERE 5 = URL",
            "SELECT COUNT(*) FROM hits WHERE CounterID = 1 AND URL >= 1e3",
            "SELECT COUNT(*) FROM hits WHERE URL IN (5, 7)",
            "SELECT COUNT(*) FROM hits WHERE URL IN ('5', 5)",
            "SELECT COUNT(*) FROM hits WHERE URL NOT IN (5)",
            "SELECT CASE WHEN URL = 5 THEN URL END AS s, COUNT(*) FROM hits GROUP BY s",
            "SELECT CASE WHEN URL IN (5) THEN URL ELSE '' END AS s, COUNT(*) FROM hits \
             GROUP BY s",
        ] {
            assert_eq!(plan(sql).err(), Some(PlanError::NumberForText), "{sql}");
        }
        assert_eq!(
            plan("SELECT COUNT(*) FROM hits WHERE URL IN ('5', '7')")
                .unwrap()
                .filter,
            vec![Predicate::In {
                column: 2,
                values: vec![Literal::Text("5".into()), Literal::Text("7".into())],
                negated: false,
            }]
        );
    }

    #[test]
    fn literal_on_the_left_mirrors_the_comparison() {
        let plan = plan("SELECT COUNT(*) FROM hits WHERE 5 < CounterID").unwrap();
        assert_eq!(plan.filter, vec![compare(0, CmpOp::Gt, Literal::Int(5))]);
    }

    /// A pattern's functions and operators plan as DuckDB reads them: as LIKE where the
    /// pattern is plain text, else as a regex of the text, or of all of it, with the options'
    /// flags. A pattern that does not parse, or an option DuckDB does not know, is the request's
    /// mistake; one the engine has no class for, or a GLOB LIKE cannot run, is refused.
    #[test]
    fn patterns_plan_as_like_where_they_can_else_as_a_regex() {
        let filter = |sql: &str| plan(&format!("SELECT COUNT(*) FROM hits WHERE {sql}"));
        let like = |pattern: &str, negated| Predicate::Like {
            column: 2,
            pattern: pattern.into(),
            negated,
        };
        let regex = |pattern: &str, negated| Predicate::Regex {
            column: 2,
            pattern: pattern.into(),
            negated,
        };
        for (sql, want) in [
            ("regexp_matches(URL, 'google')", like("%google%", false)),
            (
                "NOT regexp_matches(URL, '^http://')",
                like("http://%", true),
            ),
            ("URL ~ 'abc'", like("%abc%", false)),
            ("URL SIMILAR TO 'abc'", like("abc", false)),
            ("URL !~ '^abc$'", like("abc", true)),
            ("URL GLOB '*google*'", like("%google%", false)),
            ("regexp_matches(URL, 'a.c', 'l')", regex(r"a\.c", false)),
            ("regexp_matches(URL, 'a.c', ' i ')", regex("(?i)a.c", false)),
            ("regexp_matches(URL, 'a', 'ic')", like("%a%", false)),
            (
                "regexp_full_match(URL, 'a.c', 'ism')",
                regex("(?i)^(?:a.c)$", false),
            ),
            ("URL SIMILAR TO 'a|b'", regex("^(?:a|b)$", false)),
            ("URL NOT SIMILAR TO 'a|b'", regex("^(?:a|b)$", true)),
            (
                "URL ILIKE '%goo_le.%'",
                regex(r"(?is)^(?:.*goo.le\..*)$", false),
            ),
            ("URL NOT ILIKE 'a%'", regex("(?is)^(?:a.*)$", true)),
            ("NOT URL !~ 'a.'", regex("a.", false)),
            (r"URL ~ '\d+'", regex(r"\d+", false)),
        ] {
            assert_eq!(filter(sql).map(|plan| plan.filter), Ok(vec![want]), "{sql}");
        }
        for sql in [
            "regexp_matches(URL, 'google(')",
            "URL ~ 'a)|(b'",
            "regexp_matches(URL, 'a', 'g')",
            "regexp_full_match(URL, 'a', 'x')",
        ] {
            assert!(matches!(filter(sql), Err(PlanError::Invalid(_))), "{sql}");
        }
        for sql in [
            r"regexp_matches(URL, '\b1')",
            r"regexp_matches(URL, '\pL')",
            "URL GLOB 'a?b'",
            "regexp_matches(URL, 'a', URL)",
            "strpos(URL, 'a')",
            "NOT length(URL)",
        ] {
            assert!(
                matches!(filter(sql), Err(PlanError::Unsupported(_))),
                "{sql}"
            );
        }
        for sql in [
            "regexp_matches(CounterID, '1')",
            "Income ~ '1'",
            "Income ILIKE '1'",
        ] {
            assert_eq!(filter(sql).err(), Some(PlanError::TextForNumber), "{sql}");
        }
    }

    #[test]
    fn unrecognised_predicates_are_rejected_not_dropped() {
        let sql = "SELECT COUNT(*) FROM hits WHERE CounterID IN (1, Income)";
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }

    /// A predicate of an expression tests the column the scan computes, after its filter of
    /// the table's columns: two columns compared are the column of the comparison's truth.
    #[test]
    fn a_where_predicate_tests_a_computed_column() {
        let filter = |sql| plan(sql).unwrap().filter;
        assert_eq!(
            filter("SELECT COUNT(*) FROM hits WHERE length(URL) > 5 AND CounterID = 1"),
            vec![
                compare(4, CmpOp::Gt, Literal::Int(5)),
                compare(0, CmpOp::Eq, Literal::Int(1))
            ]
        );
        let planned = plan("SELECT URL FROM hits WHERE Income + 1 IS NULL").unwrap();
        let null = Predicate::IsNull {
            column: 5,
            negated: false,
        };
        assert_eq!((planned.filter, planned.columns), (vec![null], vec![1, 2]));
        assert_eq!(
            filter("SELECT COUNT(*) FROM hits WHERE CounterID = Income"),
            vec![compare(4, CmpOp::Eq, Literal::Int(1))]
        );
    }

    #[test]
    fn a_row_order_by_names_the_select_alias_first() {
        // `Income AS URL`: ORDER BY URL sorts on Income, the output column named URL.
        let plan_of = |sql| plan(sql).unwrap();
        let aliased = plan_of("SELECT Income AS URL, URL AS u FROM hits ORDER BY URL, u LIMIT 3");
        assert_eq!(sort_columns(&aliased), vec![(1, false), (2, false)]);
        let ordinal = plan_of("SELECT URL, Income FROM hits ORDER BY 2 DESC");
        assert_eq!(sort_columns(&ordinal), vec![(1, true)]);
        assert_eq!(ordinal.project(), Some(&[2, 1][..]));
    }

    /// A name is one thing: in an aggregate, or an expression to order by, the column before an
    /// alias, as a HAVING's is where the query groups by it; of a nested query that selects `*` first, the table's column before the item; and a
    /// nested query's constant is no ordinal.
    #[test]
    fn a_name_an_alias_and_a_column_share_is_one_of_them() {
        let same = |sql: &str, unshared: &str| {
            assert_eq!(plan(sql).unwrap(), plan(unshared).unwrap(), "{sql}");
        };
        same(
            "SELECT URL, SUM(Income) AS n, MIN(Income) AS Income FROM hits GROUP BY URL HAVING \
             AVG(Income) > 1 ORDER BY SUM(Income) + n",
            "SELECT URL, SUM(Income), MIN(Income) FROM hits GROUP BY URL HAVING AVG(Income) > 1 \
             ORDER BY SUM(Income) + SUM(Income)",
        );
        for key in ["Income", "hits.Income", "1"] {
            same(
                &format!(
                    "SELECT Income AS n, SUM(CounterID) AS Income FROM hits GROUP BY {key} \
                     HAVING Income > 1"
                ),
                "SELECT Income, SUM(CounterID) FROM hits GROUP BY Income HAVING hits.Income > 1",
            );
        }
        same(
            "SELECT 1 - Income AS Income, 2 - Income AS n FROM hits ORDER BY Income + 3, n + 4",
            "SELECT 1 - Income, 2 - Income FROM hits ORDER BY hits.Income + 3, (2 - Income) + 4",
        );
        same(
            "SELECT URL, n FROM (SELECT Income + 1 AS CounterID, *, length(URL) AS URL, Income + 2 \
             AS n FROM hits) t WHERE CounterID = 5",
            "SELECT URL, Income + 2 FROM hits WHERE Income + 1 = 5",
        );
        same(
            "SELECT URL FROM (SELECT URL, Income, 2 AS n FROM hits) t ORDER BY n + Income",
            "SELECT URL FROM hits ORDER BY 2 + Income",
        );
        let constant = "SELECT URL, COUNT(*) FROM (SELECT URL, 9 AS n FROM hits) t GROUP BY URL, n";
        let grouped = plan(constant).unwrap();
        assert_eq!(
            grouped.computed[0].expr,
            ColumnExpr::Constant(Value::Int(9))
        );
        assert_eq!(grouped.aggregate().unwrap().group_by, vec![2, 4]);
    }

    #[test]
    fn an_ungrouped_aggregate_ignores_its_order_by() {
        let plan = plan("SELECT SUM(Income) FROM hits ORDER BY 1 LIMIT 5").unwrap();
        assert!(plan.sort.is_empty());
        assert_eq!(
            plan.limit,
            Some(Limit {
                skip: 0,
                fetch: Some(5)
            })
        );
    }

    #[test]
    fn a_grouped_order_by_names_aggregates_and_keys() {
        let plan =
            plan("SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC, URL LIMIT 10")
                .unwrap();
        let targets: Vec<SortTarget> = plan.sort.iter().map(|key| key.target).collect();
        assert_eq!(
            targets,
            vec![SortTarget::Aggregate(0), SortTarget::Column(2)]
        );
        assert_eq!(plan.columns, vec![2]);
    }

    #[test]
    fn a_limit_breaks_ties_by_every_result_column_in_select_order() {
        let tied = |sql| {
            let query = parse_sql_v0(sql).unwrap();
            let (logical, output) = plan_query(&query, &columns()).unwrap();
            break_ties_at_limit(logical, &output).unwrap().sort
        };
        let key = |target, descending| SortKey {
            target,
            descending,
            nulls_first: false,
        };
        // A result column that is already a key adds nothing.
        assert_eq!(
            tied("SELECT URL, Income FROM hits ORDER BY Income DESC LIMIT 3"),
            vec![
                key(SortTarget::Column(1), true),
                key(SortTarget::Column(2), false)
            ]
        );
        // `SELECT *` is every column, in table order.
        assert_eq!(
            tied("SELECT * FROM hits ORDER BY URL LIMIT 3"),
            vec![
                key(SortTarget::Column(2), false),
                key(SortTarget::Column(0), false),
                key(SortTarget::Column(1), false)
            ]
        );
        // A grouped query's keys and aggregates, as the select list prints them.
        assert_eq!(
            tied(
                "SELECT SUM(Income) AS s, URL, COUNT(*) AS c FROM hits GROUP BY URL \
                  ORDER BY c DESC LIMIT 10"
            ),
            vec![
                key(SortTarget::Aggregate(1), true),
                key(SortTarget::Aggregate(0), false),
                key(SortTarget::Column(2), false)
            ]
        );
        // Without a LIMIT nothing is cut, and without an ORDER BY there is nothing to tie.
        for sql in [
            "SELECT URL, Income FROM hits ORDER BY Income",
            "SELECT URL, Income FROM hits ORDER BY Income OFFSET 3",
        ] {
            assert_eq!(tied(sql), vec![key(SortTarget::Column(1), false)], "{sql}");
        }
        assert!(tied("SELECT URL FROM hits LIMIT 3").is_empty());
    }

    #[test]
    fn limits_past_u32_are_rejected_not_clamped() {
        for sql in [
            "SELECT URL FROM hits LIMIT 4294967296",
            "SELECT URL FROM hits LIMIT 1 OFFSET 4294967296",
        ] {
            assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
        }
        let limit = plan("SELECT URL FROM hits LIMIT 4294967295").unwrap().limit;
        assert_eq!(
            limit.and_then(|limit| limit.fetch),
            Some(u64::from(u32::MAX))
        );
    }

    #[test]
    fn count_distinct_star_is_rejected() {
        assert!(parse_sql_v0("SELECT COUNT(DISTINCT *) FROM hits").is_err());
    }

    fn kinds(plan: &WcolLogicalPlan) -> Vec<AggKind> {
        let aggregates = &plan.aggregate().unwrap().aggregates;
        aggregates.iter().map(|agg| agg.kind).collect()
    }

    #[test]
    fn count_distinct_is_not_planned_as_count() {
        let plan = plan("SELECT COUNT(DISTINCT Income), COUNT(Income) FROM hits").unwrap();
        assert_eq!(kinds(&plan), vec![AggKind::CountDistinct, AggKind::Count]);
    }

    #[test]
    fn star_select_expands_to_every_column_in_catalog_order() {
        let plan =
            plan("SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY URL LIMIT 10").unwrap();
        assert_eq!(plan.columns, vec![0, 1, 2]);
        assert_eq!(plan.project(), None);
        assert_eq!(sort_columns(&plan), vec![(2, false)]);
        assert_eq!(
            plan.limit,
            Some(Limit {
                skip: 0,
                fetch: Some(10)
            })
        );
    }

    #[test]
    fn plans_a_sum_from_names_and_types() {
        let plan = plan("SELECT SUM(Income) FROM hits WHERE CounterID = 62").unwrap();
        assert_eq!(plan.filter, vec![compare(0, CmpOp::Eq, Literal::Int(62))]);
        assert_eq!(plan.columns, vec![0, 1]);
        assert_eq!(
            plan.body,
            Body::Aggregate(Aggregate {
                group_by: Vec::new(),
                aggregates: vec![AggExpr {
                    column: Some(1),
                    kind: AggKind::Sum,
                    offset: 0,
                }],
                computed: Vec::new(),
                having: None,
                keep: None,
            })
        );
    }

    fn agg(kind: AggKind, column: u32, offset: i8) -> AggExpr {
        AggExpr {
            kind,
            column: Some(column),
            offset,
        }
    }

    /// Every SUM of one integer column plus a nonzero integer an offset holds, however
    /// written, is its SUM plus a multiple of its COUNT: the scan sums the column once, and
    /// computes no column.
    #[test]
    fn integer_sums_plus_a_constant_share_one_sum_and_count() {
        let sql = "SELECT SUM(Income + 1), SUM(Income), SUM(Income - 2), SUM(3 + Income), \
                   SUM(Income + 127), SUM(Income + 1) AS again, SUM(Income + 0), \
                   SUM(Income - 128) FROM hits";
        let query = parse_sql_v0(sql).unwrap();
        let (plan, output) = plan_query(&query, &columns()).unwrap();
        let aggregate = plan.aggregate().unwrap();
        let (sum, count) = (agg(AggKind::Sum, 1, 0), agg(AggKind::Count, 1, 0));
        assert_eq!(aggregate.aggregates, vec![sum, count]);
        let computed = [1, -2, 3, 127, -128].map(|factor| {
            GroupValue::AddMultiple(AddMultiple {
                base: 0,
                times: 1,
                factor,
            })
        });
        assert_eq!(aggregate.computed, computed);
        let sources: Vec<OutputSource> = output.iter().map(|item| item.source).collect();
        let at = OutputSource::Aggregate;
        let want = [at(2), at(0), at(3), at(4), at(5), at(2), at(0), at(6)];
        assert_eq!(sources, want);
        assert_eq!(output[0].name, "sum((Income + 1))");
        assert!(plan.computed.is_empty());
        assert_eq!(plan.columns, vec![1]);
    }

    /// Past an offset, or of an expression, a sum plus a constant stays the sum of a computed
    /// column, which the scan checks at its input's width as today: a sum and a count cannot
    /// fail where `x + k` passes it.
    #[test]
    fn a_sum_plus_a_constant_past_an_offset_stays_a_computed_column() {
        let sql = "SELECT SUM(Income + 128), SUM(Income - 129), SUM(length(URL) + 1) FROM hits";
        let plan = plan(sql).unwrap();
        let aggregate = plan.aggregate().unwrap();
        assert!(aggregate.computed.is_empty());
        let sums: Vec<AggExpr> = [5, 7, 10].map(|c| agg(AggKind::Sum, c, 0)).to_vec();
        assert_eq!(aggregate.aggregates, sums);
        let adds: Vec<ColumnExpr> = plan.computed.iter().map(|c| c.expr.clone()).collect();
        let int = |value| ColumnExpr::Constant(Value::Int(value));
        let arith = |op, left, right| ColumnExpr::Arith {
            op,
            left,
            right,
            of: Type::Int,
        };
        let length = ColumnExpr::CharLength { text: 2 };
        assert_eq!(
            adds,
            [
                int(128),
                arith(ArithOp::Add, 1, 4),
                int(129),
                arith(ArithOp::Sub, 1, 6),
                length,
                int(1),
                arith(ArithOp::Add, 8, 9),
            ]
        );
    }

    /// A float's sum plus a constant is not its sum plus a multiple of its count, which rounds
    /// otherwise, nor are other aggregates: their offsets are kept.
    #[test]
    fn other_aggregates_keep_their_offsets() {
        let table = [
            Column {
                name: "Price",
                kind: ColumnKind::Number,
                integer: false,
                float: None,
                print: Print::Plain,
                narrow: false,
                side: None,
            },
            columns()[1],
        ];
        let sql = "SELECT SUM(Price + 1), MIN(Income + 1), AVG(Income - 2), MAX(Price - 3) FROM t";
        let (plan, _) = plan_query(&parse_sql_v0(sql).unwrap(), &table).unwrap();
        let aggregate = plan.aggregate().unwrap();
        assert_eq!(
            aggregate.aggregates,
            vec![
                agg(AggKind::Sum, 0, 1),
                agg(AggKind::Min, 1, 1),
                agg(AggKind::Avg, 1, -2),
                agg(AggKind::Max, 0, -3),
            ]
        );
        assert!(aggregate.computed.is_empty());
    }

    /// A grouped ORDER BY names a computed sum by alias, ordinal or expression.
    #[test]
    fn a_grouped_order_by_names_a_computed_sum() {
        for order in ["s", "2", "SUM(Income + 5)", "SUM(5 + Income)"] {
            let sql = format!(
                "SELECT CounterID, SUM(Income + 5) AS s FROM hits GROUP BY CounterID \
                 ORDER BY {order} DESC LIMIT 3"
            );
            let plan = plan(&sql).unwrap();
            let targets: Vec<SortTarget> = plan.sort.iter().map(|key| key.target).collect();
            assert_eq!(targets, [SortTarget::Aggregate(2)], "{order}");
        }
        let unselected = "SELECT CounterID FROM hits GROUP BY CounterID ORDER BY SUM(Income + 5)";
        let targets: Vec<SortTarget> = (plan(unselected).unwrap().sort.iter())
            .map(|key| key.target)
            .collect();
        assert_eq!(targets, [SortTarget::Aggregate(2)]);
    }

    /// SELECT, HAVING and ORDER BY read values computed for each group from its keys and
    /// aggregates, numbered after the aggregates: HAVING and ORDER BY by alias too, and ORDER
    /// BY of aggregates the SELECT list lacks.
    #[test]
    fn expressions_over_aggregates_are_values_of_each_group() {
        let query = parse_sql_v0(
            "SELECT CounterID, SUM(Income) / COUNT(*) AS m, round(AVG(Income), 2) FROM hits \
             GROUP BY CounterID HAVING m > 7 OR CounterID + 1 = 3 \
             ORDER BY MAX(Income) - MIN(Income) DESC, m LIMIT 3",
        )
        .unwrap();
        let (logical, output) = plan_query(&query, &columns()).unwrap();
        let agg = logical.aggregate().unwrap();
        let of = |kind, column| AggExpr {
            kind,
            column,
            offset: 0,
        };
        let income = Some(1);
        let aggregates = [
            of(AggKind::Sum, income),
            of(AggKind::CountStar, None),
            of(AggKind::Avg, income),
            of(AggKind::Max, income),
            of(AggKind::Min, income),
        ];
        assert_eq!(agg.aggregates, aggregates);
        let apply = |op, left, right| GroupValue::Apply(Apply { op, left, right });
        let (a, c) = (Operand::Aggregate, Operand::Computed);
        let computed = [
            apply(ValueOp::Div, a(0), a(1)),
            apply(ValueOp::Round, a(2), Operand::Int(2)),
            apply(ValueOp::Compare(CmpOp::Gt), c(0), Operand::Int(7)),
            apply(ValueOp::Add, Operand::Key(0), Operand::Int(1)),
            apply(ValueOp::Compare(CmpOp::Eq), c(3), Operand::Int(3)),
            apply(ValueOp::Or, c(2), c(4)),
            apply(ValueOp::Sub, a(3), a(4)),
        ];
        assert_eq!(agg.computed, computed);
        assert_eq!((agg.having, agg.keep), (None, Some(5)));
        let targets: Vec<_> = logical
            .sort
            .iter()
            .map(|k| (k.target, k.descending))
            .collect();
        let values = |at: u32| SortTarget::Aggregate(5 + at);
        assert_eq!(targets, [(values(6), true), (values(0), false)]);
        let sources: Vec<_> = output.iter().map(|item| item.source).collect();
        let values = |at: u32| OutputSource::Aggregate(5 + at);
        assert_eq!(sources, [OutputSource::Key(0), values(0), values(1)]);
        let names: Vec<_> = output.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, ["CounterID", "m", "round(avg(Income), 2)"]);
        // Without GROUP BY, the one group's values.
        let ungrouped = plan("SELECT COUNT(*) + 1, SUM(Income) * 2.5 FROM hits").unwrap();
        assert_eq!(ungrouped.aggregate().unwrap().computed.len(), 2);
    }

    /// What the finaliser cannot compute as DuckDB does is refused: text, a count rounded to
    /// tens, a column neither grouped nor aggregated, and CASE over aggregates, which a job
    /// computes as a row query over a step's groups ([`super::super::over_groups`]).
    #[test]
    fn an_expression_over_aggregates_it_cannot_compute_is_refused() {
        for sql in [
            "SELECT CounterID FROM hits GROUP BY CounterID HAVING MIN(URL) = MAX(URL)",
            "SELECT URL, COUNT(*) FROM hits GROUP BY URL HAVING URL > 1",
            "SELECT CounterID, COUNT(*) + 'a' FROM hits GROUP BY CounterID",
            "SELECT CounterID, round(COUNT(*), -1) FROM hits GROUP BY CounterID",
            "SELECT CounterID, COUNT(*) / Income FROM hits GROUP BY CounterID",
            "SELECT COUNT(*) + 1, URL FROM hits",
            "SELECT CounterID, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END FROM hits \
              GROUP BY CounterID",
            // The table's second column, which `*` does not say.
            "SELECT *, Income AS n FROM hits ORDER BY 2",
            // One group, though only its CASE aggregates: no rows to count in its place.
            "SELECT COUNT(*) FROM (SELECT CASE WHEN COUNT(*) > 1 THEN 1 END AS n FROM hits) t",
        ] {
            assert!(
                matches!(plan(sql), Err(PlanError::Unsupported(_))),
                "{sql}: {:?}",
                plan(sql)
            );
        }
    }

    /// The largest HAVING the parser reads plans on half of Wasm's stack, as the largest
    /// WHERE does.
    #[test]
    fn the_largest_having_plans_on_half_the_wasm_stack() {
        let terms = vec!["SUM(Income) > 1"; 1000].join(" AND ");
        let sql = format!("SELECT CounterID FROM hits GROUP BY CounterID HAVING {terms}");
        let small = std::thread::Builder::new().stack_size(512 << 10);
        let planned = small.spawn(move || plan(&sql).map(|_| ()));
        assert_eq!(planned.unwrap().join().unwrap(), Ok(()));
    }

    #[test]
    fn keeps_text_aggregates_for_the_executor_to_judge() {
        let plan = plan("SELECT SUM(URL), COUNT(*) FROM hits").unwrap();
        assert_eq!(kinds(&plan), vec![AggKind::Sum, AggKind::CountStar]);
    }
}
