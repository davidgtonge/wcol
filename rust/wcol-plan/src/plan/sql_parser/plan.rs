//! Query planning against a column list. No file format, dictionaries, or execution state.

use std::fmt;
use std::ops::Range;

use super::fold;
use super::inline::has_window;
use super::walk::{visit_all, visit_mut};
use super::{is_with_schema, Expr, OrderItem, Query, Reads, SelectItem};
use crate::plan::logical::{Body, Limit, WcolLogicalPlan};
use wcol_data::catalog::{ColumnKind, PhysicalType, MAX_GROUP_KEYS};
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::{self, KeyOrder, Operand, SortKey, SortTarget};
use wcol_predicate::{CmpOp, Predicate};

mod aggregate;
mod case;
mod columns;
mod compare;
mod concat;
mod day;
mod decimal;
mod exact;
mod filter;
mod function;
mod guard;
mod interval;
mod literal;
mod output;
mod pattern;
#[cfg(feature = "iceberg")]
mod read_filters;
mod scaled;
mod single;
mod to_decimal;
mod truth;
#[cfg(test)]
mod typed_tests;
mod window;

use aggregate::{group_operand, plan_having};
use columns::{column_id, Columns};
use filter::{collect_filters, terms};
use guard::Rows;
use output::{group_items, row_items};
use scaled::Groups;
use single::round_beside_singles;

pub(super) use aggregate::has_aggregate;
pub use columns::{null_print, null_type};
pub(super) use day::field as date_field;
pub use decimal::NumberKind;
pub(super) use exact::{exact_number, timestamp, Exact};
pub(super) use interval::{
    moved, unit as interval_unit, written as interval, Interval, DAY as MICROS_PER_DAY,
};
pub(super) use literal::expr_to_literal;
pub(super) use output::{output_name, unfiltered};
#[cfg(feature = "trino")]
pub(super) use pattern::whole_text;
#[cfg(feature = "iceberg")]
pub use read_filters::read_filters;
pub(super) use scaled::{digits, literal as decimal_literal};
#[cfg(feature = "native")]
pub(super) use {function::expression, scaled::result_scale};

/// The numbers a column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Numbers {
    /// Integers of 32 bits, in which two of them are computed.
    Int32,
    /// Integers, whose sums are exact.
    Int64,
    /// Floats, and what DuckDB computes them as, which arithmetic reads as they are: a file's
    /// as a DOUBLE, a step's as what it wrote them of.
    Float(NumberKind),
}

impl Numbers {
    /// A column of `physical` type's, whose floats DuckDB computes as `float`.
    pub fn of(physical: PhysicalType, float: NumberKind) -> Option<Self> {
        match physical {
            PhysicalType::Int32 => Some(Self::Int32),
            PhysicalType::Int64 => Some(Self::Int64),
            _ => PhysicalType::is_float(physical).then_some(Self::Float(float)),
        }
    }

    pub fn is_integer(self) -> bool {
        matches!(self, Self::Int32 | Self::Int64)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column<'a> {
    pub name: &'a str,
    pub kind: ColumnKind,
    /// The numbers it holds; `None` of text, and of numbers that are neither integers nor
    /// floats, such as truths.
    pub numbers: Option<Numbers>,
    /// How its values print, which says too what a literal compared with them means. Any
    /// other than plain is a type that no function, and no aggregate but a count, MIN or
    /// MAX, takes; but a DECIMAL is a number ([`scaled`]).
    pub print: Print,
    /// In a join, the name of the side whose column it is ([`super::Reads::Join`]).
    pub side: Option<&'a str>,
    /// Whether WCOL reads its type. If not, a query that reads it is refused by that type once
    /// it is planned, so no refusal here may say what the column holds.
    pub read: bool,
}

/// One result column, in `SELECT` order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputItem {
    pub name: String,
    pub source: OutputSource,
    pub print: Print,
    /// What DuckDB computes it as: `None` of a text.
    pub number: Option<NumberKind>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    Unsupported(&'static str),
    /// As [`Self::Unsupported`], with why this query's own text is: what its pattern has that the
    /// scan does not run.
    UnsupportedFor(&'static str, Box<str>),
    /// An aggregate of numbers, of a value that is none. Boxed, as every frame of the planner's
    /// recursion has room for an error.
    NotNumbers(Box<NotNumbers>),
    /// A name no column of what the query reads has.
    UnknownColumn(Box<str>),
    TextForNumber,
    NumberForText,
    LiteralType(&'static str),
    /// A table's name that nothing the query reads has, as a column is qualified with.
    UnknownTable(Box<str>),
    /// A name more than one column answers to, and the columns that do.
    AmbiguousColumn {
        name: Box<str>,
        could_be: Box<str>,
    },
    /// SQL DuckDB refuses too, such as a regular expression that does not parse.
    Invalid(&'static str),
    /// What the planner's own steps never give one another: its bug, not the query's.
    Bug(&'static str),
}

/// An `aggregate` that needs numbers, the `value` it is of, each as the query wrote it, and what
/// the value is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotNumbers {
    pub(super) aggregate: String,
    pub(super) value: String,
    pub(super) is: &'static str,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported(what) => write!(f, "unsupported sql: {what}"),
            Self::UnsupportedFor(what, why) => write!(f, "unsupported sql: {what}: {why}"),
            Self::NotNumbers(why) => {
                let NotNumbers {
                    aggregate,
                    value,
                    is,
                } = why.as_ref();
                write!(
                    f,
                    "unsupported sql: {aggregate} needs numbers, and {value} is {is}"
                )
            }
            Self::UnknownColumn(what) => write!(f, "unknown column \"{what}\""),
            Self::TextForNumber => f.write_str("a text literal is compared with a numeric column"),
            Self::NumberForText => f.write_str("a number literal is compared with a text column"),
            Self::LiteralType(what) => write!(f, "a literal is not of its column's type: {what}"),
            // With its schema's, it has its quotes.
            Self::UnknownTable(what) if is_with_schema(what) => {
                write!(f, "the query reads no table named {what}")
            }
            Self::UnknownTable(what) => write!(f, "the query reads no table named \"{what}\""),
            Self::AmbiguousColumn { name, could_be } => {
                write!(f, "column \"{name}\" is ambiguous: it could be {could_be}")
            }
            Self::Invalid(what) => write!(f, "invalid sql: {what}"),
            Self::Bug(what) => write!(f, "the planner: {what}"),
        }
    }
}

impl std::error::Error for PlanError {}

/// Why a name is no one column, borrowed from who asked. Most who ask only want to know whether
/// it is one, so a miss allocates nothing; it is a [`PlanError`] only where it is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Miss<'n> {
    Column(&'n str),
    Table(&'n str),
    /// The first two columns the name could be, each with its side in a join.
    Ambiguous {
        name: &'n str,
        could_be: [(Option<&'n str>, &'n str); 2],
    },
    /// An expression that is no name.
    NotAName,
}

impl From<Miss<'_>> for PlanError {
    fn from(miss: Miss<'_>) -> Self {
        let spelt = |(side, column): (Option<&str>, &str)| match side {
            Some(side) => format!("{side}.{column}"),
            None => column.to_string(),
        };
        match miss {
            Miss::Column(name) => Self::UnknownColumn(name.into()),
            Miss::Table(name) => Self::UnknownTable(name.into()),
            Miss::Ambiguous { name, could_be } => Self::AmbiguousColumn {
                name: name.into(),
                could_be: could_be.map(spelt).join(" or ").into(),
            },
            Miss::NotAName => Self::Unsupported("an expression where a column is named"),
        }
    }
}

/// What a column of a logical type WCOL prints its own way does not take.
const TYPED: &str = "a DATE, TIME, TIMESTAMP, DECIMAL or UUID column";

const UNGROUPED_HAVING: PlanError = PlanError::Unsupported("HAVING without GROUP BY");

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

/// `query`, what only `columns` settle settled: its names ([`Expr::ColumnOr`]), and then each
/// literal beside a FLOAT.
fn settled<'a>(mut query: Query<'a>, columns: &[Column<'_>]) -> Query<'a> {
    let mut settle = |expr: &mut Expr<'a>| {
        while let Expr::ColumnOr { column, otherwise } = expr {
            let settled = match column_id(column, columns) {
                Err(Miss::Column(_) | Miss::Table(_) | Miss::NotAName) => otherwise,
                Ok(_) | Err(Miss::Ambiguous { .. }) => column,
            };
            *expr = std::mem::replace(&mut **settled, Expr::Null);
        }
        true
    };
    visit_clauses(&mut query, &mut settle);
    visit_clauses(&mut query, &mut round_beside_singles(columns));
    query
}

/// Visits each expression of `query`, its JOIN's ON among them.
fn visit_clauses<'a>(query: &mut Query<'a>, visit: &mut impl FnMut(&mut Expr<'a>) -> bool) {
    visit_all(query, visit);
    if let Reads::Join(join) = &mut query.from {
        if let Some(on) = &mut join.on {
            visit_mut(on, visit);
        }
    }
}

/// [`plan_query`] of a query of one table in the forms [`super::inline`] gives, whose result columns
/// are named as `written`, its SELECT list before lowering, names them.
pub fn plan_lowered<'a>(
    query: Query<'a>,
    written: &[SelectItem<'_>],
    columns: &[Column<'a>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let (logical, output, _) = plan_lowered_join(query, written, columns)?;
    Ok((logical, output))
}

/// A JOIN's ON ([`super::JoinReads`]), numbered as its plan's filter is.
#[derive(Debug, Default)]
pub struct JoinOn {
    /// Its equalities of a table column of each side, `=` or `IS NOT DISTINCT FROM`: key parts,
    /// text's too, which no predicate compares.
    pub keys: Vec<OnKey>,
    /// The rest of it.
    pub predicates: Vec<Predicate>,
    /// The query's WHERE's NULL-safe equalities of a table column of each side, which its filter
    /// has too.
    pub where_keys: Vec<OnKey>,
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
    written: &[SelectItem<'_>],
    columns: &[Column<'a>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>, JoinOn), PlanError> {
    let query = &settled(query, columns);
    let limit = row_limit(query)?;
    let mut cols = Columns::new(columns);
    let mut on = match &query.from {
        Reads::Join(join) => join_on(join.on.as_ref(), &mut cols)?,
        Reads::Table(_) | Reads::Made(_) => JoinOn::default(),
    };
    let wheres = query.where_.as_ref().map_or_else(Vec::new, terms);
    let where_keys = wheres.into_iter().filter_map(|one| on_key(one, &cols));
    on.where_keys = where_keys.filter(|key| key.null_safe).collect();
    let filter = match &query.where_ {
        Some(pred) => collect_filters(pred, &mut cols)?,
        None => Vec::new(),
    };
    let groups = group_keys(&query.group_by, &mut cols)?;
    let aggregates = query.select.iter().any(|item| has_aggregate(&item.expr));
    let (body, sort, output) = if aggregates || !groups.agg.group_by.is_empty() {
        plan_groups(query, written, groups, &mut cols)?
    } else {
        plan_rows(query, written, &mut cols)?
    };
    let computed = cols.computed.into_iter().map(|(column, _)| column);
    let mut plan = WcolLogicalPlan {
        table: (query.from.table()).map_or_else(String::new, |table| table.0.to_string()),
        columns: Vec::new(),
        computed: computed.collect(),
        filter,
        body,
        sort,
        limit,
    };
    plan.columns = scanned(&plan, &on, columns.len());
    if let Body::Rows { project, .. } = &mut plan.body {
        // A row query whose SELECT list is exactly the scanned columns needs no projection.
        project.take_if(|select| select.is_empty() || *select == plan.columns);
    }
    Ok((plan, output, on))
}

/// `query`'s LIMIT and OFFSET, if it has either.
fn row_limit(query: &Query<'_>) -> Result<Option<Limit>, PlanError> {
    let row_count = |value: u64| {
        u32::try_from(value)
            .map(u64::from)
            .map_err(|_| PlanError::Unsupported("LIMIT or OFFSET above 2^32 - 1"))
    };
    let fetch = query.limit.map(row_count).transpose()?;
    let skip = row_count(query.offset.unwrap_or(0))?;
    Ok((fetch.is_some() || skip != 0).then_some(Limit { skip, fetch }))
}

/// The groups of `group_by`'s keys, each once, with no aggregate yet.
fn group_keys(group_by: &[Expr<'_>], cols: &mut Columns<'_, '_>) -> Result<Groups, PlanError> {
    let mut groups = Groups::new();
    let keys = &mut groups.agg.group_by;
    for expr in group_by {
        let id = cols.resolve(expr)?;
        if keys.contains(&id) {
            continue;
        }
        if keys.len() >= MAX_GROUP_KEYS {
            return Err(PlanError::Unsupported("too many GROUP BY keys"));
        }
        keys.push(id);
    }
    Ok(groups)
}

/// The body, order and result columns of a grouped or aggregate query of `groups`' keys.
fn plan_groups(
    query: &Query<'_>,
    written: &[SelectItem<'_>],
    mut groups: Groups,
    cols: &mut Columns<'_, '_>,
) -> Result<(Body, Vec<SortKey>, Vec<OutputItem>), PlanError> {
    let grouped = !groups.agg.group_by.is_empty();
    if query.select.iter().any(|item| has_window(&item.expr)) {
        return Err(PlanError::Unsupported(
            "a window function in a grouped or aggregate query",
        ));
    }
    // What each SELECT item, HAVING and each ORDER BY key read of a group. An aggregate's
    // index among the aggregates and values is known once every one of them has joined.
    let mut selected = Vec::with_capacity(query.select.len());
    for item in &query.select {
        selected.push(group_operand(&item.expr, cols, &mut groups)?);
    }
    match &query.having {
        None => {}
        Some(_) if !grouped => return Err(UNGROUPED_HAVING),
        Some(having) => plan_having(having, cols, &mut groups)?,
    }
    // An ungrouped aggregate is one row: its ORDER BY is a no-op.
    let order_by = if grouped { &query.order_by[..] } else { &[] };
    let mut ordered = Vec::with_capacity(order_by.len());
    for item in order_by {
        ordered.push((group_operand(&item.expr, cols, &mut groups)?, item));
    }

    let aggregates = groups.agg.aggregates.len() as u32;
    let source = |operand| match operand {
        Operand::Key(at) => Some(OutputSource::Key(at)),
        Operand::Aggregate(at) => Some(OutputSource::Aggregate(at)),
        Operand::Computed(at) => Some(OutputSource::Aggregate(aggregates + at)),
        Operand::Int(_) | Operand::Float(_) => None,
    };
    let mut sort = Vec::with_capacity(ordered.len());
    for (operand, item) in ordered {
        let target = match source(operand) {
            Some(OutputSource::Key(at)) => SortTarget::Column(groups.agg.group_by[at as usize]),
            Some(OutputSource::Aggregate(at)) => SortTarget::Aggregate(at),
            _ => return Err(PlanError::Unsupported("ORDER BY a constant")),
        };
        sort.push(sort_key(target, item));
    }
    let mut sources = Vec::with_capacity(selected.len());
    for operand in selected {
        let source = source(operand).ok_or(PlanError::Unsupported(
            "selected column is neither a key nor an aggregate",
        ))?;
        sources.push(source);
    }
    let output = group_items(&query.select, written, &sources, &groups, cols);
    Ok((Body::Aggregate(groups.agg), sort, output))
}

/// The body, order and result columns of a query of its table's rows, projected to its SELECT
/// list's columns even where the scan reads no others.
fn plan_rows(
    query: &Query<'_>,
    written: &[SelectItem<'_>],
    cols: &mut Columns<'_, '_>,
) -> Result<(Body, Vec<SortKey>, Vec<OutputItem>), PlanError> {
    let (picked, mut windows) = pick_columns(&query.select, cols)?;
    if query.having.is_some() {
        return Err(UNGROUPED_HAVING);
    }
    let ordered = order_columns(query, &picked, cols)?;
    // A window's column follows every column the query computes.
    let first_window = (cols.table.len() + 1 + cols.computed.len()) as u32;
    let id = |column| match column {
        RowColumn::Read(id) => id,
        RowColumn::Window(at) => first_window + at as u32,
    };
    for (at, window) in windows.iter_mut().enumerate() {
        window.column = id(RowColumn::Window(at));
    }
    let sort = (ordered.into_iter().zip(&query.order_by))
        .map(|(column, item)| sort_key(SortTarget::Column(id(column)), item))
        .collect();
    let picked: Vec<Range<u32>> = (picked.into_iter())
        .map(|picked| match picked {
            Picked::First(columns) => 0..columns as u32,
            Picked::One(column) => id(column)..id(column) + 1,
        })
        .collect();
    let output = row_items(&query.select, written, &picked, &windows, cols);
    let mut select = Vec::new();
    for id in picked.into_iter().flatten() {
        if !select.contains(&id) {
            select.push(id);
        }
    }
    let project = Some(select);
    Ok((Body::Rows { project, windows }, sort, output))
}

/// What each item of a row query's `select` picks, and the windows among them.
fn pick_columns(
    select: &[SelectItem<'_>],
    cols: &mut Columns<'_, '_>,
) -> Result<(Vec<Picked>, Vec<types::Window>), PlanError> {
    let mut windows = Vec::new();
    let mut picked = Vec::with_capacity(select.len());
    for item in select {
        picked.push(match &item.expr {
            star if star.is_star() => {
                let given = star.star_of(cols.table);
                Picked::First(given.map_or(0, <[_]>::len))
            }
            Expr::Window(window) => {
                windows.push(window::plan_window(window, cols)?);
                Picked::One(RowColumn::Window(windows.len() - 1))
            }
            expr => Picked::One(RowColumn::Read(cols.resolve(expr)?)),
        });
    }
    Ok((picked, windows))
}

/// The column each ORDER BY key of a row query is, whose SELECT items are `picked`: a SELECT
/// item orders by its column; any other expression, by the column it is.
fn order_columns(
    query: &Query<'_>,
    picked: &[Picked],
    cols: &mut Columns<'_, '_>,
) -> Result<Vec<RowColumn>, PlanError> {
    let mut ordered = Vec::with_capacity(query.order_by.len());
    for item in &query.order_by {
        let mut selected = query.select.iter().zip(picked);
        ordered.push(
            match selected.find(|(selected, _)| selected.expr == item.expr) {
                Some((_, Picked::One(column))) => *column,
                _ => RowColumn::Read(cols.resolve(&item.expr)?),
            },
        );
    }
    Ok(ordered)
}

fn sort_key(target: SortTarget, item: &OrderItem<'_>) -> SortKey {
    SortKey {
        target,
        order: item.order,
    }
}

/// The columns of its table, of `columns`, that `plan` and its join's `on` read, ascending. A
/// computed column is read through its inputs, and a window's is made after the scan.
fn scanned(plan: &WcolLogicalPlan, on: &JoinOn, columns: usize) -> Vec<u32> {
    let mut scanned: Vec<u32> = (plan.filter.iter().chain(&on.predicates))
        .flat_map(Predicate::columns)
        .chain(on.keys.iter().flat_map(|key| key.columns))
        .collect();
    scanned.extend((plan.computed.iter()).flat_map(|column| column.expr.inputs()));
    match &plan.body {
        Body::Aggregate(agg) => {
            scanned.extend(&agg.group_by);
            scanned.extend(agg.aggregates.iter().filter_map(|agg| agg.column()));
        }
        Body::Rows { project, windows } => {
            scanned.extend(project.iter().flatten());
            scanned.extend(windows.iter().flat_map(types::Window::inputs));
        }
    }
    scanned.extend(plan.sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        SortTarget::Aggregate(_) => None,
    }));
    scanned.retain(|&id| (id as usize) < columns);
    scanned.sort_unstable();
    scanned.dedup();
    scanned
}

/// A JOIN's ON, split into the keys it equates and the rest of its conjuncts, in order, each read
/// of the pairs the predicates before it pass.
fn join_on(on: Option<&Expr<'_>>, cols: &mut Columns<'_, '_>) -> Result<JoinOn, PlanError> {
    cols.within(Rows::default(), |cols| {
        let mut split = JoinOn::default();
        let mut conjuncts: Vec<_> = on.into_iter().collect();
        while let Some(conjunct) = conjuncts.pop() {
            match conjunct {
                Expr::And(left, right) => conjuncts.extend([&**right, &**left]),
                _ => match on_key(conjunct, cols) {
                    Some(key) => split.keys.push(key),
                    None => {
                        let found = collect_filters(conjunct, cols)?;
                        cols.keep(&found);
                        split.predicates.extend(found);
                    }
                },
            }
        }
        Ok(split)
    })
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
                order: KeyOrder::ASCENDING,
            });
        }
    }
    Ok(plan)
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

/// `conjunct` of a JOIN's ON as a key part: an equality of a table column of each side, of one
/// type, whose stored values are then equal where the values are.
fn on_key(conjunct: &Expr<'_>, cols: &Columns<'_, '_>) -> Option<OnKey> {
    let (left, right, null_safe) = match conjunct {
        Expr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } => (left, right, false),
        Expr::Distinct {
            left,
            right,
            negated: true,
        } => (left, right, true),
        _ => return None,
    };
    let column = |expr: &Expr<'_>| {
        let id = cols.find(expr)?;
        Some((id, cols.table.get(id as usize)?))
    };
    let ((left, a), (right, b)) = (column(left)?, column(right)?);
    let stored = a.print.is_stored() && b.print.is_stored();
    let alike = a.kind == b.kind && (stored || a.print == b.print);
    (a.side != b.side && alike).then_some(OnKey {
        columns: [left, right],
        null_safe,
    })
}

#[cfg(test)]
mod tests;
