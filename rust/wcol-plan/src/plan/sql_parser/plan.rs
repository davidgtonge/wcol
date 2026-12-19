//! Query planning against a column list. No file format, dictionaries, or execution state.

use super::lower::lower;
use super::{AggFn, BinOp, Expr, Ident, Query};
use crate::plan::logical::{Aggregate, Body, Limit, WcolLogicalPlan};
use wcol_aggregate::CountBound;
use wcol_exec::kernels::compute::Replace;
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::types::{AggExpr, AggKind, SortKey, SortTarget};
use wcol_exec::tasks::finalise::json::Print;
use wcol_predicate::float_key::float_text_literal;
use wcol_predicate::{CmpOp, Literal, Predicate};

use wcol_data::catalog::ColumnKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column<'a> {
    pub name: &'a str,
    pub kind: ColumnKind,
    /// Whether it holds integers, whose sums are exact.
    pub integer: bool,
    /// How its values print, which says too what a literal compared with them means. Any
    /// other than plain is a type that no function, and no aggregate but a count, MIN or
    /// MAX (and a DECIMAL's SUM and AVG), takes.
    pub print: Print,
}

/// One result column, in `SELECT` order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputItem {
    pub name: String,
    pub source: OutputSource,
    pub print: Print,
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

use wcol_data::catalog::MAX_GROUP_KEYS;
use wcol_exec::program::types::{AddMultiple, GroupValue};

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
}

/// What a column of a logical type WCOL prints its own way does not take.
const TYPED: &str = "a DATE, TIME, TIMESTAMP, DECIMAL or UUID column";

/// Plan `query` against `columns`: what it asks of its table, and its result columns, named by
/// alias or by the expression as DuckDB prints it.
pub fn plan_query(
    query: &Query<'_>,
    columns: &[Column<'_>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    plan_lowered(&lower(query)?, &query.select, columns)
}

/// [`plan_query`] of a query in the forms [`lower`] gives, whose result columns are named as
/// `written`, its SELECT list before lowering, names them.
fn plan_lowered<'a>(
    query: &'a Query<'a>,
    written: &[super::SelectItem<'_>],
    columns: &[Column<'a>],
) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    let row_count = |value: u64| {
        u32::try_from(value)
            .map(u64::from)
            .map_err(|_| PlanError::Unsupported("LIMIT or OFFSET above 2^32 - 1"))
    };
    let fetch = query.limit.map(row_count).transpose()?;
    let skip = row_count(query.offset.unwrap_or(0))?;
    let limit = (fetch.is_some() || skip != 0).then_some(Limit { skip, fetch });
    let filter = match &query.where_ {
        Some(pred) => collect_filters(pred, columns)?,
        None => Vec::new(),
    };

    let mut cols = Columns::new(columns);
    let mut agg = Aggregate {
        group_by: Vec::new(),
        aggregates: Vec::new(),
        computed: Vec::new(),
        having: None,
    };
    for expr in &query.group_by {
        // `GROUP BY 1` names the first SELECT item, and `GROUP BY m` the one aliased `m` when
        // no column is named so.
        let expr = match expr {
            Expr::Int(ordinal) => &select_ordinal(*ordinal, &query.select)?.expr,
            Expr::Ident(Ident(name)) if find_column(name, columns).is_err() => query
                .select
                .iter()
                .find(|item| item.alias.is_some_and(|alias| same_name(alias.0, name)))
                .map_or(expr, |item| &item.expr),
            other => other,
        };
        let id = cols.resolve(expr)?;
        if agg.group_by.contains(&id) {
            continue;
        }
        if agg.group_by.len() >= MAX_GROUP_KEYS {
            return Err(PlanError::Unsupported("too many GROUP BY keys"));
        }
        agg.group_by.push(id);
    }

    let grouped = !agg.group_by.is_empty();
    let mut select = Vec::new();
    for item in &query.select {
        if let Expr::Agg {
            func,
            arg,
            distinct,
        } = &item.expr
        {
            if let Some((column, offset)) = sum_plus(*func, arg, columns) {
                let [base, times] =
                    sum_and_count(column).map(|a| add_aggregate(&mut agg.aggregates, a));
                let computed = GroupValue::AddMultiple(AddMultiple {
                    base,
                    times,
                    factor: offset.into(),
                });
                if !agg.computed.contains(&computed) {
                    agg.computed.push(computed);
                }
            } else {
                add_aggregate(
                    &mut agg.aggregates,
                    aggregate_of(*func, arg, *distinct, &mut cols)?,
                );
            }
        } else if !grouped {
            let ids = match item.expr {
                Expr::Star => 0..columns.len() as u32,
                _ => match expr_to_col_id(&item.expr, columns) {
                    Some(id) => id..id + 1,
                    None => 0..0,
                },
            };
            for id in ids {
                if !select.contains(&id) {
                    select.push(id);
                }
            }
        }
    }
    agg.having = match &query.having {
        None => None,
        Some(_) if !grouped => return Err(PlanError::Unsupported("HAVING without GROUP BY")),
        Some(having) => {
            let mut bound = None;
            count_bound(having, &mut cols, &mut agg.aggregates, &mut bound)?;
            bound
        }
    };
    let aggregate_query = grouped || !agg.aggregates.is_empty();

    // An ungrouped aggregate is one row: its ORDER BY is a no-op.
    let mut sort = Vec::new();
    if grouped || !aggregate_query {
        for item in &query.order_by {
            let target = if grouped {
                group_order(&item.expr, &cols, &query.select, &agg)?
            } else {
                // Every key must be a plain column: dropping one would return rows in the
                // wrong order.
                let expr = order_by_target(&item.expr, &query.select)?;
                SortTarget::Column(row_column(
                    expr,
                    columns,
                    "ORDER BY on a row query needs a column",
                )?)
            };
            sort.push(SortKey {
                target,
                descending: item.desc,
                nulls_first: false,
            });
        }
    }

    let output = output_items(
        &query.select,
        written,
        &cols,
        aggregate_query.then_some(&agg),
    )?;
    let mut scanned: Vec<u32> = filter.iter().map(Predicate::column).collect();
    scanned.extend(&agg.group_by);
    scanned.extend(agg.aggregates.iter().filter_map(|agg| agg.column));
    scanned.extend(cols.computed.iter().flat_map(|column| column.expr.inputs()));
    // A computed column is read through its inputs.
    scanned.retain(|&id| (id as usize) < columns.len());
    scanned.extend(&select);
    if !aggregate_query {
        scanned.extend(sort.iter().filter_map(|key| match key.target {
            SortTarget::Column(column) => Some(column),
            SortTarget::Aggregate(_) => None,
        }));
    }
    scanned.sort_unstable();
    scanned.dedup();
    let body = if aggregate_query {
        Body::Aggregate(agg)
    } else {
        // A row query whose SELECT list is exactly the scanned columns needs no projection.
        let project = (!select.is_empty() && select != scanned).then_some(select);
        Body::Rows { project }
    };
    let logical = WcolLogicalPlan {
        table: query.from.0.to_string(),
        columns: scanned,
        computed: cols.computed,
        filter,
        body,
        sort,
        limit,
    };
    Ok((logical, output))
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

fn select_ordinal<'q, 'a>(
    ordinal: i64,
    select: &'q [super::SelectItem<'a>],
) -> Result<&'q super::SelectItem<'a>, PlanError> {
    usize::try_from(ordinal)
        .ok()
        .and_then(|n| n.checked_sub(1))
        .and_then(|index| select.get(index))
        .ok_or(PlanError::Unsupported(
            "ordinal out of range of the SELECT list",
        ))
}

/// The expression an `ORDER BY` item names: a SELECT ordinal or alias resolves to that
/// item's expression (an alias wins over a source column of the same name), anything else
/// is itself.
fn order_by_target<'q, 'a>(
    order_expr: &'q Expr<'a>,
    select: &'q [super::SelectItem<'a>],
) -> Result<&'q Expr<'a>, PlanError> {
    Ok(match order_expr {
        Expr::Int(ordinal) => &select_ordinal(*ordinal, select)?.expr,
        Expr::Ident(Ident(name)) => select
            .iter()
            .find(|item| item.alias.is_some_and(|alias| same_name(alias.0, name)))
            .map_or(order_expr, |item| &item.expr),
        other => other,
    })
}

/// The index of aggregate call `expr` among `agg`'s aggregates, then its computed values.
fn aggregate_index(expr: &Expr<'_>, cols: &Columns<'_, '_>, agg: &Aggregate) -> Option<u32> {
    let Expr::Agg {
        func,
        arg,
        distinct,
    } = expr
    else {
        return None;
    };
    if let Some((column, offset)) = sum_plus(*func, arg, cols.table) {
        let position = |wanted| agg.aggregates.iter().position(|have| *have == wanted);
        let [base, times] = sum_and_count(column).map(position);
        let wanted = GroupValue::AddMultiple(AddMultiple {
            base: base? as u32,
            times: times? as u32,
            factor: offset.into(),
        });
        let at = agg.computed.iter().position(|have| *have == wanted)?;
        return Some((agg.aggregates.len() + at) as u32);
    }
    agg.aggregates
        .iter()
        .position(|aggregate| aggregate_matches_expr(*func, arg, *distinct, aggregate, cols))
        .map(|index| index as u32)
}

/// Result columns for the `SELECT` list, named as `written` names them. A grouped or aggregate
/// query may only select group keys and aggregates; a row query selects source columns (`*`
/// expands to all of them).
fn output_items<'a>(
    select: &[super::SelectItem<'a>],
    written: &[super::SelectItem<'_>],
    cols: &Columns<'_, 'a>,
    aggregate: Option<&Aggregate>,
) -> Result<Vec<OutputItem>, PlanError> {
    let columns = cols.table;
    let mut out = Vec::with_capacity(select.len());
    for (item, written) in select.iter().zip(written) {
        let source = if let Some(agg) = aggregate {
            if let Some(index) = aggregate_index(&item.expr, cols, agg) {
                OutputSource::Aggregate(index)
            } else {
                let not_grouped =
                    PlanError::Unsupported("selected column is neither a key nor an aggregate");
                let id = cols.find(&item.expr).ok_or(not_grouped)?;
                let key = agg
                    .group_by
                    .iter()
                    .position(|&column| column == id)
                    .ok_or(not_grouped)?;
                OutputSource::Key(key as u32)
            }
        } else if matches!(item.expr, Expr::Star) {
            for (id, column) in columns.iter().enumerate() {
                out.push(OutputItem {
                    name: column.name.to_string(),
                    source: OutputSource::Column(id as u32),
                    print: column.print,
                });
            }
            continue;
        } else {
            OutputSource::Column(row_column(
                &item.expr,
                columns,
                "selected expression is not a column",
            )?)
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
        let print = source_print(source, columns, aggregate);
        out.push(OutputItem {
            name,
            source,
            print,
        });
    }
    Ok(out)
}

/// How result column `source` prints: as the column it is, or the column a SUM, AVG, MIN or
/// MAX aggregates; anything else, a count or a value computed from them, plain.
fn source_print(source: OutputSource, columns: &[Column<'_>], agg: Option<&Aggregate>) -> Print {
    let column = match source {
        OutputSource::Column(id) => Some(id),
        OutputSource::Key(key) => agg.and_then(|agg| agg.group_by.get(key as usize).copied()),
        OutputSource::Aggregate(index) => agg
            .and_then(|agg| agg.aggregates.get(index as usize))
            .filter(|agg| {
                matches!(
                    agg.kind,
                    AggKind::Sum | AggKind::Avg | AggKind::Min | AggKind::Max
                )
            })
            .and_then(|agg| agg.column),
    };
    column.map_or(Print::Plain, |id| print_of(id, columns))
}

/// DuckDB's column name for an unaliased expression: `count_star()`, `sum(a)`,
/// `count(DISTINCT a)`, `sum((a + 1))`.
fn output_name(expr: &Expr<'_>) -> String {
    match expr {
        Expr::Star => "*".to_string(),
        Expr::Ident(Ident(name)) => name.to_string(),
        Expr::Qualified { table, column } => format!("{}.{}", table.0, column.0),
        Expr::Int(value) => value.to_string(),
        Expr::Number(text) => text
            .parse::<f64>()
            .map_or(text.to_string(), |v| v.to_string()),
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
        Expr::Binary { op, left, right } => {
            let op = match op {
                BinOp::Add => "+",
                BinOp::Sub => "-",
            };
            format!("({} {op} {})", output_name(left), output_name(right))
        }
        _ => "?column?".to_string(),
    }
}

/// The columns a query reads, and those it computes from them ([`ColumnExpr`]): one for each
/// expression, numbered after the table's columns and the row id that follows them.
#[derive(Clone)]
struct Columns<'q, 'a> {
    table: &'q [Column<'a>],
    computed: Vec<Computed>,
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

    /// The column `expr` is: a table column, or the column computing it, added if new.
    fn resolve(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let computed = match expr {
            Expr::Ident(Ident(name)) => return find_column(name, self.table),
            Expr::Int(value) => ColumnExpr::Constant(*value),
            Expr::Binary { op, left, right } => {
                let (column, delta) = match (op, left.as_ref(), right.as_ref()) {
                    (BinOp::Add, column, Expr::Int(k)) | (BinOp::Add, Expr::Int(k), column) => {
                        (column, *k)
                    }
                    (BinOp::Sub, column, Expr::Int(k)) => (
                        column,
                        k.checked_neg()
                            .ok_or(PlanError::Unsupported("an integer past INT64"))?,
                    ),
                    _ => {
                        return Err(PlanError::Unsupported(
                            "arithmetic but a column plus an integer",
                        ))
                    }
                };
                ColumnExpr::AddInt {
                    column: self.resolve_kind(column, ColumnKind::Number)?,
                    delta,
                }
            }
            Expr::Call { name, args } => match (name.0.to_ascii_lowercase().as_str(), &args[..]) {
                // Integer seconds since the epoch, UTC, as the table stores them.
                ("todatetime", [seconds]) => return self.resolve_kind(seconds, ColumnKind::Number),
                ("date_trunc", [Expr::Str(unit), seconds])
                    if unit.eq_ignore_ascii_case("minute") =>
                {
                    ColumnExpr::TruncMinute {
                        seconds: self.resolve_kind(seconds, ColumnKind::Number)?,
                    }
                }
                ("extract", [Expr::Str(unit), seconds]) if unit.eq_ignore_ascii_case("minute") => {
                    ColumnExpr::MinuteOfHour {
                        seconds: self.resolve_kind(seconds, ColumnKind::Number)?,
                    }
                }
                // DuckDB's `length` counts characters; its `strlen`, bytes.
                ("length", [text]) => ColumnExpr::CharLength {
                    text: self.resolve_kind(text, ColumnKind::Text)?,
                },
                ("strlen", [text]) => ColumnExpr::ByteLength {
                    text: self.resolve_kind(text, ColumnKind::Text)?,
                },
                ("regexp_replace", [text, Expr::Str(pattern), Expr::Str(replacement)]) => {
                    Replace::new(pattern, replacement).map_err(|_| {
                        PlanError::Unsupported(
                            "a REGEXP_REPLACE pattern or rewrite the scan cannot run as RE2 does",
                        )
                    })?;
                    ColumnExpr::RegexpReplace {
                        text: self.table_text(text)?,
                        pattern: pattern.to_string(),
                        replacement: replacement.to_string(),
                    }
                }
                _ => return Err(PlanError::Unsupported("a function other than a column's")),
            },
            Expr::Case {
                branches,
                otherwise,
            } => {
                let [(when, then)] = &branches[..] else {
                    return Err(PlanError::Unsupported("CASE with more than one WHEN"));
                };
                let otherwise = match otherwise.as_deref() {
                    None => None,
                    Some(Expr::Str(text)) => Some(text.to_string()),
                    Some(_) => return Err(PlanError::Unsupported("CASE whose ELSE is not text")),
                };
                ColumnExpr::Case {
                    when: collect_filters(when, self.table)?,
                    then: self.table_text(then)?,
                    otherwise,
                }
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "an expression the scan cannot compute",
                ))
            }
        };
        if let Some(found) = self.computed.iter().find(|column| column.expr == computed) {
            return Ok(found.id);
        }
        let id = u32::try_from(self.table.len() + 1 + self.computed.len())
            .map_err(|_| PlanError::Unsupported("too many columns"))?;
        self.computed.push(Computed { id, expr: computed });
        Ok(id)
    }

    /// [`Self::resolve`] of an expression that must be of `kind`, and plain: a function of a
    /// column printing its own way would take its stored integer or bytes for its value.
    fn resolve_kind(&mut self, expr: &Expr<'_>, kind: ColumnKind) -> Result<u32, PlanError> {
        let id = self.resolve(expr)?;
        if self.kind(id) != Some(kind) {
            Err(PlanError::Unsupported("an argument of the wrong type"))
        } else if print_of(id, self.table) != Print::Plain {
            Err(PlanError::Unsupported(TYPED))
        } else {
            Ok(id)
        }
    }

    /// The text column of the table `expr` names: a text expression's input, which the scan
    /// reads ([`ColumnExpr::kind`]).
    fn table_text(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let id = self.resolve_kind(expr, ColumnKind::Text)?;
        if (id as usize) < self.table.len() {
            Ok(id)
        } else {
            Err(PlanError::Unsupported(
                "a text expression of a computed column",
            ))
        }
    }

    /// What column `id` holds, a table's or a computed one.
    fn kind(&self, id: u32) -> Option<ColumnKind> {
        column_kind(id, self.table).or_else(|| {
            self.computed
                .iter()
                .find(|column| column.id == id)
                .map(|column| column.expr.kind())
        })
    }
}

fn column_kind(id: u32, columns: &[Column<'_>]) -> Option<ColumnKind> {
    columns.get(id as usize).map(|column| column.kind)
}

/// How column `id` prints: a computed column, plainly.
fn print_of(id: u32, columns: &[Column<'_>]) -> Print {
    columns
        .get(id as usize)
        .map_or(Print::Plain, |column| column.print)
}

/// The table column `name` names, as DuckDB names columns: in its own spelling or with any of
/// its ASCII letters in the other case. A name more than one column answers to is the request's
/// mistake, though one of them is spelt so: DuckDB renames the later one as it reads the file.
fn find_column(name: &str, columns: &[Column<'_>]) -> Result<u32, PlanError> {
    let mut named = (0..)
        .zip(columns)
        .filter(|(_, column)| same_name(column.name, name));
    match (named.next(), named.next()) {
        (Some((id, _)), None) => Ok(id),
        (None, _) => Err(PlanError::UnknownColumn),
        (Some(_), Some(_)) => Err(PlanError::AmbiguousColumn),
    }
}

/// Whether two names are one: SQL names columns and aliases in either case of ASCII letters.
fn same_name(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn expr_to_col_name<'a>(expr: &'a Expr<'a>) -> Option<&'a str> {
    match expr {
        Expr::Ident(Ident(name)) => Some(*name),
        _ => None,
    }
}

/// The table column a row query's `expr` names: a name the table lacks is the request's;
/// any other expression, `computed`, is one a row query does not compute.
fn row_column(
    expr: &Expr<'_>,
    columns: &[Column<'_>],
    computed: &'static str,
) -> Result<u32, PlanError> {
    let name = expr_to_col_name(expr).ok_or(PlanError::Unsupported(computed))?;
    find_column(name, columns)
}

fn expr_to_col_id(expr: &Expr, columns: &[Column<'_>]) -> Option<u32> {
    find_column(expr_to_col_name(expr)?, columns).ok()
}

/// A literal, kept exact: an integer above 2^53 must not round through `f64`.
fn expr_to_literal(expr: &Expr<'_>) -> Option<Literal> {
    match expr {
        Expr::Int(value) => Some(Literal::Int(*value)),
        Expr::Number(text) => text.parse().ok().map(Literal::float),
        Expr::Str(value) => Some(Literal::Text(value.to_string())),
        Expr::Binary {
            op: BinOp::Sub,
            left,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Int(0), Expr::Int(value)) => value.checked_neg().map(Literal::Int),
            (Expr::Int(0), Expr::Number(text)) => {
                text.parse::<f64>().ok().map(|v| Literal::float(-v))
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
    // A constant added to a typed value, or a sum of dates, means nothing its integer does.
    match (print_of(column, cols.table), kind) {
        (Print::Plain, _) => {}
        _ if offset != 0 => return Err(PlanError::Unsupported(TYPED)),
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
    let index = add_aggregate(aggregates, aggregate) as usize;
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

/// Adds `aggregate` to `aggregates` if it is new; its index there.
fn add_aggregate(aggregates: &mut Vec<AggExpr>, aggregate: AggExpr) -> u32 {
    let index = aggregates.iter().position(|have| *have == aggregate);
    let index = index.unwrap_or_else(|| {
        aggregates.push(aggregate);
        aggregates.len() - 1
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
    if let Some(found) = offset_arg(expr, cols.table) {
        return Ok(Some(found));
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

/// A grouped `ORDER BY` key: a SELECT alias, ordinal or expression, an aggregate, or a
/// `GROUP BY` column.
fn group_order<'a>(
    order_expr: &Expr<'a>,
    cols: &Columns<'_, 'a>,
    select: &[super::SelectItem<'a>],
    agg: &Aggregate,
) -> Result<SortTarget, PlanError> {
    let expr = order_by_target(order_expr, select)?;
    if let Some(index) = aggregate_index(expr, cols, agg) {
        return Ok(SortTarget::Aggregate(index));
    }
    let not_grouped = PlanError::Unsupported("ORDER BY is neither a key nor an aggregate");
    let id = cols.find(expr).ok_or(not_grouped)?;
    if agg.group_by.contains(&id) {
        Ok(SortTarget::Column(id))
    } else {
        Err(not_grouped)
    }
}

fn aggregate_matches_expr(
    func: AggFn,
    arg: &Expr<'_>,
    distinct: bool,
    aggregate: &AggExpr,
    cols: &Columns<'_, '_>,
) -> bool {
    if matches!((func, arg), (AggFn::Count, Expr::Star)) {
        return aggregate.kind == AggKind::CountStar;
    }
    let found = offset_arg(arg, cols.table).or_else(|| cols.find(arg).map(|id| (id, 0)));
    let Some((column, offset)) = found else {
        return false;
    };
    if aggregate.column != Some(column) || aggregate.offset != offset {
        return false;
    }
    matches!(
        (func, distinct, aggregate.kind),
        (AggFn::Count, true, AggKind::CountDistinct)
            | (AggFn::Count, false, AggKind::Count)
            | (AggFn::Sum, _, AggKind::Sum)
            | (AggFn::Avg, _, AggKind::Avg)
            | (AggFn::Min, _, AggKind::Min)
            | (AggFn::Max, _, AggKind::Max)
            | (AggFn::ApproxDistinct, _, AggKind::ApproxDistinct)
    )
}

/// `pred` as a conjunction of predicates.
fn collect_filters<'a>(
    pred: &'a Expr<'a>,
    columns: &[Column<'a>],
) -> Result<Vec<Predicate>, PlanError> {
    let mut out = Vec::new();
    collect_filters_impl(pred, columns, &mut out)?;
    Ok(out)
}

fn collect_filters_impl<'a>(
    pred: &'a Expr<'a>,
    columns: &[Column<'a>],
    out: &mut Vec<Predicate>,
) -> Result<(), PlanError> {
    match pred {
        Expr::And(left, right) => {
            collect_filters_impl(left, columns, out)?;
            collect_filters_impl(right, columns, out)?;
        }
        Expr::Compare { op, left, right } => {
            // `col op literal`, or `literal op col` with the comparison mirrored.
            let literal = |expr: &Expr<'_>| expr_to_literal(expr).is_some();
            let (name, value, op) = match (expr_to_col_name(left), expr_to_col_name(right)) {
                (Some(name), _) if literal(right) => (name, right.as_ref(), *op),
                (_, Some(name)) if literal(left) => (name, left.as_ref(), op.mirror()),
                _ => {
                    return Err(PlanError::Unsupported(
                        "comparison is not column against literal",
                    ))
                }
            };
            let column = find_column(name, columns)?;
            let (op, value) = match column_literal(value, column, columns)? {
                ColumnLiteral::Plain(value) => (op, value),
                ColumnLiteral::Scaled(value) => {
                    let (op, value) = compare_scaled(op, value);
                    (op, Literal::Int(value))
                }
            };
            out.push(Predicate::Compare { column, op, value });
        }
        Expr::In {
            left,
            values,
            negated,
        } => {
            let name =
                expr_to_col_name(left).ok_or(PlanError::Unsupported("IN on an expression"))?;
            let column = find_column(name, columns)?;
            // A value the column cannot hold matches no row.
            let values = values
                .iter()
                .map(|value| match column_literal(value, column, columns)? {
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
        } => {
            let (Some(name), Expr::Str(pattern)) = (expr_to_col_name(left), pattern.as_ref())
            else {
                return Err(PlanError::Unsupported(
                    "LIKE needs a column and a string pattern",
                ));
            };
            let column = find_column(name, columns)?;
            if print_of(column, columns) != Print::Plain {
                return Err(PlanError::Unsupported(TYPED));
            }
            // DuckDB has no LIKE of a number, and no kernel runs one.
            if column_kind(column, columns) != Some(ColumnKind::Text) {
                return Err(PlanError::TextForNumber);
            }
            out.push(Predicate::Like {
                column,
                pattern: pattern.to_string(),
                negated: *negated,
            });
        }
        Expr::IsNull { left, negated } => {
            let name =
                expr_to_col_name(left).ok_or(PlanError::Unsupported("IS NULL of an expression"))?;
            out.push(Predicate::IsNull {
                column: find_column(name, columns)?,
                negated: *negated,
            });
        }
        Expr::Or(..) => return Err(PlanError::Unsupported("OR")),
        // Anything else (functions, arithmetic, bare columns) is not a predicate we can run;
        // dropping it would silently widen the result.
        _ => return Err(PlanError::Unsupported("predicate")),
    }
    Ok(())
}

/// `value` as column `column` compares with it. A `'YYYY-MM-DD'` literal against a numeric
/// column means days since 1970-01-01, the storage of Parquet `DATE` (and ClickBench
/// `EventDate`). `'NaN'` and `'inf'` pass through for float columns. Any other text against a
/// number, and any number against text, is refused: DuckDB casts one to the other's type, or
/// refuses, and the executor compares neither.
fn literal_for_column(
    value: Literal,
    column: u32,
    columns: &[Column<'_>],
) -> Result<Literal, PlanError> {
    match (&value, column_kind(column, columns)) {
        (Literal::Text(text), Some(ColumnKind::Number)) => {
            if float_text_literal(text).is_some() {
                return Ok(value);
            }
            date_days(text)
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
    columns: &[Column<'_>],
) -> Result<ColumnLiteral, PlanError> {
    let text = |expected| match value {
        Expr::Str(text) => Ok(text.as_ref()),
        _ => Err(PlanError::LiteralType(expected)),
    };
    let typed = |exact: Option<Exact>, digits, expected| {
        let exact = exact.ok_or(PlanError::LiteralType(expected))?;
        Ok(ColumnLiteral::Scaled(exact.at(digits)))
    };
    match print_of(column, columns) {
        Print::Plain => {
            let literal = expr_to_literal(value).ok_or(PlanError::Unsupported(
                "a value compared with a column is not a literal",
            ))?;
            Ok(ColumnLiteral::Plain(literal_for_column(
                literal, column, columns,
            )?))
        }
        Print::Decimal { scale } => typed(exact_number(value), scale, "a DECIMAL takes a number"),
        Print::Date => {
            const EXPECTED: &str = "a DATE takes 'YYYY-MM-DD'";
            let days = date_days(text(EXPECTED)?).ok_or(PlanError::LiteralType(EXPECTED))?;
            typed(Some(Exact::integer(days)), 0, EXPECTED)
        }
        Print::Time { unit, .. } => {
            const EXPECTED: &str = "a TIME takes 'HH:MM:SS' and any fraction of a second";
            typed(time_of_day(text(EXPECTED)?), unit.digits(), EXPECTED)
        }
        Print::Timestamp { unit, utc } => {
            const EXPECTED: &str =
                "a TIMESTAMP takes 'YYYY-MM-DD HH:MM:SS', any fraction of a second, and an offset from UTC only if adjusted to UTC";
            typed(timestamp(text(EXPECTED)?, utc), unit.digits(), EXPECTED)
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
struct Exact {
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
}

/// A number literal, or one negated, exact.
fn exact_number(value: &Expr<'_>) -> Option<Exact> {
    let negate = |exact: Exact| Exact {
        digits: -exact.digits,
        ..exact
    };
    match value {
        Expr::Int(value) => Some(Exact::integer(*value)),
        Expr::Number(text) => number_text(text),
        Expr::Binary {
            op: BinOp::Sub,
            left,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (Expr::Int(0), Expr::Int(value)) => Some(negate(Exact::integer(*value))),
            (Expr::Int(0), Expr::Number(text)) => number_text(text).map(negate),
            _ => None,
        },
        _ => None,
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
fn timestamp(text: &str, utc: bool) -> Option<Exact> {
    let days = date_days(text.get(..10)?)?;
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

/// Days since 1970-01-01 for an ISO `YYYY-MM-DD` date (Howard Hinnant's civil-date algorithm).
fn date_days(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let digits = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = text.get(range)?;
        part.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| part.parse().ok())?
    };
    let (year, month, day) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=month_days).contains(&day) {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

#[cfg(test)]
mod typed_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_sql_v0;
    use wcol_predicate::CmpOp;

    fn columns() -> Vec<Column<'static>> {
        vec![
            Column {
                name: "CounterID",
                kind: ColumnKind::Number,
                integer: true,
                print: Print::Plain,
            },
            Column {
                name: "Income",
                kind: ColumnKind::Number,
                integer: true,
                print: Print::Plain,
            },
            Column {
                name: "URL",
                kind: ColumnKind::Text,
                integer: false,
                print: Print::Plain,
            },
        ]
    }

    fn plan(sql: &str) -> Result<WcolLogicalPlan, PlanError> {
        let query = parse_sql_v0(sql).unwrap();
        plan_query(&query, &columns()).map(|(logical, _)| logical)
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
        assert_eq!(
            plan("SELECT COUNT(*) FROM hits WHERE Income + 1 IS NULL"),
            Err(PlanError::Unsupported("IS NULL of an expression"))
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

    /// NOT is planned as the predicate it negates; OR is refused, as no filter runs one.
    #[test]
    fn not_is_its_opposite_and_or_is_refused() {
        assert_eq!(
            plan("SELECT COUNT(*) FROM hits WHERE NOT (CounterID = 1 OR URL LIKE '%x%')"),
            plan("SELECT COUNT(*) FROM hits WHERE CounterID <> 1 AND URL NOT LIKE '%x%'"),
        );
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE CounterID = 1 OR Income = 2",
            "SELECT COUNT(*) FROM hits WHERE NOT (CounterID = 1 AND Income = 2)",
        ] {
            assert_eq!(plan(sql), Err(PlanError::Unsupported("OR")), "{sql}");
        }
    }

    /// Lowering walks a chain in a loop, and planning takes a frame a link of the chains the
    /// parser bounds: the largest conjunction it reads, negated or not, plans on a thread with
    /// half of Wasm's 1 MiB stack, built for debugging as for release.
    #[test]
    fn the_largest_conjunction_plans_on_half_the_wasm_stack() {
        let terms = vec!["CounterID = 1"; 1000].join(" AND ");
        let planned = |sql: String| {
            let small = std::thread::Builder::new().stack_size(512 << 10);
            small
                .spawn(move || plan(&sql).map(|_| ()))
                .unwrap()
                .join()
                .unwrap()
        };
        let query = |predicate: &str| format!("SELECT COUNT(*) FROM hits WHERE {predicate}");
        assert_eq!(planned(query(&terms)), Ok(()));
        let negated = planned(query(&format!("NOT ({terms})")));
        assert_eq!(negated, Err(PlanError::Unsupported("OR")));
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
            print: Print::Plain,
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
                computed(4, ColumnExpr::Constant(1)),
                computed(
                    5,
                    ColumnExpr::AddInt {
                        column: 1,
                        delta: -1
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
        let refused = [
            q("SUM(Income) > 1"),
            q("COUNT(*) <> 3"),
            q("COUNT(*) > 1 AND COUNT(Income) > 1"),
            q("COUNT(*) > 1.5"),
            q("COUNT(DISTINCT Income) > 1"),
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

    /// `CASE` is a text column the scan computes from a table column; the scan reads its
    /// predicates' columns too.
    #[test]
    fn a_case_becomes_a_text_column() {
        let texts = plan(
            "SELECT CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END AS Src, \
             AVG(length(CASE WHEN (CounterID = 0 AND Income > 2) THEN URL ELSE '' END)) \
             FROM hits GROUP BY Src",
        )
        .unwrap();
        let computed = |id, expr| Computed { id, expr };
        let case = ColumnExpr::Case {
            when: vec![
                compare(0, CmpOp::Eq, Literal::Int(0)),
                compare(1, CmpOp::Gt, Literal::Int(2)),
            ],
            then: 2,
            otherwise: Some(String::new()),
        };
        let length = ColumnExpr::CharLength { text: 4 };
        assert_eq!(texts.computed, vec![computed(4, case), computed(5, length)]);
        assert_eq!(texts.columns, vec![0, 1, 2]);
        assert_eq!(texts.aggregate().unwrap().group_by, vec![4]);
        assert!(
            plan("SELECT CASE WHEN CounterID = 1 THEN URL END AS s FROM hits GROUP BY s").is_ok()
        );
        // Only a text column of the table, one WHEN and a text ELSE.
        for sql in [
            "SELECT CASE WHEN CounterID = 1 THEN Income ELSE '' END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN URL ELSE 0 END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN URL WHEN Income = 1 THEN URL END AS s \
             FROM hits GROUP BY s",
            "SELECT CASE WHEN Nope = 1 THEN URL END AS s FROM hits GROUP BY s",
            "SELECT CASE WHEN CounterID = 1 THEN CASE WHEN Income = 1 THEN URL END END AS s \
             FROM hits GROUP BY s",
        ] {
            assert!(plan(sql).is_err(), "{sql}");
        }
    }

    /// `REGEXP_REPLACE` of a table's text column is a text column the scan computes; a
    /// pattern or rewrite the scan cannot run as RE2 does is refused.
    #[test]
    fn a_replacement_becomes_a_text_column() {
        let texts = plan(
            "SELECT REGEXP_REPLACE(URL, '^https?://([^/]+)/.*$', '\\1') AS k, \
             AVG(length(URL)) FROM hits GROUP BY k",
        )
        .unwrap();
        let host = ColumnExpr::RegexpReplace {
            text: 2,
            pattern: "^https?://([^/]+)/.*$".into(),
            replacement: "\\1".into(),
        };
        assert_eq!(texts.computed[0], Computed { id: 4, expr: host });
        assert_eq!(texts.aggregate().unwrap().group_by, vec![4]);
        for sql in [
            "SELECT REGEXP_REPLACE(Income, 'a', 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(REGEXP_REPLACE(URL, 'a', 'b'), 'b', 'c') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, URL, 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, '(', 'b') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, 'a', '\\1') AS k FROM hits GROUP BY k",
            "SELECT REGEXP_REPLACE(URL, '\\w', 'b') AS k FROM hits GROUP BY k",
        ] {
            assert!(plan(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn date_literals_become_days_for_numeric_columns() {
        assert_eq!(date_days("1970-01-01"), Some(0));
        assert_eq!(date_days("2013-07-01"), Some(15_887));
        assert_eq!(date_days("2000-02-29"), Some(11_016));
        assert_eq!(date_days("1969-12-31"), Some(-1));
        assert_eq!(date_days("2013-02-29"), None);
        assert_eq!(date_days("2013-7-1"), None);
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

    /// Text functions that cut, pad, search, reverse or case-fold text by characters are
    /// refused as planned, wherever a query names one, rather than run over bytes: the scan
    /// computes `length`, `strlen` and `REGEXP_REPLACE` of text, and no other function.
    #[test]
    fn other_text_functions_are_refused() {
        for call in [
            "substring(URL, 2, 3)",
            "substr(URL, 2)",
            "left(URL, 2)",
            "right(URL, 2)",
            "strpos(URL, 'a')",
            "instr(URL, 'a')",
            "lower(URL)",
            "upper(URL)",
            "reverse(URL)",
            "lpad(URL, 8, '*')",
            "rpad(URL, 8, '*')",
            "char_length(URL)",
            "length_grapheme(URL)",
            "octet_length(URL)",
            "trim(URL)",
            "replace(URL, 'a', 'b')",
            "split_part(URL, '/', 3)",
            "regexp_extract(URL, '.', 0)",
            "concat(URL, 'a')",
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

    #[test]
    fn unrecognised_predicates_are_rejected_not_dropped() {
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE CounterID = Income",
            "SELECT COUNT(*) FROM hits WHERE length(URL) > 5",
            "SELECT COUNT(*) FROM hits WHERE CounterID IN (1, Income)",
        ] {
            assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
        }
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
        let sums: Vec<AggExpr> = [4, 5, 7].map(|c| agg(AggKind::Sum, c, 0)).to_vec();
        assert_eq!(aggregate.aggregates, sums);
        let adds: Vec<ColumnExpr> = plan.computed.iter().map(|c| c.expr.clone()).collect();
        let add = |column, delta| ColumnExpr::AddInt { column, delta };
        let length = ColumnExpr::CharLength { text: 2 };
        assert_eq!(adds, [add(1, 128), add(1, -129), length, add(6, 1)]);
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
                print: Print::Plain,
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
        assert!(
            plan("SELECT CounterID FROM hits GROUP BY CounterID ORDER BY SUM(Income + 5)").is_err()
        );
    }

    #[test]
    fn keeps_text_aggregates_for_the_executor_to_judge() {
        let plan = plan("SELECT SUM(URL), COUNT(*) FROM hits").unwrap();
        assert_eq!(kinds(&plan), vec![AggKind::Sum, AggKind::CountStar]);
    }
}
