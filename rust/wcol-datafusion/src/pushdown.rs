//! Which part of a DataFusion plan over a table of WCOL's is asked of WCOL whole: a grouping, or
//! the first rows by an order.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion_catalog::default_table_source::{provider_as_source, source_as_provider};
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{
    AggregateFunction, AggregateFunctionParams, Alias, Case, Cast, ScalarFunction,
};
use datafusion_expr::{
    Aggregate, BinaryExpr, Expr, FetchType, Limit, LogicalPlan, LogicalPlanBuilder, Operator,
    ScalarUDF, SkipType, Sort, SortExpr,
};
use datafusion_functions::datetime::{date_part, date_trunc};
use datafusion_functions::regex::regexp_replace;
use datafusion_functions::unicode::character_length;
use datafusion_functions_aggregate::average::avg_udaf;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_optimizer::{ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};

use crate::{filter, WcolTable};

/// DataFusion's rules, and one that has WCOL group, count and sort the rows of a [`WcolTable`]
/// where its answer is DataFusion's. For `SessionStateBuilder::with_optimizer_rules`.
pub fn optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    // Once filters are at their tables, and before a COUNT(DISTINCT) is made two groupings.
    let before = "single_distinct_aggregation_to_group_by";
    let at = rules.iter().position(|rule| rule.name() == before);
    rules.insert(at.unwrap_or(rules.len()), Arc::new(AskWcol));
    rules
}

#[derive(Debug)]
struct AskWcol;

impl OptimizerRule for AskWcol {
    fn name(&self) -> &str {
        "ask_wcol"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // A sort or a limit stays, over no more rows than it keeps: WCOL's come in no order.
        let asked = match &plan {
            LogicalPlan::Aggregate(_) | LogicalPlan::Filter(_) => Select::of(&plan)
                .filter(|select| select.grouped)
                .map(|select| (select, &plan)),
            LogicalPlan::Sort(Sort {
                expr,
                input,
                fetch: Some(fetch),
            }) => Select::of(input)
                .and_then(|select| select.first(expr, *fetch, input.schema()))
                .map(|select| (select, &**input)),
            LogicalPlan::Limit(limit) => Select::of(&limit.input)
                .filter(|select| select.grouped)
                .and_then(|select| select.limited(most(limit)?))
                .map(|select| (select, &*limit.input)),
            _ => None,
        };
        let Some((select, from)) = asked else {
            return Ok(Transformed::no(plan));
        };
        let Some(answer) = select.answer(from.schema())? else {
            return Ok(Transformed::no(plan));
        };
        Ok(Transformed::yes(match plan {
            LogicalPlan::Aggregate(_) | LogicalPlan::Filter(_) => answer,
            _ => plan.with_new_exprs(plan.expressions(), vec![answer])?,
        }))
    }
}

/// The rows that `limit` reads.
fn most(limit: &Limit) -> Option<usize> {
    match (limit.get_skip_type().ok()?, limit.get_fetch_type().ok()?) {
        (SkipType::Literal(skip), FetchType::Literal(Some(fetch))) => skip.checked_add(fetch),
        _ => None,
    }
}

/// A `SELECT` of WCOL's over one table.
struct Select {
    table: WcolTable,
    /// Each column of the plan it is: its SQL and its type.
    columns: Vec<(String, DataType)>,
    filters: Vec<String>,
    /// Whether it groups, by `keys`, and which groups it keeps.
    grouped: bool,
    keys: Vec<String>,
    having: Vec<String>,
    /// What follows: `ORDER BY` and `LIMIT`.
    end: String,
}

impl Select {
    /// `plan` as one, if WCOL has the same rows for it.
    fn of(plan: &LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::TableScan(scan) if scan.fetch.is_none() && scan.skip.is_none() => {
                let provider = source_as_provider(&scan.source).ok()?;
                let table = provider.downcast_ref::<WcolTable>()?;
                let fields = scan.projected_schema.fields().iter();
                let columns = fields
                    .map(|field| (filter::quoted(field.name()), field.data_type().clone()))
                    .collect();
                let select = Self {
                    table: (!table.pushed).then(|| table.clone())?,
                    columns,
                    filters: Vec::new(),
                    grouped: false,
                    keys: Vec::new(),
                    having: Vec::new(),
                    end: String::new(),
                };
                // They name the table's columns, those too that the scan leaves out.
                let all = filter::columns_of(&select.table.schema);
                let filters = filter::each(&scan.filters, &all);
                drop(all);
                Some(Self {
                    filters: filters.into_iter().collect::<Option<_>>()?,
                    ..select
                })
            }
            LogicalPlan::SubqueryAlias(alias) => Self::of(&alias.input),
            LogicalPlan::Filter(kept) => {
                let mut select = Self::of(&kept.input)?;
                let parts = datafusion_expr::utils::split_conjunction(&kept.predicate);
                let schema = kept.input.schema();
                let parts = filter::each(parts, &|column| select.column(column, schema));
                let parts: Vec<String> = parts.into_iter().collect::<Option<_>>()?;
                let to = match select.grouped {
                    true => &mut select.having,
                    false => &mut select.filters,
                };
                // A scan's filters are over it too, as WCOL is asked for them inexactly.
                for part in parts {
                    if !to.contains(&part) {
                        to.push(part);
                    }
                }
                Some(select)
            }
            LogicalPlan::Projection(projection) => {
                let select = Self::of(&projection.input)?;
                let schema = projection.input.schema();
                let columns = projection.expr.iter();
                let columns = columns.map(|expr| select.value(expr, schema));
                Some(Self {
                    columns: columns.collect::<Option<_>>()?,
                    ..select
                })
            }
            LogicalPlan::Aggregate(aggregate) => Self::of(&aggregate.input)?.grouped(aggregate),
            _ => None,
        }
    }

    fn grouped(self, aggregate: &Aggregate) -> Option<Self> {
        if self.grouped {
            return None;
        }
        let schema = aggregate.input.schema();
        let mut keys = Vec::new();
        let mut columns = Vec::new();
        for of in &aggregate.group_expr {
            let key = self.value(of, schema)?;
            // The order of floats that a group may be of, and which are equal, may differ.
            if key.1.is_floating() {
                return None;
            }
            if !is_constant(of) {
                keys.push(key.0.clone());
            }
            columns.push(key);
        }
        // By constants alone there is no group of no rows, and without keys there is one.
        if keys.is_empty() && !aggregate.group_expr.is_empty() {
            return None;
        }
        for one in &aggregate.aggr_expr {
            columns.push(self.aggregated(one, schema)?);
        }
        Some(Self {
            columns,
            grouped: true,
            keys,
            ..self
        })
    }

    /// An aggregate of rows, as SQL.
    fn aggregated(&self, one: &Expr, schema: &DFSchema) -> Option<(String, DataType)> {
        let AggregateFunction { func, params } = match one {
            Expr::Alias(Alias { expr, .. }) => return self.aggregated(expr, schema),
            Expr::AggregateFunction(function) => function,
            _ => return None,
        };
        let AggregateFunctionParams {
            args,
            distinct,
            filter: None,
            order_by,
            null_treatment: None,
        } = params
        else {
            return None;
        };
        let ([arg], true) = (args.as_slice(), order_by.is_empty()) else {
            return None;
        };
        if *func == count_udaf() {
            let sql = match (arg, distinct) {
                (Expr::Literal(value, _), false) if !value.is_null() => "COUNT(*)".into(),
                (arg, false) => format!("COUNT({})", self.value(arg, schema)?.0),
                (arg, true) => {
                    let (sql, ty) = self.value(arg, schema)?;
                    (!ty.is_floating()).then(|| format!("COUNT(DISTINCT {sql})"))?
                }
            };
            return Some((sql, DataType::Int64));
        }
        let extreme = [(min_udaf(), "MIN"), (max_udaf(), "MAX")];
        if let Some((_, name)) = extreme.iter().find(|(of, _)| of == func) {
            let (sql, ty) = self.value(arg, schema)?;
            return (!ty.is_floating()).then(|| (format!("{name}({sql})"), ty));
        }
        // Of whole numbers, which DataFusion widens first.
        let wide = match *func == avg_udaf() {
            true => DataType::Float64,
            false => DataType::Int64,
        };
        let arg = match arg {
            Expr::Cast(Cast { expr, field }) if *field.data_type() == wide => expr,
            arg => arg,
        };
        let (sql, ty) = self.value(arg, schema)?;
        if *distinct || !matches!(ty, DataType::Int32 | DataType::Int64) {
            return None;
        }
        if *func == sum_udaf() {
            return Some((format!("SUM({sql})"), DataType::Int64));
        }
        (*func == avg_udaf()).then(|| (format!("AVG({sql})"), DataType::Float64))
    }

    /// A value of one row, as SQL, with its type.
    fn value(&self, expr: &Expr, schema: &DFSchema) -> Option<(String, DataType)> {
        match expr {
            Expr::Alias(Alias { expr, .. }) => self.value(expr, schema),
            Expr::Column(column) => self.column(column, schema),
            Expr::Literal(value, _) => {
                let ty = value.data_type();
                Some((filter::literal(expr, &ty)?, ty))
            }
            Expr::Cast(Cast { expr, field }) if *field.data_type() == DataType::Int64 => {
                let (sql, ty) = self.value(expr, schema)?;
                (ty == DataType::Int32).then(|| (format!("CAST({sql} AS BIGINT)"), DataType::Int64))
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let op = match op {
                    Operator::Plus => "+",
                    Operator::Minus => "-",
                    _ => return None,
                };
                // Neither side is near 64 bits, past which DataFusion wraps and WCOL does not.
                let small = |expr: &Expr| match expr {
                    Expr::Cast(Cast { field, .. }) => *field.data_type() == DataType::Int64,
                    Expr::Literal(ScalarValue::Int64(Some(value)), _) => {
                        i32::try_from(*value).is_ok()
                    }
                    _ => false,
                };
                if !small(left) || !small(right) {
                    return None;
                }
                let (left, right) = (self.value(left, schema)?, self.value(right, schema)?);
                Some((format!("({} {op} {})", left.0, right.0), DataType::Int64))
            }
            Expr::Case(case) => self.case(case, schema),
            Expr::ScalarFunction(function) => self.function(function, schema),
            _ => None,
        }
    }

    fn case(&self, case: &Case, schema: &DFSchema) -> Option<(String, DataType)> {
        if case.expr.is_some() {
            return None;
        }
        let mut sql = String::from("CASE");
        let mut types = Vec::new();
        for (when, then) in &case.when_then_expr {
            let when = filter::each([&**when], &|column| self.column(column, schema)).pop()??;
            let (then, ty) = self.value(then, schema)?;
            sql += &format!(" WHEN {when} THEN {then}");
            types.push(ty);
        }
        if let Some(or) = &case.else_expr {
            let (or, ty) = self.value(or, schema)?;
            sql += &format!(" ELSE {or}");
            types.push(ty);
        }
        let ty = types.pop()?;
        (types.iter().all(|one| *one == ty)).then(|| (sql + " END", ty))
    }

    fn function(&self, call: &ScalarFunction, schema: &DFSchema) -> Option<(String, DataType)> {
        let is = |function: Arc<ScalarUDF>| call.func == function;
        let value = |expr: &Expr| self.value(expr, schema);
        let text = |expr: &Expr| value(expr).filter(|(_, ty)| *ty == DataType::Utf8);
        // Without a time zone, in which DataFusion would take it apart.
        let time =
            |expr: &Expr| value(expr).filter(|(_, ty)| matches!(ty, DataType::Timestamp(_, None)));
        let part = |expr: &Expr| {
            let part = constant(expr)?.to_lowercase();
            let parts = ["year", "quarter", "month", "day", "hour", "minute"];
            parts.contains(&part.as_str()).then_some(part)
        };
        match call.args.as_slice() {
            [of] if is(character_length()) => {
                Some((format!("LENGTH({})", text(of)?.0), DataType::Int32))
            }
            [unit, of] if is(date_part()) => {
                let (unit, (of, _)) = (part(unit)?, time(of)?);
                Some((format!("EXTRACT({unit} FROM {of})"), DataType::Int32))
            }
            [unit, of] if is(date_trunc()) => {
                let (unit, (of, ty)) = (part(unit)?, time(of)?);
                Some((format!("DATE_TRUNC('{unit}', {of})"), ty))
            }
            [of, pattern, new] if is(regexp_replace()) => {
                let is_same =
                    is_same_pattern(constant(pattern)?) && is_same_rewrite(constant(new)?);
                let (of, pattern, new) = (text(of)?.0, value(pattern)?.0, value(new)?.0);
                let sql = format!("REGEXP_REPLACE({of}, {pattern}, {new})");
                is_same.then_some((sql, DataType::Utf8))
            }
            _ => None,
        }
    }

    /// `column` of a plan of `schema`, which this is.
    fn column(&self, column: &Column, schema: &DFSchema) -> Option<(String, DataType)> {
        let at = schema.maybe_index_of_column(column)?;
        self.columns.get(at).cloned()
    }

    /// The `fetch` first of its rows by `order`.
    fn first(self, order: &[SortExpr], fetch: usize, schema: &DFSchema) -> Option<Self> {
        let by = order.iter().map(|by| {
            let (sql, ty) = self.value(&by.expr, schema)?;
            // An AVG here is of whole numbers, so never NaN.
            if ty.is_floating() && !self.grouped {
                return None;
            }
            let way = if by.asc { "ASC" } else { "DESC" };
            let nulls = if by.nulls_first { "FIRST" } else { "LAST" };
            Some(format!("{sql} {way} NULLS {nulls}"))
        });
        let by = by.collect::<Option<Vec<_>>>()?.join(", ");
        Some(Self {
            end: format!(" ORDER BY {by} LIMIT {fetch}"),
            ..self
        })
    }

    fn limited(self, fetch: usize) -> Option<Self> {
        Some(Self {
            end: format!(" LIMIT {fetch}"),
            ..self
        })
    }

    /// A plan of its rows with the columns of `schema`, unless WCOL refuses it.
    fn answer(self, schema: &DFSchema) -> Result<Option<LogicalPlan>> {
        // Of no column of the table, as an alias would hide it.
        let mut prefix = String::from("c");
        let taken = |prefix: &str| {
            let mut names = self.table.schema.fields().iter();
            names.any(|field| field.name().to_lowercase().starts_with(prefix))
        };
        while taken(&prefix) {
            prefix.push('_');
        }
        let name = |at: usize| format!("{prefix}{at}");
        let items = self.columns.iter().enumerate();
        let items = items.map(|(at, (sql, _))| format!("{sql} AS {}", name(at)));
        let clause = |word: &str, parts: &[String], by: &str| match parts {
            [] => String::new(),
            parts => format!(" {word} {}", parts.join(by)),
        };
        let sql = format!(
            "SELECT {} FROM ({}\n) AS t{}{}{}{}",
            items.collect::<Vec<_>>().join(", "),
            self.table.asked.sql,
            clause("WHERE", &self.filters, " AND "),
            clause("GROUP BY", &self.keys, ", "),
            clause("HAVING", &self.having, " AND "),
            self.end,
        );
        let fields = schema.fields().iter().enumerate();
        let fields: Vec<Field> = fields
            .map(|(at, field)| Field::new(name(at), field.data_type().clone(), field.is_nullable()))
            .collect();
        let Some(table) = self.table.pushed(sql, Schema::new(fields)) else {
            return Ok(None);
        };
        let named = schema.iter().enumerate().map(|(at, (qualifier, field))| {
            Expr::Column(Column::from_name(name(at)))
                .alias_qualified(qualifier.cloned(), field.name())
        });
        let scan = LogicalPlanBuilder::scan("wcol", provider_as_source(Arc::new(table)), None)?;
        scan.project(named)?.build().map(Some)
    }
}

fn is_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Alias(Alias { expr, .. }) => is_constant(expr),
        expr => matches!(expr, Expr::Literal(..)),
    }
}

/// The text that `expr` is.
fn constant(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    }
}

/// Whether a pattern matches the same in both, which parse it by the same crate: `\\w` and its like
/// are of all letters in DataFusion and of ASCII's in WCOL, and flags set what more may be.
fn is_same_pattern(pattern: &str) -> bool {
    let mut escaped = pattern.split('\\').skip(1);
    escaped.all(|after| after.starts_with(|first: char| first.is_ascii_punctuation()))
        && !pattern.contains("\\\\")
        && pattern.matches("(?").count() == pattern.matches("(?:").count()
}

/// Whether what replaces a match is the same in both: `$1` is a group to DataFusion alone, and so
/// is the 12th of `\\12`.
fn is_same_rewrite(new: &str) -> bool {
    let mut groups = new.split('\\').skip(1);
    groups.all(|after| {
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        digits == 1
    }) && !new.contains('$')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_that_may_match_otherwise_is_left_to_datafusion() {
        for pattern in [r"^https?://(?:www\.)?([^/]+)/.*$", "a|b", "[a-z]{2,3}", ""] {
            assert!(is_same_pattern(pattern), "{pattern}");
        }
        for pattern in [r"\w+", r"\d", r"a\", r"\\d", "(?i)a", "(?P<n>a)", r"[\s]"] {
            assert!(!is_same_pattern(pattern), "{pattern}");
        }
        for new in [r"\1", r"<\1-\2>", "", "x"] {
            assert!(is_same_rewrite(new), "{new}");
        }
        for new in ["$1", r"\12", r"\\1", r"\n", r"a\"] {
            assert!(!is_same_rewrite(new), "{new}");
        }
    }
}
