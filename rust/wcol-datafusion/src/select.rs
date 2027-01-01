//! A part of a DataFusion plan as SQL of WCOL's over one table: a grouping, or the first rows by an
//! order, where WCOL has the same answer.

use std::fmt;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion_catalog::default_table_source::provider_as_source;
use datafusion_catalog::TableProvider;
use datafusion_common::{Column, DFSchemaRef, Result as DataFusionResult, ScalarValue};
use datafusion_expr::expr::{
    AggregateFunction, AggregateFunctionParams, Alias, Case, Cast, ScalarFunction,
};
use datafusion_expr::{
    Aggregate, BinaryExpr, Expr, FetchType, Limit, LogicalPlan, LogicalPlanBuilder, Operator,
    ScalarUDF, SkipType, Sort, SortExpr, TableScan,
};
use datafusion_functions::datetime::{date_part, date_trunc};
use datafusion_functions::regex::regexp_replace;
use datafusion_functions::unicode::character_length;
use datafusion_functions_aggregate::average::avg_udaf;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_functions_aggregate::sum::sum_udaf;
use wcol_data::error::{ErrorClass, WcolError};

use crate::filter;

/// The rows that `limit` reads.
fn most(limit: &Limit) -> Option<usize> {
    match (limit.get_skip_type().ok()?, limit.get_fetch_type().ok()?) {
        (SkipType::Literal(skip), FetchType::Literal(Some(fetch))) => skip.checked_add(fetch),
        _ => None,
    }
}

/// A value of a row or a group, as SQL.
#[derive(Clone)]
struct Value {
    sql: String,
    ty: DataType,
    of: Of,
    /// The length of a text, as a number of any type.
    is_length: bool,
}

/// What a value is made of, as far as it matters.
#[derive(Clone)]
enum Of {
    Any,
    /// A constant alone, which is no key: a whole number is there the position of a column to WCOL.
    /// And its number, if it is a `BIGINT` that 32 bits hold.
    Constant(Option<i32>),
    /// A cast of this, a narrower value: their counts, sums and averages are the same, and WCOL
    /// makes no new column for that of the narrower.
    Widened(String),
    /// This, a number of 32 bits or fewer, and a constant added to it or taken from it.
    Shifted(String),
    /// How many rows or values a group has.
    Count,
}

impl Value {
    fn new(sql: String, ty: DataType) -> Self {
        Self {
            sql,
            ty,
            of: Of::Any,
            is_length: false,
        }
    }

    /// The count that `sql` is.
    fn count(sql: String) -> Self {
        Self {
            of: Of::Count,
            ..Self::new(sql, DataType::Int64)
        }
    }

    fn is_constant(&self) -> bool {
        matches!(self.of, Of::Constant(_))
    }

    fn is_count(&self) -> bool {
        matches!(self.of, Of::Count)
    }

    /// What to count or add up for it, as SQL.
    fn summed(self) -> String {
        match self.of {
            Of::Widened(narrow) => narrow,
            Of::Any | Of::Constant(_) | Of::Shifted(_) | Of::Count => self.sql,
        }
    }
}

/// The most first groups at which WCOL is faster: at 10,000, which each of its threads hands over, it
/// took up to three times as long.
const MOST_CUT: usize = 1_010;

/// The least count that leaves few enough groups to sort: with 2 it took longer, with 100 less.
const FEW_GROUPS: u64 = 100;

/// A `SELECT` over one table, which its caller knows.
#[derive(Clone)]
pub struct Select {
    /// The columns of the plan it is.
    schema: DFSchemaRef,
    /// The SQL of each.
    columns: Vec<Value>,
    filters: Vec<String>,
    of: Rows,
    end: End,
}

/// Which of its rows a [`Select`] gives.
#[derive(Clone)]
enum End {
    All,
    /// The `most` first by `order`, or any if that is empty.
    First {
        order: Vec<By>,
        most: usize,
    },
}

/// A value to order rows by.
#[derive(Clone)]
struct By {
    value: Value,
    ascending: bool,
    nulls_first: bool,
}

impl By {
    fn sql(&self) -> String {
        let way = if self.ascending { "ASC" } else { "DESC" };
        let nulls = if self.nulls_first { "FIRST" } else { "LAST" };
        format!("{} {way} NULLS {nulls}", self.value.sql)
    }
}

impl End {
    fn sql(&self) -> String {
        match self {
            Self::All => String::new(),
            Self::First { order, most } => {
                let order: Vec<String> = order.iter().map(By::sql).collect();
                format!("{} LIMIT {most}", clause("ORDER BY", &order, ", "))
            }
        }
    }
}

/// `parts`, joined `by`, after `word`: nothing without any.
fn clause(word: &str, parts: &[String], by: &str) -> String {
    match parts {
        [] => String::new(),
        parts => format!(" {word} {}", parts.join(by)),
    }
}

/// An aggregate of rows.
struct Aggregated {
    value: Value,
    cost: Aggregates,
    /// What it counts, as SQL, where it is the `COUNT` of a value.
    counts: Option<String>,
}

#[derive(Clone)]
enum Rows {
    /// The table's.
    Table,
    Groups(Groups),
}

/// One for each value of `keys`, or one of all rows without them, that `having` keeps.
#[derive(Clone)]
struct Groups {
    keys: Vec<Value>,
    having: Vec<Having>,
    works_out: Aggregates,
}

#[derive(Clone, PartialEq)]
struct Having {
    sql: String,
    /// The least `COUNT(*)` of a group that it keeps, if that is all it is about.
    least_count: Option<u64>,
}

impl Groups {
    /// Whether each thread of WCOL's that groups leaves out most of its own where the `most` first by
    /// `order` are asked for. They must be those of the greatest count and then the least keys, or of
    /// the least keys, or only groups of a great count may be asked for.
    fn are_cut(&self, order: &[By], most: usize) -> bool {
        let counts: Option<Vec<u64>> = self.having.iter().map(|one| one.least_count).collect();
        let Some(counts) = counts else {
            return false;
        };
        if order.is_empty() && matches!(self.works_out, Aggregates::None | Aggregates::Distinct) {
            return false;
        }
        let keys = match order {
            [count, keys @ ..] if count.value.is_count() && !count.ascending => keys,
            keys => keys,
        };
        let is_least = |by: &By| {
            let is_key = self.keys.iter().any(|key| key.sql == by.value.sql);
            is_key && by.ascending && !by.nulls_first
        };
        let few = counts.iter().any(|least| *least >= FEW_GROUPS);
        most <= MOST_CUT && (few || keys.iter().all(is_least))
    }
}

/// The aggregates of a grouping, by the most costly of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Aggregates {
    None,
    /// Counts, `MIN` and `MAX`.
    Counts,
    /// `SUM` or `AVG` of the lengths of text, which WCOL need not make the text for.
    Lengths,
    /// `SUM` or `AVG` of anything else.
    Sums,
    /// `COUNT(DISTINCT)`.
    Distinct,
}

/// What kind of query a [`Select`] is, by which it is known whether WCOL is faster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The first rows by an order, of all or of those that a filter keeps.
    First { filtered: bool },
    /// One group, of all rows or of those that a filter keeps.
    Whole {
        works_out: Aggregates,
        filtered: bool,
    },
    /// The first groups, all by one key of 16 bits or fewer.
    FirstBySmallKey(Aggregates),
    /// The first groups, by an order or any, where WCOL [cuts](Groups::are_cut) the others.
    FirstGroups(Aggregates),
    /// The first groups where it does not: one of its threads is handed every group.
    FirstUncut(Aggregates),
    /// Groups without a `LIMIT`, which may be many to hand over.
    Groups(Aggregates),
}

/// Why a part of a plan is DataFusion's to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Left {
    /// Over something else than one table's rows, such as a join.
    Over(&'static str),
    /// Of something that WCOL lacks, or might answer otherwise.
    Expression(String),
    /// By a filter of which that holds, or that is too large.
    Filter(String),
    /// Of a kind that WCOL is not known to do faster.
    Kind(Kind),
    /// Of a kind that WCOL is not known to do faster over a table of only so many rows.
    Small { kind: Kind, rows: usize },
    /// DataFusion has the first rows of it without reading the table to its end.
    Early,
    /// Over a table that it does not read, for this reason.
    Table(&'static str),
    /// Over this column, by whose name or type the two may read other values.
    Column(String),
    /// The session gives it too little memory, or no temporary files.
    Session(&'static str),
    /// WCOL cannot plan it. Whatever the class, DataFusion can.
    Unplanned(WcolError),
}

impl fmt::Display for Left {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Over(what) => write!(f, "it reads {what}"),
            Self::Expression(what) => write!(f, "WCOL may not have the same {what}"),
            Self::Filter(what) => write!(f, "WCOL may not filter the same by {what}"),
            Self::Kind(kind) => write!(f, "WCOL is not known to be faster at {kind:?}"),
            Self::Small { kind, rows } => write!(
                f,
                "WCOL is not known to be faster at {kind:?} over a table of {rows} rows"
            ),
            Self::Early => f.write_str("DataFusion need not read the whole table"),
            Self::Table(why) | Self::Session(why) => f.write_str(why),
            Self::Column(name) => {
                write!(f, "WCOL may read the column {name} otherwise")
            }
            Self::Unplanned(why) => match why.class() {
                ErrorClass::Refused => write!(f, "WCOL refuses it: {why}"),
                class => write!(f, "WCOL cannot plan it ({class:?}): {why}"),
            },
        }
    }
}

/// A part of a plan that WCOL can do.
pub struct Part {
    pub select: Select,
    /// DataFusion's own for the same rows.
    pub plan: LogicalPlan,
    /// The table that it is over.
    pub scan: TableScan,
}

/// `plan` as one, but for a sort or a limit at its top, which stays: `None` if it is no grouping
/// and no first rows by an order.
pub fn part(plan: &LogicalPlan) -> Option<Result<Part, Left>> {
    let grouped = |plan| {
        let (select, scan) = Select::of(plan).ok()?;
        matches!(select.of, Rows::Groups(_)).then_some((select, scan))
    };
    let part = match plan {
        LogicalPlan::Aggregate(_) => Select::of(plan).map(|part| (part, plan.clone())),
        LogicalPlan::Filter(_) => Ok((grouped(plan)?, plan.clone())),
        LogicalPlan::Sort(Sort {
            expr,
            input,
            fetch: Some(fetch),
        }) => Select::of(input).and_then(|(select, scan)| {
            let first = select.first(expr, *fetch)?;
            Ok(((first, scan), plan.clone()))
        }),
        LogicalPlan::Limit(limit) => {
            let (select, scan) = grouped(&limit.input)?;
            let most = most(limit)?;
            // Without its OFFSET, which stays above.
            let first = LogicalPlan::Limit(Limit {
                skip: None,
                fetch: Some(Box::new(datafusion_expr::lit(i64::try_from(most).ok()?))),
                input: Arc::clone(&limit.input),
            });
            Ok(((select.ended(Vec::new(), most), scan), first))
        }
        _ => return None,
    };
    Some(part.map(|((select, scan), plan)| Part { select, plan, scan }))
}

/// `plan`, which is a [`part`], with that done by `answer`, whose columns are [`Select::fields`].
/// Its rows come in no order, so a sort or a limit stays, over no more rows than it keeps.
pub fn replaced(
    plan: LogicalPlan,
    answer: Arc<dyn TableProvider>,
) -> DataFusionResult<LogicalPlan> {
    let of = match &plan {
        LogicalPlan::Sort(sort) => sort.input.schema(),
        LogicalPlan::Limit(limit) => limit.input.schema(),
        plan => plan.schema(),
    };
    let given = answer.schema();
    let named = of
        .iter()
        .zip(given.fields())
        .map(|((qualifier, field), given)| {
            Expr::Column(Column::from_name(given.name()))
                .alias_qualified(qualifier.cloned(), field.name())
        });
    let named: Vec<Expr> = named.collect();
    let scan = LogicalPlanBuilder::scan("wcol", provider_as_source(answer), None)?;
    let answer = scan.project(named)?.build()?;
    match plan {
        LogicalPlan::Aggregate(_) | LogicalPlan::Filter(_) => Ok(answer),
        _ => plan.with_new_exprs(plan.expressions(), vec![answer]),
    }
}

impl Select {
    /// `plan` as one, if WCOL has the same rows for it, and the table that it is over.
    fn of(plan: &LogicalPlan) -> Result<(Self, TableScan), Left> {
        match plan {
            LogicalPlan::TableScan(scan) if scan.fetch.is_none() && scan.skip.is_none() => {
                let fields = scan.projected_schema.fields().iter();
                let columns = fields
                    .map(|field| {
                        Value::new(filter::quoted(field.name()), field.data_type().clone())
                    })
                    .collect();
                // They name the table's columns, those too that the scan leaves out.
                let all = scan.source.schema();
                let select = Self {
                    schema: Arc::clone(&scan.projected_schema),
                    columns,
                    filters: filters(&scan.filters, &filter::columns_of(&all))?,
                    of: Rows::Table,
                    end: End::All,
                };
                Ok((select, scan.clone()))
            }
            LogicalPlan::TableScan(_) => Err(Left::Over("some rows of a table")),
            LogicalPlan::SubqueryAlias(alias) => {
                let (select, scan) = Self::of(&alias.input)?;
                Ok((select.of_schema(&alias.schema), scan))
            }
            LogicalPlan::Filter(kept) => {
                let (mut select, scan) = Self::of(&kept.input)?;
                let parts = datafusion_expr::utils::split_conjunction(&kept.predicate);
                let parts = filters(parts, &|column| select.typed(column))?;
                let counts = datafusion_expr::utils::split_conjunction(&kept.predicate)
                    .into_iter()
                    .map(|one| select.least_count(one));
                let counts: Vec<Option<u64>> = counts.collect();
                match &mut select.of {
                    Rows::Groups(groups) => {
                        let all = parts.into_iter().zip(counts);
                        let all = all.map(|(sql, least_count)| Having { sql, least_count });
                        groups.having.extend(all);
                    }
                    // A scan's filters are over it too, where it applies them inexactly.
                    Rows::Table => {
                        for part in parts {
                            if !select.filters.contains(&part) {
                                select.filters.push(part);
                            }
                        }
                    }
                }
                Ok((select, scan))
            }
            LogicalPlan::Projection(projection) => {
                let (select, scan) = Self::of(&projection.input)?;
                // Of one group, each is of an aggregate: a constant alone would be one of each row.
                let of_none = |expr: &&Expr| expr.column_refs().is_empty();
                if let Some(constant) = projection.expr.iter().find(of_none) {
                    if select.is_one_group() {
                        return Err(Left::Expression(constant.to_string()));
                    }
                }
                let columns = projection.expr.iter().map(|expr| select.value(expr));
                let columns = columns.collect::<Result<_, _>>()?;
                let select = Self { columns, ..select };
                Ok((select.of_schema(&projection.schema), scan))
            }
            LogicalPlan::Aggregate(aggregate) => {
                let (select, scan) = Self::of(&aggregate.input)?;
                Ok((select.grouped(aggregate)?, scan))
            }
            LogicalPlan::Join(_) => Err(Left::Over("a join")),
            LogicalPlan::Union(_) => Err(Left::Over("a union")),
            LogicalPlan::Window(_) => Err(Left::Over("a window")),
            _ => Err(Left::Over("another query")),
        }
    }

    fn of_schema(self, schema: &DFSchemaRef) -> Self {
        let schema = Arc::clone(schema);
        Self { schema, ..self }
    }

    pub fn kind(&self) -> Kind {
        let filtered = !self.filters.is_empty();
        let small = |key: &Value| matches!(key.ty, DataType::Int8 | DataType::Int16);
        match &self.of {
            Rows::Table => Kind::First { filtered },
            Rows::Groups(groups) => match (groups.keys.as_slice(), &self.end) {
                ([], _) => Kind::Whole {
                    works_out: groups.works_out,
                    filtered,
                },
                (_, End::All) => Kind::Groups(groups.works_out),
                ([key], _) if small(key) => Kind::FirstBySmallKey(groups.works_out),
                (_, End::First { order, most }) => match groups.are_cut(order, *most) {
                    true => Kind::FirstGroups(groups.works_out),
                    false => Kind::FirstUncut(groups.works_out),
                },
            },
        }
    }

    /// Its columns, under names that are none of `table`'s, as an alias would hide it.
    pub fn fields(&self, table: &Schema) -> Schema {
        let mut prefix = String::from("c");
        let taken = |prefix: &str| {
            let mut names = table.fields().iter();
            names.any(|field| field.name().to_lowercase().starts_with(prefix))
        };
        while taken(&prefix) {
            prefix.push('_');
        }
        let fields = self.schema.fields().iter().enumerate();
        let fields = fields.map(|(at, field)| (**field).clone().with_name(format!("{prefix}{at}")));
        Schema::new(fields.collect::<Vec<Field>>())
    }

    /// Whether it is of one group, whatever its rows.
    fn is_one_group(&self) -> bool {
        matches!(&self.of, Rows::Groups(groups) if groups.keys.is_empty())
    }

    fn grouped(self, aggregate: &Aggregate) -> Result<Self, Left> {
        if let Rows::Groups(groups) = &self.of {
            let of = self.distinct(groups, aggregate);
            return of.ok_or(Left::Over("another grouping"));
        }
        let mut keys = Vec::new();
        let mut columns = Vec::new();
        for of in &aggregate.group_expr {
            let key = self.value(of)?;
            // The order of floats that a group may be of, and which are equal, may differ.
            if key.ty.is_floating() {
                return Err(Left::Expression(of.to_string()));
            }
            if !key.is_constant() {
                keys.push(key.clone());
            }
            columns.push(key);
        }
        // By constants alone there is no group of no rows, and without keys there is one.
        if keys.is_empty() && !aggregate.group_expr.is_empty() {
            return Err(Left::Over("groups by constants alone"));
        }
        let mut works_out = Aggregates::None;
        for one in &aggregate.aggr_expr {
            let unlike = || Left::Expression(one.to_string());
            let one = self.aggregated(one).ok_or_else(unlike)?;
            columns.push(one.value);
            works_out = works_out.max(one.cost);
        }
        Ok(Self {
            schema: Arc::clone(&aggregate.schema),
            columns,
            of: Rows::Groups(Groups {
                keys,
                having: Vec::new(),
                works_out,
            }),
            ..self
        })
    }

    /// `aggregate` over these `groups`, where it is a `COUNT(DISTINCT)`: DataFusion makes two
    /// groupings of one, this lower one by its keys and what it counts.
    fn distinct(&self, groups: &Groups, aggregate: &Aggregate) -> Option<Self> {
        if groups.works_out != Aggregates::None || !groups.having.is_empty() {
            return None;
        }
        let keys = aggregate.group_expr.iter().map(|key| self.typed_value(key));
        let mut columns = keys.collect::<Option<Vec<Value>>>()?;
        let is_key = |of: &&Value| columns.iter().any(|key| key.sql == of.sql);
        let (keys, counted): (Vec<_>, Vec<_>) = groups.keys.iter().partition(is_key);
        let [counted] = counted.as_slice() else {
            return None;
        };
        // Each is one of the keys below, or a constant, which is none.
        let is_below =
            |key: &Value| key.is_constant() || keys.iter().any(|below| below.sql == key.sql);
        if keys.is_empty() != columns.is_empty() || !columns.iter().all(is_below) {
            return None;
        }
        let counted = (*counted).clone().summed();
        let keys = keys.into_iter().cloned().collect();
        for one in &aggregate.aggr_expr {
            if self.aggregated(one)?.counts.as_ref() != Some(&counted) {
                return None;
            }
            columns.push(Value::count(format!("COUNT(DISTINCT {counted})")));
        }
        Some(Self {
            schema: Arc::clone(&aggregate.schema),
            columns,
            of: Rows::Groups(Groups {
                keys,
                having: Vec::new(),
                works_out: Aggregates::Distinct,
            }),
            ..self.clone()
        })
    }

    fn aggregated(&self, one: &Expr) -> Option<Aggregated> {
        let AggregateFunction { func, params } = match one {
            Expr::Alias(Alias { expr, .. }) => return self.aggregated(expr),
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
            let (sql, cost, counts) = match (arg, distinct) {
                (Expr::Literal(value, _), false) if !value.is_null() => {
                    ("COUNT(*)".into(), Aggregates::Counts, None)
                }
                (arg, false) => {
                    let of = self.typed_value(arg)?.summed();
                    (format!("COUNT({of})"), Aggregates::Counts, Some(of))
                }
                (arg, true) => {
                    let of = self.typed_value(arg).filter(|of| !of.ty.is_floating())?;
                    let sql = format!("COUNT(DISTINCT {})", of.summed());
                    (sql, Aggregates::Distinct, None)
                }
            };
            return Some(Aggregated {
                value: Value::count(sql),
                cost,
                counts,
            });
        }
        let of_no_count = |value, cost| Aggregated {
            value,
            cost,
            counts: None,
        };
        let extreme = [(min_udaf(), "MIN"), (max_udaf(), "MAX")];
        if let Some((_, name)) = extreme.iter().find(|(of, _)| of == func) {
            let Value { sql, ty, .. } = self.typed_value(arg)?;
            let value = Value::new(format!("{name}({sql})"), ty);
            return (!value.ty.is_floating()).then(|| of_no_count(value, Aggregates::Counts));
        }
        // Of whole numbers, which DataFusion makes floats of first for an average.
        let arg = match arg {
            Expr::Cast(Cast { expr, field })
                if *func == avg_udaf() && *field.data_type() == DataType::Float64 =>
            {
                expr
            }
            arg => arg,
        };
        let of = self.typed_value(arg)?;
        // A sum of BIGINTs may be past BIGINT, where DataFusion's wraps around and WCOL's does not.
        let is_small = is_narrow(&of.ty) || matches!(of.of, Of::Widened(_) | Of::Shifted(_));
        let (name, ty) = if *func == sum_udaf() && is_small {
            ("SUM", DataType::Int64)
        } else if *func == avg_udaf() {
            ("AVG", DataType::Float64)
        } else {
            return None;
        };
        if *distinct || !(is_small || of.ty == DataType::Int64) {
            return None;
        }
        let cost = match of.is_length {
            true => Aggregates::Lengths,
            false => Aggregates::Sums,
        };
        let value = Value::new(format!("{name}({})", of.summed()), ty);
        Some(of_no_count(value, cost))
    }

    /// `expr` over the plan that this is.
    fn value(&self, expr: &Expr) -> Result<Value, Left> {
        let unlike = || Left::Expression(expr.to_string());
        self.typed_value(expr).ok_or_else(unlike)
    }

    fn typed_value(&self, expr: &Expr) -> Option<Value> {
        match expr {
            Expr::Alias(Alias { expr, .. }) => self.typed_value(expr),
            Expr::Column(column) => self.column(column).cloned(),
            Expr::Literal(value, _) => {
                let ty = value.data_type();
                let number = match value {
                    ScalarValue::Int64(Some(number)) => i32::try_from(*number).ok(),
                    _ => None,
                };
                Some(Value {
                    of: Of::Constant(number),
                    ..Value::new(filter::literal(expr, &ty)?, ty)
                })
            }
            Expr::Cast(Cast { expr, field }) if *field.data_type() == DataType::Int64 => {
                let Value {
                    sql, ty, is_length, ..
                } = self.typed_value(expr)?;
                is_narrow(&ty).then(|| Value {
                    of: Of::Widened(sql.clone()),
                    is_length,
                    ..Value::new(format!("CAST({sql} AS BIGINT)"), DataType::Int64)
                })
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let op = match op {
                    Operator::Plus => "+",
                    Operator::Minus => "-",
                    _ => return None,
                };
                let (left, right) = (self.typed_value(left)?, self.typed_value(right)?);
                // Neither side is near 64 bits, past which DataFusion wraps and WCOL does not.
                let small = |value: &Value| match value.of {
                    Of::Widened(_) | Of::Constant(Some(_)) => true,
                    Of::Any | Of::Constant(None) | Of::Shifted(_) | Of::Count => false,
                };
                if !small(&left) || !small(&right) {
                    return None;
                }
                let sql = format!("({} {op} {})", left.sql, right.sql);
                let of = match (left.of, op, right.of) {
                    (Of::Widened(of), _, Of::Constant(_))
                    | (Of::Constant(_), "+", Of::Widened(of)) => Of::Shifted(of),
                    _ => Of::Any,
                };
                Some(Value {
                    of,
                    ..Value::new(sql, DataType::Int64)
                })
            }
            Expr::Case(case) => self.case(case),
            Expr::ScalarFunction(function) => self.function(function),
            _ => None,
        }
    }

    fn case(&self, case: &Case) -> Option<Value> {
        if case.expr.is_some() {
            return None;
        }
        let mut sql = String::from("CASE");
        let mut types = Vec::new();
        for (when, then) in &case.when_then_expr {
            let when = filter::each([&**when], &|column| self.typed(column)).pop()??;
            let Value { sql: then, ty, .. } = self.typed_value(then)?;
            sql += &format!(" WHEN {when} THEN {then}");
            types.push(ty);
        }
        if let Some(or) = &case.else_expr {
            let Value { sql: or, ty, .. } = self.typed_value(or)?;
            sql += &format!(" ELSE {or}");
            types.push(ty);
        }
        // One over another has the SQL of that in it, as often as it names it.
        if sql.len() > filter::MAX_BYTES {
            return None;
        }
        let ty = types.pop()?;
        (types.iter().all(|one| *one == ty)).then(|| Value::new(sql + " END", ty))
    }

    fn function(&self, call: &ScalarFunction) -> Option<Value> {
        let is = |function: Arc<ScalarUDF>| call.func == function;
        let value = |expr: &Expr| self.typed_value(expr);
        let text = |expr: &Expr| value(expr).filter(|value| filter::is_text(&value.ty));
        // Without a time zone, in which DataFusion would take it apart.
        let time = |expr: &Expr| {
            value(expr).filter(|value| matches!(value.ty, DataType::Timestamp(_, None)))
        };
        let part = |expr: &Expr| {
            let part = constant(expr)?.to_lowercase();
            let parts = ["year", "quarter", "month", "day", "hour", "minute"];
            parts.contains(&part.as_str()).then_some(part)
        };
        match call.args.as_slice() {
            [of] if is(character_length()) => {
                let sql = format!("LENGTH({})", text(of)?.sql);
                Some(Value {
                    is_length: true,
                    ..Value::new(sql, DataType::Int32)
                })
            }
            [unit, of] if is(date_part()) => {
                let sql = format!("EXTRACT({} FROM {})", part(unit)?, time(of)?.sql);
                Some(Value::new(sql, DataType::Int32))
            }
            [unit, of] if is(date_trunc()) => {
                let (unit, Value { sql, ty, .. }) = (part(unit)?, time(of)?);
                Some(Value::new(format!("DATE_TRUNC('{unit}', {sql})"), ty))
            }
            [of, pattern, new] if is(regexp_replace()) => {
                let is_same =
                    is_same_pattern(constant(pattern)?) && is_same_rewrite(constant(new)?);
                let Value { sql: of, ty, .. } = text(of)?;
                let (pattern, new) = (value(pattern)?.sql, value(new)?.sql);
                let sql = format!("REGEXP_REPLACE({of}, {pattern}, {new})");
                is_same.then(|| Value::new(sql, ty))
            }
            _ => None,
        }
    }

    fn column(&self, column: &Column) -> Option<&Value> {
        self.columns.get(self.schema.maybe_index_of_column(column)?)
    }

    fn typed(&self, column: &Column) -> Option<(String, DataType)> {
        let Value { sql, ty, .. } = self.column(column)?;
        Some((sql.clone(), ty.clone()))
    }

    /// The least `COUNT(*)` that `kept` keeps, if it is of that alone.
    fn least_count(&self, kept: &Expr) -> Option<u64> {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = kept else {
            return None;
        };
        let (Expr::Column(column), Expr::Literal(ScalarValue::Int64(Some(bound)), _)) =
            (left.as_ref(), right.as_ref())
        else {
            return None;
        };
        let bound = u64::try_from(*bound).ok()?;
        match (self.column(column)?.sql.as_str(), op) {
            ("COUNT(*)", Operator::Gt) => bound.checked_add(1),
            ("COUNT(*)", Operator::GtEq) => Some(bound),
            _ => None,
        }
    }

    /// The `fetch` first of its rows by `order`.
    fn first(self, order: &[SortExpr], fetch: usize) -> Result<Self, Left> {
        let mut keys = Vec::new();
        for by in order {
            let value = self.value(&by.expr)?;
            // An AVG here is of whole numbers, so never NaN.
            if value.ty.is_floating() && matches!(self.of, Rows::Table) {
                return Err(Left::Expression(by.expr.to_string()));
            }
            if !value.is_constant() {
                keys.push(By {
                    value,
                    ascending: by.asc,
                    nulls_first: by.nulls_first,
                });
            }
        }
        Ok(self.ended(keys, fetch))
    }

    /// The `most` first of its rows by `order`.
    fn ended(self, order: Vec<By>, most: usize) -> Self {
        let end = End::First { order, most };
        Self { end, ..self }
    }

    /// What it groups by: `keys`, and those columns that are a key and a constant. The groups are
    /// the same with them, and WCOL works them out of the groups that it keeps, where it would
    /// otherwise read every group for a cast of its key.
    fn group_by(&self, keys: &[Value]) -> Vec<String> {
        let mut by: Vec<String> = keys.iter().map(|key| key.sql.clone()).collect();
        for column in &self.columns {
            let is_of_key = match &column.of {
                Of::Shifted(of) => keys.iter().any(|key| key.sql == *of),
                Of::Any | Of::Constant(_) | Of::Widened(_) | Of::Count => false,
            };
            if is_of_key && !by.contains(&column.sql) {
                by.push(column.sql.clone());
            }
        }
        by
    }

    /// Its SQL, of the columns at `read` alone, each with its name, over the table that `from` names.
    pub fn sql<'a>(&self, from: &str, read: impl IntoIterator<Item = (usize, &'a str)>) -> String {
        let items = read.into_iter();
        let items = items.map(|(at, name)| format!("{} AS {name}", self.columns[at].sql));
        let mut items: Vec<String> = items.collect();
        if items.is_empty() {
            // For the count of its rows alone. It has no name, which might be that of a key.
            let any = if self.is_one_group() { "COUNT(*)" } else { "1" };
            items.push(any.into());
        }
        let (keys, having) = match &self.of {
            Rows::Table => (Vec::new(), Vec::new()),
            Rows::Groups(Groups { keys, having, .. }) => {
                let having = having.iter().map(|one| one.sql.clone());
                (self.group_by(keys), having.collect())
            }
        };
        format!(
            "SELECT {} FROM {from}{}{}{}{}",
            items.join(", "),
            clause("WHERE", &self.filters, " AND "),
            clause("GROUP BY", &keys, ", "),
            clause("HAVING", &having, " AND "),
            self.end.sql(),
        )
    }
}

/// Each of `filters` in WCOL's SQL.
fn filters<'a>(
    filters: impl IntoIterator<Item = &'a Expr> + Clone,
    columns: filter::Columns<'_>,
) -> Result<Vec<String>, Left> {
    let sql = filter::each(filters.clone(), columns);
    let each = sql.into_iter().zip(filters);
    each.map(|(sql, filter)| sql.ok_or_else(|| Left::Filter(filter.to_string())))
        .collect()
}

/// Whether numbers of type `ty` have 32 bits or fewer.
fn is_narrow(ty: &DataType) -> bool {
    matches!(ty, DataType::Int8 | DataType::Int16 | DataType::Int32)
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

    /// A fault of WCOL's own shows as one, where the query is only slower for it.
    #[test]
    fn why_a_part_is_not_planned_tells_a_refusal_from_a_fault() {
        let said = |class| Left::Unplanned(WcolError::new(class, "no plan")).to_string();
        assert_eq!(said(ErrorClass::Refused), "WCOL refuses it: no plan");
        let fault = "WCOL cannot plan it (Bug): no plan";
        assert_eq!(said(ErrorClass::Bug), fault);
    }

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
