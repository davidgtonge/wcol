//! Syntax tree of the hand-written SQL subset.

use super::lexer::number;
use super::looked_up::FoundColumn;
use super::AsWritten;
use super::Function;
use super::NumberKind;
use super::Param;
use super::Series;
use std::borrow::Cow;
use wcol_exec::program::lookup::Shared;
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::KeyOrder;
use wcol_predicate::Bits;

/// A SELECT over `From`: what the query the planner plans reads ([`Reads`]), or a [`Scope`] in
/// a query as written, which [`super::inline`] makes a query of one table or of an INNER JOIN.
#[derive(Debug, Clone, PartialEq)]
pub struct Query<'a, From = Reads<'a>> {
    /// `SELECT DISTINCT`, which planning lowers to grouping by the SELECT list.
    pub distinct: bool,
    pub select: Vec<SelectItem<'a>>,
    pub from: From,
    /// The name `FROM t AS a` gives what it reads: columns are named `a.c`, and no longer `t.c`.
    pub alias: Option<Ident<'a>>,
    pub where_: Option<Expr<'a>>,
    pub group_by: Vec<Expr<'a>>,
    /// The sets of GROUPING SETS, ROLLUP or CUBE, each its keys' places in `group_by`: none of a
    /// plain GROUP BY, nor after [`super::grouping_sets`].
    pub sets: Vec<Vec<usize>>,
    pub having: Option<Expr<'a>>,
    /// Which rows it keeps once their windows are computed: none after [`super::kept_rows`].
    pub qualify: Option<Expr<'a>>,
    pub order_by: Vec<OrderItem<'a>>,
    pub offset: Option<u64>,
    pub limit: Option<u64>,
}

/// What a query the planner plans reads: a table, the two a JOIN reads ([`JoinReads`]), or the rows
/// it makes itself, which its own step alone reads.
#[derive(Debug, Clone, PartialEq)]
pub enum Reads<'a> {
    Table(Ident<'a>),
    Join(Box<JoinReads<'a>>),
    Made(MadeRows<'a>),
}

/// The rows a query makes without a table.
#[derive(Debug, Clone, PartialEq)]
pub enum MadeRows<'a> {
    /// `VALUES (value, ...), ...`, each row of as many values.
    Values(Vec<Vec<Expr<'a>>>),
    /// `generate_series(...)` or `range(...)`: one column.
    Series(Series<'a>),
}

impl<'a> Reads<'a> {
    /// Its one table; `None` for a join, and for rows of no table.
    pub fn table(&self) -> Option<Ident<'a>> {
        match self {
            Self::Table(table) => Some(*table),
            Self::Join(_) | Self::Made(_) => None,
        }
    }
}

/// The two tables a JOIN reads, each under the name that qualifies its columns in the query
/// ([`Name::Column`]), left then right; which rows it keeps; and its ON, lowered, with the
/// right side's own filter, which a LEFT, SEMI or ANTI JOIN applies before it pairs rows (the
/// left side's is in the query's WHERE): `None` where neither is.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinReads<'a> {
    pub kind: JoinKind,
    pub sides: [(Ident<'a>, Ident<'a>); 2],
    pub on: Option<Expr<'a>>,
}

/// A query as written: its FROM may name a query of its WITH, or nest one.
pub type Written<'a> = Query<'a, Scope<'a>>;

impl<'a> Written<'a> {
    /// `SELECT exprs FROM source`.
    pub(super) fn plain(exprs: Vec<Expr<'a>>, source: Source<'a>) -> Self {
        let with = Vec::new();
        Self::of(exprs, Scope { with, source })
    }

    /// What it names the rows it reads: none for a join, or a nested query without an alias.
    pub(super) fn name(&self) -> Option<Ident<'a>> {
        self.alias.or(self.from.source.name())
    }
}

impl<'a, From> Query<'a, From> {
    /// `SELECT exprs FROM from`.
    pub(super) fn of(exprs: Vec<Expr<'a>>, from: From) -> Self {
        Self {
            distinct: false,
            select: (exprs.into_iter())
                .map(|expr| SelectItem { expr, alias: None })
                .collect(),
            from,
            alias: None,
            where_: None,
            group_by: Vec::new(),
            sets: Vec::new(),
            having: None,
            qualify: None,
            order_by: Vec::new(),
            offset: None,
            limit: None,
        }
    }

    /// Whether its OFFSET or `LIMIT 0` may leave it no row where it would have one.
    pub(super) fn may_skip_all(&self) -> bool {
        self.offset.is_some_and(|rows| rows > 0) || self.limit == Some(0)
    }
}

/// What a written query reads: its FROM, after the queries its WITH names, which its FROM and
/// any query nested in it may read, each of them those named before it.
#[derive(Debug, Clone, PartialEq)]
pub struct Scope<'a> {
    pub with: Vec<Cte<'a>>,
    pub source: Source<'a>,
}

/// `name [(columns)] AS (query)`: a query its WITH names.
#[derive(Debug, Clone, PartialEq)]
pub struct Cte<'a> {
    /// Its number among the queries nested in its statement, as [`Subquery::id`] is.
    pub id: usize,
    pub name: Ident<'a>,
    /// Names for the query's columns, in order; its own names without them.
    pub columns: Vec<Ident<'a>>,
    pub query: Written<'a>,
}

/// What a FROM reads.
#[derive(Debug, Clone, PartialEq)]
pub enum Source<'a> {
    /// A query of a WITH in scope, else a table.
    Named(Ident<'a>),
    /// `(query) [AS alias [(columns)]]`, a derived table: the alias is its reader's.
    Nested {
        id: usize,
        query: Box<Written<'a>>,
        columns: Vec<Ident<'a>>,
    },
    /// `left [INNER | LEFT | SEMI | ANTI] JOIN right ON on`: its reader's alias is `None`, each
    /// side having its own.
    Join(Box<Join<'a>>),
    /// `operand op operand ...`, read as `SELECT * FROM (operand op operand ...)`: its ORDER BY
    /// and LIMIT are its reader's.
    SetOp(SetOp<'a>),
    /// Rows of no table. Only `SELECT * FROM` them is written, nested in its reader.
    Made(MadeRows<'a>),
    /// No FROM: one row, of its SELECT list's values.
    OneRow,
}

impl<'a> Source<'a> {
    /// What it is named without an alias: a table's or WITH query's name.
    pub(super) fn name(&self) -> Option<Ident<'a>> {
        match self {
            Self::Named(name) => Some(*name),
            _ => None,
        }
    }
}

/// A join of two sources, each named by its alias, else by its table's or query's name.
#[derive(Debug, Clone, PartialEq)]
pub struct Join<'a> {
    pub kind: JoinKind,
    pub left: Joined<'a>,
    pub right: Joined<'a>,
    /// `None` of a CROSS JOIN, which is an INNER one that pairs every row.
    pub on: Option<Expr<'a>>,
    /// The columns of a USING: none after [`super::qualify`], which makes them its ON.
    pub using: Vec<Ident<'a>>,
    /// Whether it was written the other way round, a RIGHT JOIN: a `*` gives the right side's
    /// columns first.
    pub swapped: bool,
    /// Whether the left side's rows look the right side's up by the first equality of its ON, where
    /// they are read ([`super::looked_up`]).
    pub looked_up: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Joined<'a> {
    pub source: Source<'a>,
    pub alias: Option<Ident<'a>>,
}

impl<'a> Joined<'a> {
    pub(super) fn name(&self) -> Option<Ident<'a>> {
        self.alias.or(self.source.name())
    }
}

/// Which rows a join keeps: `Inner` the pairs of a match, `Left` those and every left row of
/// none, `Full` those of `Left` and every right row of none, `Semi` each left row of a match,
/// once, `Anti` each left row of none. A RIGHT JOIN is a LEFT one, its sides swapped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Full,
    Semi,
    Anti,
}

impl JoinKind {
    /// Whether it keeps rows with the columns of its left side NULL, and of its right.
    pub fn pads(self) -> [bool; 2] {
        match self {
            Self::Inner | Self::Semi | Self::Anti => [false, false],
            Self::Left => [false, true],
            Self::Full => [true, true],
        }
    }
}

/// The rows of queries, their columns matched by position and named as the first names them.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOp<'a> {
    pub op: SetOpKind,
    /// Two, or of a UNION, two or more.
    pub operands: Vec<Subquery<'a>>,
}

/// Which rows a set operation has: all but `UnionAll` each once, a NULL as equal to another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
    UnionAll,
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Statement<'a> {
    Query(Box<Written<'a>>),
    CreateModel {
        name: String,
        options: KMeansOptions,
        query: Box<Written<'a>>,
        query_sql: &'a str,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct KMeansOptions {
    pub clusters: u32,
    pub max_iterations: u32,
    pub seed: u64,
    pub tolerance: f64,
}

impl Default for KMeansOptions {
    fn default() -> Self {
        Self {
            clusters: 32,
            max_iterations: 100,
            seed: 42,
            tolerance: 1e-4,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem<'a> {
    pub expr: Expr<'a>,
    pub alias: Option<Ident<'a>>,
}

impl<'a> SelectItem<'a> {
    /// The name it answers to, if any: its alias, else its column's.
    pub(in crate::plan) fn name(&self) -> Option<Ident<'a>> {
        self.alias.or_else(|| self.expr.column())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderItem<'a> {
    pub expr: Expr<'a>,
    /// NULLs sort last without `NULLS FIRST`, `DESC` too.
    pub order: KeyOrder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ident<'a>(pub &'a str);

/// The type a CAST names.
#[derive(Debug, Clone, Copy)]
pub struct CastType<'a> {
    pub kind: CastKind,
    /// As written, which Trino's SQL is read by: it has fewer names for a type than DuckDB. Empty
    /// of a type the query does not write, a subquery's NULL's.
    pub name: &'a str,
}

/// DuckDB's type, of those WCOL casts to or knows a constant of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CastKind {
    Int32,
    Int64,
    Double,
    Text,
    Boolean,
    Date,
    Timestamp {
        utc: bool,
    },
    /// Of up to 38 digits, `scale` of them after its point.
    Decimal {
        digits: u8,
        scale: u8,
    },
    Interval,
    /// Of a column whose values print so, which no cast makes: a TIME, or a TIMESTAMP in other
    /// units than microseconds. A NULL beside them alone is cast to one.
    Printed(Print),
    /// Any other, or no type at all.
    Other,
}

impl CastKind {
    /// Whether DuckDB casts a value of type `beside` to this one next to it, and WCOL does too.
    pub(in crate::plan) fn widens(self, beside: Self) -> bool {
        use CastKind::{Date, Decimal, Double, Int32, Int64, Timestamp};
        match self {
            Timestamp { utc: false } => beside == Date,
            Double => matches!(beside, Int32 | Int64 | Decimal { .. }),
            _ => false,
        }
    }

    pub(super) fn is_number(self) -> bool {
        use CastKind::{Decimal, Double, Int32, Int64};
        matches!(self, Int32 | Int64 | Double | Decimal { .. })
    }
}

/// By any of its names a type is one, so `CAST(x AS INT)` is a key's `CAST(x AS integer)`. A cast
/// to any [`CastKind::Other`] is refused, so which it is needs no telling.
impl PartialEq for CastType<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

impl<'a> CastType<'a> {
    /// The type of `name`, any of DuckDB's for it and in either case.
    pub(super) fn named(name: &'a str) -> Self {
        let kind = match name.to_ascii_lowercase().as_str() {
            "integer" | "int" | "int4" | "int32" | "integral" | "signed" => CastKind::Int32,
            "bigint" | "int8" | "int64" | "long" | "oid" => CastKind::Int64,
            "double" | "float8" => CastKind::Double,
            "varchar" | "text" | "string" | "char" | "bpchar" | "nvarchar" => CastKind::Text,
            "boolean" | "bool" | "logical" => CastKind::Boolean,
            "date" => CastKind::Date,
            "timestamp" | "datetime" | "timestamp_us" => CastKind::Timestamp { utc: false },
            "timestamptz" | "timestamp with time zone" => CastKind::Timestamp { utc: true },
            // As DuckDB has it where the name says no more.
            "decimal" | "numeric" | "dec" => CastKind::Decimal {
                digits: 18,
                scale: 3,
            },
            "interval" => CastKind::Interval,
            _ => CastKind::Other,
        };
        Self { kind, name }
    }
}

/// A number that is no plain integer, and how it is held.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number<'a> {
    /// With a point or an exponent, as written: beside a DECIMAL its digits, else a double.
    Written(&'a str),
    /// A subquery's DECIMAL, `units` of 10^-`scale`, or its integer SUM past 64 bits.
    Scaled { units: i128, scale: u8 },
    /// A subquery's finite double, and what DuckDB computes it as.
    Double(f64, NumberKind),
}

impl Number<'_> {
    /// The double nearest it.
    pub(super) fn double(self) -> Option<f64> {
        match self {
            Self::Written(text) => number(text).ok(),
            Self::Scaled { units, scale } => format!("{units}e-{scale}").parse().ok(),
            Self::Double(value, _) => Some(value),
        }
    }

    /// The units and scale of a subquery's DECIMAL that 64 bits hold.
    pub(super) fn scaled(self) -> Option<(i64, u8)> {
        match self {
            Self::Scaled { units, scale } => Some((units.try_into().ok()?, scale)),
            Self::Written(_) | Self::Double(..) => None,
        }
    }

    /// Whether DuckDB has it as a DOUBLE: one written with an exponent, or a subquery's.
    pub(super) fn is_double(self) -> bool {
        match self {
            Self::Written(text) => text.contains(['e', 'E']),
            Self::Scaled { .. } => false,
            Self::Double(_, kind) => kind == NumberKind::Double,
        }
    }
}

/// What a name in an expression is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Name<'a> {
    /// What the parser read, until [`super::settle`].
    AsWritten(AsWritten<'a>),
    /// `t.c`, a column named with its table, which planning lowers to `c`, but in a join, where
    /// it names a side's column.
    Column { table: Ident<'a>, column: Ident<'a> },
    /// A name alone: the column of the one table read, or an alias of the SELECT.
    Bare(Ident<'a>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr<'a> {
    Star,
    /// `*` without this many of its last columns, which a rewrite added ([`super::kept_rows`]):
    /// only a SELECT item.
    StarBut(usize),
    /// `t.*`, each column of `t`, or `*`, each of every table, without those `EXCLUDE` names: only
    /// a SELECT item, and none after [`super::qualify`], which spells it out. A `*` without EXCLUDE
    /// is read as [`Expr::Star`].
    StarOf {
        table: Option<Ident<'a>>,
        exclude: Vec<Ident<'a>>,
    },
    Name(Name<'a>),
    Int(i64),
    Number(Number<'a>),
    /// A string literal's value: the SQL text's, unless a `''` in it is unescaped.
    Str(Cow<'a, str>),
    /// A parameter, which [`super::set_params`] makes the literal of its value.
    Param(Param<'a>),
    /// The integers of a set a join implies ([`super::implied`]), all that its IN lists.
    Ints(Bits),

    // Aggregates
    Agg {
        func: AggFn,
        distinct: bool,
        /// `*`, or any expression.
        arg: Box<Expr<'a>>,
    },

    // Minimal arithmetic (optional, but cheap)
    Binary {
        op: BinOp,
        left: Box<Expr<'a>>,
        right: Box<Expr<'a>>,
    },

    // Predicates are just expressions with comparison/AND operators
    Compare {
        op: CmpOp,
        left: Box<Expr<'a>>,
        right: Box<Expr<'a>>,
    },
    Like {
        left: Box<Expr<'a>>,
        /// A text, or what gives one once its subqueries and calls are.
        pattern: Box<Expr<'a>>,
        negated: bool,
    },
    And(Box<Expr<'a>>, Box<Expr<'a>>),
    Or(Box<Expr<'a>>, Box<Expr<'a>>),
    /// `NOT p`, which planning pushes into `p` where it can ([`super::lower`]).
    Not(Box<Expr<'a>>),

    /// Function call: name(args...), e.g. length(URL), DATE_TRUNC('minute', EventTime)
    Call {
        /// As written, which names its column.
        name: Ident<'a>,
        /// The one of that name, if WCOL knows one.
        function: Option<Function>,
        args: Vec<Expr<'a>>,
    },

    /// `left IS NULL`, or `left IS NOT NULL` when negated.
    IsNull {
        left: Box<Expr<'a>>,
        negated: bool,
    },

    /// `left IS DISTINCT FROM right`: unlike, a NULL like another alone, or `IS NOT DISTINCT FROM`
    /// when negated. It is never NULL.
    Distinct {
        left: Box<Expr<'a>>,
        right: Box<Expr<'a>>,
        negated: bool,
    },

    /// `left [NOT] BETWEEN low AND high`, which lowering makes comparisons where it is a
    /// term of a clause's condition, and the planner elsewhere.
    Between {
        left: Box<Expr<'a>>,
        low: Box<Expr<'a>>,
        high: Box<Expr<'a>>,
        negated: bool,
    },

    /// IN (list) and NOT IN (list), e.g. col IN (-1, 6)
    In {
        left: Box<Expr<'a>>,
        values: Vec<Expr<'a>>,
        negated: bool,
    },

    /// `CASE WHEN p THEN x [WHEN ...] [ELSE y] END`: each branch's predicate and value, in
    /// order, and the value when none holds (NULL without `ELSE`).
    Case {
        branches: Vec<(Expr<'a>, Expr<'a>)>,
        otherwise: Option<Box<Expr<'a>>>,
    },

    /// `CAST(expr AS to)` or `expr::to`.
    Cast {
        expr: Box<Expr<'a>>,
        to: CastType<'a>,
    },
    /// `(SELECT ...)`: the one value of a subquery's one column, NULL without a row.
    Subquery(Subquery<'a>),
    /// `left [NOT] IN (SELECT ...)`: the values of a subquery's one column.
    InQuery {
        left: Box<Expr<'a>>,
        query: Subquery<'a>,
        negated: bool,
    },
    /// `[NOT] EXISTS (SELECT ...)`, which [`super::unnest`] rewrites before planning.
    Exists {
        query: Subquery<'a>,
        negated: bool,
    },
    /// NULL, as written, or as a subquery answers it: its value without a row, or a value among
    /// its rows.
    Null,
    /// A value planning has resolved: the column it is, and what it is as a number. Only planning
    /// writes one, of an operand it reads more than once.
    Resolved {
        column: u32,
        kind: NumberKind,
    },
    /// A name that only the table's columns settle: `column`, an [`Expr::Name`], where there is
    /// one, else `otherwise`, what the query itself names so. Lowering gives it
    /// ([`super::lower`]), and planning, which knows the columns, settles it.
    ColumnOr {
        column: Box<Expr<'a>>,
        otherwise: Box<Expr<'a>>,
    },
    /// `function OVER (...)`: a window function's value at each row.
    Window(Box<Window<'a>>),
    /// A column of the row of `rows` whose key is `key`: what a JOIN that looks its right side up
    /// gives of that side ([`super::looked_up`]).
    Found {
        key: Box<Expr<'a>>,
        rows: Shared,
        column: FoundColumn,
    },
}

/// The expressions the parser, the rewrites and planning make.
impl<'a> Expr<'a> {
    pub(super) fn bare(name: Ident<'a>) -> Self {
        Self::Name(Name::Bare(name))
    }

    /// The column it is, if it is a name, of whichever table.
    pub(in crate::plan) fn column(&self) -> Option<Ident<'a>> {
        match self {
            Self::Name(name) => Some(name.column()),
            _ => None,
        }
    }

    pub(super) fn binary(op: BinOp, left: Self, right: Self) -> Self {
        let (left, right) = (Box::new(left), Box::new(right));
        Self::Binary { op, left, right }
    }

    pub(super) fn compare(op: CmpOp, left: Self, right: Self) -> Self {
        let (left, right) = (Box::new(left), Box::new(right));
        Self::Compare { op, left, right }
    }

    /// `func(arg)`, of all its values.
    pub(super) fn aggregate(func: AggFn, arg: Self) -> Self {
        Self::Agg {
            func,
            distinct: false,
            arg: Box::new(arg),
        }
    }

    /// A call of whatever function `name`, as the query wrote it, is of. A rewrite makes its own
    /// ([`super::calls`]).
    pub(super) fn call(name: &'a str, args: impl Into<Vec<Self>>) -> Self {
        Self::Call {
            name: Ident(name),
            function: Function::named(name),
            args: args.into(),
        }
    }

    /// `expr` cast to the type of that name.
    pub(in crate::plan) fn cast(expr: Self, to: &'a str) -> Self {
        Self::Cast {
            expr: Box::new(expr),
            to: CastType::named(to),
        }
    }

    /// NULL of type `kind`, which the query does not write: [`Self::null_as`].
    pub(in crate::plan) fn null_of(kind: CastKind) -> Self {
        Self::null_as(CastType { kind, name: "" })
    }

    /// NULL of type `to`: not cast, of one WCOL has no column of.
    pub(super) fn null_as(to: CastType<'a>) -> Self {
        match to.kind {
            CastKind::Interval | CastKind::Other => Self::Null,
            _ => Self::Cast {
                expr: Box::new(Self::Null),
                to,
            },
        }
    }

    /// The type the query itself casts NULL to, if this is such a cast. dbt's models write one
    /// for any column, so it gives way: beside a value it is of the value's type, unless its own
    /// is the wider ([`CastKind::widens`]), and as an argument of the type that is read. A
    /// subquery's NULL does not, as its values would be refused there.
    pub(in crate::plan) fn written_null(&self) -> Option<CastKind> {
        match self {
            Self::Cast { expr, to } if **expr == Self::Null && !to.name.is_empty() => Some(to.kind),
            _ => None,
        }
    }

    /// Whether it is NULL, as written or cast to a type.
    pub(super) fn is_null_literal(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Cast { expr, .. } => matches!(**expr, Self::Null),
            _ => false,
        }
    }

    /// TRUE or FALSE: its number cast, which `fold` reads.
    pub(super) fn truth(truth: bool) -> Self {
        Self::cast(Self::Int(truth.into()), "BOOLEAN")
    }

    pub(super) fn distinct(left: Self, right: Self, negated: bool) -> Self {
        Self::Distinct {
            left: Box::new(left),
            right: Box::new(right),
            negated,
        }
    }

    pub(super) fn is_null(expr: Self) -> Self {
        Self::IsNull {
            left: Box::new(expr),
            negated: false,
        }
    }

    pub(super) fn not_null(expr: Self) -> Self {
        Self::IsNull {
            left: Box::new(expr),
            negated: true,
        }
    }
}

/// `function OVER ([PARTITION BY ...] [ORDER BY ...] [frame])`: `function` a call, such as
/// `row_number()`, or an aggregate.
#[derive(Debug, Clone, PartialEq)]
pub struct Window<'a> {
    pub function: Expr<'a>,
    pub partition: Vec<Expr<'a>>,
    pub order: Vec<OrderItem<'a>>,
    /// `None` without a frame clause.
    pub frame: Option<WindowFrame>,
    /// A rank's: the most of it the query's reader keeps ([`super::cut`]). None as written.
    pub at_most: Option<u64>,
    /// The alias a QUALIFY reads it by, which a column of that name would take first: the
    /// planner refuses one ([`super::kept_rows`]). None as written.
    pub alias: Option<Expr<'a>>,
}

impl<'a> Window<'a> {
    /// `function OVER (PARTITION BY partition ORDER BY order)`.
    pub(super) fn new(
        function: Expr<'a>,
        partition: Vec<Expr<'a>>,
        order: Vec<OrderItem<'a>>,
    ) -> Self {
        Self {
            function,
            partition,
            order,
            frame: None,
            at_most: None,
            alias: None,
        }
    }
}

/// `ROWS` or `RANGE` `BETWEEN start AND end`; `start` alone ends at the current row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    pub unit: FrameUnit,
    pub start: FrameBound,
    pub end: FrameBound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameUnit {
    Rows,
    Range,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(u64),
    CurrentRow,
    Following(u64),
    UnboundedFollowing,
}

/// A query in an expression, which reads nothing of its reader's rows: it runs first, and its
/// rows stand in its place as literals ([`super::inline`]). `id` numbers it among the queries
/// nested in its statement, CTEs and derived tables too, in the order the parser closed them,
/// so that a query in another, or in a WITH it reads, comes before it.
#[derive(Debug, Clone, PartialEq)]
pub struct Subquery<'a> {
    pub id: usize,
    pub query: Box<Written<'a>>,
    /// Of a set a join implies ([`super::implied`]), whose rows the query would have without it.
    pub most: Option<Box<MostValues>>,
}

/// The most values that a set is worth testing for.
#[derive(Debug, Clone, Copy)]
pub struct MostValues {
    /// As bits, which cost little however many they are.
    pub held: u64,
    /// As a list.
    pub listed: u64,
}

/// A guess of who tests for a set, which is the same set whoever does: two queries that test for one
/// are read together as if they tested for it alike ([`super::fuse`]).
impl PartialEq for MostValues {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for MostValues {}

impl<'a> Subquery<'a> {
    /// One a rewrite makes, without a number until [`super::unnest()`] gives every query one.
    pub(super) fn made(query: Written<'a>) -> Self {
        Self {
            id: 0,
            query: Box::new(query),
            most: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFn {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    ApproxDistinct,
    /// One of a group's values, whichever, but NULL only where all are.
    AnyValue,
    Spread(Spread),
    Quantile(Quantile),
    Truths(Truths),
}

impl AggFn {
    /// The one a call of `name` is, if any but a quantile, which takes other arguments.
    pub(super) fn named(name: &str) -> Option<Self> {
        const ALL: [(&str, AggFn); 7] = [
            ("count", AggFn::Count),
            ("sum", AggFn::Sum),
            ("avg", AggFn::Avg),
            ("min", AggFn::Min),
            ("max", AggFn::Max),
            ("approx_count_distinct", AggFn::ApproxDistinct),
            ("any_value", AggFn::AnyValue),
        ];
        (ALL.into_iter())
            .find(|(own, _)| own.eq_ignore_ascii_case(name))
            .map(|(_, func)| func)
            .or_else(|| Spread::named(name).map(Self::Spread))
            .or_else(|| Truths::named(name).map(Self::Truths))
    }
}

/// An aggregate of conditions alone, each NULL left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Truths {
    /// The query's name for it, in lower case, as DuckDB names its column.
    pub name: &'static str,
    pub of: TruthsOf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruthsOf {
    Any,
    All,
    Count,
}

impl Truths {
    fn named(name: &str) -> Option<Self> {
        const ALL: [(&str, TruthsOf); 4] = [
            ("bool_or", TruthsOf::Any),
            ("bool_and", TruthsOf::All),
            ("count_if", TruthsOf::Count),
            ("countif", TruthsOf::Count),
        ];
        (ALL.into_iter())
            .find(|(own, _)| own.eq_ignore_ascii_case(name))
            .map(|(name, of)| Self { name, of })
    }

    /// The aggregate it is of a truth's 1s and 0s. A count of no row is NULL, as DuckDB's is.
    pub(super) fn of_numbers(self) -> AggFn {
        match self.of {
            TruthsOf::Any => AggFn::Max,
            TruthsOf::All => AggFn::Min,
            TruthsOf::Count => AggFn::Sum,
        }
    }
}

/// An aggregate of how far numbers lie from their mean, or pairs of numbers from both means,
/// computed in doubles as DuckDB does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Spread {
    /// The query's name for it, in lower case: DuckDB has two for some, and names its column so.
    pub name: &'static str,
    pub of: SpreadOf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpreadOf {
    Variance(Over),
    /// A variance's square root.
    Deviation(Over),
    Covariance(Over),
    Correlation,
}

/// What the rows are, whose squares a variance divides by their count, or by one less.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Over {
    Population,
    Sample,
}

impl Spread {
    fn named(name: &str) -> Option<Self> {
        use {Over::*, SpreadOf::*};
        const ALL: [(&str, SpreadOf); 9] = [
            ("stddev", Deviation(Sample)),
            ("stddev_samp", Deviation(Sample)),
            ("stddev_pop", Deviation(Population)),
            ("variance", Variance(Sample)),
            ("var_samp", Variance(Sample)),
            ("var_pop", Variance(Population)),
            ("covar_samp", Covariance(Sample)),
            ("covar_pop", Covariance(Population)),
            ("corr", Correlation),
        ];
        (ALL.into_iter())
            .find(|(own, _)| own.eq_ignore_ascii_case(name))
            .map(|(name, of)| Self { name, of })
    }

    /// Whether it reads two numbers of each row.
    pub(super) fn of_pairs(self) -> bool {
        matches!(self.of, SpreadOf::Covariance(_) | SpreadOf::Correlation)
    }
}

/// The value at a place among a group's, in order: [`super::quantiles`] plans it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quantile {
    pub of: QuantileOf,
    pub fraction: Fraction,
    pub written: QuantileAs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantileOf {
    /// Between the two values around the place, as far as it is between them.
    Continuous,
    /// One of the values.
    Discrete,
}

/// `units` of 10^-`scale`, from 0 to 1: how much of a group is before a quantile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fraction {
    pub units: i64,
    pub scale: u8,
}

/// How a query writes a quantile, which its column's name follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantileAs {
    /// `MEDIAN(x)`
    Median,
    /// `QUANTILE_CONT(x, 0.9)`
    Call,
    /// `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY x)`, or with `ASC` after the `x`.
    WithinGroup,
    WithinGroupAsc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    /// `-right`, whose left is 0: `0 - right`, but that of a DOUBLE's zero, the one of the other
    /// sign.
    Neg,
    Mul,
    Div,
    Rem,
    /// `||`: text joined.
    Concat,
    /// `left, right`: the two numbers a [`Spread`] of pairs reads, NULL where either is.
    Pair,
}

use wcol_predicate::CmpOp;

/// Whether text the parser stops at could be SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseErrorKind {
    /// It may be: the parser reads a subset of SQL, and where it stops it cannot tell a mistyped
    /// query from a valid one outside that subset.
    Unsupported,
    /// It is not: DuckDB's parser refuses the text too.
    Invalid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub kind: ParseErrorKind,
    pub msg: &'static str,
    pub at: usize, // byte offset
}

impl ParseError {
    pub(super) fn unsupported(msg: &'static str, at: usize) -> Self {
        let kind = ParseErrorKind::Unsupported;
        Self { kind, msg, at }
    }

    pub(super) fn invalid(msg: &'static str, at: usize) -> Self {
        let kind = ParseErrorKind::Invalid;
        Self { kind, msg, at }
    }
}

pub(super) type PResult<T> = Result<T, ParseError>;

impl Expr<'_> {
    /// Whether it is a SELECT list's `*`, whole or not.
    pub fn is_star(&self) -> bool {
        matches!(self, Self::Star | Self::StarBut(_))
    }

    /// Which of `columns`, all its source has, it gives as a SELECT item: `None` but for a `*`.
    pub fn star_of<'c, T>(&self, columns: &'c [T]) -> Option<&'c [T]> {
        match self {
            Self::Star => Some(columns),
            Self::StarBut(added) => columns.get(..columns.len().checked_sub(*added)?),
            _ => None,
        }
    }
}
