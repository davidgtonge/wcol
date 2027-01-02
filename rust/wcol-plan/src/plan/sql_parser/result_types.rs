//! What each column of an answer holds, for a host that hands typed rows on. How the plan prints
//! a column says it of a DATE, TIME, TIMESTAMP, DECIMAL or UUID ([`ResultType::printed`]). The
//! rest is read off the query as written and its tables' columns: which number a plain one is,
//! and the type of a column that a subquery's NULL left without one. It takes a query the planner
//! has already accepted, and refuses nothing the planner does not.

use std::borrow::Cow;

use super::lower::same_name;
use super::plan::{decimal_literal, expr_to_literal, expression, output_name, result_scale};
use super::{
    AggFn, BinOp, CastKind, Expr, Function, Ident, JoinKind, MadeRows, Name, PlanError, QuantileOf,
    Source, TruthsOf, Written,
};
use wcol_data::catalog::TimeUnit;
use wcol_exec::program::result_columns::Print;
use wcol_predicate::Literal;

/// A result column's type. Any column may hold NULL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultType {
    Boolean,
    Int32,
    /// An integer that may pass 32 bits but not 2^53, so that a double holds it: a count, a
    /// rank, a length, a part of a date, or such numbers and 32-bit ones added.
    Int53,
    Int64,
    /// A SUM of integers. One past 64 bits comes as its exact digits, in a column of text.
    IntegerSum,
    Float32,
    Float64,
    /// An integer that counts units of 10^-scale; a SUM of them as [`Self::IntegerSum`] says,
    /// its precision 38.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Text,
    /// A column its file does not call text, which may hold any bytes.
    Bytes,
    /// Its 16 bytes.
    Uuid,
    /// Days since 1970-01-01.
    Date,
    /// Time since midnight.
    Time {
        unit: TimeUnit,
        utc: bool,
    },
    /// Time since 1970-01-01 00:00: an instant if `utc`.
    Timestamp {
        unit: TimeUnit,
        utc: bool,
    },
}
use ResultType::{
    Boolean, Bytes, Decimal, Float32, Float64, Int32, Int53, Int64, IntegerSum, Text,
};

impl ResultType {
    /// How its values print, and so what they are held as.
    pub fn print(self) -> Print {
        match self {
            Decimal { scale, .. } => Print::Decimal { scale },
            Self::Uuid => Print::Uuid,
            Self::Date => Print::Date,
            Self::Time { unit, utc } => Print::Time { unit, utc },
            Self::Timestamp { unit, utc } => Print::Timestamp { unit, utc },
            Boolean => Print::Boolean,
            Int32 | Int53 | Int64 | IntegerSum | Float32 | Float64 | Text | Bytes => Print::Plain,
        }
    }

    /// The type of a column that the query says is of this one and its plan prints as `print`,
    /// which decides: its values are held so. A plain one is a number or a text, or all NULL.
    pub fn printed(self, print: Print) -> Self {
        match (print, self) {
            (Print::Plain, _) => self,
            (Print::Boolean, _) => Boolean,
            (Print::Decimal { scale }, Decimal { precision, .. }) => Decimal { precision, scale },
            (Print::Decimal { scale }, _) => Decimal {
                precision: SUM_DIGITS,
                scale,
            },
            (Print::Uuid, _) => Self::Uuid,
            (Print::Date, _) => Self::Date,
            (Print::Time { unit, utc }, _) => Self::Time { unit, utc },
            (Print::Timestamp { unit, utc }, _) => Self::Timestamp { unit, utc },
        }
    }
}

/// The digits DuckDB gives a SUM of DECIMALs.
const SUM_DIGITS: u8 = 38;
/// The digits of a 64-bit integer, in which a DECIMAL is computed.
const COMPUTED_DIGITS: u8 = 19;

/// The type of an expression: `None` of a NULL, which is of any.
type Typed = Option<ResultType>;

/// The types of the result columns of `query` over the job's `tables`, each a name and columns.
pub fn result_types<'t>(
    query: &Written<'t>,
    tables: Vec<(&'t str, Vec<(&'t str, ResultType)>)>,
) -> Result<Vec<ResultType>, PlanError> {
    let column = |(name, ty)| (Cow::Borrowed(name), Some(ty));
    let named = |(name, columns): (_, Vec<_>)| Named {
        name: Ident(name),
        columns: columns.into_iter().map(column).collect(),
    };
    let tables: Vec<Named<'t>> = tables.into_iter().map(named).collect();
    let columns = query_columns(query, &tables, &[])?;
    // DuckDB types a column that is only ever NULL as an INTEGER.
    Ok((columns.into_iter())
        .map(|(_, ty)| ty.unwrap_or(Int32))
        .collect())
}

type Columns<'a> = Vec<(Cow<'a, str>, Typed)>;

/// A table, a query a WITH names, or what a FROM names.
#[derive(Clone)]
struct Named<'a> {
    name: Ident<'a>,
    columns: Columns<'a>,
}

/// The columns of `query`, whose FROM may name `tables`, the last of a name first, and whose
/// expressions may name the columns `outer` reads around it.
fn query_columns<'a>(
    query: &Written<'a>,
    tables: &[Named<'a>],
    outer: &[Named<'a>],
) -> Result<Columns<'a>, PlanError> {
    let mut tables = tables.to_vec();
    for cte in &query.from.with {
        let columns = query_columns(&cte.query, &tables, outer)?;
        tables.push(Named {
            name: cte.name,
            columns: renamed(columns, &cte.columns),
        });
    }
    let mut reads = source_reads(&query.from.source, query.alias, &tables, outer)?;
    let own = reads.len();
    reads.extend_from_slice(outer);
    let scope = Scope {
        tables: &tables,
        reads: &reads,
    };
    let mut columns = Vec::with_capacity(query.select.len());
    for item in &query.select {
        if item.expr == Expr::Star {
            columns.extend(reads[..own].iter().flat_map(|read| read.columns.clone()));
            continue;
        }
        let name = match item.name() {
            Some(name) => Cow::Borrowed(name.0),
            None => Cow::Owned(output_name(&item.expr)),
        };
        columns.push((name, scope.of(&item.expr)?));
    }
    Ok(columns)
}

/// What a FROM of `source`, named `alias`, reads: a JOIN each of its sides.
fn source_reads<'a>(
    source: &Source<'a>,
    alias: Option<Ident<'a>>,
    tables: &[Named<'a>],
    outer: &[Named<'a>],
) -> Result<Vec<Named<'a>>, PlanError> {
    let columns = match source {
        Source::Named(name) => {
            let table = tables.iter().rfind(|table| same_name(table.name, *name));
            let table = table.ok_or_else(|| PlanError::UnknownTable(name.0.into()))?;
            let name = alias.unwrap_or(*name);
            let columns = table.columns.clone();
            return Ok(vec![Named { name, columns }]);
        }
        Source::Join(join) => {
            let [left, right] = [&join.left, &join.right];
            let mut reads = source_reads(&left.source, left.alias, tables, outer)?;
            if !matches!(join.kind, JoinKind::Semi | JoinKind::Anti) {
                reads.extend(source_reads(&right.source, right.alias, tables, outer)?);
            }
            return Ok(reads);
        }
        Source::Nested { query, columns, .. } => {
            renamed(query_columns(query, tables, outer)?, columns)
        }
        Source::SetOp(set_op) => (set_op.operands.iter())
            .map(|operand| query_columns(&operand.query, tables, outer))
            .reduce(|first, other| {
                let both = first?.into_iter().zip(other?);
                Ok(both
                    .map(|((name, ty), (_, other))| (name, common(ty, other)))
                    .collect())
            })
            .unwrap_or_else(|| Ok(Vec::new()))?,
        Source::Made(made) => {
            let scope = Scope {
                tables: &[],
                reads: &[],
            };
            let typed = |(at, name)| {
                let ty = match made {
                    MadeRows::Values(rows) => {
                        scope.common(rows.iter().filter_map(|row| row.get(at)))?
                    }
                    MadeRows::Series(series) if series.is_of_times() => {
                        Some(ResultType::Timestamp {
                            unit: TimeUnit::Micros,
                            utc: false,
                        })
                    }
                    MadeRows::Series(_) => Some(Int64),
                };
                Ok((Cow::Owned(name), ty))
            };
            let columns = made.names().into_iter().enumerate().map(typed);
            columns.collect::<Result<_, PlanError>>()?
        }
        Source::OneRow => Vec::new(),
    };
    let name = alias.unwrap_or(Ident(""));
    Ok(vec![Named { name, columns }])
}

/// `columns` under `names`, as many as there are.
fn renamed<'a>(mut columns: Columns<'a>, names: &[Ident<'a>]) -> Columns<'a> {
    for ((name, _), given) in columns.iter_mut().zip(names) {
        *name = Cow::Borrowed(given.0);
    }
    columns
}

/// What an expression's names may name.
struct Scope<'s, 'a> {
    /// Tables, for a subquery's FROM.
    tables: &'s [Named<'a>],
    /// What its query reads, then what the queries around that one read.
    reads: &'s [Named<'a>],
}

impl<'a> Scope<'_, 'a> {
    fn of(&self, expr: &Expr<'a>) -> Result<Typed, PlanError> {
        Ok(Some(match expr {
            Expr::Null => return Ok(None),
            Expr::Name(Name::Bare(name)) => return self.column(None, *name),
            Expr::Name(Name::Column { table, column }) => {
                return self.column(Some(*table), *column)
            }
            Expr::Int(value) => literal(*value),
            Expr::Number(_) => Float64,
            Expr::Ints(_) => Int64,
            Expr::Str(_) => Text,
            Expr::Binary { .. } => return self.arithmetic(expr),
            Expr::Compare { .. }
            | Expr::Like { .. }
            | Expr::And(..)
            | Expr::Or(..)
            | Expr::Not(_)
            | Expr::IsNull { .. }
            | Expr::Distinct { .. }
            | Expr::Between { .. }
            | Expr::In { .. }
            | Expr::InQuery { .. }
            | Expr::Exists { .. } => Boolean,
            Expr::Agg { func, arg, .. } => match func {
                AggFn::Count | AggFn::ApproxDistinct => Int53,
                AggFn::Sum => return Ok(self.of(arg)?.map(sum)),
                AggFn::Avg | AggFn::Spread(_) => Float64,
                AggFn::Min | AggFn::Max | AggFn::AnyValue => return self.of(arg),
                AggFn::Truths(truths) if truths.of == TruthsOf::Count => IntegerSum,
                AggFn::Truths(_) => Boolean,
                AggFn::Quantile(quantile) => match (quantile.of, self.of(arg)?) {
                    (QuantileOf::Discrete, of) => return Ok(of),
                    (QuantileOf::Continuous, Some(of @ (Decimal { .. } | Float32))) => of,
                    (QuantileOf::Continuous, _) => Float64,
                },
            },
            Expr::Window(window) => return self.of(&window.function),
            Expr::Case {
                branches,
                otherwise,
            } => {
                let values = branches.iter().map(|(_, value)| value);
                return self.common(values.chain(otherwise.as_deref()));
            }
            // An INTERVAL adds no type to the time it moves, whose TIMESTAMP the plan prints.
            Expr::Cast { to, .. } if to.kind == CastKind::Interval => return Ok(None),
            Expr::Cast { to, .. } if to.kind == CastKind::Other && expr.is_null_literal() => {
                return Ok(None)
            }
            Expr::Cast { to, .. } => cast(to.kind)?,
            Expr::Subquery(subquery) => {
                let columns = query_columns(&subquery.query, self.tables, self.reads)?;
                let first = columns.into_iter().next();
                return Ok(first.and_then(|(_, ty)| ty));
            }
            Expr::Call { function, args, .. } => return self.call(*function, args),
            Expr::Star
            | Expr::StarBut(_)
            | Expr::StarOf { .. }
            | Expr::Resolved { .. }
            | Expr::Found { .. }
            | Expr::ColumnOr { .. }
            | Expr::Param(_) => {
                return Err(PlanError::Unsupported(
                    "the type of a * or an unsettled name",
                ))
            }
        }))
    }

    /// The type of column `name`, of `table` where that is said.
    fn column(&self, table: Option<Ident<'a>>, name: Ident<'a>) -> Result<Typed, PlanError> {
        (self.reads.iter())
            .filter(|read| table.is_none_or(|table| same_name(read.name, table)))
            .flat_map(|read| &read.columns)
            .find(|(own, _)| same_name(Ident(own), name))
            .map(|(_, ty)| *ty)
            .ok_or_else(|| PlanError::UnknownColumn(name.0.into()))
    }

    /// The type that holds every one of `values`.
    fn common<'e>(&self, values: impl IntoIterator<Item = &'e Expr<'a>>) -> Result<Typed, PlanError>
    where
        'a: 'e,
    {
        let typed = values.into_iter().map(|value| Ok((value, self.of(value)?)));
        let mut typed = typed.collect::<Result<Vec<_>, PlanError>>()?;
        beside(&mut typed);
        let types = typed.into_iter().map(|(_, ty)| ty);
        Ok(types.reduce(common).flatten())
    }

    /// The type of a chain of arithmetic, which the parser builds left-deep: walked in a loop,
    /// so that a long one takes no more stack than its deepest term.
    fn arithmetic(&self, expr: &Expr<'a>) -> Result<Typed, PlanError> {
        let (mut links, mut first, mut negated) = (Vec::new(), expr, None);
        while let Expr::Binary { op, left, right } = first {
            if let Some(Literal::Int(value)) = expr_to_literal(first) {
                negated = Some(literal(value));
                break;
            }
            links.push((*op, left, right));
            first = left;
        }
        let first = match negated {
            Some(_) => negated,
            None => self.of(first)?,
        };
        (links.into_iter().rev()).try_fold(first, |ty, (op, left, right)| {
            computed(op, [(left, ty), (right, self.of(right)?)])
        })
    }

    /// The type of `function` of `args`.
    fn call(&self, function: Option<Function>, args: &[Expr<'a>]) -> Result<Typed, PlanError> {
        use Function::*;
        if let Some(expr) = expression(function, args) {
            return self.of(&expr);
        }
        let first = || args.first().map_or(Ok(None), |value| self.of(value));
        Ok(Some(match function {
            Some(
                Lower | Upper | Md5 | Trim | Ltrim | Rtrim | Replace | RegexpExtract
                | RegexpReplace | Substring | Right | SplitPart | Strftime,
            ) => Text,
            // Milliseconds between two times of 64 bits may pass 2^53.
            Some(DateDiff | DateSub)
                if matches!(args, [Expr::Str(unit), ..]
                    if unit.eq_ignore_ascii_case("millisecond")) =>
            {
                Int64
            }
            Some(
                Length | ByteLength | DateDiff | DateSub | Extract | Field(_) | RowNumber | Rank
                | DenseRank | Ntile | Grouping,
            ) => Int53,
            // DuckDB gives the start of a DATE's month as a TIMESTAMP. A plain integer counts
            // seconds, and its minute's start may lie below 32 bits.
            Some(DateTrunc) => match args.get(1).map_or(Ok(None), |time| self.of(time))? {
                Some(ResultType::Date) => ResultType::Timestamp {
                    unit: TimeUnit::Micros,
                    utc: false,
                },
                Some(Int32) => Int53,
                time => return Ok(time),
            },
            Some(Floor | Sqrt | Ln | Log10 | Exp | Power | Epoch | PercentRank | CumeDist) => {
                Float64
            }
            Some(Ceil | Round) => match first()? {
                Some(Float32) => Float64,
                other => return Ok(other),
            },
            // The least 32-bit integer's opposite is past them.
            Some(Abs) => match first()? {
                Some(Int32) => Int53,
                Some(Float32) => Float64,
                other => return Ok(other),
            },
            Some(Sign) => Int32,
            Some(Mod) => match args {
                [left, right] => {
                    let sides = [(left, self.of(left)?), (right, self.of(right)?)];
                    return computed(BinOp::Rem, sides);
                }
                _ => return Err(PlanError::Invalid("MOD of other than two numbers")),
            },
            Some(Coalesce | Greatest | Least) => return self.common(args),
            Some(
                TryCast | ToDateTime | NullIf | Lag | Lead | FirstPresent | FirstValue
                | LastPresent | LastValue,
            ) => return first(),
            Some(
                Contains | EndsWith | Glob | ILike | LikeEscape | RegexpFullMatch | RegexpMatches
                | StartsWith,
            ) => Boolean,
            // An expression above, of other arguments, is none; and only a rewrite, after this,
            // writes the last two.
            Some(Concat | ConcatWs | Left | Log | Strpos | Between | High) | None => {
                return Err(PlanError::Unsupported(
                    "the type of a function WCOL does not compute",
                ))
            }
        }))
    }
}

/// The type of an integer as written: whether it fits 32 bits, as DuckDB types it.
fn literal(value: i64) -> ResultType {
    match i32::try_from(value) {
        Ok(_) => Int32,
        Err(_) => Int64,
    }
}

fn sum(of: ResultType) -> ResultType {
    match of {
        Float32 | Float64 => Float64,
        Decimal { scale, .. } => Decimal {
            precision: SUM_DIGITS,
            scale,
        },
        _ => IntegerSum,
    }
}

fn cast(to: CastKind) -> Result<ResultType, PlanError> {
    Ok(match to {
        CastKind::Int32 => Int32,
        CastKind::Int64 => Int64,
        CastKind::Double => Float64,
        CastKind::Text => Text,
        CastKind::Date => ResultType::Date,
        CastKind::Boolean => Boolean,
        CastKind::Decimal { digits, scale } => Decimal {
            precision: digits,
            scale,
        },
        CastKind::Timestamp { utc } => ResultType::Timestamp {
            unit: TimeUnit::Micros,
            utc,
        },
        CastKind::Interval | CastKind::Printed(_) | CastKind::Other => {
            return Err(PlanError::Unsupported(
                "the type of a cast WCOL does not make",
            ))
        }
    })
}

/// Make each of `values` that is a number written with a point a DECIMAL of its own digits, if
/// any other is a DECIMAL.
fn beside(values: &mut [(&Expr<'_>, Typed)]) {
    if !(values.iter()).any(|(_, ty)| matches!(ty, Some(Decimal { .. }))) {
        return;
    }
    for (expr, ty) in values.iter_mut().filter(|(_, ty)| *ty == Some(Float64)) {
        if let Some((_, scale)) = decimal_literal(expr) {
            let precision = COMPUTED_DIGITS;
            *ty = Some(Decimal { precision, scale });
        }
    }
}

/// The type of `left op right`. Of integers, a sum or difference stays within 2^53 where both
/// are far within it, and a product may not.
fn computed(op: BinOp, mut sides: [(&Expr<'_>, Typed); 2]) -> Result<Typed, PlanError> {
    beside(&mut sides);
    let sides = sides.map(|(_, ty)| ty);
    let both = common(sides[0], sides[1]);
    Ok(match (op, both) {
        (BinOp::Concat | BinOp::Pair, _) => Some(Text),
        // The days between two DATEs, the first of which may be a text.
        (BinOp::Sub, _) if sides[1] == Some(ResultType::Date) => Some(Int53),
        // So many days from one.
        (BinOp::Add | BinOp::Sub, _) if sides.contains(&Some(ResultType::Date)) => {
            Some(ResultType::Date)
        }
        (_, None) => None,
        (BinOp::Div, _) | (_, Some(Float32 | Float64)) => Some(Float64),
        (_, Some(Decimal { precision, .. })) => {
            let scales = sides.map(|ty| ty.and_then(digits).map_or(0, |(_, scale)| scale));
            let (scale, _) = result_scale(op == BinOp::Mul, scales)?;
            let precision = precision.max(COMPUTED_DIGITS);
            Some(Decimal { precision, scale })
        }
        (BinOp::Add | BinOp::Sub | BinOp::Neg, Some(Boolean | Int32)) => Some(Int53),
        (BinOp::Mul, Some(Boolean | Int32 | Int53)) => Some(Int64),
        (BinOp::Add | BinOp::Sub | BinOp::Neg | BinOp::Mul | BinOp::Rem, both) => both,
    })
}

/// The digits of a number beside a DECIMAL, and how many are after its point: `None` of a float.
fn digits(ty: ResultType) -> Option<(u8, u8)> {
    match ty {
        Decimal { precision, scale } => Some((precision, scale)),
        Boolean | Int32 | Int53 | Int64 => Some((COMPUTED_DIGITS, 0)),
        IntegerSum => Some((SUM_DIGITS, 0)),
        _ => None,
    }
}

/// The type that holds values of both: of two numbers the wider, where an integer beside a FLOAT
/// is computed in a DOUBLE; bytes, of them and text; else, as the planner takes no others
/// together, `ty`.
fn common(ty: Typed, other: Typed) -> Typed {
    let width = |ty| match ty {
        Boolean => Some(0),
        Int32 => Some(1),
        Int53 => Some(2),
        Int64 => Some(3),
        IntegerSum => Some(4),
        Float32 | Float64 => Some(5),
        _ => None,
    };
    let (Some(own), Some(others)) = (ty, other) else {
        return ty.or(other);
    };
    if own == others {
        return ty;
    }
    if let (Decimal { .. }, _) | (_, Decimal { .. }) = (own, others) {
        return Some(match (digits(own), digits(others)) {
            (Some((a, own)), Some((b, others))) => Decimal {
                precision: a.max(b).max(COMPUTED_DIGITS),
                scale: own.max(others),
            },
            _ => Float64,
        });
    }
    match (width(own), width(others)) {
        _ if own == Text && others == Bytes => other,
        (Some(5), Some(_)) | (Some(_), Some(5)) => Some(Float64),
        (Some(own), Some(others)) if others > own => other,
        _ => ty,
    }
}

#[cfg(test)]
mod tests;
