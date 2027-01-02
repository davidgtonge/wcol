//! The columns a query reads, and those the scan computes from them.

use super::case::null_if;
use super::exact::exact_number;
use super::guard::Rows;
use super::literal::expr_to_literal;
use super::to_decimal::Decimal;
use super::truth::NO_NUMBER;
use super::{interval, scaled, Column, Miss, NumberKind, Numbers, PlanError, TYPED};
use crate::plan::sql_parser::fold::{self, is_constant};
use crate::plan::sql_parser::lower::same_name;
use crate::plan::sql_parser::{BinOp, CastKind, Expr, Function, Ident, Name, Number};
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, Computed, Type, Value};
use wcol_exec::program::result_columns::Print;
use wcol_predicate::Literal;

/// What comes of a value that a cast's type does not hold.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Failing {
    /// It fails the query, as a CAST does.
    Query,
    /// It is NULL, as of a TRY_CAST.
    Null,
}

impl Failing {
    /// `to`, one that fails so.
    pub(super) fn cast(self, to: CastTo) -> CastTo {
        match self {
            Self::Query => to,
            Self::Null => to.or_null(),
        }
    }
}

/// The columns a query reads, and those it computes from them ([`ColumnExpr`]): one for each
/// expression, numbered after the table's columns and the row id that follows them.
#[derive(Clone)]
pub(super) struct Columns<'q, 'a> {
    pub(super) table: &'q [Column<'a>],
    /// Each with how it prints where its expression does not say: the DECIMAL that arithmetic
    /// gives, or the TIMESTAMP a literal is.
    pub(super) computed: Vec<(Computed, Option<Print>)>,
    /// The rows that what is resolved now is read of, each within those before it.
    pub(super) rows: Vec<Rows>,
}

impl<'q, 'a> Columns<'q, 'a> {
    pub(super) fn new(table: &'q [Column<'a>]) -> Self {
        Self {
            table,
            computed: Vec::new(),
            rows: Vec::new(),
        }
    }

    /// The column `expr` is, if the query has it already.
    pub(super) fn find(&self, expr: &Expr<'_>) -> Option<u32> {
        let mut probe = self.clone();
        let id = probe.resolve(expr).ok()?;
        (probe.computed.len() == self.computed.len()).then_some(id)
    }

    /// The text `expr` is on every row, where planning it settles that.
    pub(super) fn constant_text(&self, expr: &Expr<'_>) -> Option<String> {
        let mut probe = self.clone();
        let id = probe.resolve(expr).ok()?;
        match probe.expr(id)? {
            ColumnExpr::Constant(Value::Text(text)) => Some(text.clone()),
            _ => None,
        }
    }

    /// The column `expr` is: a table column, or the column computing it, added if new.
    pub(super) fn resolve(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        if let Some(constant) = self.number_literal(expr)? {
            return Ok(constant);
        }
        if let Some(constant) = self.time_literal(expr)? {
            return Ok(constant);
        }
        match expr {
            Expr::Name(_) => Ok(column_id(expr, self.table)?),
            Expr::Resolved { column, .. } => Ok(*column),
            Expr::Found { key, rows, column } => {
                let (key, of) = (self.resolve(key)?, rows.clone());
                let place = self.add(ColumnExpr::Place { key, of })?;
                let found = ColumnExpr::Found {
                    place,
                    of: rows.clone(),
                    column: column.at,
                };
                let print = Some(column.print).filter(|print| *print != Print::Plain);
                self.add_printed(found, print)
            }
            Expr::Str(text) => self.add(ColumnExpr::Constant(Value::Text(text.to_string()))),
            // An integer, which is cast to any number it is beside, or a text by [`Self::text`].
            Expr::Null => self.null(CastKind::Int64),
            Expr::Cast { to, .. } if expr.is_null_literal() => self.null(to.kind),
            Expr::Binary { .. } if interval::beside(expr) => match interval::moved(expr) {
                Some((time, by)) => self.later(time, by),
                None => Err(interval::refusal(expr)),
            },
            Expr::Binary { .. } if fold::date(expr).is_some() => self.day(expr, expr),
            Expr::Binary { op, left, right } => match op {
                BinOp::Add => self.arithmetic(ArithOp::Add, left, right),
                BinOp::Neg if self.number_kind(right).has_signed_zero() => {
                    self.arithmetic(ArithOp::Mul, right, &Expr::Int(-1))
                }
                BinOp::Sub | BinOp::Neg => self.arithmetic(ArithOp::Sub, left, right),
                BinOp::Mul => self.arithmetic(ArithOp::Mul, left, right),
                BinOp::Div => self.arithmetic(ArithOp::Div, left, right),
                BinOp::Rem => self.remainder(left, right),
                BinOp::Concat => self.concat(expr),
                BinOp::Pair => self.floats(left, right),
            },
            Expr::Compare { .. }
            | Expr::Distinct { .. }
            | Expr::And(..)
            | Expr::Or(..)
            | Expr::Not(_)
            | Expr::Like { .. }
            | Expr::In { .. }
            | Expr::IsNull { .. }
            | Expr::Between { .. } => self.truth(expr),
            Expr::Call { function, .. } if function.is_some_and(Function::matches) => {
                self.truth(expr)
            }
            Expr::Cast { expr: value, to } => self.cast(expr, value, to.kind, Failing::Query),
            Expr::Call { function, args, .. } => self.call(*function, args),
            Expr::Case {
                branches,
                otherwise,
            } => {
                let case = self.case(branches, otherwise.as_deref())?;
                self.add(case)
            }
            _ => Err(PlanError::Unsupported(
                "an expression the scan cannot compute",
            )),
        }
    }

    /// The column that is NULL on every row, of type `of`.
    pub(super) fn null(&mut self, of: CastKind) -> Result<u32, PlanError> {
        let held = match of {
            CastKind::Double => Type::Float,
            CastKind::Text => Type::Text,
            _ => Type::Int,
        };
        self.null_printed(held, null_print(of))
    }

    /// The column that is NULL on every row, of column `like`'s type.
    pub(super) fn null_like(&mut self, like: u32) -> Result<u32, PlanError> {
        self.null_printed(self.ty(like).unwrap_or(Type::Int), self.print(like))
    }

    fn null_printed(&mut self, held: Type, print: Print) -> Result<u32, PlanError> {
        let print = Some(print).filter(|print| *print != Print::Plain);
        self.add_printed(ColumnExpr::null(held), print)
    }

    /// The type of a NULL among column `id`'s values.
    pub(super) fn null_type(&self, id: u32) -> CastKind {
        null_type(self.print(id), self.ty(id).unwrap_or(Type::Int))
    }

    /// `expr` resolved, for an operand read more than once: each reading of a nested one would
    /// resolve all it holds again. A constant stays as written, as what it is beside settles it,
    /// and so does a `||`, its parts resolved: one that it is a part of runs them together.
    pub(super) fn once<'e>(&mut self, expr: &Expr<'e>) -> Result<Expr<'e>, PlanError> {
        let written = matches!(expr, Expr::Number(_)) || expr.is_null_literal();
        if written || is_constant(expr) || exact_number(expr).is_some() {
            return Ok(expr.clone());
        }
        Ok(match expr {
            Expr::Binary {
                op: op @ BinOp::Concat,
                left,
                right,
            } => Expr::binary(*op, self.once(left)?, self.once(right)?),
            Expr::Cast { expr, to } if to.kind == CastKind::Text => Expr::Cast {
                expr: Box::new(self.once(expr)?),
                to: *to,
            },
            _ => match self.resolve(expr)? {
                column if self.is_null(column) => Expr::null_of(self.null_type(column)),
                column => Expr::Resolved {
                    column,
                    kind: self.number_kind(expr),
                },
            },
        })
    }

    /// The constant column of the number `expr` writes, if it is one. A negated literal is the
    /// literal: `-1` is no arithmetic on a constant column. A float is DuckDB's DOUBLE; DuckDB
    /// reads one written with a point as a DECIMAL, which agrees with it to about 15 digits.
    fn number_literal(&mut self, expr: &Expr<'_>) -> Result<Option<u32>, PlanError> {
        if let Expr::Number(number @ Number::Scaled { units, scale }) = expr {
            let column = match (number.scaled(), scale) {
                (Some((units, scale)), _) => self.add_printed(
                    ColumnExpr::Constant(Value::Int(units)),
                    Some(Print::Decimal { scale }),
                ),
                // Its digits, as the finaliser writes them: a result column, but no number, which
                // [`Self::beside`] makes it.
                (None, 0) => self.add(ColumnExpr::Constant(Value::Text(units.to_string()))),
                (None, _) => Err(scaled::PAST),
            };
            return column.map(Some);
        }
        let value = match expr_to_literal(expr) {
            Some(Literal::Int(value)) => Value::Int(value),
            Some(Literal::Float(bits)) if f64::from_bits(bits).is_finite() => Value::Float(bits),
            Some(Literal::Float(_)) => {
                return Err(PlanError::Unsupported("a number past DOUBLE's range"))
            }
            _ => return Ok(None),
        };
        self.add(ColumnExpr::Constant(value)).map(Some)
    }

    /// `left % right`: by 0 it is NULL, of a DECIMAL held in a double too, not the double's NaN.
    fn remainder(&mut self, left: &Expr<'_>, right: &Expr<'_>) -> Result<u32, PlanError> {
        if self.jumping([left, right])? == NumberKind::Decimal {
            let left = self.once(left)?;
            let right = null_if(&self.once(right)?, &Expr::Int(0));
            return self.arithmetic(ArithOp::Rem, &left, &right);
        }
        self.arithmetic(ArithOp::Rem, left, right)
    }

    /// `cast`, `CAST(value AS to)`, one that can fail as `failing` has it. A text's can to each
    /// type, and a number's but to a DOUBLE.
    pub(super) fn cast(
        &mut self,
        cast: &Expr<'_>,
        value: &Expr<'_>,
        to: CastKind,
        failing: Failing,
    ) -> Result<u32, PlanError> {
        // DuckDB writes an integer's digits, a time or truth as it prints it, and text is itself.
        if to == CastKind::Text {
            let id = self.resolve(value)?;
            let id = self.printed_text(id)?.unwrap_or(id);
            return match self.ty(id) {
                Some(Type::Text) => Ok(id),
                Some(Type::Int) => self.add(ColumnExpr::Concat { parts: vec![id] }),
                _ => Err(PlanError::Unsupported(
                    "a cast of a float, a DECIMAL, a TIME or a UUID to text",
                )),
            };
        }
        if to == CastKind::Date {
            return self.day(cast, value);
        }
        if let CastKind::Timestamp { utc } = to {
            return self.timestamp(value, utc);
        }
        if to == CastKind::Interval {
            return Err(interval::refusal(cast));
        }
        if to == CastKind::Boolean {
            return self.cast_to_truth(cast, value);
        }
        if let CastKind::Decimal { digits, scale } = to {
            return self.cast_to_decimal(value, Decimal { digits, scale }, failing);
        }
        let to = cast_to(to).ok_or(PlanError::Unsupported(
            "a cast to a type but VARCHAR, INTEGER, BIGINT, DOUBLE, DECIMAL, BOOLEAN, DATE or \
             TIMESTAMP",
        ))?;
        let resolved = self.resolve(value)?;
        let resolved = self.truth_number(resolved)?;
        if self.ty(resolved) == Some(Type::Text) {
            let column = match failing {
                Failing::Null => resolved,
                Failing::Query => self.guarded(resolved, Type::Text)?,
            };
            let to = failing.cast(to);
            return self.add(ColumnExpr::Cast { column, to });
        }
        let mut column = match to {
            CastTo::Float => self.as_operand(resolved)?,
            _ => self.as_number(resolved)?,
        };
        if let scale @ Some(_) = self.scale(column) {
            return self.float(column, scale);
        }
        // DuckDB rounds a DECIMAL's tie away from zero, a DOUBLE's to even, as a cast does.
        if to != CastTo::Float && self.jumping([value])? == NumberKind::Decimal {
            column = self.add(ColumnExpr::Round { column, places: 0 })?;
        }
        // A number is some double, and nothing for a TRY_CAST to give NULL for.
        let to = match to {
            CastTo::Float => to,
            _ => failing.cast(to),
        };
        self.add(ColumnExpr::Cast { column, to })
    }

    /// The column computing `expr`, added if new.
    pub(super) fn add(&mut self, expr: ColumnExpr) -> Result<u32, PlanError> {
        self.add_printed(expr, None)
    }

    /// [`Self::add`], of a column that prints as `print` where its expression does not say so.
    pub(super) fn add_printed(
        &mut self,
        expr: ColumnExpr,
        print: Option<Print>,
    ) -> Result<u32, PlanError> {
        let same = |(column, has): &&(Computed, _)| column.expr == expr && *has == print;
        if let Some((found, _)) = self.computed.iter().find(same) {
            return Ok(found.id);
        }
        let id = u32::try_from(self.table.len() + 1 + self.computed.len())
            .map_err(|_| PlanError::Unsupported("too many columns"))?;
        self.computed.push((Computed { id, expr }, print));
        Ok(id)
    }

    /// What computes column `id`, and how it was added to print.
    fn added(&self, id: u32) -> Option<&(Computed, Option<Print>)> {
        self.computed.iter().find(|(column, _)| column.id == id)
    }

    pub(super) fn expr(&self, id: u32) -> Option<&ColumnExpr> {
        self.added(id).map(|(column, _)| &column.expr)
    }

    /// [`Self::resolve`] of an expression that must be of `kind`, and plain: a function of a
    /// column printing its own way would take its stored integer or bytes for its value.
    pub(super) fn resolve_kind(
        &mut self,
        expr: &Expr<'_>,
        kind: ColumnKind,
    ) -> Result<u32, PlanError> {
        let id = self.resolve_as(expr, kind)?;
        self.of_kind(id, kind)
    }

    /// [`Self::resolve`] of an expression that is to be `of`, as a NULL then is that the query
    /// does not cast, or casts to another type ([`Expr::written_null`]).
    pub(super) fn resolve_as(&mut self, expr: &Expr<'_>, of: ColumnKind) -> Result<u32, PlanError> {
        let written = expr.written_null();
        let null = *expr == Expr::Null || written.is_some();
        match of {
            ColumnKind::Text if null => self.null(CastKind::Text),
            _ if null && !written.is_some_and(CastKind::is_number) => self.null(CastKind::Int64),
            _ => self.resolve(expr),
        }
    }

    /// Whether column `id` is NULL on every row, whatever its type.
    pub(super) fn is_null(&self, id: u32) -> bool {
        let of = self.expr(id).map(ColumnExpr::ty);
        of.is_some_and(|of| self.expr(id) == Some(&ColumnExpr::null(of)))
    }

    /// Column `id`, if it is of `kind` and prints as its values are.
    fn of_kind(&self, id: u32, kind: ColumnKind) -> Result<u32, PlanError> {
        if self.kind(id) != Some(kind) {
            Err(PlanError::Unsupported("an argument of the wrong type"))
        } else if self.print(id) == Print::Boolean {
            Err(NO_NUMBER)
        } else if self.print(id) != Print::Plain {
            Err(PlanError::Unsupported(TYPED))
        } else {
            Ok(id)
        }
    }

    /// [`Self::resolve`] of a number arithmetic reads: an integer or a float, not a truth.
    pub(super) fn number(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let id = self.resolve_as(expr, ColumnKind::Number)?;
        self.as_number(id)
    }

    /// Column `id`, if it is a number arithmetic reads.
    pub(super) fn as_number(&self, id: u32) -> Result<u32, PlanError> {
        let id = self.of_kind(id, ColumnKind::Number)?;
        match self.ty(id) {
            Some(Type::Int | Type::Float) => Ok(id),
            _ => Err(PlanError::Unsupported(
                "arithmetic of a table's floats or truths",
            )),
        }
    }

    /// The type of column `id`'s values, a table's or a computed one; none for a table column
    /// that prints its own way, or of truths.
    pub(super) fn ty(&self, id: u32) -> Option<Type> {
        if self.print(id) != Print::Plain {
            return None;
        }
        match self.table.get(id as usize) {
            Some(column) if column.kind == ColumnKind::Text => Some(Type::Text),
            Some(column) => column.numbers.map(|numbers| match numbers {
                Numbers::Float(_) => Type::Float,
                Numbers::Int32 | Numbers::Int64 => Type::Int,
            }),
            None => self.expr(id).map(ColumnExpr::ty),
        }
    }

    /// How column `id` prints: a table's as its type does; the start of a date or time as the
    /// TIMESTAMP DuckDB's `DATE_TRUNC` gives, in its input's unit or a DATE's seconds; a TIMESTAMP
    /// cast to a DATE as that; a time an INTERVAL moved as a TIMESTAMP; a comparison or a LIKE as a
    /// BOOLEAN; a `CASE` as its values, which print alike but for an always NULL one; any other
    /// computed column plain.
    pub(super) fn print(&self, id: u32) -> Print {
        if let Some(column) = self.table.get(id as usize) {
            return column.print;
        }
        if let Some(&(_, Some(print))) = self.added(id) {
            return print;
        }
        match self.expr(id) {
            Some(&ColumnExpr::DateTrunc { column, .. }) => match self.print(column) {
                Print::Date => Print::Timestamp {
                    unit: TimeUnit::Seconds,
                    utc: false,
                },
                print => print,
            },
            Some(&ColumnExpr::AddInterval { column, unit, .. }) => Print::Timestamp {
                unit,
                utc: matches!(self.print(column), Print::Timestamp { utc: true, .. }),
            },
            Some(ColumnExpr::Day { .. } | ColumnExpr::AddDays { .. }) => Print::Date,
            Some(ColumnExpr::Compare { .. } | ColumnExpr::Like { .. }) => Print::Boolean,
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

    /// Whether `expr` names a column of the table whose type WCOL does not read.
    pub(super) fn unread(&self, expr: &Expr<'_>) -> bool {
        column_id(expr, self.table).is_ok_and(|id| !self.table[id as usize].read)
    }

    /// What column `id` holds, a table's or a computed one.
    pub(super) fn kind(&self, id: u32) -> Option<ColumnKind> {
        column_kind(id, self.table).or_else(|| self.expr(id).map(ColumnExpr::kind))
    }
}

/// How a column of NULLs of type `of` prints.
pub fn null_print(of: CastKind) -> Print {
    match of {
        CastKind::Boolean => Print::Boolean,
        CastKind::Date => Print::Date,
        CastKind::Timestamp { utc } => Print::Timestamp {
            unit: TimeUnit::Micros,
            utc,
        },
        CastKind::Decimal { scale, .. } => Print::Decimal { scale },
        CastKind::Printed(print) => print,
        CastKind::Int32
        | CastKind::Int64
        | CastKind::Double
        | CastKind::Text
        | CastKind::Interval
        | CastKind::Other => Print::Plain,
    }
}

/// The type of a NULL among values held as `held` that print as `print`, which
/// [`Columns::null`] makes a column of. A DECIMAL has the most digits. WCOL computes no
/// UUID.
pub fn null_type(print: Print, held: Type) -> CastKind {
    match (print, held) {
        (Print::Plain, Type::Int) => CastKind::Int64,
        (Print::Plain, Type::Float) => CastKind::Double,
        (Print::Plain, Type::Text) => CastKind::Text,
        (Print::Boolean, _) => CastKind::Boolean,
        (Print::Date, _) => CastKind::Date,
        (
            Print::Timestamp {
                unit: TimeUnit::Micros,
                utc,
            },
            _,
        ) => CastKind::Timestamp { utc },
        (Print::Decimal { scale }, _) => CastKind::Decimal { digits: 38, scale },
        (Print::Time { .. } | Print::Timestamp { .. }, _) => CastKind::Printed(print),
        (Print::Uuid, _) => CastKind::Other,
    }
}

/// What a cast to a number of type `to` makes, if it is one.
pub(super) fn cast_to(to: CastKind) -> Option<CastTo> {
    match to {
        CastKind::Int32 => Some(CastTo::Int32),
        CastKind::Int64 => Some(CastTo::Int64),
        CastKind::Double => Some(CastTo::Float),
        _ => None,
    }
}

fn column_kind(id: u32, columns: &[Column<'_>]) -> Option<ColumnKind> {
    columns.get(id as usize).map(|column| column.kind)
}

/// The table column `name` names, as DuckDB names columns: in its own spelling or with any of
/// its ASCII letters in the other case. A name more than one column answers to is the request's
/// mistake, though one of them is spelt so: DuckDB renames the later one as it reads the file.
pub(super) fn find_column<'n>(name: &'n str, columns: &'n [Column<'n>]) -> Result<u32, Miss<'n>> {
    let mut named = (0..)
        .zip(columns)
        .filter(|(_, column)| same_name(Ident(column.name), Ident(name)));
    match (named.next(), named.next()) {
        (Some((id, _)), None) => Ok(id),
        (None, _) => Err(Miss::Column(name)),
        (Some((_, first)), Some((_, second))) => Err(Miss::Ambiguous {
            name,
            could_be: [first, second].map(|column| (column.side, column.name)),
        }),
    }
}

/// The table column `expr` names, in a join qualified with its side's name.
pub(super) fn column_id<'n>(
    expr: &'n Expr<'_>,
    columns: &'n [Column<'n>],
) -> Result<u32, Miss<'n>> {
    let (table, name) = match *expr {
        Expr::Name(Name::Bare(Ident(name))) => return find_column(name, columns),
        Expr::Name(Name::Column { table, column }) => (table, column.0),
        _ => return Err(Miss::NotAName),
    };
    let of_side = |column: &Column<'_>| column.side.is_some_and(|own| same_name(Ident(own), table));
    let first = columns.iter().position(of_side);
    let first = first.ok_or(Miss::Table(table.0))?;
    let count = columns[first..].iter().take_while(|c| of_side(c)).count();
    Ok(first as u32 + find_column(name, &columns[first..first + count])?)
}
