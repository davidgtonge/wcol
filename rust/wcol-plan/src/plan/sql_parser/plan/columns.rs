//! The columns a query reads, and those the scan computes from them.

use super::case::{coalesce, null_if};
use super::literal::expr_to_literal;
use super::{scaled, Column, NumberKind, PlanError, TYPED};
use crate::plan::sql_parser::lower::same_name;
use crate::plan::sql_parser::{BinOp, Expr, Ident, Number};
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::kernels::compute::Replace;
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, Computed, TextMap, Type, Value};
use wcol_exec::tasks::finalise::json::Print;
use wcol_predicate::Literal;

/// The columns a query reads, and those it computes from them ([`ColumnExpr`]): one for each
/// expression, numbered after the table's columns and the row id that follows them.
#[derive(Clone)]
pub(super) struct Columns<'q, 'a> {
    pub(super) table: &'q [Column<'a>],
    /// Each with the scale of the DECIMAL that its arithmetic gives, if it is one.
    pub(super) computed: Vec<(Computed, Option<u8>)>,
}

impl<'q, 'a> Columns<'q, 'a> {
    pub(super) fn new(table: &'q [Column<'a>]) -> Self {
        Self {
            table,
            computed: Vec::new(),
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
    pub(super) fn add(&mut self, expr: ColumnExpr) -> Result<u32, PlanError> {
        self.add_scaled(expr, None)
    }

    /// [`Self::add`], of integers in units of 10^-`scale` if of any.
    pub(super) fn add_scaled(
        &mut self,
        expr: ColumnExpr,
        scale: Option<u8>,
    ) -> Result<u32, PlanError> {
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
        let id = self.resolve(expr)?;
        if self.kind(id) != Some(kind) {
            Err(PlanError::Unsupported("an argument of the wrong type"))
        } else if self.print(id) != Print::Plain {
            Err(PlanError::Unsupported(TYPED))
        } else {
            Ok(id)
        }
    }

    /// [`Self::resolve`] of a number arithmetic reads: an integer or a float, not a truth.
    pub(super) fn number(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let id = self.resolve_kind(expr, ColumnKind::Number)?;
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
            Some(column) if column.float.is_some() => Some(Type::Float),
            Some(column) => column.integer.then_some(Type::Int),
            None => self.expr(id).map(ColumnExpr::ty),
        }
    }

    /// How column `id` prints: a table's as its type does; the start of a date or time as
    /// the TIMESTAMP DuckDB's `DATE_TRUNC` gives, in its input's unit or a DATE's seconds; a
    /// TIMESTAMP cast to a DATE as that; a `CASE` as its values, which print alike but for an
    /// always NULL one; any other computed column plain.
    pub(super) fn print(&self, id: u32) -> Print {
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
    pub(super) fn kind(&self, id: u32) -> Option<ColumnKind> {
        column_kind(id, self.table).or_else(|| self.expr(id).map(ColumnExpr::kind))
    }
}

/// Whether a cast to type `to` is DuckDB's VARCHAR, by one of its names.
pub(in crate::plan::sql_parser) fn casts_to_text(Ident(to): Ident<'_>) -> bool {
    ["varchar", "text", "string", "char", "bpchar"]
        .iter()
        .any(|name| to.eq_ignore_ascii_case(name))
}

/// What DuckDB's type `to` is, of those a cast of a number makes.
pub(in crate::plan::sql_parser) fn cast_to(Ident(to): Ident<'_>) -> Option<CastTo> {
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
pub(super) fn find_column(name: &str, columns: &[Column<'_>]) -> Result<u32, PlanError> {
    let mut named = (0..)
        .zip(columns)
        .filter(|(_, column)| same_name(Ident(column.name), Ident(name)));
    match (named.next(), named.next()) {
        (Some((id, _)), None) => Ok(id),
        (None, _) => Err(PlanError::UnknownColumn),
        (Some(_), Some(_)) => Err(PlanError::AmbiguousColumn),
    }
}

/// The table column `expr` names, in a join qualified with its side's name.
pub(super) fn column_id(expr: &Expr<'_>, columns: &[Column<'_>]) -> Result<u32, PlanError> {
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
