//! `CAST(x AS DECIMAL(p, s))`: an integer counting units of 10^-s, as [`super::scaled`] holds one.
//! DuckDB rounds what has more places than `s` half away from zero, and a number that then has more
//! than `p` digits fails, or is NULL under a `TRY_CAST`. One that fits the type and not 64 bits
//! fails the query under either.

use super::exact::exact_number;
use super::scaled::{is_written, literal, units, MAX_SCALE, PAST};
use super::{Columns, NumberKind, PlanError, Print};
use crate::plan::sql_parser::{BinOp, CastKind, CastType, Expr};
use wcol_exec::program::compute::{ArithOp, Branch, CastTo, ColumnExpr, Type, Value};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// The most digits that every integer of so many has room for in 64 bits.
const MAX_DIGITS: u8 = 18;

/// A DECIMAL's digits, and how many of them are after its point.
#[derive(Clone, Copy)]
pub(super) struct Decimal {
    pub digits: u8,
    pub scale: u8,
}

/// Whether a value that `Decimal` does not hold fails the query or is NULL.
type Failing = fn(CastTo) -> CastTo;

fn is_null(failing: Failing) -> bool {
    failing(CastTo::Int64) != CastTo::Int64
}

impl Columns<'_, '_> {
    /// `value` as a DECIMAL `to`.
    pub(super) fn cast_to_decimal(
        &mut self,
        value: &Expr<'_>,
        to: Decimal,
        failing: Failing,
    ) -> Result<u32, PlanError> {
        if to.scale > MAX_SCALE {
            return Err(PAST);
        }
        if is_written(value) {
            return self.written_decimal(value, to, failing);
        }
        // An integer has its digits already, and is what the parts of one computed so are cast from.
        let by_digits = match self.number_kind(value) {
            NumberKind::Integer => None,
            _ => self.scaled_exactly(value),
        };
        let value = by_digits.as_ref().unwrap_or(value);
        let id = self.resolve(value)?;
        let id = self.truth_number(id)?;
        if self.ty(id) == Some(Type::Text) {
            return Err(PlanError::Unsupported(
                "a cast of a text to a DECIMAL: write CAST(CAST(x AS DOUBLE) AS DECIMAL(10, 2))",
            ));
        }
        let id = self.as_operand(id)?;
        if self.ty(id) == Some(Type::Float) {
            let named = matches!(
                value,
                Expr::Ident(_) | Expr::Qualified { .. } | Expr::Resolved { .. }
            );
            if self.jumping([value])? == NumberKind::Single && !named {
                return Err(PlanError::Unsupported(
                    "a cast of a computed FLOAT to a DECIMAL: write CAST(x AS DOUBLE) for the FLOAT",
                ));
            }
            let id = self.guarded(id, Type::Float)?;
            return self.float_decimal(id, to, failing);
        }
        let from = self.scale(id).unwrap_or(0);
        let id = self.guarded(id, Type::Int)?;
        if from > to.scale {
            let shorter = ColumnExpr::Cast {
                column: id,
                to: CastTo::Shortened(from - to.scale),
            };
            let id = self.add_printed(shorter, Some(Print::Decimal { scale: to.scale }))?;
            return self.held_to(id, to, failing);
        }
        // Checked before it is multiplied, which then passes 64 bits only as a longer DECIMAL.
        let before = Decimal {
            digits: to.digits - to.scale + from,
            scale: from,
        };
        let id = self.held_to(id, before, failing)?;
        self.printed(id, from, to.scale)
    }

    /// A number the query writes, by its digits.
    fn written_decimal(
        &mut self,
        value: &Expr<'_>,
        to: Decimal,
        failing: Failing,
    ) -> Result<u32, PlanError> {
        let digits = exact_number(value).ok_or(PAST)?.rounded(to.scale);
        let limit = 10u128.pow(to.digits.into());
        let expr = match digits.filter(|digits| digits.unsigned_abs() < limit) {
            Some(digits) => {
                let digits = i64::try_from(digits).map_err(|_| PAST)?;
                ColumnExpr::Constant(Value::Int(digits))
            }
            None if is_null(failing) => ColumnExpr::null(Type::Int),
            None => {
                return Err(PlanError::Invalid(
                    "a number past the DECIMAL it is cast to",
                ))
            }
        };
        self.add_printed(expr, Some(Print::Decimal { scale: to.scale }))
    }

    /// Float `id`, scaled and rounded in a double, as DuckDB does.
    fn float_decimal(&mut self, id: u32, to: Decimal, failing: Failing) -> Result<u32, PlanError> {
        let units = self.add(ColumnExpr::Constant(Value::Float(
            (units(to.scale)? as f64).to_bits(),
        )))?;
        let scaled = self.add(ColumnExpr::Arith {
            op: ArithOp::Mul,
            left: id,
            right: units,
            of: Type::Float,
        })?;
        let mut column = self.add(ColumnExpr::Round {
            column: scaled,
            places: 0,
        })?;
        let cast = match to.digits {
            digits @ 0..=MAX_DIGITS => failing(CastTo::Digits(digits)),
            digits => {
                if is_null(failing) {
                    column = self.nearer_zero(column, 10f64.powi(digits.into()))?;
                }
                CastTo::Int64
            }
        };
        let expr = ColumnExpr::Cast { column, to: cast };
        self.add_printed(expr, Some(Print::Decimal { scale: to.scale }))
    }

    /// Float `column` where it is nearer zero than `limit`, else NULL, as NaN too.
    fn nearer_zero(&mut self, column: u32, limit: f64) -> Result<u32, PlanError> {
        let side = |op, limit| Predicate::Compare {
            column,
            op,
            value: Literal::float(limit),
        };
        self.add(ColumnExpr::Case {
            branches: vec![Branch {
                when: vec![side(CmpOp::Gt, -limit), side(CmpOp::Lt, limit)],
                then: column,
            }],
            otherwise: None,
            of: Type::Float,
        })
    }

    /// Column `id` of the units of `of`, if they are no more than its digits.
    fn held_to(&mut self, id: u32, of: Decimal, failing: Failing) -> Result<u32, PlanError> {
        let Decimal { digits, scale } = of;
        if digits > MAX_DIGITS {
            return self.printed(id, scale, scale);
        }
        let cast = ColumnExpr::Cast {
            column: id,
            to: failing(CastTo::Digits(digits)),
        };
        self.add_printed(cast, Some(Print::Decimal { scale }))
    }

    /// `expr`, a DECIMAL that a double may not hold, computed by its digits: each integer in it a
    /// DECIMAL too. `None` of one that has a part which is a double.
    fn scaled_exactly<'e>(&self, expr: &Expr<'e>) -> Option<Expr<'e>> {
        let kind = self.number_kind(expr);
        match expr {
            _ if literal(expr).is_some() || kind == NumberKind::Scaled => Some(expr.clone()),
            _ if kind == NumberKind::Integer => Some(Expr::Cast {
                expr: Box::new(expr.clone()),
                to: WHOLE,
            }),
            Expr::Binary {
                op: op @ (BinOp::Add | BinOp::Sub | BinOp::Neg | BinOp::Mul),
                left,
                right,
            } => Some(Expr::binary(
                *op,
                self.scaled_exactly(left)?,
                self.scaled_exactly(right)?,
            )),
            _ => None,
        }
    }
}

/// The DECIMAL every integer is.
const WHOLE: CastType<'static> = CastType {
    kind: CastKind::Decimal {
        digits: 38,
        scale: 0,
    },
    name: "decimal",
};

#[cfg(test)]
mod tests;
