//! A comparison as the scan runs it: a column against a literal, or two columns as they are
//! stored.

use super::exact::{decimal, exact_number, Scaled};
use super::filter::no_row;
use super::literal::{column_literal, expr_to_literal, ColumnLiteral};
use super::{fold, Columns, PlanError, TYPED};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::program::compute::{ArithOp, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::program::result_columns::Print;
use wcol_predicate::{CmpOp, Literal, Predicate};

impl Columns<'_, '_> {
    /// The rows for which `left op right` holds: none of two literals of which it does, for
    /// every row then passes.
    pub(super) fn comparison(
        &mut self,
        op: CmpOp,
        left: &Expr<'_>,
        right: &Expr<'_>,
    ) -> Result<Vec<Predicate>, PlanError> {
        let (left, right) = (&self.once(left)?, &self.once(right)?);
        // NULL, a subquery's answer without a row, compares as NULL: so does its negation.
        if let (Expr::Null, other) | (other, Expr::Null) = (left, right) {
            return Ok(no_row(self.resolve(other)?).into());
        }
        let (operand, value, op) = match (fold::is_constant(left), fold::is_constant(right)) {
            // `literal op operand` is the comparison mirrored.
            (false, true) => (left, right, op),
            (true, false) => (right, left, op.mirror()),
            (false, false) => match (exact_number(left), exact_number(right)) {
                // Arithmetic of literals is a number that digits are compared with.
                (None, Some(_)) if self.by_digits(left, right)? => (left, right, op),
                (Some(_), None) if self.by_digits(right, left)? => (right, left, op.mirror()),
                _ => return self.holding(op, left, right),
            },
            (true, true) if fold::holds(op, left, right)? => return Ok(Vec::new()),
            (true, true) => return Ok(no_row(self.resolve(left)?).into()),
        };
        let column = self.resolve(operand)?;
        // The filters find a text equal to a literal; texts are ordered as two columns are.
        let text = matches!(expr_to_literal(value), Some(Literal::Text(_)));
        let ordered = !matches!(op, CmpOp::Eq | CmpOp::NotEq);
        if text && ordered && self.ty(column) == Some(Type::Text) {
            return self.holding(op, operand, value);
        }
        let (op, value) = match column_literal(value, column, self)? {
            ColumnLiteral::Plain(value) => (op, value),
            ColumnLiteral::Scaled(value) => {
                let (op, value) = compare_scaled(op, value);
                (op, Literal::Int(value))
            }
        };
        Ok(vec![Predicate::Compare { column, op, value }])
    }

    /// Whether `expr` compares with the number `value` by their digits: a DECIMAL with any, and a
    /// whole number with a DECIMAL.
    fn by_digits(&mut self, expr: &Expr<'_>, value: &Expr<'_>) -> Result<bool, PlanError> {
        let id = self.resolve(expr)?;
        let whole = self.ty(id) == Some(Type::Int);
        Ok(self.scale(id).is_some() || whole && decimal(value).is_some())
    }

    /// The rows for which `left op right` holds of two expressions: those where the column of its
    /// truth is 1.
    fn holding(
        &mut self,
        op: CmpOp,
        left: &Expr<'_>,
        right: &Expr<'_>,
    ) -> Result<Vec<Predicate>, PlanError> {
        let (left, right) = self.comparands(left, right)?;
        let column = self.add(ColumnExpr::Compare { op, left, right })?;
        let (op, value) = (CmpOp::Eq, Literal::Int(1));
        Ok(vec![Predicate::Compare { column, op, value }])
    }

    /// The columns of `left` and `right`: two numbers, DECIMALs in one unit, two texts, or two
    /// columns stored as integers of one logical type. A DATE beside a TIMESTAMP is its midnight,
    /// as DuckDB casts it; beside an instant either is one only as [`Self::in_one_unit`] has it.
    pub(super) fn comparands(
        &mut self,
        left: &Expr<'_>,
        right: &Expr<'_>,
    ) -> Result<(u32, u32), PlanError> {
        let (left, right) = (&self.once(left)?, &self.once(right)?);
        let (ids, decimals) =
            self.beside(&[left, right], &mut |cols, _, expr| cols.resolve(expr))?;
        let mut ids = match decimals {
            Some(_) => {
                return Ok(two(self
                    .alike(&[left, right], &mut |cols, _, expr| cols.resolve(expr))?
                    .0))
            }
            None => ids,
        };
        self.beside_truths(&mut ids)?;
        if ids
            .iter()
            .any(|&id| matches!(self.print(id), Print::Timestamp { utc: true, .. }))
        {
            self.in_one_unit(&mut ids)?;
        }
        let (left, right) = two(ids);
        let stored = |id| self.kind(id) == Some(ColumnKind::Number);
        match (self.print(left), self.print(right)) {
            (Print::Plain, Print::Plain) => match (self.ty(left), self.ty(right)) {
                (Some(Type::Text), Some(Type::Text))
                | (Some(Type::Int | Type::Float), Some(Type::Int | Type::Float)) => {
                    Ok((left, right))
                }
                _ => Err(PlanError::Unsupported("a comparison of two types")),
            },
            (Print::Date, Print::Timestamp { unit, utc: false }) => {
                Ok((self.midnight(left, unit)?, right))
            }
            (Print::Timestamp { unit, utc: false }, Print::Date) => {
                Ok((left, self.midnight(right, unit)?))
            }
            (one, other) if one == other && stored(left) && stored(right) => Ok((left, right)),
            _ => Err(PlanError::Unsupported(TYPED)),
        }
    }

    /// The start of each day of DATE column `date`, counted in `unit`.
    fn midnight(&mut self, date: u32, unit: TimeUnit) -> Result<u32, PlanError> {
        let seconds = self.add(ColumnExpr::DateTrunc {
            column: date,
            field: DateField::Day,
            ticks: Ticks::Days,
        })?;
        if unit == TimeUnit::Seconds {
            return Ok(seconds);
        }
        let per_second = 10i64.pow(u32::from(unit.digits()));
        let right = self.add(ColumnExpr::Constant(Value::Int(per_second)))?;
        self.add(ColumnExpr::Arith {
            op: ArithOp::Mul,
            left: seconds,
            right,
            of: Type::Int,
        })
    }
}

fn two(ids: Vec<u32>) -> (u32, u32) {
    (ids[0], ids[1])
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
