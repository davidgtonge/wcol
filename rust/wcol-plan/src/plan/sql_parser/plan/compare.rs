//! A comparison as the scan runs it: a column against a literal, or two columns as they are
//! stored.

use super::{
    column_literal, compare_scaled, expr_to_literal, fold, no_row, ColumnLiteral, Columns,
    PlanError, TYPED,
};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::program::compute::{ArithOp, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::tasks::finalise::json::Print;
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
        let literal =
            |expr: &Expr<'_>| expr_to_literal(expr).is_some() || fold::date(expr).is_some();
        let (operand, value, op) = match (literal(left), literal(right)) {
            // `literal op operand` is the comparison mirrored.
            (false, true) => (left, right, op),
            (true, false) => (right, left, op.mirror()),
            (false, false) => return self.truth(op, left, right),
            (true, true) if fold::holds(op, left, right)? => return Ok(Vec::new()),
            (true, true) => return Ok(no_row(self.resolve(left)?).into()),
        };
        let column = self.resolve(operand)?;
        // The filters find a text equal to a literal; texts are ordered as two columns are.
        let text = matches!(expr_to_literal(value), Some(Literal::Text(_)));
        let ordered = !matches!(op, CmpOp::Eq | CmpOp::NotEq);
        if text && ordered && self.ty(column) == Some(Type::Text) {
            return self.truth(op, operand, value);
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

    /// The rows for which `left op right` holds of two expressions: those where the column of its
    /// truth is 1.
    fn truth(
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

    /// The columns of `left` and `right`: two numbers, two texts, or two columns stored as
    /// integers of one logical type. A DATE beside a TIMESTAMP is its midnight, as DuckDB casts
    /// it; one beside an instant is not, since that midnight is a time zone's.
    pub(super) fn comparands(
        &mut self,
        left: &Expr<'_>,
        right: &Expr<'_>,
    ) -> Result<(u32, u32), PlanError> {
        let (left, right) = (self.resolve(left)?, self.resolve(right)?);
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
