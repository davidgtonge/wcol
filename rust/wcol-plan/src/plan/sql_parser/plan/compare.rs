//! A comparison as the scan runs it: a column against a literal, or two columns as they are
//! stored.

use super::{
    column_literal, compare_scaled, constant, expr_to_literal, no_row, ColumnLiteral, Columns,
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
            |expr: &Expr<'_>| expr_to_literal(expr).is_some() || constant::date(expr).is_some();
        let (operand, value, op) = match (literal(left), literal(right)) {
            // `literal op operand` is the comparison mirrored.
            (false, true) => (left, right, op),
            (true, false) => (right, left, op.mirror()),
            // Of two expressions, the column of its truth, which holds where it is 1.
            (false, false) => {
                let (left, right) = self.comparands(left, right)?;
                let column = self.add(ColumnExpr::Compare { op, left, right })?;
                let (op, value) = (CmpOp::Eq, Literal::Int(1));
                return Ok(vec![Predicate::Compare { column, op, value }]);
            }
            (true, true) if constant::holds(op, left, right)? => return Ok(Vec::new()),
            (true, true) => return Ok(no_row(self.resolve(left)?).into()),
        };
        let column = self.resolve(operand)?;
        let (op, value) = match column_literal(value, column, self)? {
            ColumnLiteral::Plain(value) => (op, value),
            ColumnLiteral::Scaled(value) => {
                let (op, value) = compare_scaled(op, value);
                (op, Literal::Int(value))
            }
        };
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
