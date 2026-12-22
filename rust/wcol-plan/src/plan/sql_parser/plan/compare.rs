//! What a comparison of two expressions reads: columns the scan compares as they are stored.

use super::{Columns, PlanError, TYPED};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::program::compute::{ArithOp, ColumnExpr, DateField, Ticks, Type, Value};
use wcol_exec::tasks::finalise::json::Print;

impl Columns<'_, '_> {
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
