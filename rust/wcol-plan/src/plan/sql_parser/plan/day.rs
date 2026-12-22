//! The day a time is in: DuckDB's cast of a TIMESTAMP to a DATE.

use super::{Columns, PlanError};
use crate::plan::sql_parser::Expr;
use wcol_exec::program::compute::{CastTo, ColumnExpr};
use wcol_exec::tasks::finalise::json::Print;

impl Columns<'_, '_> {
    /// `CAST(time AS DATE)` of a DATE, which is itself, or of a local TIMESTAMP. An instant's
    /// day is a time zone's.
    pub(super) fn day(&mut self, time: &Expr<'_>) -> Result<u32, PlanError> {
        let column = self.resolve(time)?;
        match self.print(column) {
            Print::Date => Ok(column),
            Print::Timestamp { unit, utc: false } => self.add(ColumnExpr::Cast {
                column,
                to: CastTo::Date(unit),
            }),
            _ => Err(PlanError::Unsupported(
                "a cast to DATE but of a DATE or a TIMESTAMP without a time zone",
            )),
        }
    }
}
