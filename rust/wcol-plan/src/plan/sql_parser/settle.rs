//! A name as the parser reads it, and what it is. What runs before [`settle`] (the parser, and the
//! passes over its tree: parameters, the clock, UNNEST's names, Trino's SQL) reads
//! [`AsWritten`]; each rewrite after it reads [`Name`]'s other forms alone.

use super::walk::{exprs_mut, visit_mut, visit_queries};
use super::{Expr, Ident, Name, PlanError, Written};

/// A name as the query writes it, `column` or `table.column`. Its parts are its own, so that
/// nothing takes one for a column by matching on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsWritten<'a> {
    table: Option<Ident<'a>>,
    column: Ident<'a>,
}

impl<'a> Name<'a> {
    /// Its table, if it says one, and its column: what it is called, whatever it is.
    pub(super) fn parts(self) -> (Option<Ident<'a>>, Ident<'a>) {
        match self {
            Self::AsWritten(AsWritten { table, column }) => (table, column),
            Self::Column { table, column } => (Some(table), column),
            Self::Bare(column) => (None, column),
        }
    }

    /// What it calls the column, without the table.
    pub(super) fn column(self) -> Ident<'a> {
        self.parts().1
    }

    /// The column it is, with its table if it says one: what lowering looks up. A name that
    /// [`settle`] has passed over is an error, never looked up by its text.
    pub(super) fn settled(self) -> Result<(Option<Ident<'a>>, Ident<'a>), PlanError> {
        match self {
            Self::AsWritten(name) => Err(PlanError::Unsettled(name.column.0.into())),
            Self::Column { .. } | Self::Bare(_) => Ok(self.parts()),
        }
    }
}

impl<'a> Expr<'a> {
    /// `column`, or `table.column`, as a query writes it.
    pub(super) fn written(table: Option<Ident<'a>>, column: Ident<'a>) -> Self {
        Self::Name(Name::AsWritten(AsWritten { table, column }))
    }

    /// The name it is as written, if it is one without a table.
    pub(super) fn word(&self) -> Option<Ident<'a>> {
        match self {
            Self::Name(Name::AsWritten(name)) if name.table.is_none() => Some(name.column),
            _ => None,
        }
    }
}

/// Makes each name in `query`, and in the queries it nests, what it is.
pub fn settle(query: &mut Written<'_>) {
    visit_queries(query, &mut |query| {
        for expr in exprs_mut(query) {
            visit_mut(expr, &mut |expr| {
                if let Expr::Name(Name::AsWritten(AsWritten { table, column })) = *expr {
                    *expr = Expr::Name(match table {
                        Some(table) => Name::Column { table, column },
                        None => Name::Bare(column),
                    });
                }
                true
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::super::{inline, parse};
    use super::*;
    use wcol_data::error::{ErrorClass, WcolError};

    /// Lowering takes each query with its names settled. Without, it gives an error that names the
    /// name and says it is a bug in WCOL, in whichever clause.
    #[test]
    fn lowering_refuses_a_name_that_is_not_settled() {
        for sql in [
            "SELECT b FROM t",
            "SELECT t.b FROM t",
            "SELECT 1 AS x FROM t AS b WHERE b.b > 1",
            "SELECT SUM(b) FROM t",
            "SELECT COUNT(*) FROM t GROUP BY b",
            "SELECT COUNT(*) FROM t HAVING MAX(b) > 1",
            "SELECT 1 AS x FROM t ORDER BY b",
            "SELECT 1 AS x FROM t ORDER BY b + 1",
            "SELECT 1 AS b FROM t ORDER BY b",
            "SELECT x FROM (SELECT b AS x FROM t)",
        ] {
            let mut query = parse(sql).unwrap();
            let error = WcolError::from(inline(&query, &[]).map(drop).unwrap_err());
            let said = "a bug in WCOL: its planner has not settled the name \"b\"";
            assert_eq!(
                (error.class(), error.as_str()),
                (ErrorClass::Bug, said),
                "{sql}"
            );
            settle(&mut query);
            assert!(inline(&query, &[]).is_ok(), "{sql}");
        }
    }
}
