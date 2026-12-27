//! Which rows a value is read of. The scan computes a column for every row its filter keeps, though
//! DuckDB runs a `CASE`'s value for the rows of its branch alone, and an AND's or an OR's term for
//! those the terms before it leave open. So what can fail for the others, a cast, reads NULL there.

use super::{Columns, PlanError};
use crate::plan::sql_parser::walk::children;
use crate::plan::sql_parser::Expr;
use wcol_exec::program::compute::{Branch, ColumnExpr, Type};
use wcol_predicate::Predicate;

/// The rows that none of `taken` holds for, and `when` does.
#[derive(Clone, Default)]
pub(super) struct Guard {
    pub(super) taken: Vec<Vec<Predicate>>,
    pub(super) when: Vec<Predicate>,
}

impl Columns<'_, '_> {
    /// `f`, which resolves `expr`, read of `guard`'s rows alone, of those already read. Only a
    /// cast asks which they are, so for an `expr` without one their predicates are not copied.
    pub(super) fn within<T>(
        &mut self,
        expr: &Expr<'_>,
        guard: impl FnOnce() -> Guard,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        if !casts(expr) {
            return f(self);
        }
        self.guards.push(guard());
        let result = f(self);
        self.guards.pop();
        result
    }

    /// `expr`, read of `guard`'s rows alone where it holds a cast, and else as written.
    pub(super) fn read_within<'e>(
        &mut self,
        expr: &Expr<'e>,
        guard: impl FnOnce() -> Guard,
    ) -> Result<Expr<'e>, PlanError> {
        match casts(expr) {
            true => self.within(expr, guard, |cols| cols.once(expr)),
            false => Ok(expr.clone()),
        }
    }

    /// Column `id` of type `of` for the rows it is read of, NULL on the others.
    pub(super) fn guarded(&mut self, id: u32, of: Type) -> Result<u32, PlanError> {
        let guards = self.guards.clone();
        guards.into_iter().try_fold(id, |value, guard| {
            let Guard { taken, when } = guard;
            if taken.is_empty() && when.is_empty() {
                return Ok(value);
            }
            let mut branches = Vec::with_capacity(taken.len() + 1);
            for when in taken {
                let then = self.add(ColumnExpr::null(of))?;
                branches.push(Branch { when, then });
            }
            let otherwise = match when.is_empty() {
                true => Some(value),
                false => {
                    branches.push(Branch { when, then: value });
                    None
                }
            };
            self.add(ColumnExpr::Case {
                branches,
                otherwise,
                of,
            })
        })
    }
}

fn casts(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Cast { .. }) || children(expr).into_iter().any(casts)
}
