//! Which rows a value is read of. The scan computes a column for every row its filters keep, though
//! DuckDB runs a `CASE`'s value for the rows of its branch alone, and an AND's or an OR's term for
//! those the terms before it leave open. A text's cast that fails must not for the others, so it
//! reads NULL there.
//!
//! What may hold one, a branch or a term, pushes a [`Rows`]. Only such a cast makes a column of it,
//! so an expression without one plans as if there were none.

use std::mem;

use super::{Columns, PlanError};
use wcol_exec::program::compute::{Branch, ColumnExpr, Type, Value};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// Of the rows its column is 1 on, or without one those of the [`Rows`] it is within: the ones that
/// none of `taken` holds for and all of `kept` do.
#[derive(Clone, Default)]
pub(super) struct Rows {
    column: Option<u32>,
    taken: Vec<Vec<Predicate>>,
    kept: Vec<Predicate>,
}

impl Rows {
    pub(super) fn kept(kept: Vec<Predicate>) -> Self {
        Self {
            kept,
            ..Self::default()
        }
    }
}

impl Columns<'_, '_> {
    /// `f`, of what is read of `rows` alone.
    pub(super) fn within<T>(&mut self, rows: Rows, f: impl FnOnce(&mut Self) -> T) -> T {
        self.rows.push(rows);
        let result = f(self);
        self.rows.pop();
        result
    }

    /// What is resolved next is read of none of the rows `when` holds for.
    pub(super) fn take(&mut self, when: &[Predicate]) {
        if let Some(rows) = self.rows.last_mut() {
            rows.taken.push(when.to_vec());
        }
    }

    /// What is resolved next is read only of the rows `when` holds for.
    pub(super) fn keep(&mut self, when: &[Predicate]) {
        if let Some(rows) = self.rows.last_mut() {
            rows.kept.extend_from_slice(when);
        }
    }

    /// Column `id` of type `of` on the rows it is read of, NULL on the others.
    pub(super) fn guarded(&mut self, id: u32, of: Type) -> Result<u32, PlanError> {
        match self.rows_read()? {
            None => Ok(id),
            Some(rows) => self.add(ColumnExpr::Case {
                branches: vec![Branch {
                    when: vec![is_one(rows)],
                    then: id,
                }],
                otherwise: None,
                of,
            }),
        }
    }

    /// The column that is 1 on the rows read now, if not on all. Each [`Rows`] takes the place of
    /// its predicates by its column, so the next cast tests only what came after this one, and a
    /// chain of them grows with its length alone.
    fn rows_read(&mut self) -> Result<Option<u32>, PlanError> {
        let mut within = None;
        for at in 0..self.rows.len() {
            let Rows {
                column,
                taken,
                kept,
            } = mem::take(&mut self.rows[at]);
            within = column.or(within);
            if !taken.is_empty() || !kept.is_empty() {
                within = Some(self.narrowed(within, taken, kept)?);
            }
            self.rows[at].column = within;
        }
        Ok(within)
    }

    fn narrowed(
        &mut self,
        within: Option<u32>,
        taken: Vec<Vec<Predicate>>,
        kept: Vec<Predicate>,
    ) -> Result<u32, PlanError> {
        let mut branches = Vec::with_capacity(taken.len() + 1);
        for when in taken {
            let then = self.add(ColumnExpr::null(Type::Int))?;
            branches.push(Branch { when, then });
        }
        let one = self.add(ColumnExpr::Constant(Value::Int(1)))?;
        let when: Vec<_> = within.map(is_one).into_iter().chain(kept).collect();
        let otherwise = when.is_empty().then_some(one);
        if !when.is_empty() {
            branches.push(Branch { when, then: one });
        }
        self.add(ColumnExpr::Case {
            branches,
            otherwise,
            of: Type::Int,
        })
    }
}

fn is_one(column: u32) -> Predicate {
    Predicate::Compare {
        column,
        op: CmpOp::Eq,
        value: Literal::Int(1),
    }
}
