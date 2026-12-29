//! A condition as a value: a truth, 1 or 0, which prints as a BOOLEAN, or NULL.

use super::filter::collect_filters;
use super::{Columns, PlanError};
use crate::plan::sql_parser::lower::negate;
use crate::plan::sql_parser::walk::{children, children_mut};
use crate::plan::sql_parser::{fold, AggFn, Expr, Function};
use wcol_exec::program::compute::{Branch, ColumnExpr, Type, Value};
use wcol_exec::program::result_columns::Print;
use wcol_predicate::{CmpOp, Literal, Predicate};

pub(super) const NO_NUMBER: PlanError = PlanError::Unsupported(
    "arithmetic or a function of a BOOLEAN: write CAST(.. AS INTEGER) for its 1 or 0",
);

impl Columns<'_, '_> {
    /// The truth of `condition`: 1 where it holds, 0 where its negation does, and NULL where
    /// neither does. That of two columns compared, or of a truth, is a column already.
    pub(super) fn truth(&mut self, condition: &Expr<'_>) -> Result<u32, PlanError> {
        let condition = self.settled(condition)?;
        if let [Predicate::Compare {
            column,
            op: CmpOp::Eq,
            value: Literal::Int(1),
        }] = collect_filters(&condition, self)?[..]
        {
            if self.print(column) == Print::Boolean && !holds_distinct(&condition) {
                return Ok(column);
            }
        }
        let fails = negate(self.settled(&condition)?);
        let truth = self.case(&[(condition, Expr::Int(1)), (fails, Expr::Int(0))], None)?;
        self.add_printed(truth, Some(Print::Boolean))
    }

    /// `condition`, each value in it that holds a condition of its own resolved, as the condition
    /// is read twice, with its negation: each level of nesting would double what it holds. A
    /// chain of AND or OR is walked in a loop, so a long one takes no stack.
    fn settled<'e>(&mut self, condition: &Expr<'e>) -> Result<Expr<'e>, PlanError> {
        let (mut links, mut first) = (Vec::new(), condition);
        while let Expr::And(left, right) | Expr::Or(left, right) = first {
            links.push((first, right));
            first = left;
        }
        let mut settled = match first {
            Expr::Not(negated) => Expr::Not(Box::new(self.settled(negated)?)),
            term => self.settled_term(term)?,
        };
        for (link, right) in links.into_iter().rev() {
            let (left, right) = (Box::new(settled), Box::new(self.settled(right)?));
            settled = match link {
                Expr::And(..) => Expr::And(left, right),
                _ => Expr::Or(left, right),
            };
        }
        Ok(settled)
    }

    fn settled_term<'e>(&mut self, term: &Expr<'e>) -> Result<Expr<'e>, PlanError> {
        let mut settled = term.clone();
        for part in children_mut(&mut settled) {
            if holds_condition(part) {
                *part = self.once(part)?;
            }
        }
        Ok(settled)
    }

    /// `cast`, `value` cast to a BOOLEAN: a truth is one, and a number is true where it is not 0.
    pub(super) fn cast_to_truth(
        &mut self,
        cast: &Expr<'_>,
        value: &Expr<'_>,
    ) -> Result<u32, PlanError> {
        if let Expr::Int(truth) = fold::operand(cast.clone()) {
            let truth = ColumnExpr::Constant(Value::Int(truth));
            return self.add_printed(truth, Some(Print::Boolean));
        }
        let value = self.once(value)?;
        let id = self.resolve(&value)?;
        match (self.print(id), self.ty(id)) {
            (Print::Boolean, _) => Ok(id),
            (Print::Decimal { .. }, _) | (_, Some(Type::Int | Type::Float)) => {
                self.truth(&Expr::compare(CmpOp::NotEq, value, Expr::Int(0)))
            }
            _ => Err(PlanError::Unsupported(
                "a cast to BOOLEAN but of a number or a BOOLEAN",
            )),
        }
    }

    /// `func` as one of the numbers `arg` holds, a truth's 1s and 0s of an aggregate of conditions,
    /// which is refused of anything else.
    pub(super) fn of_numbers(&mut self, func: AggFn, arg: &Expr<'_>) -> Result<AggFn, PlanError> {
        let AggFn::Truths(truths) = func else {
            return Ok(func);
        };
        let id = self.resolve(arg)?;
        match self.print(id) {
            Print::Boolean => Ok(truths.of_numbers()),
            _ => Err(PlanError::Unsupported(
                "a BOOL_OR, BOOL_AND or COUNT_IF of a value that is no condition",
            )),
        }
    }

    /// Each truth among `ids` as a number where one of them is none, as DuckDB casts it there,
    /// and else as the scan computes with it.
    pub(super) fn beside_truths(&mut self, ids: &mut [u32]) -> Result<(), PlanError> {
        let all = ids.iter().all(|&id| self.print(id) == Print::Boolean);
        for id in ids {
            *id = match all {
                true if self.table.get(*id as usize).is_some() => {
                    self.of_truth(*id, [1, 0].map(Value::Int), Some(Print::Boolean))?
                }
                true => *id,
                false => self.truth_number(*id)?,
            };
        }
        Ok(())
    }

    /// Column `id`, a truth as the number 1 or 0.
    pub(super) fn truth_number(&mut self, id: u32) -> Result<u32, PlanError> {
        match self.print(id) {
            Print::Boolean => self.of_truth(id, [1, 0].map(Value::Int), None),
            _ => Ok(id),
        }
    }

    /// The first of `values` where truth `id` is true, the second where it is false, and NULL where
    /// it is.
    pub(super) fn of_truth(
        &mut self,
        id: u32,
        values: [Value; 2],
        print: Option<Print>,
    ) -> Result<u32, PlanError> {
        let of = ColumnExpr::Constant(values[0].clone()).ty();
        let mut branches = Vec::with_capacity(2);
        for (truth, value) in [1, 0].into_iter().zip(values) {
            let when = vec![Predicate::Compare {
                column: id,
                op: CmpOp::Eq,
                value: Literal::Int(truth),
            }];
            let then = self.add_printed(ColumnExpr::Constant(value), print)?;
            branches.push(Branch { when, then });
        }
        let otherwise = None;
        let case = ColumnExpr::Case {
            branches,
            otherwise,
            of,
        };
        self.add(case)
    }
}

/// Whether `expr` is a condition, or computes with one.
fn holds_condition(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Compare { .. }
        | Expr::Distinct { .. }
        | Expr::And(..)
        | Expr::Or(..)
        | Expr::Not(_)
        | Expr::Like { .. }
        | Expr::In { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::Case { .. } => true,
        Expr::Call { function, .. } if function.is_some_and(Function::matches) => true,
        _ => children(expr).into_iter().any(holds_condition),
    }
}

/// Whether `condition` has an IS DISTINCT FROM, false or true where what it compares is NULL.
fn holds_distinct(condition: &Expr<'_>) -> bool {
    matches!(condition, Expr::Distinct { .. })
        || children(condition).into_iter().any(holds_distinct)
}

#[cfg(test)]
mod tests;
