//! What a `CASE` gives: values of one type, each cast to it as DuckDB casts them.

use super::filter::collect_filters;
use super::guard::Rows;
use super::literal::expr_to_literal;
use super::{Columns, PlanError};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{Branch, CastTo, ColumnExpr, Type, Value};
use wcol_exec::program::result_columns::Print;
use wcol_predicate::CmpOp;

impl Columns<'_, '_> {
    /// `CASE WHEN .. THEN .. ELSE otherwise END` of `branches`: all text; integers; DECIMALs and
    /// integers, in one unit; floats, the other numbers among them cast to DOUBLE; or columns stored as integers of one logical type,
    /// as dates and times are. NULL not cast is a value of any, and `ELSE NULL` is no `ELSE`.
    pub(super) fn case(
        &mut self,
        branches: &[(Expr<'_>, Expr<'_>)],
        otherwise: Option<&Expr<'_>>,
    ) -> Result<ColumnExpr, PlanError> {
        // Each condition is read of the rows no branch before it took.
        let whens = self.within(Rows::default(), |cols| {
            let mut whens = Vec::with_capacity(branches.len());
            for (when, _) in branches {
                let when = collect_filters(when, cols)?;
                cols.take(&when);
                whens.push(when);
            }
            Ok::<_, PlanError>(whens)
        })?;
        let given = |value: &&Expr<'_>| !matches!(value, Expr::Null);
        let thens = branches.iter().map(|(_, then)| then);
        let (places, values): (Vec<_>, Vec<_>) = (thens.chain(otherwise).enumerate())
            .filter(|(_, value)| given(value))
            .unzip();
        if values.is_empty() {
            return Ok(ColumnExpr::null(Type::Int));
        }
        // And each value of those its branch takes. A literal, which casts nothing, may be resolved
        // out of turn.
        let mut before = 0;
        let (values, of) = self.within(Rows::default(), |cols| {
            cols.alike(&values, &mut |cols, nth, value| {
                for when in whens.iter().take(places[nth]).skip(before) {
                    cols.take(when);
                    before += 1;
                }
                let own = whens.get(places[nth]).cloned().unwrap_or_default();
                cols.within(Rows::kept(own), |cols| cols.resolve(value))
            })
        })?;
        let mut values = values.into_iter();
        let mut resolved = Vec::with_capacity(branches.len());
        for (when, (_, then)) in whens.into_iter().zip(branches) {
            let then = match given(&then).then(|| values.next()).flatten() {
                Some(value) => value,
                None => self.add(ColumnExpr::null(of))?,
            };
            resolved.push(Branch { when, then });
        }
        Ok(ColumnExpr::Case {
            branches: resolved,
            otherwise: values.next(),
            of,
        })
    }

    /// The type every one of `values` is, or is cast to: of none but NULLs, any.
    pub(super) fn common_type(&self, values: &[u32]) -> Result<Type, PlanError> {
        let print = values.first().map(|&value| self.print(value));
        let one_print = values.iter().all(|&value| Some(self.print(value)) == print);
        let all = |of: &[Type]| {
            (values.iter()).all(|&value| self.ty(value).is_some_and(|ty| of.contains(&ty)))
        };
        let stored = |&value: &u32| self.kind(value) == Some(ColumnKind::Number);
        let truth = |&value: &u32| self.print(value) == Print::Plain && self.ty(value).is_none();
        match print {
            None => Ok(Type::Int),
            Some(Print::Plain) if all(&[Type::Int]) => Ok(Type::Int),
            Some(Print::Plain) if all(&[Type::Text]) => Ok(Type::Text),
            Some(Print::Plain) if all(&[Type::Int, Type::Float]) => Ok(Type::Float),
            Some(Print::Plain) if values.iter().any(truth) => Err(PlanError::Unsupported(
                "a CASE, FILTER, MEDIAN, quantile, ROLLUP or CUBE of a BOOLEAN",
            )),
            Some(Print::Plain) => Err(PlanError::Unsupported("CASE of values of two types")),
            Some(_) if one_print && values.iter().all(stored) => Ok(Type::Int),
            Some(_) => Err(PlanError::Unsupported(
                "CASE of a DATE, TIME, TIMESTAMP, DECIMAL or UUID beside another type",
            )),
        }
    }

    /// Column `value` as a column of type `of`, an integer cast where that is a float.
    pub(super) fn as_type(&mut self, value: u32, of: Type) -> Result<u32, PlanError> {
        if of != Type::Float || self.ty(value) == Some(Type::Float) {
            return Ok(value);
        }
        self.add(match self.constant(value) {
            Some(int) => ColumnExpr::Constant(Value::Float((int as f64).to_bits())),
            None => ColumnExpr::Cast {
                column: value,
                to: CastTo::Float,
            },
        })
    }
}

/// `NULLIF(value, other)` as the `CASE` the scan computes: `value` where it differs from
/// `other`, or `other` is NULL, which a literal is not; else NULL.
pub(super) fn null_if<'a>(value: &Expr<'a>, other: &Expr<'a>) -> Expr<'a> {
    let boxed = |expr: &Expr<'a>| Box::new(expr.clone());
    let (left, right) = (boxed(value), boxed(other));
    let differs = Expr::Compare {
        op: CmpOp::NotEq,
        left,
        right,
    };
    let when = match expr_to_literal(other) {
        Some(_) => differs,
        None => Expr::Or(Box::new(differs), Box::new(Expr::is_null(other.clone()))),
    };
    Expr::Case {
        branches: vec![(when, value.clone())],
        otherwise: None,
    }
}

/// `COALESCE(values, last)` as the `CASE` the scan computes: the first of `values` not NULL,
/// else `last`.
pub(super) fn coalesce<'a>(values: &[Expr<'a>], last: &Expr<'a>) -> Expr<'a> {
    let branches = values
        .iter()
        .map(|value| (Expr::not_null(value.clone()), value.clone()));
    let otherwise = Some(Box::new(last.clone()));
    Expr::Case {
        branches: branches.collect(),
        otherwise,
    }
}
