//! What a `CASE` gives: values of one type, each cast to it as DuckDB casts them.

use super::{collect_filters, Columns, PlanError};
use crate::plan::sql_parser::Expr;
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{Branch, CastTo, ColumnExpr, Type, Value};
use wcol_exec::tasks::finalise::json::Print;

impl Columns<'_, '_> {
    /// `CASE WHEN .. THEN .. ELSE otherwise END` of `branches`: all text; integers; floats, the
    /// integers among them cast to DOUBLE; or columns stored as integers of one logical type,
    /// as dates and times are. NULL is a value of any, and `ELSE NULL` is no `ELSE`.
    pub(super) fn case(
        &mut self,
        branches: &[(Expr<'_>, Expr<'_>)],
        otherwise: Option<&Expr<'_>>,
    ) -> Result<ColumnExpr, PlanError> {
        let mut resolved = Vec::with_capacity(branches.len());
        for (when, then) in branches {
            resolved.push((collect_filters(when, self)?, self.value(then)?));
        }
        let otherwise = match otherwise {
            Some(value) => self.value(value)?,
            None => None,
        };
        let values = resolved.iter().filter_map(|(_, then)| *then);
        let of = self.common_type(&values.chain(otherwise).collect::<Vec<_>>())?;
        let otherwise = (otherwise.map(|value| self.as_type(value, of))).transpose()?;
        let mut branches = Vec::with_capacity(resolved.len());
        for (when, then) in resolved {
            let then = match then {
                Some(value) => self.as_type(value, of)?,
                None => self.add(ColumnExpr::Case {
                    branches: Vec::new(),
                    otherwise: None,
                    of,
                })?,
            };
            branches.push(Branch { when, then });
        }
        Ok(ColumnExpr::Case {
            branches,
            otherwise,
            of,
        })
    }

    /// The column of a value `CASE` gives: `None` for NULL.
    fn value(&mut self, value: &Expr<'_>) -> Result<Option<u32>, PlanError> {
        match value {
            Expr::Null => Ok(None),
            value => self.resolve(value).map(Some),
        }
    }

    /// The type every one of `values` is, or is cast to.
    pub(super) fn common_type(&self, values: &[u32]) -> Result<Type, PlanError> {
        let print = values.first().map(|&value| self.print(value));
        let one_print = values.iter().all(|&value| Some(self.print(value)) == print);
        let all = |of: &[Type]| {
            (values.iter()).all(|&value| self.ty(value).is_some_and(|ty| of.contains(&ty)))
        };
        let stored = |&value: &u32| self.kind(value) == Some(ColumnKind::Number);
        match print {
            Some(Print::Plain) if all(&[Type::Int]) => Ok(Type::Int),
            Some(Print::Plain) if all(&[Type::Text]) => Ok(Type::Text),
            Some(Print::Plain) if all(&[Type::Int, Type::Float]) => Ok(Type::Float),
            Some(Print::Plain) | None => Err(PlanError::Unsupported("CASE of values of two types")),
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
        let constant = (self.computed.iter())
            .find(|column| column.id == value)
            .and_then(|column| match column.expr {
                ColumnExpr::Constant(Value::Int(int)) => Some(int),
                _ => None,
            });
        self.add(match constant {
            Some(int) => ColumnExpr::Constant(Value::Float((int as f64).to_bits())),
            None => ColumnExpr::Cast {
                column: value,
                to: CastTo::Float,
            },
        })
    }
}
