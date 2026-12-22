//! What of DuckDB's ROUND a query plans. DuckDB rounds the value a DOUBLE holds, as
//! [`types::round`](wcol_exec::program::types::round) does, and a DECIMAL by its digits. WCOL
//! computes a DECIMAL in a double: the same value where its literals are exact there, such as
//! `x * 0.5`, but `3 * 0.35` lies just short of 1.05, a tie, so ROUND of such a one is refused.

use super::{cast_to, expr_to_literal, number_text, Columns, PlanError};
use crate::plan::sql_parser::{AggFn, BinOp, Expr};
use wcol_exec::program::compute::{CastTo, Type};
use wcol_predicate::Literal;

/// What DuckDB computes a number as, and how the double or integer WCOL holds stands to it. Of
/// two operands, the greater is their result's.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Integer,
    /// A DECIMAL, and the same value.
    Decimal,
    /// A DECIMAL, and the double nearest it: a literal such as 0.35.
    Nearest,
    Double,
}

impl Columns<'_, '_> {
    /// The number that ROUND of `args` rounds, and to how many places after its point, or
    /// before it where negative.
    pub(super) fn rounded<'e, 'a>(
        &self,
        args: &'e [Expr<'a>],
    ) -> Result<(&'e Expr<'a>, i32), PlanError> {
        let (value, places) = match args {
            [value] => (value, Some(0)),
            [value, places] => match expr_to_literal(places) {
                Some(Literal::Int(places)) => (value, i32::try_from(places).ok()),
                _ => (value, None),
            },
            _ => {
                return Err(PlanError::Invalid(
                    "ROUND of other than a number and places",
                ))
            }
        };
        let places = places.ok_or(PlanError::Unsupported("ROUND to places but a whole number"))?;
        match self.number_kind(value) {
            None | Some(Kind::Nearest) => Err(PlanError::Unsupported(
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            )),
            // DuckDB fails where an integer's passes its type, which WCOL does not know.
            Some(Kind::Integer | Kind::Decimal) if places < 0 => Err(PlanError::Unsupported(
                "ROUND of a number but a DOUBLE to places before its point",
            )),
            Some(_) => Ok((value, places)),
        }
    }

    /// The kind of a value that is one of `values`.
    fn greatest_kind<'e>(&self, values: impl IntoIterator<Item = &'e Expr<'e>>) -> Option<Kind> {
        (values.into_iter()).try_fold(Kind::Integer, |greatest, value| {
            Some(greatest.max(self.number_kind(value)?))
        })
    }

    /// What `expr` is as a number; `None` where it reads a DECIMAL computed from a
    /// [`Kind::Nearest`], which may be neither its value nor the double nearest it.
    fn number_kind(&self, expr: &Expr<'_>) -> Option<Kind> {
        let computed = |kind| (kind != Kind::Nearest).then_some(kind);
        match expr {
            // DuckDB reads a number with an exponent as a DOUBLE.
            Expr::Number(text) if text.contains(['e', 'E']) => Some(Kind::Double),
            Expr::Number(text) if held(text) => Some(Kind::Decimal),
            Expr::Number(_) => Some(Kind::Nearest),
            // A literal negated.
            Expr::Binary {
                op: BinOp::Sub,
                left,
                right,
            } if **left == Expr::Int(0) => self.number_kind(right),
            Expr::Binary { op, left, right } => {
                let kind = self.greatest_kind([&**left, &**right])?;
                match op {
                    BinOp::Div => Some(Kind::Double),
                    _ => computed(kind),
                }
            }
            Expr::Agg { func, arg, .. } => match func {
                AggFn::Count | AggFn::ApproxDistinct => Some(Kind::Integer),
                AggFn::Avg => computed(self.number_kind(arg)?).map(|_| Kind::Double),
                AggFn::Sum | AggFn::Min | AggFn::Max => computed(self.number_kind(arg)?),
            },
            Expr::Cast { expr, to } => {
                self.number_kind(expr)?;
                Some(match cast_to(*to) {
                    Some(CastTo::Float) => Kind::Double,
                    _ => Kind::Integer,
                })
            }
            Expr::Case {
                branches,
                otherwise,
            } => {
                let values = branches.iter().map(|(_, value)| value);
                self.greatest_kind(values.chain(otherwise.as_deref()))
            }
            Expr::Call { name, args } => match &*name.0.to_ascii_lowercase() {
                "coalesce" => self.greatest_kind(args),
                "mod" => computed(self.greatest_kind(args)?),
                "floor" | "nullif" => self.number_kind(args.first()?),
                // Of 0.125, the double nearest 0.13.
                "round" => match self.number_kind(args.first()?)? {
                    Kind::Decimal => Some(Kind::Nearest),
                    kind => Some(kind),
                },
                _ => Some(Kind::Integer),
            },
            _ => match self.find(expr).and_then(|id| self.ty(id)) {
                Some(Type::Float) => Some(Kind::Double),
                _ => Some(Kind::Integer),
            },
        }
    }
}

/// Whether a double holds the number `text` exactly: a whole number of halves, quarters or
/// smaller such parts, of no more bits than its 53.
fn held(text: &str) -> bool {
    number_text(text).is_some_and(|number| {
        let fives = u32::try_from(number.frac).map_or(Some(1), |frac| 5i128.checked_pow(frac));
        number.digits < 1 << 53 && fives.is_some_and(|fives| number.digits % fives == 0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::{parse_sql_v0, plan_query, Column};
    use wcol_data::catalog::ColumnKind;
    use wcol_exec::tasks::finalise::json::Print;

    /// Why `ROUND(...)` of integer `n` and float `x` is refused, over the rows and, each column
    /// under a SUM, over groups.
    fn refusals(round: &str) -> [Option<PlanError>; 2] {
        let column = |name, float: bool| Column {
            name,
            kind: ColumnKind::Number,
            integer: !float,
            float,
            print: Print::Plain,
            side: None,
        };
        let table = [column("n", false), column("x", true)];
        let sums = |c: char| match c {
            'n' | 'x' => format!("SUM({c})"),
            c => c.to_string(),
        };
        let grouped: String = round.chars().map(sums).collect();
        [round, &grouped].map(|round| {
            let sql = format!("SELECT {round} AS v FROM t");
            plan_query(&parse_sql_v0(&sql).unwrap(), &table).err()
        })
    }

    #[test]
    fn a_decimal_is_rounded_only_where_a_double_holds_it() {
        for round in [
            "ROUND(x)",
            "ROUND(x, -2)",
            "ROUND(n, 2)",
            "ROUND(n * 0.5, 1)",
            "ROUND(100.0 * n / 7, 2)",
            "ROUND(n / 0.7, 2)",
            "ROUND(x * 0.35, 1)",
            "ROUND(n * 3.5e-1, 1)",
            "ROUND(n / 7, -1)",
            "ROUND(CAST(n AS DOUBLE) * 0.35, 1)",
            "ROUND(ROUND(x, 3), 2)",
        ] {
            assert_eq!(refusals(round), [None; 2], "{round}");
        }
        for (round, why) in [
            (
                "ROUND(n * 0.35, 1)",
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            ),
            (
                "ROUND(1.005, 2)",
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            ),
            (
                "ROUND(n * 0.35 / 7, 1)",
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            ),
            (
                "ROUND(CAST(n * 0.35 AS DOUBLE), 1)",
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            ),
            (
                "ROUND(ROUND(n * 0.125, 2), 1)",
                "ROUND of a DECIMAL that no double holds, such as x * 0.35",
            ),
            (
                "ROUND(n, -1)",
                "ROUND of a number but a DOUBLE to places before its point",
            ),
            (
                "ROUND(n * 0.5, -1)",
                "ROUND of a number but a DOUBLE to places before its point",
            ),
            ("ROUND(x, 0.5)", "ROUND to places but a whole number"),
            ("ROUND(x, n)", "ROUND to places but a whole number"),
        ] {
            let refused = Some(PlanError::Unsupported(why));
            assert_eq!(refusals(round), [refused; 2], "{round}");
        }
    }
}
