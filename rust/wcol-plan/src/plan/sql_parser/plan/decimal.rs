//! Where a DECIMAL's result jumps at a boundary: ROUND, FLOOR, CEIL, SIGN, `%` and a cast to an
//! integer.
//! DuckDB computes a DECIMAL by its digits, WCOL in a double: the same value where its literals
//! are exact there, such as `x * 0.5`, but `3 * 0.35` lies just short of 1.05, a tie. A jump of
//! such a one is refused, never answered wrong. `CAST(x AS DOUBLE) * 0.35` is a DOUBLE in both.

use super::{cast_to, expr_to_literal, function, number_text, Columns, PlanError};
use crate::plan::sql_parser::{AggFn, BinOp, Expr};
use wcol_exec::program::compute::{CastTo, Type};
use wcol_predicate::Literal;

/// Why a jump of a DECIMAL is refused, and what to write instead.
const NOT_HELD: &str = "ROUND, FLOOR, CEIL, SIGN, % or a cast to an integer of a DECIMAL that no \
    double holds, such as x * 0.35: write CAST(x AS DOUBLE) * 0.35";

/// What DuckDB computes a number as, and how the double or integer WCOL holds stands to it. Of
/// two operands, the greater is their result's.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind {
    Integer,
    /// A DECIMAL, and the same value.
    Decimal,
    /// A DECIMAL, and the double nearest it: a literal such as 0.35.
    Nearest,
    Double,
}

impl Columns<'_, '_> {
    /// The kind of a result of `values` that jumps at a boundary.
    pub(super) fn jumping<'e>(
        &self,
        values: impl IntoIterator<Item = &'e Expr<'e>>,
    ) -> Result<Kind, PlanError> {
        match self.greatest_kind(values) {
            None | Some(Kind::Nearest) => Err(PlanError::Unsupported(NOT_HELD)),
            Some(kind) => Ok(kind),
        }
    }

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
        match self.jumping([value])? {
            // DuckDB fails where an integer's passes its type, which WCOL does not know.
            Kind::Integer | Kind::Decimal if places < 0 => Err(PlanError::Unsupported(
                "ROUND of a number but a DOUBLE to places before its point",
            )),
            _ => Ok((value, places)),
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
            Expr::Call { name, args } => match (&*name.0.to_ascii_lowercase(), &args[..]) {
                ("coalesce" | "greatest" | "least", args) => self.greatest_kind(args),
                ("mod", args) => computed(self.greatest_kind(args)?),
                ("abs" | "floor" | "ceil" | "ceiling" | "nullif", args) => {
                    self.number_kind(args.first()?)
                }
                // Of 0.125, the double nearest 0.13.
                ("round", args) => match self.number_kind(args.first()?)? {
                    Kind::Decimal => Some(Kind::Nearest),
                    kind => Some(kind),
                },
                ("extract", [Expr::Str(field), _]) if field.eq_ignore_ascii_case("epoch") => {
                    Some(Kind::Double)
                }
                (name, args) => match function::expression(name, args) {
                    Some(expr) => self.number_kind(&expr),
                    None => Some(Kind::Integer),
                },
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

    /// Why `SELECT value` of integer `n` and float `x` is refused.
    fn refusal(value: &str) -> Option<PlanError> {
        let column = |name, float: bool| Column {
            name,
            kind: ColumnKind::Number,
            integer: !float,
            float,
            print: Print::Plain,
            side: None,
        };
        let table = [column("n", false), column("x", true)];
        let sql = format!("SELECT {value} AS v FROM t");
        plan_query(&parse_sql_v0(&sql).unwrap(), &table).err()
    }

    /// The [`refusal`] of `round` over the rows and, each column under a SUM, over groups.
    fn refusals(round: &str) -> [Option<PlanError>; 2] {
        let sums = |c: char| match c {
            'n' | 'x' => format!("SUM({c})"),
            c => c.to_string(),
        };
        let grouped: String = round.chars().map(sums).collect();
        [round, &grouped].map(refusal)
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
            ("ROUND(n * 0.35, 1)", NOT_HELD),
            ("ROUND(1.005, 2)", NOT_HELD),
            ("ROUND(n * 0.35 / 7, 1)", NOT_HELD),
            ("ROUND(CAST(n * 0.35 AS DOUBLE), 1)", NOT_HELD),
            ("ROUND(ROUND(n * 0.125, 2), 1)", NOT_HELD),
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
    /// A FLOOR, a `%` and a cast to an integer jump as ROUND does; a cast to DOUBLE does not. Its
    /// product cast is still the DECIMAL's, so the refusal says to cast what is multiplied.
    #[test]
    fn a_decimal_jumps_only_where_a_double_holds_it() {
        for value in [
            "FLOOR(n * 0.25)",
            "FLOOR(n / 0.7)",
            "FLOOR(CAST(n AS DOUBLE) * 0.35)",
            "CAST(n * 0.5 AS INTEGER)",
            "CAST(n * 3.5e-1 AS BIGINT)",
            "CAST(n * 0.35 AS DOUBLE)",
            "CAST(x * 0.35 AS BIGINT)",
            "n % 7",
            "n % 0.5",
            "x % 0.35",
            "CEIL(n * 0.25)",
            "CEIL(ABS(x) * 0.35)",
            "SIGN(n * 0.5 - 1)",
            "SIGN(IFNULL(x, 0.35))",
            "ABS(n * 0.35)",
        ] {
            assert_eq!(refusal(value), None, "{value}");
        }
        for value in [
            "FLOOR(n * 0.35 * 100)",
            "FLOOR(CAST(n * 0.35 AS DOUBLE) * 100)",
            "CAST(n * 0.35 AS INTEGER)",
            "CAST(0.35 AS BIGINT)",
            "n % 0.3",
            "MOD(n * 0.1, 2)",
            "CEIL(n * 0.35 * 100)",
            "SIGN(n * 0.35 - 1.05)",
            "ROUND(ABS(n * 0.35), 1)",
            "FLOOR(IFNULL(n * 0.35, 0) * 100)",
            "CAST(GREATEST(n * 0.35, 1) AS INTEGER)",
        ] {
            let refused = Some(PlanError::Unsupported(NOT_HELD));
            assert_eq!(refusal(value), refused, "{value}");
        }
    }
}
