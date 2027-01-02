//! Where a DECIMAL's result jumps at a boundary: ROUND, FLOOR, CEIL, SIGN, `%` and a cast to an
//! integer.
//! DuckDB computes a DECIMAL by its digits, WCOL in a double: the same value where its literals
//! are exact there, such as `x * 0.5`, but `3 * 0.35` lies just short of 1.05, a tie. A jump of
//! such a one is refused, never answered wrong. `CAST(x AS DOUBLE) * 0.35` is a DOUBLE in both.

use super::columns::column_id;
use super::exact::number_text;
use super::function::expression;
use super::literal::expr_to_literal;
use super::{scaled, Columns, PlanError, Print};
use crate::plan::sql_parser::{AggFn, BinOp, CastKind, Expr, Function, Number};
use wcol_predicate::Literal;

/// Why a jump of a DECIMAL is refused, and what to write instead.
const NOT_HELD: &str = "ROUND, FLOOR, CEIL, SIGN, % or a cast to an integer of a DECIMAL that no \
    double holds, such as x * 0.35: write CAST(x AS DOUBLE) * 0.35";

/// What DuckDB computes a number as, and how the double or integer WCOL holds stands to it. Of
/// two operands, the greater is their result's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NumberKind {
    Integer,
    /// A DECIMAL, held as an integer of its digits ([`super::scaled`]).
    Scaled,
    /// A DECIMAL, held in a double of the same value.
    Decimal,
    /// A DECIMAL, and the double nearest it: a literal such as 0.35.
    Nearest,
    /// A FLOAT, or what doubles compute from one, which DuckDB rounds to 32 bits.
    Single,
    Double,
    /// A DECIMAL computed from a [`NumberKind::Nearest`], and a double that may be neither its
    /// value nor the nearest to it.
    Near,
}
use super::Numbers;
use NumberKind::{Decimal, Double, Integer, Near, Nearest, Scaled, Single};

impl NumberKind {
    /// The kind of a result computed from this one, otherwise of its kind.
    fn computed(self) -> Self {
        match self {
            Nearest => Near,
            kind => kind,
        }
    }

    /// Whether a zero of this kind has a sign.
    pub(super) fn has_signed_zero(self) -> bool {
        matches!(self, Single | Double)
    }

    /// The kind of a number between two of this one.
    fn between(self) -> Self {
        match self {
            Scaled | Single => self,
            _ => Double,
        }
    }

    /// The kind of this one cast to `kind`: DuckDB casts a DECIMAL to the double nearest it.
    fn cast(self, kind: Self) -> Self {
        match self {
            Near => Near,
            _ => kind,
        }
    }
}

impl Columns<'_, '_> {
    /// The kind of a result of `values` that jumps at a boundary.
    pub(super) fn jumping<'e>(
        &self,
        values: impl IntoIterator<Item = &'e Expr<'e>>,
    ) -> Result<NumberKind, PlanError> {
        match self.greatest_kind(values) {
            Nearest | Near => Err(PlanError::Unsupported(NOT_HELD)),
            kind => Ok(kind),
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
            Integer | Scaled | Decimal if places < 0 => Err(PlanError::Unsupported(
                "ROUND of a number but a DOUBLE to places before its point",
            )),
            _ => Ok((value, places)),
        }
    }

    /// The kind of a value that is one of `values`.
    fn greatest_kind<'e>(&self, values: impl IntoIterator<Item = &'e Expr<'e>>) -> NumberKind {
        let kinds = values.into_iter().map(|value| {
            let digits = scaled::literal(value).is_some();
            (digits, self.number_kind(value))
        });
        let kinds: Vec<_> = kinds.collect();
        let scaled = kinds.iter().any(|(_, kind)| *kind == Scaled);
        // A literal beside a DECIMAL held by its digits is held so too.
        let kinds = kinds.into_iter().filter(|(digits, _)| !(scaled && *digits));
        match kinds.map(|(_, kind)| kind).max().unwrap_or(Integer) {
            // Beside one in a double, it is the double nearest it.
            Decimal if scaled => Nearest,
            kind => kind,
        }
    }

    /// What `expr` is as a number: of one that is none, [`Integer`].
    pub(super) fn number_kind(&self, expr: &Expr<'_>) -> NumberKind {
        match expr {
            Expr::Number(number) => match number {
                number if number.is_double() => Double,
                Number::Written(text) if held(text) => Decimal,
                Number::Scaled { .. } if number.scaled().is_some() => Scaled,
                Number::Written(_) | Number::Scaled { .. } => Nearest,
                Number::Double(_, kind) => *kind,
            },
            // A literal negated.
            Expr::Binary {
                op: BinOp::Sub | BinOp::Neg,
                left,
                right,
            } if **left == Expr::Int(0) => self.number_kind(right),
            Expr::Binary { op, left, right } => {
                let kind = self.greatest_kind([&**left, &**right]);
                match op {
                    BinOp::Div if kind != Single => kind.cast(Double),
                    _ => kind.computed(),
                }
            }
            Expr::Agg { func, arg, .. } => match func {
                AggFn::Count | AggFn::ApproxDistinct | AggFn::Truths(_) => Integer,
                AggFn::Avg => self.number_kind(arg).computed().cast(Double),
                AggFn::Sum if self.number_kind(arg) == Single => Double,
                AggFn::Spread(_) => Double,
                AggFn::Sum | AggFn::Min | AggFn::Max | AggFn::AnyValue => {
                    self.number_kind(arg).computed()
                }
                AggFn::Quantile(_) => self.number_kind(arg).between(),
            },
            Expr::Window(window) => self.number_kind(&window.function),
            Expr::Cast { to, .. } if matches!(to.kind, CastKind::Decimal { .. }) => Scaled,
            Expr::Cast { expr, to } => self.number_kind(expr).cast(match to.kind {
                CastKind::Double => Double,
                _ => Integer,
            }),
            Expr::Case {
                branches,
                otherwise,
            } => {
                let values = branches.iter().map(|(_, value)| value);
                self.greatest_kind(values.chain(otherwise.as_deref()))
            }
            Expr::Call { function, args, .. } => self.call_kind(*function, args),
            Expr::Resolved { kind, .. } => *kind,
            Expr::Found { column, .. } => column.number.unwrap_or(Integer),
            Expr::ColumnOr { column, otherwise } => self.greatest_kind([&**column, &**otherwise]),
            Expr::Ident(_) | Expr::Qualified { .. } => {
                column_id(expr, self.table).map_or(Integer, |id| self.held_as(id))
            }
            _ => Integer,
        }
    }

    /// What the numbers `function` of `args` gives are. Of one WCOL has not, any will do:
    /// planning refuses it.
    fn call_kind(&self, function: Option<Function>, args: &[Expr<'_>]) -> NumberKind {
        use Function::*;
        if let Some(expr) = expression(function, args) {
            return self.number_kind(&expr);
        }
        let first = || {
            args.first()
                .map_or(Integer, |value| self.number_kind(value))
        };
        match function {
            Some(Coalesce | Greatest | Least) => self.greatest_kind(args),
            Some(Mod) => self.greatest_kind(args).computed(),
            Some(Abs | Floor | Ceil | NullIf | TryCast) => first(),
            Some(Between) => first().between(),
            // Of 0.125, the double nearest 0.13.
            Some(Round) => match first() {
                Decimal => Nearest,
                Single => Double,
                kind => kind,
            },
            Some(Sqrt | Ln | Log | Log10 | Exp | Power | Epoch) => Double,
            // Whole numbers, dates, times, texts and matches; and High, a count of 2^32s.
            Some(
                ByteLength | Concat | ConcatWs | Contains | DateDiff | DateSub | DateTrunc
                | EndsWith | Extract | Field(_) | Glob | Grouping | High | ILike | Left | Length
                | LikeEscape | Lower | Ltrim | Md5 | RegexpExtract | RegexpFullMatch
                | RegexpMatches | RegexpReplace | Replace | Right | Rtrim | Sign | SplitPart
                | StartsWith | Strftime | Strpos | Substring | ToDateTime | Trim | Upper,
            ) => Integer,
            Some(DenseRank | Ntile | Rank | RowNumber) => Integer,
            Some(CumeDist | PercentRank) => Double,
            // LAG's and LEAD's count of rows is an integer, which any value's kind is at least.
            Some(FirstPresent | FirstValue | Lag | LastPresent | LastValue | Lead) => {
                self.greatest_kind(args)
            }
            None => Integer,
        }
    }

    /// What the numbers of table column `id` are.
    pub(super) fn held_as(&self, id: u32) -> NumberKind {
        match self.table.get(id as usize) {
            Some(column) if matches!(column.print, Print::Decimal { .. }) => Scaled,
            column => match column.and_then(|column| column.numbers) {
                Some(Numbers::Float(kind)) => kind,
                Some(Numbers::Int32 | Numbers::Int64) | None => Integer,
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
    use crate::plan::sql_parser::{parse_query, plan_query, Column};
    use wcol_data::catalog::ColumnKind;
    use wcol_exec::program::result_columns::Print;

    /// Why `SELECT value` is refused, of integer `n`, a DOUBLE `x`, and two DECIMALs in a
    /// step's doubles: `half`, which they hold, and `near`, which they do not.
    fn refusal(value: &str) -> Option<PlanError> {
        let column = |name, float: Option<NumberKind>| Column {
            name,
            kind: ColumnKind::Number,
            numbers: Some(float.map_or(Numbers::Int64, Numbers::Float)),
            print: Print::Plain,
            side: None,
            read: true,
        };
        let step = |name, kind| column(name, Some(kind));
        let table = [
            column("n", None),
            step("x", Double),
            step("half", Decimal),
            step("near", Near),
        ];
        let sql = format!("SELECT {value} AS v FROM t");
        plan_query(&parse_query(&sql).unwrap(), &table).err()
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
            assert_eq!(refusals(round), [None, None], "{round}");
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
            assert_eq!(refusals(round), [refused.clone(), refused], "{round}");
        }
    }
    /// A step's column is what its query computed it as.
    #[test]
    fn a_steps_decimal_jumps_only_where_a_double_holds_it() {
        for value in [
            "FLOOR(half * 100)",
            "CAST(half AS INTEGER)",
            "ROUND(AVG(half), 1)",
            "near * 100",
        ] {
            assert_eq!(refusal(value), None, "{value}");
        }
        for value in [
            "FLOOR(near)",
            "ROUND(near * 100, 1)",
            "ROUND(SUM(near), 1)",
            "ROUND(AVG(near), 1)",
            "CAST(COALESCE(near, 0) AS INTEGER)",
            "FLOOR(near / 7)",
            "FLOOR(half * 0.35)",
            "near % 1",
            "CEIL(near)",
            "SIGN(near - 1)",
            "ROUND(ABS(near), 1)",
            "CAST(GREATEST(near, 1) AS INTEGER)",
        ] {
            let refused = Some(PlanError::Unsupported(NOT_HELD));
            assert_eq!(refusal(value), refused, "{value}");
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
            "FLOOR(IFNULL(x, 0.35) * 0.35)",
            "CEIL(n * 0.25)",
            "CEIL(ABS(x) * 0.35)",
            "SIGN(n * 0.5 - 1)",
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
        ] {
            let refused = Some(PlanError::Unsupported(NOT_HELD));
            assert_eq!(refusal(value), refused, "{value}");
        }
    }
}
