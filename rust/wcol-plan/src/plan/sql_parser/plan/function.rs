//! DuckDB's functions that are other expressions the scan computes, by name.

use super::{coalesce, day, escaped, expr_to_literal, is_null, Columns, PlanError};
use crate::plan::sql_parser::{BinOp, Expr, Ident};
use wcol_exec::kernels::compute::Replace;
use wcol_exec::program::compute::{ArithOp, Branch, ColumnExpr, TextMap, Type, Value};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// DuckDB's function `name`, in lower case, of `args` as the expression it is, where it is one
/// whatever its arguments' types.
pub(super) fn expression<'a>(name: &str, args: &[Expr<'a>]) -> Option<Expr<'a>> {
    Some(match (name, args) {
        ("date_part" | "datepart", [field, value]) => {
            call("extract", [field.clone(), value.clone()])
        }
        ("datetrunc", [field, value]) => call("date_trunc", [field.clone(), value.clone()]),
        // `YEAR(x)` is EXTRACT(YEAR FROM x), and so for each field.
        (field, [value]) if field == "epoch" || day::field(field).is_some() => {
            extract(field, value)
        }

        ("concat", [_, ..]) => joined("", args),
        // Each text after its separator, but for the first separator.
        ("concat_ws", [Expr::Str(separator), args @ ..]) if !args.is_empty() => {
            let start = separator.chars().count() as i64 + 1;
            call("substring", [joined(separator, args), Expr::Int(start)])
        }
        ("left", [text, length @ Expr::Int(0..)]) => {
            call("substring", [text.clone(), Expr::Int(1), length.clone()])
        }
        ("strpos" | "instr", [text, Expr::Str(found)]) => position(text, found),
        _ => return None,
    })
}

impl Columns<'_, '_> {
    /// The column computing DuckDB's function `name`, in lower case, of `args`.
    pub(super) fn function(&mut self, name: &str, args: &[Expr<'_>]) -> Result<u32, PlanError> {
        if let Some(expr) = expression(name, args) {
            return self.resolve(&expr);
        }
        match (name, args) {
            ("date_diff" | "datediff", [Expr::Str(field), from, to]) => {
                self.boundaries(field, from, to)
            }
            ("right", [text, Expr::Int(length @ 1..)]) => self.last(text, *length),
            // A start below 0 counts from the end.
            ("substring" | "substr", [text, start]) => match expr_to_literal(start) {
                Some(Literal::Int(start @ ..0)) => self.last(text, start.saturating_neg()),
                _ => Err(PlanError::Unsupported("SUBSTRING from other than a number")),
            },
            ("ltrim", [text]) => self.mapped(text, TextMap::TrimStart),
            ("rtrim", [text]) => self.mapped(text, TextMap::TrimEnd),
            _ => Err(PlanError::Unsupported("a function WCOL does not compute")),
        }
    }

    fn mapped(&mut self, text: &Expr<'_>, map: TextMap) -> Result<u32, PlanError> {
        let mapped = self.map_text(text, map)?;
        self.add(mapped)
    }

    /// `text`'s last `length` code points, or all of it.
    fn last(&mut self, text: &Expr<'_>, length: i64) -> Result<u32, PlanError> {
        let (pattern, group) = (format!("(?s)^.*(.{{{length}}})$"), r"\1");
        Replace::new(&pattern, group)
            .map_err(|_| PlanError::Unsupported("the last of so many characters"))?;
        self.resolve(&replaced(text, &pattern, group))
    }

    /// How many starts of a `field` lie after `from` up to `to`, as DuckDB's `DATE_DIFF` counts.
    fn boundaries(
        &mut self,
        field: &str,
        from: &Expr<'_>,
        to: &Expr<'_>,
    ) -> Result<u32, PlanError> {
        let per_year = match field.to_ascii_lowercase().as_str() {
            "year" => 1,
            "quarter" => 4,
            "month" => 12,
            "day" => {
                let mut day = |time: &Expr<'_>| {
                    let expr = Box::new(time.clone());
                    let to = Ident("date");
                    self.resolve(&Expr::Cast { expr, to })
                };
                let (right, left) = (day(from)?, day(to)?);
                return self.add(ColumnExpr::Arith {
                    op: ArithOp::Sub,
                    left,
                    right,
                    of: Type::Int,
                });
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "DATE_DIFF but of years, quarters, months or days",
                ))
            }
        };
        let to = counted(field, per_year, to);
        let from = counted(field, per_year, from);
        self.resolve(&binary(BinOp::Sub, to, from))
    }
}

fn call<'a, const N: usize>(name: &'a str, args: [Expr<'a>; N]) -> Expr<'a> {
    Expr::Call {
        name: Ident(name),
        args: args.into(),
    }
}

fn binary<'a>(op: BinOp, left: Expr<'a>, right: Expr<'a>) -> Expr<'a> {
    let (left, right) = (Box::new(left), Box::new(right));
    Expr::Binary { op, left, right }
}

fn text<'a>(text: &str) -> Expr<'a> {
    Expr::Str(text.to_string().into())
}

fn extract<'a>(field: &str, time: &Expr<'a>) -> Expr<'a> {
    call("extract", [text(field), time.clone()])
}

/// The number of `time`'s `field`, of which a year has `per_year`, counted from the year 0.
fn counted<'a>(field: &str, per_year: i64, time: &Expr<'a>) -> Expr<'a> {
    let year = extract("year", time);
    match per_year {
        1 => year,
        _ => binary(
            BinOp::Add,
            binary(BinOp::Mul, year, Expr::Int(per_year)),
            extract(field, time),
        ),
    }
}

fn replaced<'a>(value: &Expr<'a>, pattern: &str, by: &str) -> Expr<'a> {
    call("regexp_replace", [value.clone(), text(pattern), text(by)])
}

/// `before` and then the text of each of `args`, but for one that is NULL, joined.
fn joined<'a>(before: &str, args: &[Expr<'a>]) -> Expr<'a> {
    let part = |arg: &Expr<'a>| {
        let cast = Expr::Cast {
            expr: Box::new(arg.clone()),
            to: Ident("varchar"),
        };
        let part = binary(BinOp::Concat, text(before), cast);
        match arg {
            Expr::Null => text(""),
            Expr::Str(_) | Expr::Int(_) => part,
            _ => Expr::Case {
                branches: vec![(is_null(arg, true), part)],
                otherwise: Some(Box::new(text(""))),
            },
        }
    };
    let join = |left, right| binary(BinOp::Concat, left, right);
    args.iter().map(part).fold(text(""), join)
}

/// Where `found` first starts in `value`, in code points from 1, or 0: one more than the length
/// of what is before it.
fn position<'a>(value: &Expr<'a>, found: &str) -> Expr<'a> {
    let before = replaced(value, &format!("(?s){}.*$", escaped(found)), "");
    let at = binary(BinOp::Add, call("length", [before]), Expr::Int(1));
    let contains = call("contains", [value.clone(), text(found)]);
    Expr::Case {
        branches: vec![(contains, at), (is_null(value, true), Expr::Int(0))],
        otherwise: None,
    }
}

#[cfg(test)]
mod tests;
