//! DuckDB's functions by name: each one the scan computes, or other expressions it does.

use super::case::{coalesce, null_if};
use super::columns::{cast_to, Failing};
use super::day::FIELD;
use super::filter::collect_filters;
use super::guard::Rows;
use super::literal::expr_to_literal;
use super::pattern::{escaped, regex_options, whole_text};
use super::{scaled, Columns, PlanError, Print};
use crate::plan::sql_parser::{BinOp, CastKind, Expr, Function, Ident};
use wcol_data::catalog::ColumnKind;
use wcol_exec::kernels::compute::Replace;
use wcol_exec::program::compute::{
    ArithOp, Branch, ColumnExpr, DateField, Ends, Matches, MathFn, TextMap, Ticks, Type, Value,
};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// What DuckDB's TRIM strips of a text unless told: Unicode's space separators.
const SPACES: &str = " \u{A0}\u{1680}\u{2000}\u{2001}\u{2002}\u{2003}\u{2004}\u{2005}\u{2006}\
                      \u{2007}\u{2008}\u{2009}\u{200A}\u{202F}\u{205F}\u{3000}";

const NOT_COMPUTED: PlanError = PlanError::Unsupported("a function WCOL does not compute");

/// `function` of `args` as the expression it is, where it is one whatever its arguments' types.
pub(in crate::plan::sql_parser) fn expression<'a>(
    function: Option<Function>,
    args: &[Expr<'a>],
) -> Option<Expr<'a>> {
    use Function::*;
    Some(match (function?, args) {
        (TryCast, [null]) if null.is_null_literal() => null.clone(),
        // A cast that never fails, whatever it is of, is its own TRY_CAST.
        (TryCast, [cast @ Expr::Cast { to, .. }])
            if cast_to(to.kind).is_none() && !matches!(to.kind, CastKind::Decimal { .. }) =>
        {
            cast.clone()
        }
        (Extract, [Expr::Str(field), time]) => Expr::Call {
            name: Ident("extract"),
            function: Some(Function::extracting(field)?),
            args: vec![time.clone()],
        },
        (Concat, [_, ..]) => joined("", args),
        // Each text after its separator, but for the first separator.
        (ConcatWs, [Expr::Str(separator), args @ ..]) if !args.is_empty() => {
            let start = separator.chars().count() as i64 + 1;
            Expr::substring([joined(separator, args), Expr::Int(start)])
        }
        (Left, [text, length @ Expr::Int(0..)]) => {
            Expr::substring([text.clone(), Expr::Int(1), length.clone()])
        }
        (Strpos, [text, Expr::Str(found)]) => position(text, found),
        (Log, [value]) => Expr::log10(value.clone()),
        (Log, [base, value]) => {
            let log = |of: &Expr<'a>| Expr::log10(of.clone());
            Expr::binary(BinOp::Div, log(value), log(base))
        }
        _ => return None,
    })
}

impl Columns<'_, '_> {
    /// The column computing `function` of `args`.
    pub(super) fn call(
        &mut self,
        function: Option<Function>,
        args: &[Expr<'_>],
    ) -> Result<u32, PlanError> {
        use Function::*;
        let Some(function) = function else {
            return Err(NOT_COMPUTED);
        };
        let computed = match (function, args) {
            // Integer seconds since the epoch, UTC, as the table stores them.
            (ToDateTime, [seconds]) => return self.resolve_kind(seconds, ColumnKind::Number),
            (Epoch, [time]) => self.epoch(time)?,
            (Field(field), [time]) => self.date_part(field, time)?,
            (DateTrunc, [Expr::Str(field), time]) => return self.date_trunc(field, time),
            (Strftime, [time, format]) => self.strftime(time, format)?,
            (Length, [text]) => ColumnExpr::CharLength {
                text: self.resolve_kind(text, ColumnKind::Text)?,
            },
            (ByteLength, [text]) => ColumnExpr::ByteLength {
                text: self.resolve_kind(text, ColumnKind::Text)?,
            },
            (TryCast, [cast @ Expr::Cast { expr, to }]) => {
                return self.cast(cast, expr, to.kind, Failing::Null)
            }
            (Floor, [value]) => {
                self.jumping([value])?;
                ColumnExpr::Math {
                    column: self.number(value)?,
                    f: MathFn::Floor,
                }
            }
            (Sqrt, [value]) => self.math(value, MathFn::Sqrt)?,
            (Ln, [value]) => self.math(value, MathFn::Ln)?,
            (Log10, [value]) => self.math(value, MathFn::Log10)?,
            (Exp, [value]) => self.math(value, MathFn::Exp)?,
            (Power, [base, exponent]) => ColumnExpr::Arith {
                op: ArithOp::Pow,
                left: self.double(base)?,
                right: self.double(exponent)?,
                of: Type::Float,
            },
            (Round, args) => return self.round(args),
            (NullIf, [value, other]) => {
                let value = null_if(&self.once(value)?, &self.once(other)?);
                return self.resolve(&value);
            }
            (Coalesce, [values @ .., last]) => {
                // Each is read of the rows that those before it are NULL on.
                let values = self.within(Rows::default(), |cols| {
                    let mut read = Vec::with_capacity(values.len());
                    for value in values {
                        let value = cols.once(value)?;
                        let given = collect_filters(&Expr::not_null(value.clone()), cols)?;
                        cols.take(&given);
                        read.push(value);
                    }
                    Ok::<_, PlanError>(read)
                })?;
                return self.resolve(&coalesce(&values, last));
            }
            (Mod, [left, right]) => {
                return self.resolve(&Expr::binary(BinOp::Rem, left.clone(), right.clone()))
            }
            (RegexpReplace, [text, Expr::Str(pattern), Expr::Str(replacement)]) => {
                self.regexp_replace(text, pattern, replacement, "")?
            }
            (
                RegexpReplace,
                [text, Expr::Str(pattern), Expr::Str(replacement), Expr::Str(options)],
            ) => self.regexp_replace(text, pattern, replacement, options)?,
            (RegexpExtract, [text, Expr::Str(pattern)]) => {
                self.regexp_extract(text, pattern, 0, "")?
            }
            (RegexpExtract, [text, Expr::Str(pattern), Expr::Int(group)]) => {
                self.regexp_extract(text, pattern, *group, "")?
            }
            (RegexpExtract, [text, Expr::Str(pattern), Expr::Int(group), Expr::Str(options)]) => {
                self.regexp_extract(text, pattern, *group, options)?
            }
            (Lower, [text]) => self.map_text(text, TextMap::Lower)?,
            (Md5, [text]) => self.map_text(text, TextMap::Md5)?,
            (Upper, [text]) => self.map_text(text, TextMap::Upper)?,
            (Trim, args) => self.trim(Ends::Both, args)?,
            (Ltrim, args) => self.trim(Ends::Start, args)?,
            (Rtrim, args) => self.trim(Ends::End, args)?,
            (DateSub, [Expr::Str(field), from, to]) => self.date_sub(field, from, to)?,
            (Function::Replace, [text, Expr::Str(from), Expr::Str(to)]) => {
                let (from, to) = (from.to_string(), to.to_string());
                self.map_text(text, TextMap::Replace { from, to })?
            }
            (SplitPart, [text, Expr::Str(separator), part]) => {
                let Some(Literal::Int(part)) = expr_to_literal(part) else {
                    return Err(PlanError::Unsupported("SPLIT_PART of a part but a number"));
                };
                let separator = separator.to_string();
                self.map_text(text, TextMap::SplitPart { separator, part })?
            }
            (Substring, [text, start, length @ ..]) => return self.substring(text, start, length),
            _ => return self.composed(function, args),
        };
        self.add(computed)
    }

    /// `f` of number `value` as a DOUBLE.
    fn math(&mut self, value: &Expr<'_>, f: MathFn) -> Result<ColumnExpr, PlanError> {
        let column = self.double(value)?;
        Ok(ColumnExpr::Math { column, f })
    }

    /// The column of number `value`, a DECIMAL as the double it casts to.
    fn double(&mut self, value: &Expr<'_>) -> Result<u32, PlanError> {
        let column = self.operand(value)?;
        match self.scale(column) {
            None => Ok(column),
            scale => self.float(column, scale),
        }
    }

    /// `ROUND(value, places)`, of `args`: DuckDB's of an integer is the integer.
    fn round(&mut self, args: &[Expr<'_>]) -> Result<u32, PlanError> {
        let (value, places) = self.rounded(args)?;
        let column = self.operand(value)?;
        match self.scale(column) {
            Some(scale) if i32::from(scale) <= places => Ok(column),
            Some(_) => Err(PlanError::Unsupported(scaled::ROUNDED)),
            None if self.ty(column) == Some(Type::Int) => Ok(column),
            None => self.add(ColumnExpr::Round { column, places }),
        }
    }

    fn regexp_replace(
        &mut self,
        text: &Expr<'_>,
        pattern: &str,
        replacement: &str,
        options: &str,
    ) -> Result<ColumnExpr, PlanError> {
        let matches = match options.contains('g') {
            true => Matches::All,
            false => Matches::First,
        };
        let (pattern, flags) = regex_options(pattern, &options.replace('g', ""))?;
        let pattern = format!("{flags}{pattern}");
        Replace::new(&pattern, replacement).map_err(|why| {
            let refused = "a REGEXP_REPLACE pattern or rewrite the scan cannot run as RE2 does";
            PlanError::UnsupportedFor(refused, why.to_string().into())
        })?;
        let replacement = replacement.to_string();
        self.map_text(
            text,
            TextMap::RegexpReplace {
                pattern,
                replacement,
                matches,
            },
        )
    }

    /// `REGEXP_EXTRACT(text, pattern, group, options)`: what `group` of the first match holds, 0
    /// the match, or `''` where nothing matches. So the whole of a text is replaced by it: a text
    /// without a match is all of the pattern's second branch, which leaves every group out.
    fn regexp_extract(
        &mut self,
        text: &Expr<'_>,
        pattern: &str,
        group: i64,
        options: &str,
    ) -> Result<ColumnExpr, PlanError> {
        let group = usize::try_from(group).ok().filter(|&group| group <= 9);
        let group = group.ok_or(PlanError::Invalid("a REGEXP_EXTRACT group but 0 to 9"))?;
        let (pattern, flags) = regex_options(pattern, options)?;
        let pattern = format!("{flags}{pattern}");
        let run = |pattern: &str, replacement: &str| {
            Replace::new(pattern, replacement).map_err(|why| {
                let refused = "a REGEXP_EXTRACT pattern or group the scan cannot run as RE2 does";
                PlanError::UnsupportedFor(refused, why.to_string().into())
            })
        };
        // First by itself: what is no pattern may be part of one.
        run(&pattern, &format!(r"\{group}"))?;
        let (whole, replacement) = whole_text(&pattern, group);
        let pattern = format!("{whole}|(?s:^.*$)");
        run(&pattern, &replacement)?;
        let matches = Matches::First;
        self.map_text(
            text,
            TextMap::RegexpReplace {
                pattern,
                replacement,
                matches,
            },
        )
    }

    /// `SUBSTRING(text, start, length)`, `length` none or one. DuckDB counts a start below 0 from
    /// the end, and a negative length back from the start. 0 is the place before the first code
    /// point, where a text has nothing.
    fn substring(
        &mut self,
        text: &Expr<'_>,
        start: &Expr<'_>,
        length: &[Expr<'_>],
    ) -> Result<u32, PlanError> {
        let number = |expr: &Expr<'_>| match expr_to_literal(expr) {
            Some(Literal::Int(number)) => Ok(number),
            _ => Err(PlanError::Unsupported("SUBSTRING but by numbers")),
        };
        let (from, to) = match (number(start)?, length) {
            (start @ ..0, []) => return self.last(text, start.saturating_neg()),
            (start, []) => (start, None),
            (start @ 0.., [length]) => {
                let end = start.saturating_add(number(length)?);
                (start.min(end), Some(start.max(end)))
            }
            (..0, [_]) => return Err(PlanError::Unsupported("SUBSTRING of a length from the end")),
            _ => return Err(NOT_COMPUTED),
        };
        let from = from.max(1);
        let length = to.map(|to| to.max(1) - from);
        let count = |of: i64| {
            let long = PlanError::Unsupported("SUBSTRING past 4,294,967,295 characters");
            u32::try_from(of).map_err(|_| long)
        };
        let (start, length) = (count(from)?, length.map(count).transpose()?);
        let part = self.map_text(text, TextMap::Substring { start, length })?;
        self.add(part)
    }

    /// [`Self::call`] of a function that is other expressions the scan computes.
    fn composed(&mut self, function: Function, args: &[Expr<'_>]) -> Result<u32, PlanError> {
        use Function::*;
        if expression(Some(function), args).is_some() {
            let args = self.each_once(args)?;
            return match expression(Some(function), &args) {
                Some(expr) => self.resolve(&expr),
                None => Err(NOT_COMPUTED),
            };
        }
        match (function, args) {
            (Abs, [value]) => self.absolute(value),
            (Sign, [value]) => self.sign(value),
            (Ceil, [value]) => self.ceiling(value),
            (Greatest, [_, ..]) => self.furthest(CmpOp::GtEq, args),
            (Least, [_, ..]) => self.furthest(CmpOp::LtEq, args),
            (DateDiff, [Expr::Str(field), from, to]) => self.boundaries(field, from, to),
            (Extract, [Expr::Str(_), _]) => Err(FIELD),
            (Right, [text, Expr::Int(length @ 1..)]) => self.last(text, *length),
            _ => Err(NOT_COMPUTED),
        }
    }

    fn each_once<'e>(&mut self, args: &[Expr<'e>]) -> Result<Vec<Expr<'e>>, PlanError> {
        args.iter().map(|arg| self.once(arg)).collect()
    }

    /// Each value of text `expr` mapped by `map`.
    fn map_text(&mut self, expr: &Expr<'_>, map: TextMap) -> Result<ColumnExpr, PlanError> {
        let text = self.resolve_kind(expr, ColumnKind::Text)?;
        Ok(ColumnExpr::MapText { text, map })
    }

    /// `args`, a text and perhaps the characters to strip, without those at its `ends`.
    fn trim(&mut self, ends: Ends, args: &[Expr<'_>]) -> Result<ColumnExpr, PlanError> {
        let (text, of) = match args {
            [text] => (text, SPACES),
            [text, Expr::Str(of)] => (text, of.as_ref()),
            _ => {
                return Err(PlanError::Unsupported(
                    "TRIM but of a text and of characters in quotes",
                ))
            }
        };
        let of = of.to_string();
        self.map_text(text, TextMap::Trim { ends, of })
    }

    /// `0 - value`.
    fn opposite(&mut self, value: u32) -> Result<u32, PlanError> {
        let left = self.add(ColumnExpr::Constant(Value::Int(0)))?;
        if let Some(scale) = self.scale(value) {
            return self.integers(ArithOp::Sub, left, value, scale);
        }
        self.add(ColumnExpr::Arith {
            op: ArithOp::Sub,
            left,
            right: value,
            of: self.ty(value).unwrap_or(Type::Int),
        })
    }

    /// `value`, or its opposite where it is not above 0: a DOUBLE's zero has a sign.
    fn absolute(&mut self, value: &Expr<'_>) -> Result<u32, PlanError> {
        let value = self.operand(value)?;
        let not_above = compare(value, CmpOp::LtEq, Literal::Int(0));
        let branch = Branch {
            when: vec![not_above],
            then: self.opposite(value)?,
        };
        self.add(ColumnExpr::Case {
            branches: vec![branch],
            otherwise: Some(value),
            of: self.ty(value).unwrap_or(Type::Int),
        })
    }

    /// 1 above 0, -1 below it, else 0, as of NaN, which is above every number.
    fn sign(&mut self, value: &Expr<'_>) -> Result<u32, PlanError> {
        self.jumping([value])?;
        let value = self.operand(value)?;
        let number = compare(value, CmpOp::LtEq, Literal::float(f64::INFINITY));
        let above = compare(value, CmpOp::Gt, Literal::Int(0));
        let present = Predicate::IsNull {
            column: value,
            negated: true,
        };
        let above = match self.ty(value) {
            Some(Type::Float) => vec![above, number],
            _ => vec![above],
        };
        let below = vec![compare(value, CmpOp::Lt, Literal::Int(0))];
        let mut branches = Vec::with_capacity(3);
        for (when, sign) in [(above, 1), (below, -1), (vec![present], 0)] {
            let then = self.add(ColumnExpr::Constant(Value::Int(sign)))?;
            branches.push(Branch { when, then });
        }
        self.add(ColumnExpr::Case {
            branches,
            otherwise: None,
            of: Type::Int,
        })
    }

    /// The least whole number not below `value`: an integer is its own.
    fn ceiling(&mut self, value: &Expr<'_>) -> Result<u32, PlanError> {
        self.jumping([value])?;
        let value = self.number(value)?;
        if self.ty(value) == Some(Type::Int) {
            return Ok(value);
        }
        let column = self.opposite(value)?;
        let f = MathFn::Floor;
        let floor = self.add(ColumnExpr::Math { column, f })?;
        self.opposite(floor)
    }

    /// The value among `args` that is `op` every other, those that are NULL aside, each cast as
    /// a `CASE` casts its values. NULL where all are.
    fn furthest(&mut self, op: CmpOp, args: &[Expr<'_>]) -> Result<u32, PlanError> {
        let args: Vec<_> = args
            .iter()
            .filter(|arg| !matches!(arg, Expr::Null))
            .collect();
        let (columns, of) = self.alike(&args, &mut |cols, _, arg| cols.resolve(arg))?;
        let mut values = Vec::with_capacity(columns.len());
        for value in columns {
            if !values.contains(&value) {
                values.push(value);
            }
        }
        let mut branches = Vec::with_capacity(values.len());
        for &value in &values {
            let mut when = vec![Predicate::IsNull {
                column: value,
                negated: true,
            }];
            for &other in values.iter().filter(|&&other| other != value) {
                when.push(self.absent_or(op, value, other)?);
            }
            branches.push(Branch { when, then: value });
        }
        self.add(ColumnExpr::Case {
            branches,
            otherwise: None,
            of,
        })
    }

    /// Whether `other` is NULL, or `value op other`.
    fn absent_or(&mut self, op: CmpOp, value: u32, other: u32) -> Result<Predicate, PlanError> {
        let absent = Predicate::IsNull {
            column: other,
            negated: false,
        };
        let holds = self.add(ColumnExpr::Compare {
            op,
            left: value,
            right: other,
        })?;
        let holds = compare(holds, CmpOp::Eq, Literal::Int(1));
        Ok(Predicate::Or(vec![vec![absent], vec![holds]]))
    }

    /// `text`'s last `length` code points, or all of it.
    fn last(&mut self, text: &Expr<'_>, length: i64) -> Result<u32, PlanError> {
        let (pattern, group) = (format!("(?s)^.*(.{{{length}}})$"), r"\1");
        Replace::new(&pattern, group)
            .map_err(|_| PlanError::Unsupported("the last of so many characters"))?;
        self.resolve(&replaced(text, &pattern, group))
    }

    /// `time` down to the start of its `unit`, no longer than an hour: a DATE is one, and need not
    /// have a TIMESTAMP.
    fn start<'a>(&mut self, unit: &str, time: &Expr<'a>) -> Result<Expr<'a>, PlanError> {
        let id = self.resolve(time)?;
        Ok(match self.print(id) {
            Print::Date => time.clone(),
            _ => Expr::date_trunc(unit.to_string(), time.clone()),
        })
    }

    /// How many starts of a `field` lie after `from` up to `to`, as DuckDB's `DATE_DIFF` counts.
    fn boundaries(
        &mut self,
        field: &str,
        from: &Expr<'_>,
        to: &Expr<'_>,
    ) -> Result<u32, PlanError> {
        let number = match field.to_ascii_lowercase().as_str() {
            "year" => DateField::Year,
            "quarter" => DateField::QuarterNumber,
            "month" => DateField::MonthNumber,
            "day" => {
                let mut day = |time: &Expr<'_>| self.resolve(&Expr::cast(time.clone(), "date"));
                let (from, to) = (day(from)?, day(to)?);
                return self.add(ColumnExpr::DateSub {
                    field: DateField::Day,
                    from,
                    to,
                    ticks: [Ticks::Days; 2],
                });
            }
            // The whole ones between the starts of the two each is in.
            unit @ ("hour" | "minute" | "second" | "millisecond") => {
                let (from, to) = (self.start(unit, from)?, self.start(unit, to)?);
                return self.resolve(&Expr::date_sub(unit.to_string(), from, to));
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "DATE_DIFF of weeks, microseconds or a unit longer than a year",
                ))
            }
        };
        let mut number_of = |time: &Expr<'_>| {
            let part = self.date_part(number, time)?;
            self.add(part)
        };
        let (left, right) = (number_of(to)?, number_of(from)?);
        self.add(ColumnExpr::Arith {
            op: ArithOp::Sub,
            left,
            right,
            of: Type::Int,
        })
    }
}

fn compare(column: u32, op: CmpOp, value: Literal) -> Predicate {
    Predicate::Compare { column, op, value }
}

fn text<'a>(text: &str) -> Expr<'a> {
    Expr::Str(text.to_string().into())
}

fn replaced<'a>(value: &Expr<'a>, pattern: &str, by: &str) -> Expr<'a> {
    Expr::regexp_replace([value.clone(), text(pattern), text(by)])
}

/// `before` and then the text of each of `args`, but for one that is NULL, joined.
fn joined<'a>(before: &str, args: &[Expr<'a>]) -> Expr<'a> {
    let part = |arg: &Expr<'a>| {
        let cast = Expr::cast(arg.clone(), "varchar");
        let part = Expr::binary(BinOp::Concat, text(before), cast);
        match arg {
            null if null.is_null_literal() => text(""),
            Expr::Str(_) | Expr::Int(_) => part,
            _ => Expr::Case {
                branches: vec![(Expr::not_null(arg.clone()), part)],
                otherwise: Some(Box::new(text(""))),
            },
        }
    };
    let join = |left, right| Expr::binary(BinOp::Concat, left, right);
    args.iter().map(part).fold(text(""), join)
}

/// Where `found` first starts in `value`, in code points from 1, or 0: one more than the length
/// of what is before it.
fn position<'a>(value: &Expr<'a>, found: &str) -> Expr<'a> {
    let before = replaced(value, &format!("(?s){}.*$", escaped(found)), "");
    let at = Expr::binary(BinOp::Add, Expr::length(before), Expr::Int(1));
    let contains = Expr::contains(value.clone(), text(found));
    Expr::Case {
        branches: vec![
            (contains, at),
            (Expr::not_null(value.clone()), Expr::Int(0)),
        ],
        otherwise: None,
    }
}

#[cfg(test)]
mod tests;
