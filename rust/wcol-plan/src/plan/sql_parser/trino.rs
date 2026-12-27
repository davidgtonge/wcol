//! Trino's SQL, and so Athena's, read as the queries of WCOL's own that give Trino's answer: a
//! name, a NULL or a rounding of Trino's becomes the expression here that means it. What is not
//! known to mean the same is refused. A query is taken to be one that Trino accepts: of any other,
//! this says nothing. `docs/sql.md` lists where the answers still differ.
//!
//! Sums and averages of doubles may differ in their last digits, as they do from run to run.

use super::lexer::{Lexer, TokKind};
use super::walk::{children, children_mut, exprs_mut, size, visit_queries};
use super::{
    AggFn, BinOp, Expr, Ident, Join, JoinKind, Names as MadeUp, PlanError, Query, SelectItem,
    Source, TableShape, Written,
};
use regex::Pattern;
use std::mem::take;

/// A column's type, as far as Trino differs in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alike {
    /// In every use that [`from_trino`] allows.
    Yes,
    /// Trino's DATE_TRUNC of a DATE is a DATE, and here a TIMESTAMP.
    Date,
    /// A NaN is unequal to itself in Trino, and here equal and the greatest.
    Double,
    /// It is computed or printed in another way.
    No,
}

/// The most expressions an argument is that is repeated, as a GREATEST's is to test it for NULL:
/// one within another would double at each level.
const REPEATED: usize = 64;

/// Make `query`, as parsed from `text`, Trino's SQL over `tables`, one that gives Trino's answer
/// here, its columns named as Trino names them; refused if it may give another.
pub fn from_trino<'a>(
    query: &mut Written<'a>,
    text: &str,
    tables: &[TableShape<'_>],
    made_up: &'a MadeUp,
) -> Result<(), PlanError> {
    if by_all(text) {
        return Err(PlanError::Unsupported(
            "GROUP BY ALL or ORDER BY ALL, there a column",
        ));
    }
    let columns: Vec<(&str, Alike)> = (tables.iter())
        .flat_map(|table| {
            table
                .columns
                .iter()
                .copied()
                .zip(table.alike.iter().copied())
        })
        .collect();
    read(query, &columns, made_up).map_err(PlanError::Unsupported)
}

/// Whether `text`, which parses, has a `GROUP BY ALL` or `ORDER BY ALL`: in Trino a column `all`,
/// or the opposite of `GROUP BY DISTINCT`, and here every column.
fn by_all(text: &str) -> bool {
    let mut tokens = Lexer::new(text);
    let mut before = [TokKind::Eof; 2];
    while let Ok(token) = tokens.next() {
        if token.kind == TokKind::Eof {
            break;
        }
        let quoted = text[token.start..].starts_with('"');
        if matches!(before, [TokKind::KwGroup | TokKind::KwOrder, TokKind::KwBy])
            && !quoted
            && token.lex.eq_ignore_ascii_case("all")
        {
            return true;
        }
        before = [before[1], token.kind];
    }
    false
}

type Check = Result<(), &'static str>;

fn read<'a>(query: &mut Written<'a>, columns: &[(&str, Alike)], made_up: &'a MadeUp) -> Check {
    let names = Names::of(query, columns)?;
    let mut done = Ok(());
    visit_queries(query, &mut |query| {
        if done.is_ok() {
            done = names.read_query(query);
        }
    });
    done?;
    name_columns(query, &[], made_up)
}

/// What the names in a query stand for. No alias is a column's name, nor of two expressions.
struct Names<'c, 'a> {
    columns: &'c [(&'c str, Alike)],
    /// The aliases of what may be, or is computed from, a column of a kind but `Yes`.
    aliases: Vec<(&'a str, Alike)>,
}

impl<'c, 'a> Names<'c, 'a> {
    fn of(query: &mut Written<'a>, columns: &'c [(&'c str, Alike)]) -> Result<Self, &'static str> {
        let mut aliased: Vec<SelectItem<'a>> = Vec::new();
        visit_queries(query, &mut |query| {
            aliased.extend(
                (query.select.iter())
                    .filter(|item| item.alias.is_some())
                    .cloned(),
            );
        });
        let mut names = Self {
            columns,
            aliases: Vec::new(),
        };
        for (at, SelectItem { expr, alias }) in aliased.iter().enumerate() {
            let Some(Ident(alias)) = alias else { continue };
            let itself = matches!(expr, Expr::Ident(Ident(name))
                | Expr::Qualified { column: Ident(name), .. } if name.eq_ignore_ascii_case(alias));
            let others = (aliased.iter().take(at)).filter_map(|item| Some(item.alias?.0));
            let mut names = columns.iter().map(|(name, _)| *name).chain(others);
            if starts_with_col(alias) {
                return Err("an alias such as Trino gives a column without one");
            }
            if !itself && names.any(|name| name.eq_ignore_ascii_case(alias)) {
                // The two choose between them by different rules.
                return Err("an alias that is another column's name");
            }
        }
        // An alias may be of an expression of another: until none is found to be more.
        loop {
            let before = names.aliases.len();
            for SelectItem { expr, alias } in &aliased {
                let Some(Ident(alias)) = alias else { continue };
                for kind in [Alike::Date, Alike::Double] {
                    if names.may_be(expr, kind) && !names.is(alias, kind) {
                        names.aliases.push((alias, kind));
                    }
                }
            }
            if names.aliases.len() == before {
                return Ok(names);
            }
        }
    }

    fn is(&self, name: &str, kind: Alike) -> bool {
        (self.columns.iter().chain(&self.aliases))
            .any(|(own, own_kind)| own.eq_ignore_ascii_case(name) && *own_kind == kind)
    }

    /// Whether a value of `expr` may be one of a column of `kind`, or computed from one.
    fn may_be(&self, expr: &Expr<'_>, kind: Alike) -> bool {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => self.is(name.0, kind),
            Expr::Agg {
                func: AggFn::Count, ..
            } => false,
            Expr::Subquery(nested) => self.any_item_may_be(&nested.query, kind),
            Expr::Cast { to: name, .. } | Expr::Call { name, .. }
                if kind == Alike::Date && name.0.eq_ignore_ascii_case("date") =>
            {
                true
            }
            _ => children(expr)
                .into_iter()
                .any(|child| self.may_be(child, kind)),
        }
    }

    fn any_item_may_be(&self, query: &Written<'_>, kind: Alike) -> bool {
        (query.select.iter()).any(|item| self.may_be(&item.expr, kind))
    }

    /// Whether each column `name` may be is of `kind`.
    fn is_only(&self, name: &str, kind: Alike) -> bool {
        let mut named = (self.columns.iter())
            .filter(|(own, _)| own.eq_ignore_ascii_case(name))
            .peekable();
        named.peek().is_some() && named.all(|(_, own_kind)| *own_kind == kind)
    }

    /// Whether `expr`, already read, is a DOUBLE for certain.
    fn is_double(&self, expr: &Expr<'_>) -> bool {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => {
                self.is_only(name.0, Alike::Double)
            }
            Expr::Number(number) => number.is_double(),
            Expr::Cast { to, .. } => to.0.eq_ignore_ascii_case("double"),
            Expr::Agg {
                func: AggFn::Avg, ..
            } => true,
            Expr::Agg {
                func: AggFn::Sum,
                arg,
                ..
            } => self.is_double(arg),
            Expr::Binary { left, right, .. } => self.is_double(left) || self.is_double(right),
            Expr::Call { name, args } if name.0.eq_ignore_ascii_case("round") => {
                args.first().is_some_and(|arg| self.is_double(arg))
            }
            Expr::Call { name, .. } => name.0 == EPOCH,
            _ => false,
        }
    }

    /// Whether `expr`, already read, is a DATE for certain.
    fn is_date(&self, expr: &Expr<'_>) -> bool {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => {
                self.is_only(name.0, Alike::Date)
            }
            Expr::Cast { to, .. } => to.0.eq_ignore_ascii_case("date"),
            Expr::Agg {
                func: AggFn::Min | AggFn::Max,
                arg,
                ..
            } => self.is_date(arg),
            _ => false,
        }
    }

    fn read_query(&self, query: &mut Written<'a>) -> Check {
        let Query {
            from,
            qualify,
            sets,
            ..
        } = &*query;
        if qualify.is_some() {
            return Err("QUALIFY");
        }
        if !sets.is_empty() {
            return Err("GROUPING SETS, a ROLLUP or a CUBE");
        }
        let mut sources = vec![&from.source];
        while let Some(source) = sources.pop() {
            match source {
                Source::Join(join) => {
                    let Join {
                        kind,
                        left,
                        right,
                        using,
                        ..
                    } = &**join;
                    if !using.is_empty() {
                        // There the table's own column of that name is no more.
                        return Err("a JOIN with USING");
                    }
                    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                        // There the word is the table's alias.
                        return Err("a SEMI or ANTI JOIN");
                    }
                    sources.extend([&left.source, &right.source]);
                }
                Source::SetOp(_) if self.columns.iter().any(|(_, kind)| *kind != Alike::Yes) => {
                    // Its columns are matched by place, and these names are not.
                    return Err("a set operation over a table with a column of an unlike type");
                }
                Source::Nested { columns, .. } if !columns.is_empty() => {
                    return Err("a list of column names");
                }
                Source::Named(_) | Source::Nested { .. } | Source::SetOp(_) | Source::OneRow => {}
            }
        }
        if from.with.iter().any(|cte| !cte.columns.is_empty()) {
            return Err("a list of column names");
        }
        exprs_mut(query)
            .into_iter()
            .try_for_each(|expr| self.read(expr))
    }

    /// Make `expr` the one that means here what it means in Trino.
    fn read(&self, expr: &mut Expr<'a>) -> Check {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => {
                if self.is(name.0, Alike::No) {
                    return Err("a column of an unlike type");
                }
            }
            Expr::Star => {
                if self.columns.iter().any(|(_, kind)| *kind == Alike::No) {
                    return Err("a column of an unlike type");
                }
            }
            Expr::Number(number) if !number.is_double() => {
                return Err("arithmetic of decimals");
            }
            Expr::Agg {
                func,
                arg,
                distinct,
            } => match func {
                AggFn::Count if !*distinct && arg.is_star() => return Ok(()),
                AggFn::Count | AggFn::Sum | AggFn::Avg => {}
                AggFn::Min | AggFn::Max if self.may_be(arg, Alike::Double) => {
                    return Err("the least or greatest of doubles");
                }
                AggFn::Min | AggFn::Max => {}
                // Trino's name for it is another: see `read_call`.
                AggFn::ApproxDistinct => return Err("a function that may differ"),
                AggFn::Spread(_) | AggFn::Quantile(_) => {
                    return Err("a variance, a correlation or a quantile");
                }
            },
            Expr::Compare { .. }
            | Expr::NotDistinct { .. }
            | Expr::Between { .. }
            | Expr::In { .. } => return self.read_compared(children_mut(expr)),
            Expr::InQuery { left, query, .. } => {
                if self.any_item_may_be(&query.query, Alike::Double) {
                    return Err("a comparison of doubles");
                }
                return self.read_compared(vec![left]);
            }
            Expr::Cast { expr, to } if to.0.eq_ignore_ascii_case("double") => {
                return match **expr {
                    Expr::Number(_) => Ok(()),
                    _ => self.read(expr),
                };
            }
            Expr::Call { name, args } if name.0.eq_ignore_ascii_case("nullif") => {
                return self.read_compared(args.iter_mut().collect());
            }
            // No query as written has one.
            Expr::StarBut(_) | Expr::ColumnOr { .. } | Expr::Resolved { .. } => {
                return Err("a rewritten query")
            }
            Expr::StarOf(_) => return Err("a * of one table"),
            Expr::Int(_)
            | Expr::Number(_)
            | Expr::Str(_)
            | Expr::Null
            | Expr::Binary { .. }
            | Expr::Like { .. }
            | Expr::And(..)
            | Expr::Or(..)
            | Expr::Not(_)
            | Expr::IsNull { .. }
            | Expr::Case { .. }
            | Expr::Cast { .. }
            | Expr::Call { .. }
            | Expr::Window(_)
            | Expr::Subquery(_)
            | Expr::Exists { .. } => {}
        }
        for child in children_mut(expr) {
            self.read(child)?;
        }
        match expr {
            Expr::Binary { op, left, right } => self.check_binary(*op, left, right)?,
            Expr::Cast { expr, to } => read_cast(expr, to.0)?,
            Expr::Call { name, args } => {
                let name = name.0.to_ascii_lowercase();
                if let Some(read) = self.read_call(&name, args)? {
                    *expr = read;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn check_binary(&self, op: BinOp, left: &Expr<'_>, right: &Expr<'_>) -> Check {
        let by_a_number = match right {
            Expr::Int(by) => *by != 0,
            Expr::Number(by) => by.double().is_some_and(|by| by != 0.0),
            _ => false,
        };
        match op {
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Concat => Ok(()),
            // There of integers it is an integer, and by 0 an error or an infinity.
            BinOp::Div if by_a_number && (self.is_double(left) || self.is_double(right)) => Ok(()),
            BinOp::Div => Err("a division that may be of integers or by 0"),
            BinOp::Rem if by_a_number && !self.may_be(left, Alike::Double) => Ok(()),
            BinOp::Rem => Err("a remainder of doubles or that may be by 0"),
            BinOp::Pair => Err("an aggregate of pairs"),
        }
    }

    /// Of values compared with each other, where a decimal literal is its exact value or the
    /// other's double.
    fn read_compared(&self, operands: Vec<&mut Expr<'a>>) -> Check {
        for operand in operands {
            if self.may_be(operand, Alike::Double) {
                return Err("a comparison of doubles");
            }
            if !matches!(operand, Expr::Number(_)) {
                self.read(operand)?;
            }
        }
        Ok(())
    }

    /// What Trino's function `name`, in lower case, of `args`, already read, is here; `None` where
    /// it is the function of that name.
    fn read_call(
        &self,
        name: &str,
        args: &mut Vec<Expr<'a>>,
    ) -> Result<Option<Expr<'a>>, &'static str> {
        const DIFFERS: &str = "a function that may differ";
        Ok(Some(match (name, &mut args[..]) {
            (
                "abs" | "floor" | "ceil" | "ceiling" | "length" | "lower" | "upper" | "coalesce"
                | "starts_with" | "row_number" | "rank" | "dense_rank" | "lag" | "lead"
                | "first_value" | "last_value",
                _,
            )
            | ("round", [_] | [_, Expr::Int(0..=15)])
            | ("concat_ws", [Expr::Str(_), _, ..]) => return Ok(None),
            // From 0 there is no text there, and here from 1.
            ("substring" | "substr", [_, Expr::Int(1..)] | [_, Expr::Int(1..), Expr::Int(_)]) => {
                return Ok(None)
            }
            ("replace", [_, Expr::Str(found), _]) | ("strpos", [_, Expr::Str(found)])
                if !found.is_empty() =>
            {
                return Ok(None)
            }
            // There a NULL among them makes the answer NULL, and here it is left out.
            ("concat", [_, _, ..]) => {
                let mut joined = args.drain(..);
                let first = joined.next().ok_or(DIFFERS)?;
                joined.fold(first, |left, right| binary(BinOp::Concat, left, right))
            }
            ("greatest" | "least", [_, _, ..]) => {
                if args.iter().any(|arg| self.may_be(arg, Alike::Double)) {
                    return Err("the least or greatest of doubles");
                }
                let found = if name == "greatest" {
                    "greatest"
                } else {
                    "least"
                };
                unless_null(found, take(args))?
            }
            ("mod", [left, right]) => {
                self.check_binary(BinOp::Rem, left, right)?;
                binary(BinOp::Rem, taken(left), taken(right))
            }
            ("approx_distinct", [value]) => Expr::Agg {
                func: AggFn::ApproxDistinct,
                distinct: false,
                arg: Box::new(taken(value)),
            },
            ("trim" | "ltrim" | "rtrim", [_, Expr::Str(_)]) => return Ok(None),
            ("trim" | "ltrim" | "rtrim", [_]) => {
                args.push(Expr::Str(SPACES.into()));
                return Ok(None);
            }
            ("regexp_like", [text, Expr::Str(pattern)]) => {
                let finds = Pattern::read(pattern)?.finds;
                call("regexp_matches", vec![taken(text), Expr::Str(finds.into())])
            }
            ("regexp_replace", [text, Expr::Str(pattern)]) => {
                let pattern = Pattern::read(pattern)?.each_match()?;
                replace_all(taken(text), pattern.text, String::new())
            }
            ("regexp_replace", [text, Expr::Str(pattern), Expr::Str(replacement)]) => {
                let pattern = Pattern::read(pattern)?.each_match()?;
                let replacement = pattern.replacement(replacement)?;
                replace_all(taken(text), pattern.text, replacement)
            }
            // One character more for each match.
            ("regexp_count", [text, Expr::Str(pattern)]) => {
                let pattern = Pattern::read(pattern)?.each_match()?;
                let text = repeatable(text)?;
                let longer = replace_all(text.clone(), pattern.text, r"\0#".into());
                let length = |text| call("length", vec![text]);
                binary(BinOp::Sub, length(longer), length(text))
            }
            ("regexp_extract", [text, Expr::Str(pattern)]) => extract(text, pattern, 0)?,
            ("regexp_extract", [text, Expr::Str(pattern), Expr::Int(group)]) => {
                extract(text, pattern, *group)?
            }
            // Its DATE_DIFF counts whole units, of times down to their millisecond.
            ("date_diff", [Expr::Str(unit), from, to]) => {
                let unit = unit.to_ascii_lowercase();
                if !UNITS.contains(&unit.as_str()) {
                    return Err(DIFFERS);
                }
                let [from, to] = [from, to].map(|time| match self.is_date(time) {
                    true => taken(time),
                    false => {
                        let unit = Expr::Str("millisecond".into());
                        call("date_trunc", vec![unit, taken(time)])
                    }
                });
                call("date_sub", vec![Expr::Str(unit.into()), from, to])
            }
            ("date", [time]) => cast(taken(time), "date"),
            ("to_unixtime", [time]) => call(EPOCH, vec![taken(time)]),
            ("date_trunc", [Expr::Str(unit), time]) => {
                let unit = field(unit).ok_or(DIFFERS)?;
                if !self.may_be(time, Alike::Date) {
                    return Ok(None);
                }
                if !self.is_date(time) || ["hour", "minute", "second"].contains(&unit) {
                    return Err("a DATE_TRUNC of what may be a DATE");
                }
                // There it is a DATE, and here a TIMESTAMP.
                let trunc = call("date_trunc", vec![Expr::Str(unit.into()), taken(time)]);
                cast(trunc, "date")
            }
            ("extract", [Expr::Str(name), time]) => {
                let field = Expr::Str(field(name).ok_or(DIFFERS)?.into());
                call("extract", vec![field, taken(time)])
            }
            (name, [time]) => {
                let field = Expr::Str(field(name).ok_or(DIFFERS)?.into());
                call("extract", vec![field, taken(time)])
            }
            _ => return Err(DIFFERS),
        }))
    }
}

/// What Trino's TRIM strips of a text unless told: Java's whitespace, so line breaks and tabs too,
/// and no space that does not break.
const SPACES: &str = "\t\n\u{B}\u{C}\r\u{1C}\u{1D}\u{1E}\u{1F} \u{1680}\u{2000}\u{2001}\u{2002}\
                      \u{2003}\u{2004}\u{2005}\u{2006}\u{2008}\u{2009}\u{200A}\u{2028}\u{2029}\
                      \u{205F}\u{3000}";

/// The units of Trino's DATE_DIFF.
const UNITS: [&str; 9] = [
    "millisecond",
    "second",
    "minute",
    "hour",
    "day",
    "week",
    "month",
    "quarter",
    "year",
];

/// DuckDB's name for the seconds since 1970, a DOUBLE.
const EPOCH: &str = "epoch";

/// DuckDB's name for the part of a date that Trino names `name`, of those that are the same.
fn field(name: &str) -> Option<&'static str> {
    const FIELDS: [(&str, &str); 14] = [
        ("year", "year"),
        ("quarter", "quarter"),
        ("month", "month"),
        ("week", "week"),
        ("week_of_year", "week"),
        ("day", "day"),
        ("day_of_month", "day"),
        // Of Sunday 7, where DuckDB's DOW has 0.
        ("dow", "isodow"),
        ("day_of_week", "isodow"),
        ("doy", "doy"),
        ("day_of_year", "doy"),
        ("hour", "hour"),
        ("minute", "minute"),
        ("second", "second"),
    ];
    let mut named = FIELDS
        .iter()
        .filter(|(own, _)| own.eq_ignore_ascii_case(name));
    named.next().map(|(_, field)| *field)
}

/// Make a cast of `expr`, already read, to `to`, but DOUBLE, round as Trino's does.
fn read_cast(expr: &mut Expr<'_>, to: &str) -> Check {
    match (to.to_ascii_lowercase().as_str(), &*expr) {
        // A tie goes away from zero there, and here to the even number. An integer stays itself.
        ("integer" | "int" | "bigint", _) => {
            *expr = call("round", vec![taken(expr)]);
            Ok(())
        }
        ("varchar" | "date", _) => Ok(()),
        ("timestamp", Expr::Str(text)) if fraction_digits(text) <= 3 => Ok(()),
        ("timestamp", _) => Err("a cast to TIMESTAMP, there of milliseconds"),
        _ => Err("a cast but to INTEGER, BIGINT, DOUBLE, VARCHAR, DATE or TIMESTAMP"),
    }
}

/// How many digits `time` has after its seconds' point.
fn fraction_digits(time: &str) -> usize {
    let digits = |(_, after): (&str, &str)| after.bytes().take_while(u8::is_ascii_digit).count();
    time.split_once('.').map_or(0, digits)
}

/// `function`, a GREATEST or LEAST, of `args`, or NULL if one of them is.
fn unless_null<'a>(function: &'static str, args: Vec<Expr<'a>>) -> Result<Expr<'a>, &'static str> {
    let known = |arg: &Expr<'_>| matches!(arg, Expr::Int(_) | Expr::Number(_) | Expr::Str(_));
    let mut tests: Vec<Expr<'a>> = Vec::new();
    for arg in args.iter().filter(|arg| !known(arg)) {
        tests.push(Expr::IsNull {
            left: Box::new(repeatable(arg)?),
            negated: true,
        });
    }
    let found = call(function, args);
    let all = tests
        .into_iter()
        .reduce(|left, right| Expr::And(Box::new(left), Box::new(right)));
    Ok(match all {
        None => found,
        Some(all) => Expr::Case {
            branches: vec![(all, found)],
            otherwise: None,
        },
    })
}

/// `text`'s part that `group` of the first match of `pattern` is, 0 the match, or NULL.
fn extract<'a>(text: &Expr<'a>, pattern: &str, group: i64) -> Result<Expr<'a>, &'static str> {
    let pattern = Pattern::read(pattern)?;
    let (whole, group) = pattern.extract(group)?;
    let text = repeatable(text)?;
    let found = call(
        "regexp_matches",
        vec![text.clone(), Expr::Str(pattern.text.into())],
    );
    let part = call(
        "regexp_replace",
        vec![text, Expr::Str(whole.into()), Expr::Str(group.into())],
    );
    Ok(Expr::Case {
        branches: vec![(found, part)],
        otherwise: None,
    })
}

fn replace_all(text: Expr<'_>, pattern: String, replacement: String) -> Expr<'_> {
    let written = [pattern, replacement, "g".into()].map(|text| Expr::Str(text.into()));
    let args = std::iter::once(text).chain(written).collect();
    call("regexp_replace", args)
}

/// A copy of `expr`, to stand beside it: one of a subquery would be another of the same number.
fn repeatable<'a>(expr: &Expr<'a>) -> Result<Expr<'a>, &'static str> {
    match size(expr) > REPEATED || has_query(expr) {
        true => Err("a function read as one of its argument twice, of a subquery or a long one"),
        false => Ok(expr.clone()),
    }
}

fn has_query(expr: &Expr<'_>) -> bool {
    let is_one = matches!(
        expr,
        Expr::Subquery(_) | Expr::InQuery { .. } | Expr::Exists { .. }
    );
    is_one || children(expr).into_iter().any(has_query)
}

fn taken<'a>(expr: &mut Expr<'a>) -> Expr<'a> {
    std::mem::replace(expr, Expr::Null)
}

fn call<'a>(name: &'static str, args: Vec<Expr<'a>>) -> Expr<'a> {
    let name = Ident(name);
    Expr::Call { name, args }
}

fn cast<'a>(expr: Expr<'a>, to: &'static str) -> Expr<'a> {
    let (expr, to) = (Box::new(expr), Ident(to));
    Expr::Cast { expr, to }
}

fn binary<'a>(op: BinOp, left: Expr<'a>, right: Expr<'a>) -> Expr<'a> {
    let (left, right) = (Box::new(left), Box::new(right));
    Expr::Binary { op, left, right }
}

fn starts_with_col(name: &str) -> bool {
    name.get(..4)
        .is_some_and(|start| start.eq_ignore_ascii_case("_col"))
}

/// Name each column of `query`'s answer that has neither an alias nor a column's name by its place,
/// as Trino does. `with` names the queries of a WITH around it.
fn name_columns<'a>(query: &mut Written<'a>, with: &[Ident<'a>], made_up: &'a MadeUp) -> Check {
    if !query.select.iter().any(|item| item.expr.is_star()) {
        for (at, item) in query.select.iter_mut().enumerate() {
            if item.name().is_none() {
                item.alias = Some(made_up.add(format!("_col{at}")));
            }
        }
        return Ok(());
    }
    let own = query.from.with.iter().map(|cte| cte.name);
    let with: Vec<Ident> = with.iter().copied().chain(own).collect();
    let of_with = |name: &str| with.iter().any(|own| own.0.eq_ignore_ascii_case(name));
    match (&query.select[..], &mut query.from.source) {
        ([_], Source::Named(name)) if !of_with(name.0) => Ok(()),
        ([_], Source::Nested { query, .. }) => name_columns(query, &with, made_up),
        ([_], Source::SetOp(set_op)) => name_columns(&mut set_op.operands[0].query, &with, made_up),
        _ => Err("a * of a WITH's query or a join, or beside other columns"),
    }
}

mod regex;
#[cfg(test)]
mod tests;
