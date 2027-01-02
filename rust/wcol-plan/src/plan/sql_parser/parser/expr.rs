//! Expressions: operators by precedence, literals, aggregates, windows, CASE and calls.

use super::super::lower::same_name;
use super::super::plan::{decimal_literal, digits, interval_unit};
use super::super::walk::size;
use super::*;
use wcol_predicate::CmpOp;

impl<'a> Parser<'a> {
    pub(super) fn parse_expr_bp(&mut self, min_bp: u8) -> PResult<Expr<'a>> {
        self.deeper(|parser| parser.parse_binary(min_bp))
    }

    // Pratt parser of ||, then + and -, then *, / and %, each binding tighter (left-assoc); a
    // cast `::` binds tighter still.
    fn parse_binary(&mut self, min_bp: u8) -> PResult<Expr<'a>> {
        let mut lhs = self.parse_primary()?;
        while self.eat(TokKind::DoubleColon)? {
            self.grow()?;
            lhs = Expr::Cast {
                expr: Box::new(lhs),
                to: self.parse_type()?,
            };
        }

        loop {
            let (op, l_bp, r_bp) = match self.cur.kind {
                TokKind::Plus => (BinOp::Add, 1, 2),
                TokKind::Minus => (BinOp::Sub, 1, 2),
                TokKind::Star => (BinOp::Mul, 3, 4),
                TokKind::Slash => (BinOp::Div, 3, 4),
                TokKind::Percent => (BinOp::Rem, 3, 4),
                TokKind::Concat => (BinOp::Concat, 0, 1),
                _ => break,
            };
            if l_bp < min_bp {
                break;
            }
            self.bump()?;
            self.grow()?;
            let rhs = self.parse_expr_bp(r_bp)?;
            lhs = Expr::binary(op, lhs, rhs);
        }

        Ok(lhs)
    }

    pub(super) fn parse_primary(&mut self) -> PResult<Expr<'a>> {
        match self.cur.kind {
            TokKind::Minus => {
                let minus = self.cur.start;
                self.bump()?;
                self.grow()?;
                // The lowest integer's digits are past an i64 without their sign, so they are
                // read with it; any others past one are below it.
                if self.cur.kind == TokKind::Int && number::<i64>(self.cur.lex).is_err() {
                    if number::<u64>(self.cur.lex) != Ok(i64::MIN.unsigned_abs()) {
                        return Err(ParseError::unsupported(
                            "an integer below -9223372036854775808",
                            minus,
                        ));
                    }
                    self.bump()?;
                    return Ok(Expr::Int(i64::MIN));
                }
                let e = self.parse_expr_bp(2)?; // binding power so -1+2 is (-1)+2
                Ok(Expr::binary(BinOp::Neg, Expr::Int(0), e))
            }
            TokKind::Star => {
                self.bump()?;
                Ok(Expr::Star)
            }
            TokKind::Ident if self.cur_is("all") && self.calls() => Err(ParseError::unsupported(
                "a comparison with ALL (...)",
                self.cur.start,
            )),
            TokKind::Ident if self.cur_is("all") => Err(ParseError::unsupported(
                "ALL is a keyword here: a column of that name is written \"all\"",
                self.cur.start,
            )),
            TokKind::Ident | TokKind::Quoted
                if (quantile_named(self.cur.lex).is_some()
                    || AggFn::named(self.cur.lex).is_some())
                    && self.calls() =>
            {
                let aggregate = self.parse_aggregate()?;
                self.parse_over(aggregate)
            }
            TokKind::Ident | TokKind::Quoted => self.parse_named(),
            TokKind::Int => {
                let t = self.cur;
                self.bump()?;
                // Digits alone, which only fail to parse past an i64.
                let v = number::<i64>(t.lex).map_err(|_| {
                    ParseError::unsupported("an integer above 9223372036854775807", t.start)
                })?;
                Ok(Expr::Int(v))
            }
            TokKind::Num => {
                let t = self.cur;
                self.bump()?;
                Ok(Expr::Number(Number::Written(t.lex)))
            }
            TokKind::Str => {
                let t = self.cur;
                self.bump()?;
                Ok(Expr::Str(string_value(t.lex)))
            }
            TokKind::Param if self.at_param() => self.parse_param().map(Expr::Param),
            TokKind::KwNull => {
                self.bump()?;
                Ok(Expr::Null)
            }
            TokKind::KwTrue | TokKind::KwFalse => {
                let truth = self.cur.kind == TokKind::KwTrue;
                self.bump()?;
                Ok(Expr::truth(truth))
            }

            TokKind::LParen => {
                self.bump()?;
                if self.opens_query()? {
                    return self.parse_subquery().map(Expr::Subquery);
                }
                let e = self.parse_value()?;
                self.expect(TokKind::RParen)?;
                Ok(e)
            }

            TokKind::KwCase => self.parse_case(),

            _ => Err(ParseError::unsupported(
                "expected expression",
                self.cur.start,
            )),
        }
    }

    /// What begins with a name: a literal of the type it names, a cast, a call, or a column.
    fn parse_named(&mut self) -> PResult<Expr<'a>> {
        let start = self.cur.start;
        let id = self.parse_ident()?;
        if id.0.eq_ignore_ascii_case("interval")
            && matches!(self.cur.kind, TokKind::Str | TokKind::Int)
        {
            return self.parse_interval();
        }
        // `DATE '2020-01-02'` is its string cast to a DATE, and so of a TIMESTAMP.
        let zoned = id.0.eq_ignore_ascii_case("timestamp")
            && (self.cur_is("with") || self.cur_is("without"));
        if zoned || self.cur.kind == TokKind::Str {
            let to = self.type_named(id)?;
            if matches!(to.kind, CastKind::Date | CastKind::Timestamp { .. }) {
                let text = self.expect(TokKind::Str)?;
                let expr = Box::new(Expr::Str(string_value(text.lex)));
                return Ok(Expr::Cast { expr, to });
            }
        }
        if id.0.eq_ignore_ascii_case("cast") && self.eat(TokKind::LParen)? {
            return self.parse_cast();
        }
        // `TRY_CAST(x AS t)` is a call of the cast.
        if id.0.eq_ignore_ascii_case("try_cast") && self.eat(TokKind::LParen)? {
            return Ok(Expr::call(id.0, vec![self.parse_cast()?]));
        }
        if self.cur.kind == TokKind::LParen {
            self.bump()?;
            let call = self.parse_call(id)?;
            self.expect(TokKind::RParen)?;
            self.parse_over(call)
        } else if self.eat(TokKind::Dot)? {
            if self.eat(TokKind::Star)? {
                return Ok(Expr::StarOf {
                    table: Some(id),
                    exclude: Vec::new(),
                });
            }
            let (mut within, mut table) = (Vec::new(), (start, id));
            let mut column = self.parse_part()?;
            while self.eat(TokKind::Dot)? {
                if matches!(self.in_schema, InSchema::Any(_)) && self.eat(TokKind::Star)? {
                    within.push(table);
                    return Ok(Expr::StarOf {
                        table: Some(self.table_in(&within, column.1)),
                        exclude: Vec::new(),
                    });
                }
                let next = self.parse_part()?;
                within.push(std::mem::replace(
                    &mut table,
                    std::mem::replace(&mut column, next),
                ));
            }
            Ok(Expr::Name(Name::Column {
                table: self.table_in(&within, table.1),
                column: column.1,
            }))
        } else {
            Ok(Expr::Name(Name::Bare(id)))
        }
    }

    /// `x AS t)`, of a cast whose bracket is open.
    fn parse_cast(&mut self) -> PResult<Expr<'a>> {
        let expr = Box::new(self.parse_value()?);
        self.expect(TokKind::KwAs)?;
        let to = self.parse_type()?;
        self.expect(TokKind::RParen)?;
        Ok(Expr::Cast { expr, to })
    }

    /// What follows `INTERVAL`, `'1 year'`, `5 DAY` or `'3' MONTH`, as that text cast to an
    /// INTERVAL, which planning reads.
    fn parse_interval(&mut self) -> PResult<Expr<'a>> {
        let count = self.cur;
        self.bump()?;
        let mut text = match count.kind {
            TokKind::Str => string_value(count.lex),
            _ => count.lex.replace('_', "").into(),
        };
        // `INTERVAL '1' "day"` is of no unit, and named day.
        if self.cur.kind == TokKind::Ident && interval_unit(self.cur.lex).is_some() {
            // Before a unit, one number alone: `'1 year 2' MONTH` is no interval of DuckDB's.
            if text.trim().parse::<i64>().is_err() {
                return Err(ParseError::unsupported(
                    "INTERVAL 'n' before a unit takes a whole number",
                    count.start,
                ));
            }
            text = format!("{text} {}", self.cur.lex).into();
            self.bump()?;
        }
        Ok(Expr::cast(Expr::Str(text), "INTERVAL"))
    }

    pub(super) fn parse_aggregate(&mut self) -> PResult<Expr<'a>> {
        if let Some((of, written)) = quantile_named(self.cur.lex) {
            return self.parse_quantile(of, written);
        }
        let func = AggFn::named(self.cur.lex).ok_or(ParseError::unsupported(
            "expected aggregate",
            self.cur.start,
        ))?;
        self.bump()?;
        self.expect(TokKind::LParen)?;

        let distinct = self.eat_distinct()?;

        let arg = if self.cur.kind == TokKind::Star {
            self.bump()?;
            Expr::Star
        } else {
            self.parse_value()?
        };
        let arg = match func {
            AggFn::Spread(spread) if spread.of_pairs() => {
                self.expect(TokKind::Comma)?;
                Expr::binary(BinOp::Pair, arg, self.parse_expr_bp(0)?)
            }
            _ => arg,
        };

        self.expect(TokKind::RParen)?;

        // SUM/AVG/MIN/MAX cannot take `*`, and only COUNT takes DISTINCT
        // (approx_count_distinct is distinct by definition).
        if func == AggFn::Count && distinct && matches!(arg, Expr::Star) {
            return Err(ParseError::unsupported(
                "COUNT(DISTINCT *) is not supported; name a column",
                self.cur.start,
            ));
        }
        if func != AggFn::Count {
            if distinct && func != AggFn::ApproxDistinct {
                return Err(ParseError::unsupported(
                    "DISTINCT only allowed with COUNT",
                    self.cur.start,
                ));
            }
            if matches!(arg, Expr::Star) && func != AggFn::ApproxDistinct {
                return Err(ParseError::unsupported(
                    "only COUNT can use *",
                    self.cur.start,
                ));
            }
        }

        // approx_count_distinct cannot use * (needs a column)
        if func == AggFn::ApproxDistinct && matches!(arg, Expr::Star) {
            return Err(ParseError::unsupported(
                "approx_count_distinct requires a column argument",
                self.cur.start,
            ));
        }

        self.parse_filtered(func, distinct, arg)
    }

    /// `func(arg)`, with the FILTER that may follow it.
    fn parse_filtered(&mut self, func: AggFn, distinct: bool, arg: Expr<'a>) -> PResult<Expr<'a>> {
        let arg = Box::new(match self.eat_ident_word("FILTER")? {
            true => self.parse_filter(arg)?,
            false => arg,
        });
        Ok(Expr::Agg {
            func,
            distinct,
            arg,
        })
    }

    /// `MEDIAN(x)`, `QUANTILE_CONT(x, f)` or `PERCENTILE_CONT(f) WITHIN GROUP (ORDER BY x)`.
    fn parse_quantile(&mut self, of: QuantileOf, written: QuantileAs) -> PResult<Expr<'a>> {
        self.bump()?;
        self.expect(TokKind::LParen)?;
        let refused = |at, msg| Err(ParseError::unsupported(msg, at));
        let at = self.cur.start;
        if self.eat_distinct()? {
            return refused(at, "DISTINCT only allowed with COUNT");
        }
        let half = Fraction { units: 5, scale: 1 };
        let (arg, fraction, written) = match written {
            QuantileAs::Median => (self.parse_value()?, half, written),
            QuantileAs::Call => {
                let arg = self.parse_expr_bp(0)?;
                self.expect(TokKind::Comma)?;
                (arg, self.parse_fraction()?, written)
            }
            QuantileAs::WithinGroup | QuantileAs::WithinGroupAsc => {
                let fraction = self.parse_fraction()?;
                self.expect(TokKind::RParen)?;
                self.expect_ident_word("WITHIN")?;
                self.expect(TokKind::KwGroup)?;
                self.expect(TokKind::LParen)?;
                self.expect(TokKind::KwOrder)?;
                self.expect(TokKind::KwBy)?;
                let arg = self.parse_expr_bp(0)?;
                if self.cur.kind == TokKind::KwDesc {
                    return refused(self.cur.start, "a quantile WITHIN GROUP of a DESC order");
                }
                let written = match self.eat(TokKind::KwAsc)? {
                    true => QuantileAs::WithinGroupAsc,
                    false => written,
                };
                (arg, fraction, written)
            }
        };
        self.expect(TokKind::RParen)?;
        let quantile = Quantile {
            of,
            fraction,
            written,
        };
        self.parse_filtered(AggFn::Quantile(quantile), false, arg)
    }

    fn parse_fraction(&mut self) -> PResult<Fraction> {
        let at = self.cur.start;
        let fraction = match self.parse_expr_bp(0)? {
            Expr::Param(param) => digits(&param.value.expr()),
            written => decimal_literal(&written),
        };
        (fraction.filter(|&(units, scale)| (0..=10i64.pow(scale.into())).contains(&units)))
            .map(|(units, scale)| Fraction { units, scale })
            .ok_or(ParseError::unsupported(
                "a quantile takes one number from 0 to 1, such as 0.9",
                at,
            ))
    }

    /// `(WHERE p)`, after an aggregate's `FILTER`, as the argument that is NULL on the rows `p`
    /// does not keep, which every aggregate leaves out: `CASE WHEN p THEN arg END`, of `*` a 1.
    fn parse_filter(&mut self, arg: Expr<'a>) -> PResult<Expr<'a>> {
        self.grow()?;
        self.expect(TokKind::LParen)?;
        self.expect(TokKind::KwWhere)?;
        let when = self.parse_value()?;
        self.expect(TokKind::RParen)?;
        let then = match arg {
            Expr::Star => Expr::Int(1),
            arg => arg,
        };
        Ok(Expr::Case {
            branches: vec![(when, then)],
            otherwise: None,
        })
    }

    /// `function`, or the window `function OVER (...)`, or `OVER name` of the WINDOW clause.
    fn parse_over(&mut self, function: Expr<'a>) -> PResult<Expr<'a>> {
        let mut after = self.lx.clone();
        let mut goes_on = |word| after.next().is_ok_and(|next| next.is(word));
        // One before a bracket is of the call around `function`: `LAST_VALUE(SUM(x) IGNORE NULLS)`.
        if (self.cur_is("ignore") || self.cur_is("respect")) && goes_on("nulls") && goes_on("over")
        {
            return Err(ParseError::unsupported(
                "IGNORE NULLS or RESPECT NULLS after a function's parentheses: write it inside \
                 them, as in LAST_VALUE(x IGNORE NULLS) OVER (ORDER BY y)",
                self.cur.start,
            ));
        }
        if !self.eat_ident_word("OVER")? {
            return Ok(function);
        }
        self.grow()?;
        let over = match self.is_name() {
            true => self.named_window()?,
            false => self.parse_window()?,
        };
        Ok(Expr::Window(Box::new(Window {
            frame: over.frame,
            ..Window::new(function, over.partition, over.order)
        })))
    }

    /// A copy of the window whose name the token is, whose nodes count as if written out.
    fn named_window(&mut self) -> PResult<Over<'a>> {
        let at = self.cur.start;
        let name = self.parse_ident()?;
        let named = (self.windows.iter()).find(|(own, _)| same_name(*own, name));
        let Some((_, over)) = named.cloned() else {
            return Err(ParseError::unsupported(
                "a window that the query's WINDOW clause does not name",
                at,
            ));
        };
        let keys = over.order.iter().map(|item| &item.expr);
        let nodes: usize = over.partition.iter().chain(keys).map(size).sum();
        for _ in 0..nodes {
            self.grow()?;
        }
        Ok(over)
    }

    /// `([PARTITION BY ...] [ORDER BY ...] [frame])`.
    pub(super) fn parse_window(&mut self) -> PResult<Over<'a>> {
        self.expect(TokKind::LParen)?;
        let partition = match self.eat_ident_word("PARTITION")? {
            true => {
                self.expect(TokKind::KwBy)?;
                self.parse_expr_list()?
            }
            false => Vec::new(),
        };
        let order = match self.eat(TokKind::KwOrder)? {
            true => {
                self.expect(TokKind::KwBy)?;
                self.parse_order_list()?
            }
            false => Vec::new(),
        };
        let unit = if self.eat_ident_word("ROWS")? {
            Some(FrameUnit::Rows)
        } else if self.eat_ident_word("RANGE")? {
            Some(FrameUnit::Range)
        } else {
            None
        };
        let frame = if let Some(unit) = unit {
            let at = self.cur.start;
            let (start, end) = match self.eat(TokKind::KwBetween)? {
                true => {
                    let start = self.parse_frame_bound()?;
                    self.expect(TokKind::KwAnd)?;
                    (start, self.parse_frame_bound()?)
                }
                false => (self.parse_frame_bound()?, FrameBound::CurrentRow),
            };
            if ends_before(start, end) {
                let msg = "a window's frame that ends before it starts";
                return Err(self.lx.not_sql(msg, at, at));
            }
            Some(WindowFrame { unit, start, end })
        } else {
            None
        };
        self.expect(TokKind::RParen)?;
        Ok(Over {
            partition,
            order,
            frame,
        })
    }

    /// `UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`, `n FOLLOWING` or
    /// `UNBOUNDED FOLLOWING`.
    fn parse_frame_bound(&mut self) -> PResult<FrameBound> {
        let at = self.cur.start;
        if self.eat_ident_word("CURRENT")? {
            self.expect_ident_word("ROW")?;
            return Ok(FrameBound::CurrentRow);
        }
        let rows = match self.eat_ident_word("UNBOUNDED")? {
            true => None,
            false => Some(self.parse_rows()?),
        };
        Ok(match (rows, self.eat_ident_word("PRECEDING")?) {
            (None, true) => FrameBound::UnboundedPreceding,
            (Some(rows), true) => FrameBound::Preceding(rows),
            (None, false) if self.eat_ident_word("FOLLOWING")? => FrameBound::UnboundedFollowing,
            (Some(rows), false) if self.eat_ident_word("FOLLOWING")? => FrameBound::Following(rows),
            _ => {
                return Err(ParseError::unsupported(
                    "expected PRECEDING or FOLLOWING",
                    at,
                ))
            }
        })
    }

    fn parse_type(&mut self) -> PResult<CastType<'a>> {
        let name = self.parse_ident()?;
        self.type_named(name)
    }

    /// The type `name` begins, whose other words are read: `DOUBLE PRECISION` is `DOUBLE`.
    fn type_named(&mut self, Ident(name): Ident<'a>) -> PResult<CastType<'a>> {
        let mut to = CastType::named(name);
        match to.kind {
            CastKind::Double if name.eq_ignore_ascii_case("double") => {
                self.eat_ident_word("precision")?;
            }
            CastKind::Decimal { .. } if self.eat(TokKind::LParen)? => {
                to.kind = self.parse_decimal()?;
            }
            CastKind::Timestamp { utc: false } if name.eq_ignore_ascii_case("timestamp") => {
                let with = self.eat_ident_word("with")?;
                if with || self.eat_ident_word("without")? {
                    self.expect_ident_word("time")?;
                    self.expect_ident_word("zone")?;
                }
                if with {
                    to = CastType::named("timestamp with time zone");
                }
            }
            _ => {}
        }
        Ok(to)
    }

    /// `10, 2)` or `10)`, of a DECIMAL whose bracket is open.
    fn parse_decimal(&mut self) -> PResult<CastKind> {
        let at = self.cur.start;
        let digits = self.parse_u64()?;
        let scale = match self.eat(TokKind::Comma)? {
            true => self.parse_u64()?,
            false => 0,
        };
        self.expect(TokKind::RParen)?;
        match (u8::try_from(digits), u8::try_from(scale)) {
            (Ok(digits @ 1..=38), Ok(scale)) if scale <= digits => {
                Ok(CastKind::Decimal { digits, scale })
            }
            _ => Err(ParseError::unsupported(
                "a DECIMAL but of 1 to 38 digits, no more of them after its point",
                at,
            )),
        }
    }

    /// `CASE WHEN p THEN x ... [ELSE y] END`, from its `CASE`. `CASE value WHEN x THEN ...` is
    /// read as `CASE WHEN value = x THEN ...`.
    fn parse_case(&mut self) -> PResult<Expr<'a>> {
        self.expect(TokKind::KwCase)?;
        let value = match self.cur.kind {
            TokKind::KwWhen => None,
            TokKind::KwElse | TokKind::KwEnd => return Err(self.no_when()),
            _ => Some(self.parse_case_value()?),
        };
        let mut branches = Vec::new();
        while self.eat(TokKind::KwWhen)? {
            self.grow()?;
            let when = match &value {
                None => self.parse_value()?,
                Some((value, size)) => {
                    // Each branch holds a copy, whose nodes count as if written out.
                    for _ in 1..*size {
                        self.grow()?;
                    }
                    Expr::compare(CmpOp::Eq, value.clone(), self.parse_expr_bp(0)?)
                }
            };
            self.expect(TokKind::KwThen)?;
            branches.push((when, self.parse_value()?));
        }
        if branches.is_empty() {
            return Err(self.no_when());
        }
        let otherwise = if self.eat(TokKind::KwElse)? {
            Some(Box::new(self.parse_value()?))
        } else {
            None
        };
        self.expect(TokKind::KwEnd)?;
        Ok(Expr::Case {
            branches,
            otherwise,
        })
    }

    /// A `CASE` with no `WHEN` where the token is. At its `ELSE` or `END` no SQL has one: neither
    /// word is part of a value. At any other token the value may go on in SQL this parser does
    /// not read, `CASE a COLLATE nocase WHEN ...`.
    fn no_when(&self) -> ParseError {
        let (msg, at) = ("CASE needs a WHEN", self.cur.start);
        match self.cur.kind {
            TokKind::KwElse | TokKind::KwEnd => self.lx.not_sql(msg, at, at),
            _ => ParseError::unsupported(msg, at),
        }
    }

    /// The value a `CASE` compares with each `WHEN`'s, and how many nodes it is. One with a
    /// subquery is refused: each branch's copy would be the same numbered query.
    fn parse_case_value(&mut self) -> PResult<(Expr<'a>, usize)> {
        let (at, subqueries) = (self.cur.start, self.subqueries);
        let value = self.parse_expr_bp(0)?;
        if self.subqueries != subqueries {
            return Err(ParseError::unsupported(
                "CASE of a subquery's value is not supported",
                at,
            ));
        }
        let size = size(&value);
        Ok((value, size))
    }

    /// What follows `name(`, up to its `)`: `extract(unit FROM expr)` as `extract('unit', expr)`,
    /// `position(found IN text)` as `strpos(text, found)`, `substring(text FROM start FOR length)`
    /// as with commas, `trim(LEADING found FROM text)` as `ltrim(text, found)`, `ifnull(a, b)` as
    /// `coalesce(a, b)`, and `if(predicate, then, otherwise)` as the `CASE` it is.
    pub(super) fn parse_call(&mut self, name: Ident<'a>) -> PResult<Expr<'a>> {
        let is = |function: &str| name.0.eq_ignore_ascii_case(function);
        if is("if") {
            let when = self.parse_value()?;
            self.expect(TokKind::Comma)?;
            let then = self.parse_value()?;
            self.expect(TokKind::Comma)?;
            return Ok(Expr::Case {
                branches: vec![(when, then)],
                otherwise: Some(Box::new(self.parse_value()?)),
            });
        }
        if is("extract") && matches!(self.cur.kind, TokKind::Ident | TokKind::Quoted) {
            let unit = Expr::Str(self.parse_ident()?.0.into());
            self.expect(TokKind::KwFrom)?;
            let args = vec![unit, self.parse_expr_bp(0)?];
            return Ok(Expr::call(name.0, args));
        }
        if is("trim") {
            return self.parse_trim(name);
        }
        let mut args = match self.cur.kind {
            TokKind::RParen => Vec::new(),
            // Its IN is no condition's.
            _ if is("position") => vec![self.parse_expr_bp(0)?],
            _ => self.parse_expr_list()?,
        };
        if is("ifnull") && args.len() == 2 {
            return Ok(Expr::coalesce(args));
        }
        if is("position") && self.eat(TokKind::KwIn)? {
            args.insert(0, self.parse_expr_bp(0)?);
            return Ok(Expr::strpos(args));
        }
        if is("substring") && self.eat(TokKind::KwFrom)? {
            args.push(self.parse_expr_bp(0)?);
            if self.eat_ident_word("for")? {
                args.push(self.parse_expr_bp(0)?);
            }
        }
        self.parse_nulls(Expr::call(name.0, args))
    }

    /// `call` with the `IGNORE NULLS` or the `RESPECT NULLS` that may follow its last argument, as
    /// is without either. It respects them unless told not to.
    fn parse_nulls(&mut self, mut call: Expr<'a>) -> PResult<Expr<'a>> {
        use Function::{FirstValue, Lag, LastValue, Lead};
        let Expr::Call {
            function: Some(function @ (FirstValue | Lag | LastValue | Lead)),
            ..
        } = &mut call
        else {
            return Ok(call);
        };
        let at = self.cur.start;
        if self.eat_ident_word("ignore")? {
            *function = (function.of_present())
                .ok_or_else(|| ParseError::unsupported("a LAG or LEAD with IGNORE NULLS", at))?;
        } else if !self.eat_ident_word("respect")? {
            return Ok(call);
        }
        self.expect_ident_word("nulls")?;
        Ok(call)
    }

    pub(super) fn parse_expr_list(&mut self) -> PResult<Vec<Expr<'a>>> {
        let mut xs = Vec::new();
        loop {
            xs.push(self.parse_value()?);
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        Ok(xs)
    }
}

/// The quantile a call of `name` is, if any.
fn quantile_named(name: &str) -> Option<(QuantileOf, QuantileAs)> {
    use {QuantileAs::*, QuantileOf::*};
    const ALL: [(&str, QuantileOf, QuantileAs); 5] = [
        ("median", Continuous, Median),
        ("quantile_cont", Continuous, Call),
        ("quantile_disc", Discrete, Call),
        ("percentile_cont", Continuous, WithinGroup),
        ("percentile_disc", Discrete, WithinGroup),
    ];
    (ALL.into_iter())
        .find(|(own, ..)| own.eq_ignore_ascii_case(name))
        .map(|(_, of, written)| (of, written))
}

/// Whether DuckDB's parser refuses a frame from `start` to `end` as one that ends before it starts.
/// It goes by the kinds of the bounds: `BETWEEN 3 PRECEDING AND 5 PRECEDING` is a frame of no rows.
fn ends_before(start: FrameBound, end: FrameBound) -> bool {
    use FrameBound::{CurrentRow, Following, Preceding, UnboundedFollowing, UnboundedPreceding};
    matches!(
        (start, end),
        (UnboundedFollowing, _)
            | (_, UnboundedPreceding)
            | (CurrentRow | Following(_), Preceding(_))
            | (Following(_), CurrentRow)
    )
}
