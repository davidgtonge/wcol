//! Conditions: OR, AND, comparisons, and the subqueries they test. A condition is a value too,
//! and a value a condition: the planner says which one of them can be.

use super::*;
use wcol_predicate::CmpOp;

impl<'a> Parser<'a> {
    /// `p [OR p ...]`, each `p` a conjunction, as AND binds tighter than OR: or one value.
    pub(super) fn parse_value(&mut self) -> PResult<Expr<'a>> {
        let mut left = self.parse_and_predicate()?;
        while self.eat(TokKind::KwOr)? {
            self.grow()?;
            let right = self.parse_and_predicate()?;
            left = Expr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    pub(super) fn parse_and_predicate(&mut self) -> PResult<Expr<'a>> {
        let mut left = self.parse_predicate()?;
        while self.cur.kind == TokKind::KwAnd {
            self.bump()?;
            self.grow()?;
            let right = self.parse_predicate()?;
            left = Expr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    /// `NOT p`, `EXISTS (SELECT ...)`, or an expression and what tests it, if anything does.
    pub(super) fn parse_predicate(&mut self) -> PResult<Expr<'a>> {
        // `NOT p` binds tighter than AND: `NOT a = 1 AND b = 2` negates only `a = 1`.
        if self.eat(TokKind::KwNot)? {
            self.grow()?;
            return Ok(match self.deeper(Self::parse_predicate)? {
                Expr::Exists { query, negated } => Expr::Exists {
                    query,
                    negated: !negated,
                },
                negated => Expr::Not(Box::new(negated)),
            });
        }
        if self.cur_is("exists") && self.calls() {
            self.bump()?;
            self.expect(TokKind::LParen)?;
            let query = self.parse_subquery()?;
            return Ok(Expr::Exists {
                query,
                negated: false,
            });
        }
        let left = self.parse_expr_bp(0)?;

        if self.eat(TokKind::KwIs)? {
            return self.parse_is(left);
        }
        let negated = self.eat(TokKind::KwNot)?;
        if self.eat(TokKind::KwLike)? {
            return self.parse_like(left, negated);
        }
        if self.eat(TokKind::KwIn)? {
            return self.parse_in(left, negated);
        }
        if self.eat(TokKind::KwBetween)? {
            return self.parse_between(left, negated);
        }
        // As the functions DuckDB names them.
        let function = if self.eat_ident_word("ilike")? {
            Some("~~*")
        } else if self.eat_ident_word("glob")? {
            Some("~~~")
        } else if self.eat_ident_word("similar")? {
            self.expect_ident_word("to")?;
            Some("regexp_full_match")
        } else {
            None
        };
        if let Some(name) = function {
            let args = vec![left, self.parse_expr_bp(0)?];
            return Ok(matched(name, args, negated));
        }
        if negated {
            return Err(ParseError::unsupported(
                "expected LIKE, ILIKE, GLOB, SIMILAR TO, IN or BETWEEN after NOT",
                self.cur.start,
            ));
        }
        self.parse_comparison(left)
    }

    /// What follows `left IS`: `[NOT] NULL`, `[NOT] TRUE`, `[NOT] FALSE` or `[NOT] DISTINCT FROM
    /// <expr>`.
    fn parse_is(&mut self, left: Expr<'a>) -> PResult<Expr<'a>> {
        let negated = self.eat(TokKind::KwNot)?;
        if self.eat(TokKind::KwDistinct)? {
            self.expect(TokKind::KwFrom)?;
            return Ok(Expr::distinct(left, self.parse_expr_bp(0)?, negated));
        }
        // As DuckDB, which casts what it tests: a NULL is neither.
        let truth = match self.cur.kind {
            TokKind::KwTrue => Some(true),
            TokKind::KwFalse => Some(false),
            _ => None,
        };
        if let Some(truth) = truth {
            self.bump()?;
            let left = Expr::cast(left, "BOOLEAN");
            return Ok(Expr::distinct(left, Expr::truth(truth), !negated));
        }
        self.expect(TokKind::KwNull)?;
        Ok(Expr::IsNull {
            left: Box::new(left),
            negated,
        })
    }

    /// What follows `left [NOT] LIKE`: its pattern, and an escape character if it has one.
    fn parse_like(&mut self, left: Expr<'a>, negated: bool) -> PResult<Expr<'a>> {
        let pattern = self.parse_expr_bp(0)?;
        if self.eat_ident_word("escape")? {
            let args = vec![left, pattern, self.parse_expr_bp(0)?];
            return Ok(matched("like_escape", args, negated));
        }
        Ok(Expr::Like {
            left: Box::new(left),
            pattern: Box::new(pattern),
            negated,
        })
    }

    /// What follows `left [NOT] IN`: a list, or a query.
    fn parse_in(&mut self, left: Expr<'a>, negated: bool) -> PResult<Expr<'a>> {
        self.expect(TokKind::LParen)?;
        let left = Box::new(left);
        if self.opens_query()? {
            return Ok(Expr::InQuery {
                left,
                query: self.parse_subquery()?,
                negated,
            });
        }
        let values = self.parse_expr_list()?;
        self.expect(TokKind::RParen)?;
        Ok(Expr::In {
            left,
            values,
            negated,
        })
    }

    /// What follows `left [NOT] BETWEEN`. Its AND is its own, so its bounds are expressions.
    fn parse_between(&mut self, left: Expr<'a>, negated: bool) -> PResult<Expr<'a>> {
        let low = self.parse_expr_bp(0)?;
        self.expect(TokKind::KwAnd)?;
        let high = self.parse_expr_bp(0)?;
        Ok(Expr::Between {
            left: Box::new(left),
            low: Box::new(low),
            high: Box::new(high),
            negated,
        })
    }

    /// `left`, compared with what follows it if an operator does.
    fn parse_comparison(&mut self, left: Expr<'a>) -> PResult<Expr<'a>> {
        let op = match self.cur.kind {
            // DuckDB's `~`, since its 2.0 the function that matches anywhere in the text.
            tilde @ (TokKind::Tilde | TokKind::NotTilde) => {
                self.bump()?;
                let negated = tilde == TokKind::NotTilde;
                let args = vec![left, self.parse_expr_bp(0)?];
                return Ok(matched("regexp_matches", args, negated));
            }
            TokKind::Eq => CmpOp::Eq,
            TokKind::Ne => CmpOp::NotEq,
            TokKind::Lt => CmpOp::Lt,
            TokKind::Le => CmpOp::LtEq,
            TokKind::Gt => CmpOp::Gt,
            TokKind::Ge => CmpOp::GtEq,
            _ => return Ok(left),
        };
        self.bump()?;
        let right = self.parse_expr_bp(0)?;
        Ok(Expr::compare(op, left, right))
    }

    /// Whether what follows a `(` is a query through its `)`, which may begin with queries in
    /// brackets of their own: `(SELECT 1) EXCEPT SELECT 2`, but not `(SELECT 1) + 1`.
    pub(super) fn opens_query(&self) -> PResult<bool> {
        self.clone().skip_query()
    }

    /// Whether a query begins here, its leading brackets each closed where a query goes on or
    /// ends, with the parser moved past the last of them.
    fn skip_query(&mut self) -> PResult<bool> {
        let mut leading = 0;
        while self.eat(TokKind::LParen)? {
            leading += 1;
        }
        if self.cur.kind != TokKind::KwSelect && !self.cur_is("with") && !self.at_values() {
            return Ok(false);
        }
        let mut open = leading;
        while leading > 0 {
            match self.cur.kind {
                TokKind::Eof => return Ok(false),
                TokKind::LParen => open += 1,
                TokKind::RParen => open -= 1,
                _ => {}
            }
            self.bump()?;
            if open < leading {
                leading = open;
                let ends = matches!(
                    self.cur.kind,
                    TokKind::RParen | TokKind::KwOrder | TokKind::KwLimit | TokKind::KwOffset
                );
                if !ends
                    && !["union", "intersect", "except"]
                        .iter()
                        .any(|op| self.cur_is(op))
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// A subquery after its `(`, through its `)`, numbered as it closes.
    pub(super) fn parse_subquery(&mut self) -> PResult<Subquery<'a>> {
        let query = self.deeper(Self::parse_select)?;
        self.expect(TokKind::RParen)?;
        Ok(Subquery {
            id: self.close()?,
            query: Box::new(query),
            most: None,
        })
    }
}

/// The function `name` of `args`, a pattern's match, or its NOT.
fn matched<'a>(name: &'a str, args: Vec<Expr<'a>>, negated: bool) -> Expr<'a> {
    let call = Expr::call(name, args);
    match negated {
        true => Expr::Not(Box::new(call)),
        false => call,
    }
}
