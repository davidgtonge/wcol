//! Conditions: OR, AND, comparisons, and the subqueries they test.

use super::super::fold::is_number;
use super::*;
use wcol_predicate::CmpOp;

impl<'a> Parser<'a> {
    /// `p [OR p ...]`, each `p` a conjunction: AND binds tighter than OR.
    pub(super) fn parse_or_predicate(&mut self) -> PResult<Expr<'a>> {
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
        if self.eat_ident_word("exists")? {
            self.expect(TokKind::LParen)?;
            let query = self.parse_subquery()?;
            return Ok(Expr::Exists {
                query,
                negated: false,
            });
        }
        if self.cur.kind == TokKind::LParen {
            if let Some(nested) = self.parse_nested_predicate()? {
                return Ok(nested);
            }
        }
        // <expr> then [NOT] LIKE <pat> | [NOT] IN (list) | [NOT] BETWEEN | IS [NOT] NULL | <cmp> <expr>
        let left = self.parse_expr_bp(0)?;

        if self.eat(TokKind::KwIs)? {
            let negated = self.eat(TokKind::KwNot)?;
            if negated && self.eat(TokKind::KwDistinct)? {
                self.expect(TokKind::KwFrom)?;
                let right = self.parse_expr_bp(0)?;
                return Ok(Expr::NotDistinct {
                    left: Box::new(left),
                    right: Box::new(right),
                });
            }
            self.expect(TokKind::KwNull)?;
            return Ok(Expr::IsNull {
                left: Box::new(left),
                negated,
            });
        }

        let mut neg = false;
        if self.cur.kind == TokKind::KwNot {
            self.bump()?;
            neg = true;
        }

        // LIKE / NOT LIKE
        if self.cur.kind == TokKind::KwLike {
            self.bump()?;
            let pat = self.parse_expr_bp(0)?;
            // DuckDB's function of a LIKE with an escape character.
            if self.eat_ident_word("escape")? {
                let args = vec![left, pat, self.parse_expr_bp(0)?];
                return Ok(matched("like_escape", args, neg));
            }
            return Ok(Expr::Like {
                left: Box::new(left),
                pattern: Box::new(pat),
                negated: neg,
            });
        }

        // IN / NOT IN (list), or (SELECT ...)
        if self.cur.kind == TokKind::KwIn {
            self.bump()?;
            self.expect(TokKind::LParen)?;
            if self.opens_query()? {
                return Ok(Expr::InQuery {
                    left: Box::new(left),
                    query: self.parse_subquery()?,
                    negated: neg,
                });
            }
            let values = self.parse_expr_list()?;
            self.expect(TokKind::RParen)?;
            return Ok(Expr::In {
                left: Box::new(left),
                values,
                negated: neg,
            });
        }
        // BETWEEN / NOT BETWEEN: its AND is its own, so its bounds are expressions.
        if self.eat(TokKind::KwBetween)? {
            let low = self.parse_expr_bp(0)?;
            self.expect(TokKind::KwAnd)?;
            let high = self.parse_expr_bp(0)?;
            return Ok(Expr::Between {
                left: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
                negated: neg,
            });
        }
        // ILIKE, GLOB, SIMILAR TO and `~` (`!~` its NOT), as the functions DuckDB names them,
        // `~` since its 2.0 the one that matches anywhere in the text.
        let function = if self.eat_ident_word("ilike")? {
            Some("~~*")
        } else if self.eat_ident_word("glob")? {
            Some("~~~")
        } else if self.eat_ident_word("similar")? {
            self.expect_ident_word("to")?;
            Some("regexp_full_match")
        } else if !neg && matches!(self.cur.kind, TokKind::Tilde | TokKind::NotTilde) {
            neg = self.cur.kind == TokKind::NotTilde;
            self.bump()?;
            Some("regexp_matches")
        } else {
            None
        };
        if let Some(name) = function {
            let args = vec![left, self.parse_expr_bp(0)?];
            return Ok(matched(name, args, neg));
        }
        if neg {
            return Err(ParseError::unsupported(
                "expected LIKE, ILIKE, GLOB, SIMILAR TO, IN or BETWEEN after NOT",
                self.cur.start,
            ));
        }

        // Comparisons
        let op = match self.cur.kind {
            TokKind::Eq => CmpOp::Eq,
            TokKind::Ne => CmpOp::NotEq,
            TokKind::Lt => CmpOp::Lt,
            TokKind::Le => CmpOp::LtEq,
            TokKind::Gt => CmpOp::Gt,
            TokKind::Ge => CmpOp::GtEq,
            // A value no operator follows is a predicate of its own: `regexp_matches(URL, 'x')`.
            _ if stands_alone(&left) => return Ok(left),
            _ => {
                return Err(ParseError::unsupported(
                    "expected comparison operator",
                    self.cur.start,
                ))
            }
        };
        self.bump()?;
        let right = self.parse_expr_bp(0)?;
        Ok(Expr::Compare {
            op,
            left: Box::new(left),
            right: Box::new(right),
        })
    }

    /// `( p AND ... )` as a predicate, or `None`, with the parser where it was, when the
    /// parenthesis opens an expression instead (`(a + 1) = 2`). An expression parsed after a
    /// failed attempt tries none of its own, so nesting costs at most its depth in passes.
    fn parse_nested_predicate(&mut self) -> PResult<Option<Expr<'a>>> {
        let (at, cur, depth, nodes) = (self.lx.i, self.cur, self.depth, self.nodes);
        let subqueries = self.subqueries;
        self.depth += 1;
        let nested = if self.depth > MAX_EXPR_DEPTH {
            None
        } else {
            self.bump()?;
            self.parse_or_predicate()
                .and_then(|predicate| self.expect(TokKind::RParen).map(|_| predicate))
                .ok()
                // A value alone may be an operand, as in `(length(URL)) > 2`: it is read as an
                // expression, a predicate where no operator follows it.
                .filter(|predicate| !stands_alone(predicate))
        };
        self.depth = depth;
        if nested.is_none() {
            (self.lx.i, self.cur, self.nodes) = (at, cur, nodes);
            self.subqueries = subqueries;
        }
        Ok(nested)
    }

    /// Whether what follows a `(` is a query through its `)`, which may begin with queries in
    /// brackets of their own: `(SELECT 1) EXCEPT SELECT 2`, but not `(SELECT 1) + 1`.
    pub(super) fn opens_query(&mut self) -> PResult<bool> {
        let (at, cur) = (self.lx.i, self.cur);
        let opens = self.skip_query();
        (self.lx.i, self.cur) = (at, cur);
        opens
    }

    /// Whether a query begins here, its leading brackets each closed where a query goes on or
    /// ends, with the parser moved past the last of them.
    fn skip_query(&mut self) -> PResult<bool> {
        let mut leading = 0;
        while self.eat(TokKind::LParen)? {
            leading += 1;
        }
        if self.cur.kind != TokKind::KwSelect && !self.cur_is("with") {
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
        })
    }
}

/// Whether `expr`, which no operator follows, may be a condition: a function, or a number.
fn stands_alone(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Call { .. }) || is_number(expr)
}

/// The function `name` of `args`, a pattern's match, or its NOT.
fn matched<'a>(name: &'a str, args: Vec<Expr<'a>>, negated: bool) -> Expr<'a> {
    let name = Ident(name);
    let call = Expr::Call { name, args };
    match negated {
        true => Expr::Not(Box::new(call)),
        false => call,
    }
}
