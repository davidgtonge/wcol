//! Queries: set operations, a SELECT and its clauses, FROM and its joins, WITH.

use super::super::lower::same_name;
use super::*;
use wcol_exec::program::types::KeyOrder;

impl<'a> Parser<'a> {
    /// `[WITH ...] select [op select ...] [ORDER BY ...] [LIMIT ...]`: a query, INTERSECT binding
    /// tighter than UNION and EXCEPT, and its ORDER BY and LIMIT the whole set operation's.
    pub(super) fn parse_select(&mut self) -> PResult<Written<'a>> {
        let outer = std::mem::take(&mut self.windows);
        let query = self.parse_own_select()?;
        self.windows = outer;
        Ok(query)
    }

    fn parse_own_select(&mut self) -> PResult<Written<'a>> {
        let with = self.parse_with()?;
        let mut query = self.parse_intersection()?;
        while let Some(op) = self.parse_set_op(&[SetOpKind::Union, SetOpKind::Except])? {
            let right = self.parse_intersection()?;
            query = self.set_operation(op, query, right)?;
        }
        query.from.with = with;
        let keys = std::mem::take(&mut self.distinct_on);
        if self.cur.kind == TokKind::KwOrder {
            self.bump()?;
            self.expect(TokKind::KwBy)?;
            let at = self.cur.start;
            query.order_by = match self.eat_ident_word("all")? {
                true => {
                    let order = self.parse_direction()?;
                    by_all::order(&query, order).map_err(|msg| ParseError::unsupported(msg, at))?
                }
                false => {
                    let keys = self.parse_order_list()?;
                    self.check_keys(at, keys.iter().map(|key| &key.expr))?;
                    keys
                }
            };
        }
        self.keep_first_of(&mut query, keys)?;
        // `LIMIT n OFFSET m` or `OFFSET m LIMIT n`, each at most once, or in the standard's words
        // `OFFSET m ROWS FETCH FIRST n ROWS ONLY`.
        loop {
            if self.cur.kind == TokKind::KwOffset && query.offset.is_none() {
                self.bump()?;
                query.offset = Some(self.parse_rows()?);
                self.eat_rows()?;
            } else if self.cur.kind == TokKind::KwLimit && query.limit.is_none() {
                self.bump()?;
                query.limit = Some(self.parse_rows()?);
            } else if query.limit.is_none() && self.eat_ident_word("fetch")? {
                if !self.eat_ident_word("first")? && !self.eat_ident_word("next")? {
                    return Err(self.fetch_error());
                }
                let counted = self.cur.kind == TokKind::Int || self.at_param();
                query.limit = Some(if counted { self.parse_rows()? } else { 1 });
                if !self.eat_rows()? || !self.eat_ident_word("only")? {
                    return Err(self.fetch_error());
                }
            } else {
                break;
            }
        }
        Ok(query)
    }

    fn eat_rows(&mut self) -> PResult<bool> {
        Ok(self.eat_ident_word("rows")? || self.eat_ident_word("row")?)
    }

    fn fetch_error(&self) -> ParseError {
        ParseError::unsupported("FETCH takes FIRST n ROWS ONLY", self.cur.start)
    }

    /// `operand [INTERSECT operand ...]`.
    fn parse_intersection(&mut self) -> PResult<Written<'a>> {
        let mut query = self.parse_operand()?;
        while let Some(op) = self.parse_set_op(&[SetOpKind::Intersect])? {
            let right = self.parse_operand()?;
            query = self.set_operation(op, query, right)?;
        }
        Ok(query)
    }

    /// `select`, or `(query)`: read as `SELECT * FROM (query)` where it has clauses that a set
    /// operation, or what follows it, would take for their own.
    fn parse_operand(&mut self) -> PResult<Written<'a>> {
        if self.at_values() {
            let rows = self.parse_values()?;
            return Ok(Written::plain(vec![Expr::Star], rows));
        }
        if self.cur.kind != TokKind::LParen {
            return self.parse_select_core();
        }
        self.bump()?;
        let query = self.deeper(Self::parse_select)?;
        self.expect(TokKind::RParen)?;
        let cut = query.limit.is_some() || query.offset.is_some();
        if !cut && query.order_by.is_empty() && query.from.with.is_empty() {
            return Ok(query);
        }
        let source = Source::Nested {
            id: self.close()?,
            query: Box::new(query),
            columns: Vec::new(),
        };
        Ok(Written::plain(vec![Expr::Star], source))
    }

    /// Whether a `VALUES (value, ...), ...` begins here.
    pub(super) fn at_values(&self) -> bool {
        let opens = |next: Tok<'_>| next.kind == TokKind::LParen;
        self.cur_is("values") && self.peek().is_some_and(opens)
    }

    /// `VALUES (value, ...), ...`, read as `(SELECT * FROM` its rows`)`.
    fn parse_values(&mut self) -> PResult<Source<'a>> {
        self.expect_ident_word("values")?;
        let mut rows: Vec<Vec<Expr<'a>>> = Vec::new();
        loop {
            let at = self.cur.start;
            self.expect(TokKind::LParen)?;
            let row = self.parse_expr_list()?;
            self.expect(TokKind::RParen)?;
            if rows.first().is_some_and(|first| first.len() != row.len()) {
                let why = "VALUES of rows with different numbers of values";
                return Err(ParseError::unsupported(why, at));
            }
            rows.push(row);
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        self.made(MadeRows::Values(rows))
    }

    /// `(SELECT * FROM rows)`.
    fn made(&mut self, rows: MadeRows<'a>) -> PResult<Source<'a>> {
        Ok(Source::Nested {
            id: self.close()?,
            query: Box::new(Written::plain(vec![Expr::Star], Source::Made(rows))),
            columns: Vec::new(),
        })
    }

    /// The call of `name`, its bracket next, as a table: `generate_series(...)`, `range(...)` or
    /// UNNEST of one.
    fn parse_table_call(&mut self, name: Ident<'a>, at: usize) -> PResult<Source<'a>> {
        self.expect(TokKind::LParen)?;
        let call = self.parse_call(name)?;
        self.expect(TokKind::RParen)?;
        let other = "a table function but generate_series, range and UNNEST of one";
        let series = Series::of(&call).ok_or_else(|| ParseError::unsupported(other, at))?;
        self.made(MadeRows::Series(series))
    }

    /// `op [ALL | DISTINCT]`, if the token is one of `ops`; ALL but of a UNION is refused.
    fn parse_set_op(&mut self, ops: &[SetOpKind]) -> PResult<Option<SetOpKind>> {
        let word = |op: &SetOpKind| match op {
            SetOpKind::Union | SetOpKind::UnionAll => "union",
            SetOpKind::Intersect => "intersect",
            SetOpKind::Except => "except",
        };
        let Some(&op) = ops.iter().find(|op| self.cur_is(word(op))) else {
            return Ok(None);
        };
        if !self.distinct_on.is_empty() {
            return Err(self.first_of_operand());
        }
        self.bump()?;
        let at = self.cur.start;
        if !self.eat_ident_word("all")? {
            self.eat(TokKind::KwDistinct)?;
            return Ok(Some(op));
        }
        match op {
            SetOpKind::Union | SetOpKind::UnionAll => Ok(Some(SetOpKind::UnionAll)),
            SetOpKind::Intersect | SetOpKind::Except => Err(ParseError::unsupported(
                "INTERSECT ALL and EXCEPT ALL are not supported",
                at,
            )),
        }
    }

    /// `left op right`, read as `SELECT * FROM (left op right)`.
    fn set_operation(
        &mut self,
        op: SetOpKind,
        left: Written<'a>,
        right: Written<'a>,
    ) -> PResult<Written<'a>> {
        self.set_operations += 1;
        if self.set_operations >= MAX_OPERANDS {
            return Err(ParseError::unsupported(
                "set operations of more than 32 queries",
                self.cur.start,
            ));
        }
        let mut operands = operands(op, left);
        operands.extend(self::operands(op, right));
        let source = Source::SetOp(SetOp { op, operands });
        Ok(Written::plain(vec![Expr::Star], source))
    }

    /// `SELECT ... [FROM source ...] [WHERE ...] [GROUP BY ...] [HAVING ...] [WINDOW ...]
    /// [QUALIFY ...]`, its source a name, a nested query or a join of them; one row without FROM.
    fn parse_select_core(&mut self) -> PResult<Written<'a>> {
        self.expect(TokKind::KwSelect)?;
        self.windows = self.windows_ahead()?;
        let mut distinct = self.eat_distinct()?;
        let keys = match distinct {
            true => self.parse_distinct_on()?,
            false => Vec::new(),
        };
        distinct &= keys.is_empty();
        let mut select = self.parse_select_list()?;
        let at = self.cur.start;
        let reads = self.eat(TokKind::KwFrom)?;
        if !reads && select.iter().any(|item| item.expr.is_star()) {
            return Err(ParseError::unsupported("a * without FROM", at));
        }
        let (source, alias) = match reads {
            true => self.parse_from()?,
            false => match Series::take(&mut select) {
                Some(series) => (self.made(MadeRows::Series(series))?, None),
                None => (Source::OneRow, None),
            },
        };
        let where_ = if self.cur.kind == TokKind::KwWhere {
            self.bump()?;
            Some(self.parse_value()?)
        } else {
            None
        };
        let (mut group_by, mut sets) = (Vec::new(), Vec::new());
        let mut grouped_all = None;
        if self.cur.kind == TokKind::KwGroup {
            self.bump()?;
            self.expect(TokKind::KwBy)?;
            let at = self.cur.start;
            if self.eat_ident_word("all")? {
                grouped_all = Some(at);
            } else {
                sets = self.parse_group_by(&mut group_by)?;
                self.check_keys(at, &group_by)?;
            }
        }
        let having = if self.cur.kind == TokKind::KwHaving {
            self.bump()?;
            Some(self.parse_value()?)
        } else {
            None
        };
        self.parse_windows()?;
        let qualify = match self.eat_ident_word("QUALIFY")? {
            true => Some(self.parse_value()?),
            false => None,
        };
        // As in DuckDB, an ORDER BY does not have them.
        self.windows.clear();
        let clauses = [&where_, &having, &qualify].iter().any(|one| one.is_some())
            || !group_by.is_empty()
            || grouped_all.is_some();
        if !reads && source != Source::OneRow && clauses {
            // DuckDB runs them before it unnests, over one row.
            let why = "UNNEST in a SELECT without FROM with WHERE, GROUP BY, HAVING or QUALIFY";
            return Err(ParseError::unsupported(why, at));
        }
        if let Some(at) = grouped_all {
            let all = by_all::keys(&select).map_err(|msg| ParseError::unsupported(msg, at))?;
            // Groups are distinct rows already, and so is an aggregate's one.
            distinct &= !all.grouped;
            group_by = all.keys;
        }
        self.distinct_on = keys;
        Ok(Query {
            distinct,
            select,
            alias,
            where_,
            group_by,
            sets,
            having,
            qualify,
            ..Written::plain(Vec::new(), source)
        })
    }

    /// What follows GROUP BY: its keys, onto `keys`, and the sets of them its GROUPING SETS,
    /// ROLLUPs and CUBEs make, by their places there, several making each pair of their sets; none
    /// of a plain list of keys.
    fn parse_group_by(&mut self, keys: &mut Vec<Expr<'a>>) -> PResult<Vec<Vec<usize>>> {
        let mut plain = true;
        let mut sets: Vec<Vec<usize>> = vec![Vec::new()];
        loop {
            let each = match self.parse_sets(keys)? {
                Some(each) => {
                    plain = false;
                    each
                }
                None => {
                    keys.push(self.parse_value()?);
                    vec![vec![keys.len() - 1]]
                }
            };
            self.check_sets(sets.len() * each.len())?;
            let pairs =
                (sets.iter()).flat_map(|set| each.iter().map(|more| [&set[..], more].concat()));
            sets = pairs.collect();
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        if plain {
            sets.clear();
        }
        // Each is an operand of a UNION ALL, once rewritten.
        self.set_operations += sets.len();
        self.check_sets(self.set_operations)?;
        Ok(sets)
    }

    fn check_sets(&self, sets: usize) -> PResult<()> {
        (sets <= MAX_OPERANDS)
            .then_some(())
            .ok_or(ParseError::unsupported(
                "GROUPING SETS, ROLLUPs and CUBEs of more than 32 sets",
                self.cur.start,
            ))
    }

    /// The sets of `ROLLUP (...)`, `CUBE (...)` or `GROUPING SETS (...)`, if one is next, their
    /// keys onto `keys`.
    fn parse_sets(&mut self, keys: &mut Vec<Expr<'a>>) -> PResult<Option<Vec<Vec<usize>>>> {
        let follows = self.peek();
        let opens = follows.is_some_and(|next| next.kind == TokKind::LParen);
        let sets_of = follows.is_some_and(|next| next.is("sets"));
        if opens && (self.cur_is("rollup") || self.cur_is("cube")) {
            let cube = self.cur_is("cube");
            self.bump()?;
            self.expect(TokKind::LParen)?;
            let mut parts = vec![self.parse_set(keys)?];
            while self.eat(TokKind::Comma)? {
                parts.push(self.parse_set(keys)?);
            }
            self.expect(TokKind::RParen)?;
            if !cube {
                let first = |kept| parts[..kept].concat();
                return Ok(Some((0..=parts.len()).rev().map(first).collect()));
            }
            let subsets = u32::try_from(parts.len()).ok();
            let subsets = subsets.and_then(|parts| 1usize.checked_shl(parts));
            let subsets = subsets.unwrap_or(usize::MAX);
            self.check_sets(subsets)?;
            let subset = |kept: usize| {
                let parts = parts.iter().enumerate();
                let kept = parts.filter(|(at, _)| kept >> at & 1 == 1);
                kept.flat_map(|(_, part)| part.iter().copied()).collect()
            };
            return Ok(Some((0..subsets).rev().map(subset).collect()));
        }
        if !(sets_of && self.cur_is("grouping")) {
            return Ok(None);
        }
        self.bump()?;
        self.bump()?;
        self.expect(TokKind::LParen)?;
        let mut sets = Vec::new();
        loop {
            match self.deeper(|parser| parser.parse_sets(keys))? {
                Some(nested) => sets.extend(nested),
                None => sets.push(self.parse_set(keys)?),
            }
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        self.expect(TokKind::RParen)?;
        Ok(Some(sets))
    }

    /// `key`, `(key, ...)` or `()`, onto `keys`: their places there.
    fn parse_set(&mut self, keys: &mut Vec<Expr<'a>>) -> PResult<Vec<usize>> {
        let from = keys.len();
        let before = self.clone();
        if self.eat(TokKind::LParen)? {
            if self.eat(TokKind::RParen)? {
                return Ok(Vec::new());
            }
            let listed = self.parse_expr_list().and_then(|listed| {
                self.expect(TokKind::RParen)?;
                Ok(listed)
            });
            let ends = matches!(self.cur.kind, TokKind::Comma | TokKind::RParen);
            if let (Ok(listed), true) = (listed, ends) {
                keys.extend(listed);
                return Ok((from..keys.len()).collect());
            }
            // The bracket opened an expression, `(a + 1) * 2`.
            *self = before;
        }
        keys.push(self.parse_value()?);
        Ok(vec![from])
    }

    /// A FROM's source and its alias: a table or nested query, or a join of them, which has
    /// none of its own. A comma is a CROSS JOIN that binds less than a JOIN.
    fn parse_from(&mut self) -> PResult<(Source<'a>, Option<Ident<'a>>)> {
        let (mut source, mut alias) = self.parse_joined()?;
        while self.eat(TokKind::Comma)? {
            let (right, right_alias) = self.parse_joined()?;
            source = Source::Join(Box::new(Join {
                kind: JoinKind::Inner,
                left: Joined { source, alias },
                right: Joined {
                    source: right,
                    alias: right_alias,
                },
                on: None,
                using: Vec::new(),
                swapped: false,
                looked_up: false,
            }));
            alias = None;
        }
        Ok((source, alias))
    }

    /// A table or nested query, and what JOINs join to it. A RIGHT JOIN is read as a LEFT one,
    /// its sides swapped.
    fn parse_joined(&mut self) -> PResult<(Source<'a>, Option<Ident<'a>>)> {
        let (mut source, mut alias) = self.parse_table()?;
        loop {
            let crossed = self.eat_ident_word("cross")?;
            let (kind, swapped) = if crossed {
                self.expect_ident_word("join")?;
                (JoinKind::Inner, false)
            } else if let Some(join) = self.parse_join()? {
                join
            } else {
                break;
            };
            let (right, right_alias) = self.parse_table()?;
            let (mut on, mut using) = (None, Vec::new());
            if !crossed {
                if self.eat_ident_word("using")? {
                    using = self.parse_names()?;
                } else if self.eat_ident_word("on")? {
                    on = Some(self.parse_value()?);
                } else {
                    return Err(ParseError::unsupported(
                        "a JOIN without ON or USING",
                        self.cur.start,
                    ));
                }
            }
            let mut left = Joined { source, alias };
            let mut right = Joined {
                source: right,
                alias: right_alias,
            };
            if swapped {
                std::mem::swap(&mut left, &mut right);
            }
            source = Source::Join(Box::new(Join {
                kind,
                left,
                right,
                on,
                using,
                swapped,
                looked_up: false,
            }));
            alias = None;
        }
        Ok((source, alias))
    }

    /// `[INNER] JOIN`, `LEFT`, `RIGHT` or `FULL [OUTER] JOIN`, `SEMI JOIN` or `ANTI JOIN`, if one
    /// is next, and whether its sides swap: a RIGHT JOIN is a LEFT one of them swapped. Any other
    /// is refused by name.
    fn parse_join(&mut self) -> PResult<Option<(JoinKind, bool)>> {
        let at = self.cur.start;
        let outer = [
            ("left", (JoinKind::Left, false)),
            ("right", (JoinKind::Left, true)),
            ("full", (JoinKind::Full, false)),
        ];
        for (word, kind) in outer {
            if self.eat_ident_word(word)? {
                self.eat_ident_word("outer")?;
                self.expect_ident_word("join")?;
                return Ok(Some(kind));
            }
        }
        let kind = if self.eat_ident_word("inner")? || self.cur_is("join") {
            JoinKind::Inner
        } else if self.eat_ident_word("semi")? {
            JoinKind::Semi
        } else if self.eat_ident_word("anti")? {
            JoinKind::Anti
        } else {
            for (word, msg) in [
                ("natural", "NATURAL JOIN is not supported"),
                ("asof", "ASOF JOIN is not supported"),
                ("positional", "POSITIONAL JOIN is not supported"),
            ] {
                if self.cur_is(word) {
                    return Err(ParseError::unsupported(msg, at));
                }
            }
            return Ok(None);
        };
        self.expect_ident_word("join")?;
        Ok(Some((kind, false)))
    }

    /// A table or `(query)`, with its alias and, for a query, names for its columns.
    fn parse_table(&mut self) -> PResult<(Source<'a>, Option<Ident<'a>>)> {
        let mut source = if self.eat(TokKind::LParen)? {
            let query = self.deeper(Self::parse_select)?;
            self.expect(TokKind::RParen)?;
            Source::Nested {
                id: self.close()?,
                query: Box::new(query),
                columns: Vec::new(),
            }
        } else if self.at_values() {
            self.parse_values()?
        } else {
            let (mut within, mut table) = (Vec::new(), self.parse_part()?);
            while self.eat(TokKind::Dot)? {
                within.push(std::mem::replace(&mut table, self.parse_part()?));
            }
            match within.is_empty() && self.cur.kind == TokKind::LParen {
                true => self.parse_table_call(table.1, table.0)?,
                false => Source::Named(self.table_in(&within, table.1)),
            }
        };
        let alias = match self.eat(TokKind::KwAs)? || self.alias_follows() {
            true => Some(self.parse_ident()?),
            false => None,
        };
        if let Source::Nested { columns, query, .. } = &mut source {
            if alias.is_some() && self.cur.kind == TokKind::LParen {
                *columns = self.parse_names()?;
            } else if let Source::Made(MadeRows::Series(_)) = query.from.source {
                // Alone, it names the one column too.
                columns.extend(alias);
            }
        }
        Ok((source, alias))
    }

    /// `WITH name [(columns)] AS (query), ...`, each query able to read those before it; none
    /// without `WITH`. A recursive one is refused.
    fn parse_with(&mut self) -> PResult<Vec<Cte<'a>>> {
        let mut with = Vec::new();
        if !self.eat_ident_word("with")? {
            return Ok(with);
        }
        if self.cur_is("recursive") {
            return Err(ParseError::unsupported(
                "WITH RECURSIVE is not supported",
                self.cur.start,
            ));
        }
        loop {
            let name = self.parse_ident()?;
            let columns = match self.cur.kind {
                TokKind::LParen => self.parse_names()?,
                _ => Vec::new(),
            };
            self.expect(TokKind::KwAs)?;
            self.expect(TokKind::LParen)?;
            let query = self.deeper(Self::parse_select)?;
            self.expect(TokKind::RParen)?;
            with.push(Cte {
                id: self.close()?,
                name,
                columns,
                query,
            });
            if !self.eat(TokKind::Comma)? {
                return Ok(with);
            }
        }
    }

    /// `(name, ...)`: names for a query's columns.
    fn parse_names(&mut self) -> PResult<Vec<Ident<'a>>> {
        self.expect(TokKind::LParen)?;
        let mut names = vec![self.parse_ident()?];
        while self.eat(TokKind::Comma)? {
            names.push(self.parse_ident()?);
        }
        self.expect(TokKind::RParen)?;
        Ok(names)
    }

    /// `star`, and after a `*` the `EXCLUDE column` or `EXCLUDE (column, ...)` that may follow it.
    fn parse_exclude(&mut self, star: Expr<'a>) -> PResult<Expr<'a>> {
        let table = match star {
            Expr::Star => None,
            Expr::StarOf { table, .. } => table,
            _ => return Ok(star),
        };
        if !self.eat_ident_word("EXCLUDE")? {
            return Ok(star);
        }
        let listed = self.eat(TokKind::LParen)?;
        let mut exclude: Vec<Ident<'a>> = Vec::new();
        loop {
            let at = self.cur.start;
            let column = self.parse_ident()?;
            if exclude.iter().any(|other| same_name(*other, column)) {
                return Err(ParseError::unsupported("a column twice in EXCLUDE", at));
            }
            exclude.push(column);
            if !listed || !self.eat(TokKind::Comma)? {
                break;
            }
        }
        if listed {
            self.expect(TokKind::RParen)?;
        }
        Ok(Expr::StarOf { table, exclude })
    }

    pub(super) fn parse_select_list(&mut self) -> PResult<Vec<SelectItem<'a>>> {
        let mut items = Vec::new();
        loop {
            let expr = self.parse_value()?;
            let expr = self.parse_exclude(expr)?;
            let alias = if self.eat(TokKind::KwAs)? {
                Some(self.parse_alias()?)
            } else if self.alias_follows() {
                Some(self.parse_ident()?)
            } else {
                None
            };
            if alias.is_some() && matches!(expr, Expr::Star | Expr::StarOf { .. }) {
                return Err(ParseError::unsupported(
                    "a name or REPLACE after a *",
                    self.cur.start,
                ));
            }
            items.push(SelectItem { expr, alias });
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        Ok(items)
    }

    pub(super) fn parse_order_list(&mut self) -> PResult<Vec<OrderItem<'a>>> {
        let mut items = Vec::new();
        loop {
            let expr = self.parse_value()?;
            let order = self.parse_direction()?;
            items.push(OrderItem { expr, order });
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        Ok(items)
    }

    /// `[ASC | DESC] [NULLS FIRST | NULLS LAST]`.
    fn parse_direction(&mut self) -> PResult<KeyOrder> {
        let descending = self.eat(TokKind::KwDesc)?;
        if !descending {
            self.eat(TokKind::KwAsc)?;
        }
        let nulls_first = match self.eat_ident_word("NULLS")? {
            true if self.eat_ident_word("FIRST")? => true,
            true => {
                self.expect_ident_word("LAST")?;
                false
            }
            false => false,
        };
        Ok(KeyOrder {
            descending,
            nulls_first,
        })
    }
}

/// `query` as operands of `op`: its own where it is a UNION in a UNION that drops no duplicate the
/// outer one keeps, else itself.
fn operands<'a>(op: SetOpKind, query: Written<'a>) -> Vec<Subquery<'a>> {
    match query.from.source {
        Source::SetOp(SetOp {
            op: SetOpKind::UnionAll,
            operands,
        }) if matches!(op, SetOpKind::Union | SetOpKind::UnionAll) => operands,
        Source::SetOp(SetOp {
            op: SetOpKind::Union,
            operands,
        }) if op == SetOpKind::Union => operands,
        source => {
            let from = Scope {
                source,
                ..query.from
            };
            vec![Subquery::made(Query { from, ..query })]
        }
    }
}
