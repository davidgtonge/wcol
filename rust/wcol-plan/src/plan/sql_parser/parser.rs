//! Recursive-descent parser from tokens to the syntax tree.

use super::fold::is_number;
use super::plan::decimal_literal;
use super::walk::size;
use super::*;
use std::borrow::Cow;
use std::ops::Range;
use wcol_predicate::CmpOp;

/// SQL arrives over HTTP, and the parser and planner recurse over the tree, so input size,
/// nesting and the number of composite nodes are all bounded to keep the Wasm stack safe.
const MAX_SQL_BYTES: usize = 64 * 1024;
const MAX_EXPR_DEPTH: u16 = 64;
const MAX_EXPR_NODES: u16 = 1024;
/// Queries a statement nests at most, subqueries, CTEs and derived tables: each may run as a
/// graph of its own before the query that reads it, and each is a level of nesting, or three
/// once its windows are nested apart ([`super::unnest`]).
const MAX_NESTED: usize = 16;
/// Queries a statement's set operations combine at most, in all: each may run as a graph of its
/// own, and one in another's is a level of nesting.
const MAX_OPERANDS: usize = 32;

pub(super) struct Parser<'a> {
    pub(super) lx: Lexer<'a>,
    pub(super) cur: Tok<'a>,
    depth: u16,
    nodes: u16,
    /// Nested queries closed so far, each [`Subquery::id`] the count before it.
    subqueries: usize,
    set_operations: usize,
    /// The names of tables written with what they are in.
    pub(super) within: Vec<Within<'a>>,
    /// The names of all WITH queries.
    pub(super) with: Vec<Ident<'a>>,
}

/// `"sales"."orders"`: a table by its database, or by its catalog and database.
#[cfg_attr(
    not(feature = "iceberg"),
    expect(dead_code, reason = "only where it is, for its refusal")
)]
pub(super) struct Within<'a> {
    /// The text before the table's own name.
    pub(super) at: Range<usize>,
    /// The database, and the catalog before it.
    pub(super) path: Vec<Ident<'a>>,
    pub(super) table: Ident<'a>,
}

impl<'a> Parser<'a> {
    pub(super) fn new(input: &'a str) -> PResult<Self> {
        if input.len() > MAX_SQL_BYTES {
            return Err(ParseError {
                msg: "sql is longer than 64 KiB",
                at: MAX_SQL_BYTES,
            });
        }
        let mut lx = Lexer::new(input);
        let cur = lx.next()?;
        Ok(Self {
            lx,
            cur,
            depth: 0,
            nodes: 0,
            subqueries: 0,
            set_operations: 0,
            within: Vec::new(),
            with: Vec::new(),
        })
    }

    /// Counts one composite expression node (binary, unary or AND).
    fn grow(&mut self) -> PResult<()> {
        self.nodes += 1;
        if self.nodes > MAX_EXPR_NODES {
            return Err(ParseError {
                msg: "expression is too large",
                at: self.cur.start,
            });
        }
        Ok(())
    }

    pub(super) fn bump(&mut self) -> PResult<()> {
        self.cur = self.lx.next()?;
        Ok(())
    }

    pub(super) fn expect(&mut self, k: TokKind) -> PResult<Tok<'a>> {
        if self.cur.kind == k {
            let t = self.cur;
            self.bump()?;
            Ok(t)
        } else {
            Err(ParseError {
                msg: "unexpected token",
                at: self.cur.start,
            })
        }
    }

    pub(super) fn eat(&mut self, k: TokKind) -> PResult<bool> {
        if self.cur.kind == k {
            self.bump()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// The statement, all of it.
    pub(super) fn parse_whole(&mut self) -> PResult<Written<'a>> {
        let query = self.parse_select()?;
        let _ = self.eat(TokKind::Semi)?;
        self.expect(TokKind::Eof)?;
        Ok(query)
    }

    pub fn parse_query(mut self) -> PResult<Written<'a>> {
        let query = self.parse_whole()?;
        match self.within.first() {
            Some(within) => Err(ParseError {
                msg: "a table's name with its database's is not supported",
                at: within.at.start,
            }),
            None => Ok(query),
        }
    }

    /// A name with where it starts.
    fn parse_part(&mut self) -> PResult<(usize, Ident<'a>)> {
        Ok((self.cur.start, self.parse_ident()?))
    }

    /// `table`, as `within` a database or that of a catalog, which is noted.
    fn table_in(
        &mut self,
        within: &[(usize, Ident<'a>)],
        (at, table): (usize, Ident<'a>),
    ) -> Ident<'a> {
        if let Some((start, _)) = within.first() {
            self.within.push(Within {
                at: *start..at,
                path: within.iter().map(|(_, name)| *name).collect(),
                table,
            });
        }
        table
    }

    /// `[WITH ...] select [op select ...] [ORDER BY ...] [LIMIT ...]`: a query, INTERSECT binding
    /// tighter than UNION and EXCEPT, and its ORDER BY and LIMIT the whole set operation's.
    pub(super) fn parse_select(&mut self) -> PResult<Written<'a>> {
        let with = self.parse_with()?;
        let mut query = self.parse_intersection()?;
        while let Some(op) = self.parse_set_op(&[SetOpKind::Union, SetOpKind::Except])? {
            let right = self.parse_intersection()?;
            query = self.set_operation(op, query, right)?;
        }
        query.from.with = with;
        if self.cur.kind == TokKind::KwOrder {
            self.bump()?;
            self.expect(TokKind::KwBy)?;
            query.order_by = self.parse_order_list()?;
        }
        // `LIMIT n OFFSET m` or `OFFSET m LIMIT n`, each at most once, or in the standard's words
        // `OFFSET m ROWS FETCH FIRST n ROWS ONLY`.
        loop {
            if self.cur.kind == TokKind::KwOffset && query.offset.is_none() {
                self.bump()?;
                query.offset = Some(self.parse_u64()?);
                self.eat_rows()?;
            } else if self.cur.kind == TokKind::KwLimit && query.limit.is_none() {
                self.bump()?;
                query.limit = Some(self.parse_u64()?);
            } else if query.limit.is_none() && self.eat_ident_word("fetch")? {
                if !self.eat_ident_word("first")? && !self.eat_ident_word("next")? {
                    return Err(self.fetch_error());
                }
                let counted = self.cur.kind == TokKind::Int;
                query.limit = Some(if counted { self.parse_u64()? } else { 1 });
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
        ParseError {
            msg: "FETCH takes FIRST n ROWS ONLY",
            at: self.cur.start,
        }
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
        self.bump()?;
        let at = self.cur.start;
        if !self.eat_ident_word("all")? {
            self.eat(TokKind::KwDistinct)?;
            return Ok(Some(op));
        }
        match op {
            SetOpKind::Union | SetOpKind::UnionAll => Ok(Some(SetOpKind::UnionAll)),
            SetOpKind::Intersect | SetOpKind::Except => Err(ParseError {
                msg: "INTERSECT ALL and EXCEPT ALL are not supported",
                at,
            }),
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
            return Err(ParseError {
                msg: "set operations of more than 32 queries",
                at: self.cur.start,
            });
        }
        let mut operands = operands(op, left);
        operands.extend(self::operands(op, right));
        let source = Source::SetOp(SetOp { op, operands });
        Ok(Written::plain(vec![Expr::Star], source))
    }

    /// `SELECT ... [FROM source ...] [WHERE ...] [GROUP BY ...] [HAVING ...] [QUALIFY ...]`, its
    /// source a name, a nested query or a join of them; one row without FROM.
    fn parse_select_core(&mut self) -> PResult<Written<'a>> {
        self.expect(TokKind::KwSelect)?;
        let distinct = self.eat(TokKind::KwDistinct)?;
        let select = self.parse_select_list()?;
        let (source, alias) = match self.eat(TokKind::KwFrom)? {
            true => self.parse_from()?,
            false => (Source::OneRow, None),
        };
        let where_ = if self.cur.kind == TokKind::KwWhere {
            self.bump()?;
            Some(self.parse_or_predicate()?)
        } else {
            None
        };
        let (mut group_by, mut sets) = (Vec::new(), Vec::new());
        if self.cur.kind == TokKind::KwGroup {
            self.bump()?;
            self.expect(TokKind::KwBy)?;
            sets = self.parse_group_by(&mut group_by)?;
        }
        let having = if self.cur.kind == TokKind::KwHaving {
            self.bump()?;
            Some(self.parse_or_predicate()?)
        } else {
            None
        };
        let qualify = match self.eat_ident_word("QUALIFY")? {
            true => Some(self.parse_or_predicate()?),
            false => None,
        };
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
                    keys.push(self.parse_expr_bp(0)?);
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
        (sets <= MAX_OPERANDS).then_some(()).ok_or(ParseError {
            msg: "GROUPING SETS, ROLLUPs and CUBEs of more than 32 sets",
            at: self.cur.start,
        })
    }

    /// The sets of `ROLLUP (...)`, `CUBE (...)` or `GROUPING SETS (...)`, if one is next, their
    /// keys onto `keys`.
    fn parse_sets(&mut self, keys: &mut Vec<Expr<'a>>) -> PResult<Option<Vec<Vec<usize>>>> {
        let follows = self.peek();
        let opens = follows.is_some_and(|next| next.kind == TokKind::LParen);
        let sets_of = follows.is_some_and(|next| next.lex.eq_ignore_ascii_case("sets"));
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
        let (at, cur, nodes, subqueries) = (self.lx.i, self.cur, self.nodes, self.subqueries);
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
            (self.lx.i, self.cur) = (at, cur);
            (self.nodes, self.subqueries) = (nodes, subqueries);
        }
        keys.push(self.parse_expr_bp(0)?);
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
                    on = Some(self.parse_or_predicate()?);
                } else {
                    return Err(ParseError {
                        msg: "a JOIN without ON or USING",
                        at: self.cur.start,
                    });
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
                    return Err(ParseError { msg, at });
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
        } else {
            let (mut within, mut table) = (Vec::new(), self.parse_part()?);
            while self.eat(TokKind::Dot)? {
                within.push(std::mem::replace(&mut table, self.parse_part()?));
            }
            Source::Named(self.table_in(&within, table))
        };
        let alias = match self.eat(TokKind::KwAs)? || self.alias_follows() {
            true => Some(self.parse_ident()?),
            false => None,
        };
        if let Source::Nested { columns, .. } = &mut source {
            if alias.is_some() && self.cur.kind == TokKind::LParen {
                *columns = self.parse_names()?;
            }
        }
        Ok((source, alias))
    }

    /// Whether the token is a name that may alias what precedes it: not a word that goes on
    /// with a join or a set operation.
    fn alias_follows(&self) -> bool {
        let words = "join inner left right full cross natural semi anti asof positional on using \
                     union intersect except qualify";
        self.is_name() && !words.split(' ').any(|word| self.cur_is(word))
    }

    /// Whether the token is `word`, an identifier in any case.
    fn cur_is(&self, word: &str) -> bool {
        self.cur.kind == TokKind::Ident && self.cur.lex.eq_ignore_ascii_case(word)
    }

    /// `WITH name [(columns)] AS (query), ...`, each query able to read those before it; none
    /// without `WITH`. A recursive one is refused.
    fn parse_with(&mut self) -> PResult<Vec<Cte<'a>>> {
        let mut with = Vec::new();
        if !self.eat_ident_word("with")? {
            return Ok(with);
        }
        if self.cur.kind == TokKind::Ident && self.cur.lex.eq_ignore_ascii_case("recursive") {
            return Err(ParseError {
                msg: "WITH RECURSIVE is not supported",
                at: self.cur.start,
            });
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
            self.with.push(name);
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

    pub(super) fn parse_create_model(&mut self) -> PResult<Statement<'a>> {
        self.expect_ident_word("CREATE")?;
        self.expect_ident_word("MODEL")?;
        let name = self.parse_ident()?.0.to_string();
        self.expect_ident_word("OPTIONS")?;
        self.expect(TokKind::LParen)?;
        let mut options = KMeansOptions::default();
        let mut saw_model_type = false;
        let mut seen = Vec::<String>::new();
        loop {
            let key = self.parse_ident()?.0;
            let normalized = key.to_ascii_lowercase();
            if seen.iter().any(|previous| previous == &normalized) {
                return Err(ParseError {
                    msg: "duplicate model option",
                    at: self.cur.start,
                });
            }
            seen.push(normalized.clone());
            self.expect(TokKind::Eq)?;
            match normalized.as_str() {
                "model_type" => {
                    let value = self.expect(TokKind::Str)?;
                    saw_model_type = true;
                    if !string_value(value.lex).eq_ignore_ascii_case("kmeans") {
                        return Err(ParseError {
                            msg: "only model_type 'kmeans' is supported",
                            at: value.start,
                        });
                    }
                }
                "num_clusters" => options.clusters = self.parse_u32_value()?,
                "max_iterations" => options.max_iterations = self.parse_u32_value()?,
                "seed" => options.seed = self.parse_u64()?,
                "tolerance" => options.tolerance = self.parse_f64_value()?,
                _ => {
                    return Err(ParseError {
                        msg: "unknown model option",
                        at: self.cur.start,
                    })
                }
            }
            if self.eat(TokKind::Comma)? {
                continue;
            }
            break;
        }
        self.expect(TokKind::RParen)?;
        if !saw_model_type {
            return Err(ParseError {
                msg: "model_type option is required",
                at: self.cur.start,
            });
        }
        if options.clusters == 0
            || options.max_iterations == 0
            || !options.tolerance.is_finite()
            || options.tolerance < 0.0
        {
            return Err(ParseError {
                msg: "invalid kmeans options",
                at: self.cur.start,
            });
        }
        self.expect(TokKind::KwAs)?;
        let query_start = self.cur.start;
        let query = self.parse_select()?;
        let query_end = self.cur.start;
        let query_sql = &self.lx.s[query_start..query_end];
        let _ = self.eat(TokKind::Semi)?;
        self.expect(TokKind::Eof)?;
        Ok(Statement::CreateModel {
            name,
            options,
            query: Box::new(query),
            query_sql,
        })
    }

    pub(super) fn expect_ident_word(&mut self, word: &str) -> PResult<()> {
        if self.eat_ident_word(word)? {
            Ok(())
        } else {
            Err(ParseError {
                msg: "unexpected token",
                at: self.cur.start,
            })
        }
    }

    /// Whether the token is `word`, an identifier in any case, which is then consumed.
    fn eat_ident_word(&mut self, word: &str) -> PResult<bool> {
        let found = self.cur_is(word);
        if found {
            self.bump()?;
        }
        Ok(found)
    }

    pub(super) fn parse_u32_value(&mut self) -> PResult<u32> {
        let at = self.cur.start;
        let value = self.parse_u64()?;
        u32::try_from(value).map_err(|_| ParseError {
            msg: "integer option out of range",
            at,
        })
    }

    pub(super) fn parse_f64_value(&mut self) -> PResult<f64> {
        if matches!(self.cur.kind, TokKind::Int | TokKind::Num) {
            let token = self.cur;
            self.bump()?;
            token
                .lex
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or(ParseError {
                    msg: "invalid numeric option",
                    at: token.start,
                })
        } else {
            Err(ParseError {
                msg: "expected numeric option",
                at: self.cur.start,
            })
        }
    }

    pub(super) fn parse_select_list(&mut self) -> PResult<Vec<SelectItem<'a>>> {
        let mut items = Vec::new();
        loop {
            let expr = self.parse_expr_bp(0)?;
            let alias = if self.eat(TokKind::KwAs)? {
                Some(self.parse_alias()?)
            } else if self.alias_follows() {
                Some(self.parse_ident()?)
            } else {
                None
            };
            if alias.is_some() && matches!(expr, Expr::Star | Expr::StarOf(_)) {
                return Err(ParseError {
                    msg: "a name, EXCLUDE or REPLACE after a *",
                    at: self.cur.start,
                });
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
            let expr = self.parse_expr_bp(0)?;
            let desc = if self.cur.kind == TokKind::KwDesc {
                self.bump()?;
                true
            } else if self.cur.kind == TokKind::KwAsc {
                self.bump()?;
                false
            } else {
                false
            };
            let nulls_first = match self.eat_ident_word("NULLS")? {
                true if self.eat_ident_word("FIRST")? => true,
                true => {
                    self.expect_ident_word("LAST")?;
                    false
                }
                false => false,
            };
            items.push(OrderItem {
                expr,
                desc,
                nulls_first,
            });
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        Ok(items)
    }

    pub(super) fn parse_expr_list(&mut self) -> PResult<Vec<Expr<'a>>> {
        let mut xs = Vec::new();
        loop {
            xs.push(self.parse_expr_bp(0)?);
            if !self.eat(TokKind::Comma)? {
                break;
            }
        }
        Ok(xs)
    }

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
            return Err(ParseError {
                msg: "expected LIKE, ILIKE, GLOB, SIMILAR TO, IN or BETWEEN after NOT",
                at: self.cur.start,
            });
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
                return Err(ParseError {
                    msg: "expected comparison operator",
                    at: self.cur.start,
                })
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
    fn opens_query(&mut self) -> PResult<bool> {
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
    fn parse_subquery(&mut self) -> PResult<Subquery<'a>> {
        let query = self.deeper(Self::parse_select)?;
        self.expect(TokKind::RParen)?;
        Ok(Subquery {
            id: self.close()?,
            query: Box::new(query),
        })
    }

    /// The number of the nested query just closed.
    fn close(&mut self) -> PResult<usize> {
        if self.subqueries == MAX_NESTED {
            return Err(ParseError {
                msg: "more than 16 nested queries",
                at: self.cur.start,
            });
        }
        self.subqueries += 1;
        Ok(self.subqueries - 1)
    }

    pub(super) fn parse_expr_bp(&mut self, min_bp: u8) -> PResult<Expr<'a>> {
        self.deeper(|parser| parser.parse_binary(min_bp))
    }

    /// `parse`, one level deeper, refused past [`MAX_EXPR_DEPTH`] levels.
    fn deeper<T>(&mut self, parse: impl FnOnce(&mut Self) -> PResult<T>) -> PResult<T> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(ParseError {
                msg: "expression is nested too deeply",
                at: self.cur.start,
            });
        }
        self.depth += 1;
        let parsed = parse(self);
        self.depth -= 1;
        parsed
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
            lhs = Expr::Binary {
                op,
                left: Box::new(lhs),
                right: Box::new(rhs),
            };
        }

        Ok(lhs)
    }

    pub(super) fn parse_primary(&mut self) -> PResult<Expr<'a>> {
        match self.cur.kind {
            TokKind::Minus => {
                self.bump()?;
                self.grow()?;
                let e = self.parse_expr_bp(2)?; // binding power so -1+2 is (-1)+2
                Ok(Expr::Binary {
                    op: BinOp::Sub,
                    left: Box::new(Expr::Int(0)),
                    right: Box::new(e),
                })
            }
            TokKind::Star => {
                self.bump()?;
                Ok(Expr::Star)
            }
            TokKind::Ident
                if (quantile_named(self.cur.lex).is_some()
                    || Spread::named(self.cur.lex).is_some())
                    && self.calls() =>
            {
                let aggregate = self.parse_aggregate()?;
                self.parse_over(aggregate)
            }
            TokKind::Ident => {
                let start = self.cur.start;
                let id = self.parse_ident()?;
                // `DATE '2020-01-02'` is its string cast to a DATE, and so of a TIMESTAMP.
                let typed = ["date", "timestamp", "timestamptz"];
                if self.cur.kind == TokKind::Str
                    && typed.iter().any(|ty| id.0.eq_ignore_ascii_case(ty))
                {
                    let expr = Box::new(self.parse_primary()?);
                    return Ok(Expr::Cast { expr, to: id });
                }
                if id.0.eq_ignore_ascii_case("cast") && self.eat(TokKind::LParen)? {
                    let expr = Box::new(self.parse_expr_bp(0)?);
                    self.expect(TokKind::KwAs)?;
                    let to = self.parse_type()?;
                    self.expect(TokKind::RParen)?;
                    return Ok(Expr::Cast { expr, to });
                }
                if self.cur.kind == TokKind::LParen {
                    self.bump()?;
                    let call = self.parse_call(id)?;
                    self.expect(TokKind::RParen)?;
                    self.parse_over(call)
                } else if self.eat(TokKind::Dot)? {
                    if self.eat(TokKind::Star)? {
                        return Ok(Expr::StarOf(id));
                    }
                    let (mut within, mut table) = (Vec::new(), (start, id));
                    let mut column = self.parse_part()?;
                    while self.eat(TokKind::Dot)? {
                        let next = self.parse_part()?;
                        within.push(std::mem::replace(
                            &mut table,
                            std::mem::replace(&mut column, next),
                        ));
                    }
                    Ok(Expr::Qualified {
                        table: self.table_in(&within, table),
                        column: column.1,
                    })
                } else {
                    Ok(Expr::Ident(id))
                }
            }
            TokKind::Int => {
                let t = self.cur;
                self.bump()?;
                let v = t.lex.parse::<i64>().map_err(|_| ParseError {
                    msg: "bad int",
                    at: t.start,
                })?;
                Ok(Expr::Int(v))
            }
            TokKind::Num => {
                let t = self.cur;
                self.bump()?;
                t.lex.parse::<f64>().map_err(|_| ParseError {
                    msg: "bad number",
                    at: t.start,
                })?;
                Ok(Expr::Number(Number::Written(t.lex)))
            }
            TokKind::Str => {
                let t = self.cur;
                self.bump()?;
                Ok(Expr::Str(string_value(t.lex)))
            }
            TokKind::KwNull => {
                self.bump()?;
                Ok(Expr::Null)
            }
            // A BOOLEAN is its number cast, which `fold` reads.
            TokKind::KwTrue | TokKind::KwFalse => {
                let value = Expr::Int(i64::from(self.cur.kind == TokKind::KwTrue));
                self.bump()?;
                Ok(Expr::Cast {
                    expr: Box::new(value),
                    to: Ident("BOOLEAN"),
                })
            }

            // Aggregates as keywords
            TokKind::KwCount
            | TokKind::KwSum
            | TokKind::KwAvg
            | TokKind::KwMin
            | TokKind::KwMax
            | TokKind::KwApproxCountDistinct => {
                let name = self.cur.lex;
                if !self.calls() {
                    self.bump()?;
                    return Ok(Expr::Ident(Ident(name)));
                }
                let aggregate = self.parse_aggregate()?;
                self.parse_over(aggregate)
            }

            TokKind::LParen => {
                self.bump()?;
                if self.opens_query()? {
                    return self.parse_subquery().map(Expr::Subquery);
                }
                let e = self.parse_expr_bp(0)?;
                self.expect(TokKind::RParen)?;
                Ok(e)
            }

            TokKind::KwCase => self.parse_case(),

            _ => Err(ParseError {
                msg: "expected expression",
                at: self.cur.start,
            }),
        }
    }

    pub(super) fn parse_aggregate(&mut self) -> PResult<Expr<'a>> {
        if let Some((of, written)) = quantile_named(self.cur.lex) {
            return self.parse_quantile(of, written);
        }
        let func = match self.cur.kind {
            TokKind::KwCount => AggFn::Count,
            TokKind::KwSum => AggFn::Sum,
            TokKind::KwAvg => AggFn::Avg,
            TokKind::KwMin => AggFn::Min,
            TokKind::KwMax => AggFn::Max,
            TokKind::KwApproxCountDistinct => AggFn::ApproxDistinct,
            _ => AggFn::Spread(Spread::named(self.cur.lex).ok_or(ParseError {
                msg: "expected aggregate",
                at: self.cur.start,
            })?),
        };
        self.bump()?;
        self.expect(TokKind::LParen)?;

        let distinct = self.eat(TokKind::KwDistinct)?;

        let arg = if self.cur.kind == TokKind::Star {
            self.bump()?;
            Expr::Star
        } else {
            self.parse_expr_bp(0)?
        };
        let arg = match func {
            AggFn::Spread(spread) if spread.of_pairs() => {
                self.expect(TokKind::Comma)?;
                Expr::Binary {
                    op: BinOp::Pair,
                    left: Box::new(arg),
                    right: Box::new(self.parse_expr_bp(0)?),
                }
            }
            _ => arg,
        };

        self.expect(TokKind::RParen)?;

        // SUM/AVG/MIN/MAX cannot take `*`, and only COUNT takes DISTINCT
        // (approx_count_distinct is distinct by definition).
        if func == AggFn::Count && distinct && matches!(arg, Expr::Star) {
            return Err(ParseError {
                msg: "COUNT(DISTINCT *) is not supported; name a column",
                at: self.cur.start,
            });
        }
        if func != AggFn::Count {
            if distinct && func != AggFn::ApproxDistinct {
                return Err(ParseError {
                    msg: "DISTINCT only allowed with COUNT",
                    at: self.cur.start,
                });
            }
            if matches!(arg, Expr::Star) && func != AggFn::ApproxDistinct {
                return Err(ParseError {
                    msg: "only COUNT can use *",
                    at: self.cur.start,
                });
            }
        }

        // approx_count_distinct cannot use * (needs a column)
        if func == AggFn::ApproxDistinct && matches!(arg, Expr::Star) {
            return Err(ParseError {
                msg: "approx_count_distinct requires a column argument",
                at: self.cur.start,
            });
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
        let refused = |at, msg| Err(ParseError { msg, at });
        if self.cur.kind == TokKind::KwDistinct {
            return refused(self.cur.start, "DISTINCT only allowed with COUNT");
        }
        let half = Fraction { units: 5, scale: 1 };
        let (arg, fraction, written) = match written {
            QuantileAs::Median => (self.parse_expr_bp(0)?, half, written),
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
        let fraction = decimal_literal(&self.parse_expr_bp(0)?);
        (fraction.filter(|&(units, scale)| (0..=10i64.pow(scale.into())).contains(&units)))
            .map(|(units, scale)| Fraction { units, scale })
            .ok_or(ParseError {
                msg: "a quantile takes one number from 0 to 1, such as 0.9",
                at,
            })
    }

    /// `(WHERE p)`, after an aggregate's `FILTER`, as the argument that is NULL on the rows `p`
    /// does not keep, which every aggregate leaves out: `CASE WHEN p THEN arg END`, of `*` a 1.
    fn parse_filter(&mut self, arg: Expr<'a>) -> PResult<Expr<'a>> {
        self.grow()?;
        self.expect(TokKind::LParen)?;
        self.expect(TokKind::KwWhere)?;
        let when = self.parse_or_predicate()?;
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

    /// `function`, or the window `function OVER ([PARTITION BY ...] [ORDER BY ...] [frame])`.
    fn parse_over(&mut self, function: Expr<'a>) -> PResult<Expr<'a>> {
        if !self.eat_ident_word("OVER")? {
            return Ok(function);
        }
        self.grow()?;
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
        let rows = self.eat_ident_word("ROWS")?;
        let frame = if rows || self.eat_ident_word("RANGE")? {
            let (start, end) = match self.eat(TokKind::KwBetween)? {
                true => {
                    let start = self.parse_frame_bound()?;
                    self.expect(TokKind::KwAnd)?;
                    (start, self.parse_frame_bound()?)
                }
                false => (self.parse_frame_bound()?, FrameBound::CurrentRow),
            };
            Some(WindowFrame { rows, start, end })
        } else {
            None
        };
        self.expect(TokKind::RParen)?;
        Ok(Expr::Window(Box::new(Window {
            function,
            partition,
            order,
            frame,
            at_most: None,
            alias: None,
        })))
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
            false => Some(self.parse_u64()?),
        };
        Ok(match (rows, self.eat_ident_word("PRECEDING")?) {
            (None, true) => FrameBound::UnboundedPreceding,
            (Some(rows), true) => FrameBound::Preceding(rows),
            (None, false) if self.eat_ident_word("FOLLOWING")? => FrameBound::UnboundedFollowing,
            (Some(rows), false) if self.eat_ident_word("FOLLOWING")? => FrameBound::Following(rows),
            _ => {
                return Err(ParseError {
                    msg: "expected PRECEDING or FOLLOWING",
                    at,
                })
            }
        })
    }

    /// A type's name, its first word: `DOUBLE PRECISION` is `DOUBLE`.
    fn parse_type(&mut self) -> PResult<Ident<'a>> {
        let name = self.parse_ident()?;
        if name.0.eq_ignore_ascii_case("double") {
            self.eat_ident_word("precision")?;
        }
        Ok(name)
    }

    /// `CASE WHEN p THEN x ... [ELSE y] END`, from its `CASE`. `CASE value WHEN x THEN ...` is
    /// read as `CASE WHEN value = x THEN ...`.
    fn parse_case(&mut self) -> PResult<Expr<'a>> {
        self.expect(TokKind::KwCase)?;
        let value = match self.cur.kind {
            TokKind::KwWhen => None,
            _ => Some(self.parse_case_value()?),
        };
        let mut branches = Vec::new();
        while self.eat(TokKind::KwWhen)? {
            self.grow()?;
            let when = match &value {
                None => self.parse_or_predicate()?,
                Some((value, size)) => {
                    // Each branch holds a copy, whose nodes count as if written out.
                    for _ in 1..*size {
                        self.grow()?;
                    }
                    Expr::Compare {
                        op: CmpOp::Eq,
                        left: Box::new(value.clone()),
                        right: Box::new(self.parse_expr_bp(0)?),
                    }
                }
            };
            self.expect(TokKind::KwThen)?;
            branches.push((when, self.parse_expr_bp(0)?));
        }
        if branches.is_empty() {
            return Err(ParseError {
                msg: "CASE needs a WHEN",
                at: self.cur.start,
            });
        }
        let otherwise = if self.eat(TokKind::KwElse)? {
            Some(Box::new(self.parse_expr_bp(0)?))
        } else {
            None
        };
        self.expect(TokKind::KwEnd)?;
        Ok(Expr::Case {
            branches,
            otherwise,
        })
    }

    /// The value a `CASE` compares with each `WHEN`'s, and how many nodes it is. One with a
    /// subquery is refused: each branch's copy would be the same numbered query.
    fn parse_case_value(&mut self) -> PResult<(Expr<'a>, usize)> {
        let (at, subqueries) = (self.cur.start, self.subqueries);
        let value = self.parse_expr_bp(0)?;
        if self.subqueries != subqueries {
            return Err(ParseError {
                msg: "CASE of a subquery's value is not supported",
                at,
            });
        }
        let size = size(&value);
        Ok((value, size))
    }

    /// What follows `name(`, up to its `)`: `extract(unit FROM expr)` as `extract('unit', expr)`,
    /// `position(found IN text)` as `strpos(text, found)`, `substring(text FROM start FOR length)`
    /// as with commas, `trim(LEADING found FROM text)` as `ltrim(text, found)`, `ifnull(a, b)` as `coalesce(a, b)`, and `if(predicate, then, otherwise)` as
    /// the `CASE` it is.
    fn parse_call(&mut self, name: Ident<'a>) -> PResult<Expr<'a>> {
        let is = |function: &str| name.0.eq_ignore_ascii_case(function);
        if is("if") {
            let when = self.parse_or_predicate()?;
            self.expect(TokKind::Comma)?;
            let then = self.parse_expr_bp(0)?;
            self.expect(TokKind::Comma)?;
            return Ok(Expr::Case {
                branches: vec![(when, then)],
                otherwise: Some(Box::new(self.parse_expr_bp(0)?)),
            });
        }
        if is("extract") && self.cur.kind == TokKind::Ident {
            let unit = Expr::Str(self.parse_ident()?.0.into());
            self.expect(TokKind::KwFrom)?;
            let args = vec![unit, self.parse_expr_bp(0)?];
            return Ok(Expr::Call { name, args });
        }
        if is("trim") {
            return self.parse_trim(name);
        }
        let mut args = match self.cur.kind {
            TokKind::RParen => Vec::new(),
            _ => self.parse_expr_list()?,
        };
        if is("ifnull") && args.len() == 2 {
            let name = Ident("coalesce");
            return Ok(Expr::Call { name, args });
        }
        if is("position") && self.eat(TokKind::KwIn)? {
            args.insert(0, self.parse_expr_bp(0)?);
            let name = Ident("strpos");
            return Ok(Expr::Call { name, args });
        }
        if is("substring") && self.eat(TokKind::KwFrom)? {
            args.push(self.parse_expr_bp(0)?);
            if self.eat_ident_word("for")? {
                args.push(self.parse_expr_bp(0)?);
            }
        }
        Ok(Expr::Call { name, args })
    }

    /// What follows `trim(`, up to its `)`: `[BOTH | LEADING | TRAILING] [[found] FROM] text`, or
    /// `text, found`.
    fn parse_trim(&mut self, both: Ident<'a>) -> PResult<Expr<'a>> {
        let name = if self.eat_ident_word("leading")? {
            Ident("ltrim")
        } else if self.eat_ident_word("trailing")? {
            Ident("rtrim")
        } else {
            self.eat_ident_word("both")?;
            both
        };
        let mut args = match self.cur.kind {
            TokKind::KwFrom => Vec::new(),
            _ => self.parse_expr_list()?,
        };
        if args.len() < 2 && self.eat(TokKind::KwFrom)? {
            args.insert(0, self.parse_expr_bp(0)?);
        }
        Ok(Expr::Call { name, args })
    }

    /// Whether a `(` follows the token, which calls the aggregate it names.
    fn calls(&self) -> bool {
        (self.peek()).is_some_and(|next| next.kind == TokKind::LParen)
    }

    /// The token after this one, if one lexes.
    fn peek(&self) -> Option<Tok<'a>> {
        let mut rest = Lexer::new(self.lx.s);
        rest.i = self.lx.i;
        rest.next().ok()
    }

    /// Whether the token is a name: an aggregate's too, which SQL keeps for no other use.
    fn is_name(&self) -> bool {
        let aggregates = [
            TokKind::KwCount,
            TokKind::KwSum,
            TokKind::KwAvg,
            TokKind::KwMin,
            TokKind::KwMax,
            TokKind::KwApproxCountDistinct,
        ];
        self.cur.kind == TokKind::Ident || aggregates.contains(&self.cur.kind)
    }

    /// A name after a SELECT item's `AS`, where any word is one.
    fn parse_alias(&mut self) -> PResult<Ident<'a>> {
        let word = self.cur.lex.bytes().next().is_some_and(is_ident_start);
        if !word {
            return self.parse_ident();
        }
        let name = Ident(self.cur.lex);
        self.bump()?;
        Ok(name)
    }

    pub(super) fn parse_ident(&mut self) -> PResult<Ident<'a>> {
        if self.is_name() {
            let t = self.cur;
            self.bump()?;
            Ok(Ident(t.lex))
        } else {
            Err(ParseError {
                msg: "expected identifier",
                at: self.cur.start,
            })
        }
    }

    pub(super) fn parse_u64(&mut self) -> PResult<u64> {
        if self.cur.kind == TokKind::Int {
            let t = self.cur;
            self.bump()?;
            t.lex.parse::<u64>().map_err(|_| ParseError {
                msg: "bad u64",
                at: t.start,
            })
        } else {
            Err(ParseError {
                msg: "expected integer",
                at: self.cur.start,
            })
        }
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
            vec![Subquery {
                id: 0,
                query: Box::new(Query { from, ..query }),
            }]
        }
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

/// The value of string literal `lex`, quotes and all: the text between them, with each `''`
/// a quote. The lexer returns only closed literals.
fn string_value(lex: &str) -> Cow<'_, str> {
    let inner = &lex[1..lex.len() - 1];
    if inner.contains("''") {
        Cow::Owned(inner.replace("''", "'"))
    } else {
        Cow::Borrowed(inner)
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
