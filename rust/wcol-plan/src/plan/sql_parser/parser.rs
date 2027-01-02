//! Recursive-descent parser from tokens to the syntax tree.

mod by_all;
mod distinct_on;
mod expr;
mod predicate;
mod query;
mod window_clause;

use super::*;
use std::borrow::Cow;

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

/// Where the parser is and all it has counted, so that a clone is what to go back to.
#[derive(Clone)]
pub(super) struct Parser<'a> {
    pub(super) lx: Lexer<'a>,
    pub(super) cur: Tok<'a>,
    depth: u16,
    nodes: u16,
    /// Nested queries closed so far, each [`Subquery::id`] the count before it.
    subqueries: usize,
    set_operations: usize,
    in_schema: InSchema<'a>,
    /// The first table said to be in what `in_schema` refuses, and why.
    refused: Option<ParseError>,
    /// The keys of a DISTINCT ON just read, whose query's ORDER BY says which rows are first.
    distinct_on: Vec<Expr<'a>>,
    /// Those the WINDOW clause of the query being read names.
    windows: Vec<(Ident<'a>, Over<'a>)>,
    /// Those of the text.
    params: Bound<'a>,
}

/// What a window function is over, as `OVER (...)` or a WINDOW clause writes it.
#[derive(Clone)]
struct Over<'a> {
    partition: Vec<Expr<'a>>,
    order: Vec<OrderItem<'a>>,
    frame: Option<WindowFrame>,
}

/// What a query may say that a table is in.
#[derive(Clone, Copy)]
pub(super) enum InSchema<'a> {
    /// Nothing: it names each alone.
    Refused,
    /// Any schema: the table is then called so ([`with_schema`]), in the names.
    Any(&'a Names),
    /// These, or the last of them: the table is called by all ([`at_home`]).
    Home(&'a [String], &'a Names),
}

impl<'a> Parser<'a> {
    pub(super) fn new(input: &'a str, in_schema: InSchema<'a>) -> PResult<Self> {
        if input.len() > MAX_SQL_BYTES {
            return Err(ParseError::unsupported(
                "sql is longer than 64 KiB",
                MAX_SQL_BYTES,
            ));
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
            in_schema,
            refused: None,
            distinct_on: Vec::new(),
            windows: Vec::new(),
            params: Bound::default(),
        })
    }

    /// This, at its text's start, whose parameters are `params`.
    pub(super) fn with(self, params: Bound<'a>) -> Self {
        Self { params, ..self }
    }

    /// Counts one composite expression node (binary, unary or AND).
    fn grow(&mut self) -> PResult<()> {
        self.nodes += 1;
        if self.nodes > MAX_EXPR_NODES {
            return Err(ParseError::unsupported(
                "expression is too large",
                self.cur.start,
            ));
        }
        Ok(())
    }

    /// `parse`, one level deeper, refused past [`MAX_EXPR_DEPTH`] levels.
    fn deeper<T>(&mut self, parse: impl FnOnce(&mut Self) -> PResult<T>) -> PResult<T> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(ParseError::unsupported(
                "expression is nested too deeply",
                self.cur.start,
            ));
        }
        self.depth += 1;
        let parsed = parse(self);
        self.depth -= 1;
        parsed
    }

    /// The number of the nested query just closed.
    fn close(&mut self) -> PResult<usize> {
        if self.subqueries == MAX_NESTED {
            return Err(ParseError::unsupported(
                "more than 16 nested queries",
                self.cur.start,
            ));
        }
        self.subqueries += 1;
        Ok(self.subqueries - 1)
    }

    fn bump(&mut self) -> PResult<()> {
        self.cur = self.lx.next()?;
        Ok(())
    }

    fn expect(&mut self, k: TokKind) -> PResult<Tok<'a>> {
        if self.cur.kind == k {
            let t = self.cur;
            self.bump()?;
            Ok(t)
        } else {
            Err(ParseError::unsupported("unexpected token", self.cur.start))
        }
    }

    fn eat(&mut self, k: TokKind) -> PResult<bool> {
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

    pub(super) fn parse_query(mut self) -> PResult<Written<'a>> {
        let query = self.parse_whole()?;
        self.refused.map_or(Ok(query), Err)
    }

    /// A name with where it starts.
    fn parse_part(&mut self) -> PResult<(usize, Ident<'a>)> {
        Ok((self.cur.start, self.parse_ident()?))
    }

    /// What the query calls `table`, said to be `within` a schema, or that of a catalog.
    fn table_in(&mut self, within: &[(usize, Ident<'a>)], table: Ident<'a>) -> Ident<'a> {
        let Some(&(start, _)) = within.first() else {
            return table;
        };
        let mut parts: Vec<_> = within.iter().map(|(_, name)| name.0).collect();
        let refused = match self.in_schema {
            InSchema::Any(names) => {
                parts.push(table.0);
                return names.add(with_schema(&parts));
            }
            InSchema::Home(home, names) if is_end_of(&parts, home) => {
                return names.add(at_home(home, table.0));
            }
            InSchema::Home(..) => "a table of another database is not supported",
            InSchema::Refused => "a table's name with its database's is not supported",
        };
        (self.refused).get_or_insert_with(|| ParseError::unsupported(refused, start));
        table
    }

    /// Whether the token is a name that may alias what precedes it: not a word that goes on
    /// with a join, a set operation, a window or the rows to fetch.
    fn alias_follows(&self) -> bool {
        let words = "join inner left right full cross natural semi anti asof positional on using \
                     union intersect except qualify window fetch";
        self.is_name() && !words.split(' ').any(|word| self.cur_is(word))
    }

    fn cur_is(&self, word: &str) -> bool {
        self.cur.is(word)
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
                return Err(ParseError::unsupported(
                    "duplicate model option",
                    self.cur.start,
                ));
            }
            seen.push(normalized.clone());
            self.expect(TokKind::Eq)?;
            match normalized.as_str() {
                "model_type" => {
                    let value = self.expect(TokKind::Str)?;
                    saw_model_type = true;
                    if !string_value(value.lex).eq_ignore_ascii_case("kmeans") {
                        return Err(ParseError::unsupported(
                            "only model_type 'kmeans' is supported",
                            value.start,
                        ));
                    }
                }
                "num_clusters" => options.clusters = self.parse_u32_value()?,
                "max_iterations" => options.max_iterations = self.parse_u32_value()?,
                "seed" => options.seed = self.parse_u64()?,
                "tolerance" => options.tolerance = self.parse_f64_value()?,
                _ => {
                    return Err(ParseError::unsupported(
                        "unknown model option",
                        self.cur.start,
                    ))
                }
            }
            if self.eat(TokKind::Comma)? {
                continue;
            }
            break;
        }
        self.expect(TokKind::RParen)?;
        if !saw_model_type {
            return Err(ParseError::unsupported(
                "model_type option is required",
                self.cur.start,
            ));
        }
        if options.clusters == 0
            || options.max_iterations == 0
            || !options.tolerance.is_finite()
            || options.tolerance < 0.0
        {
            return Err(ParseError::unsupported(
                "invalid kmeans options",
                self.cur.start,
            ));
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

    fn expect_ident_word(&mut self, word: &str) -> PResult<()> {
        if self.eat_ident_word(word)? {
            Ok(())
        } else {
            Err(ParseError::unsupported("unexpected token", self.cur.start))
        }
    }

    /// Whether the token is DISTINCT, which is then consumed, as is an ALL: it says what is so
    /// without it. One that nothing follows for it to be of is left, a column's name.
    fn eat_distinct(&mut self) -> PResult<bool> {
        use TokKind::{Comma, Eof, KwAs, KwFrom, RParen, Semi};
        let ends = |next: Tok<'_>| matches!(next.kind, Comma | Eof | KwAs | KwFrom | RParen | Semi);
        if self.cur_is("all") && !self.peek().is_some_and(ends) {
            self.bump()?;
            return Ok(false);
        }
        self.eat(TokKind::KwDistinct)
    }

    /// Whether the token is `word`, in any case and no quotes, which is then consumed.
    fn eat_ident_word(&mut self, word: &str) -> PResult<bool> {
        let found = self.cur_is(word);
        if found {
            self.bump()?;
        }
        Ok(found)
    }

    fn parse_u32_value(&mut self) -> PResult<u32> {
        let at = self.cur.start;
        let value = self.parse_u64()?;
        u32::try_from(value).map_err(|_| ParseError::unsupported("integer option out of range", at))
    }

    fn parse_f64_value(&mut self) -> PResult<f64> {
        if matches!(self.cur.kind, TokKind::Int | TokKind::Num) {
            let token = self.cur;
            self.bump()?;
            number::<f64>(token.lex)
                .ok()
                .filter(|value| value.is_finite())
                .ok_or(ParseError::unsupported(
                    "invalid numeric option",
                    token.start,
                ))
        } else {
            Err(ParseError::unsupported(
                "expected numeric option",
                self.cur.start,
            ))
        }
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
        Ok(Expr::call(name.0, args))
    }

    /// Whether a `(` follows the token, which calls the aggregate it names.
    fn calls(&self) -> bool {
        (self.peek()).is_some_and(|next| next.kind == TokKind::LParen)
    }

    /// The token after this one, if one lexes.
    fn peek(&self) -> Option<Tok<'a>> {
        self.lx.clone().next().ok()
    }

    fn is_name(&self) -> bool {
        matches!(self.cur.kind, TokKind::Ident | TokKind::Quoted)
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

    fn parse_ident(&mut self) -> PResult<Ident<'a>> {
        if self.is_name() {
            let t = self.cur;
            self.bump()?;
            Ok(Ident(t.lex))
        } else if self.at_param() {
            Err(ParseError::invalid(
                "a parameter stands for a value, and not for a name",
                self.cur.start,
            ))
        } else {
            Err(ParseError::unsupported(
                "expected identifier",
                self.cur.start,
            ))
        }
    }

    /// Whether the token is a parameter, which a host that takes none has no token for.
    fn at_param(&self) -> bool {
        cfg!(feature = "native") && self.cur.kind == TokKind::Param
    }

    /// The parameter that the token is: where the text may have none, no character of its SQL.
    fn parse_param(&mut self) -> PResult<Param<'a>> {
        let at = self.expect(TokKind::Param)?.start;
        (self.params.at(at)).ok_or(ParseError::unsupported("unexpected character", at))
    }

    /// A count of rows, or a parameter that stands for one.
    fn parse_rows(&mut self) -> PResult<u64> {
        if !self.at_param() {
            return self.parse_u64();
        }
        let param = self.parse_param()?;
        let rows = match param.value {
            Value::Int(rows) => u64::try_from(*rows).ok(),
            _ => None,
        };
        rows.ok_or(ParseError::invalid(
            "a count of rows is a whole number from 0",
            param.at,
        ))
    }

    /// Refuses `keys`, those of a clause from `at`, where a parameter is one of them, as DuckDB
    /// does: a number written there is a column's place, and a value is none.
    fn check_keys<'e>(&self, at: usize, keys: impl IntoIterator<Item = &'e Expr<'a>>) -> PResult<()>
    where
        'a: 'e,
    {
        match (keys.into_iter()).any(|key| matches!(key, Expr::Param(_))) {
            true => Err(ParseError::invalid(
                "a parameter as a key of GROUP BY, ORDER BY or DISTINCT ON",
                at,
            )),
            false => Ok(()),
        }
    }

    fn parse_u64(&mut self) -> PResult<u64> {
        if self.cur.kind == TokKind::Int {
            let t = self.cur;
            self.bump()?;
            // The lexer gives digits alone, which only fail to parse when they are too many.
            number::<u64>(t.lex)
                .map_err(|_| ParseError::unsupported("an integer past 64 bits", t.start))
        } else {
            Err(ParseError::unsupported("expected integer", self.cur.start))
        }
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
