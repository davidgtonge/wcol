//! Tokens and the lexer.

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TokKind {
    Eof,

    // punctuation
    LParen,
    RParen,
    Comma,
    Dot,
    Semi,
    Star,

    // operators
    Plus,
    Minus,
    Slash,
    Percent,
    /// `::`, a cast.
    DoubleColon,
    /// `||`, text joined.
    Concat,
    Eq,
    Ne, // <> or !=
    Lt,
    Le,
    Gt,
    Ge,
    /// `~`, and `!~` its negation: a regular expression found anywhere in the text.
    Tilde,
    NotTilde,

    // literals / id
    Ident,
    /// A name in quotes, never a keyword; its text is between them.
    Quoted,
    Int,
    /// `1.5` or `1e308`. Integers stay [`TokKind::Int`] so values above 2^53 stay exact.
    Num,
    Str,

    // keywords
    KwSelect,
    KwFrom,
    KwWhere,
    KwGroup,
    KwBy,
    KwHaving,
    KwOrder,
    KwAsc,
    KwDesc,
    KwLimit,
    KwOffset,
    KwAs,
    KwDistinct,
    KwAnd,
    KwOr,
    KwNot,
    KwLike,
    KwIn,
    KwIs,
    KwNull,
    KwTrue,
    KwFalse,
    KwBetween,
    KwCase,
    KwWhen,
    KwThen,
    KwElse,
    KwEnd,

    // aggregate names treated as keywords for speed
    KwCount,
    KwSum,
    KwAvg,
    KwMin,
    KwMax,
    KwApproxCountDistinct,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Tok<'a> {
    pub(super) kind: TokKind,
    pub(super) start: usize,
    pub(super) lex: &'a str,
}

impl Tok<'_> {
    /// Whether it is `word` in any case, one of SQL's words that no [`TokKind`] is kept for.
    pub(super) fn is(&self, word: &str) -> bool {
        self.kind == TokKind::Ident && self.lex.eq_ignore_ascii_case(word)
    }
}

#[derive(Clone)]
pub(super) struct Lexer<'a> {
    pub(super) s: &'a str,
    pub(super) b: &'a [u8],
    pub(super) i: usize,
    pub(super) len: usize,
}

impl<'a> Lexer<'a> {
    pub(super) fn new(s: &'a str) -> Self {
        Self {
            s,
            b: s.as_bytes(),
            i: 0,
            len: s.len(),
        }
    }

    pub(super) fn peek_byte(&self) -> Option<u8> {
        if self.i < self.len {
            Some(self.b[self.i])
        } else {
            None
        }
    }

    pub(super) fn bump(&mut self) -> Option<u8> {
        if self.i < self.len {
            let c = self.b[self.i];
            self.i += 1;
            Some(c)
        } else {
            None
        }
    }

    /// An error at `at` that DuckDB's parser gives too, if DuckDB reads the first `read` bytes as
    /// this lexer does. It may not after a backslash, which escapes a quote in its `E'...'`
    /// literals, or after a `/*`, as its comments nest and these do not: what stops this lexer may
    /// then be inside a literal or a comment of DuckDB's, so the text stays unsupported.
    pub(super) fn not_sql(&self, msg: &'static str, at: usize, read: usize) -> ParseError {
        let read = &self.s[..read];
        let kind = match read.contains('\\') || read.contains("/*") {
            true => ParseErrorKind::Unsupported,
            false => ParseErrorKind::Invalid,
        };
        ParseError { kind, msg, at }
    }

    /// Skips whitespace, `-- ...` to the end of its line, and `/* ... */`.
    pub(super) fn skip_ws(&mut self) -> PResult<()> {
        loop {
            match (self.peek_byte(), self.b.get(self.i + 1)) {
                (Some(b' ' | b'\n' | b'\r' | b'\t'), _) => self.i += 1,
                (Some(b'-'), Some(b'-')) => {
                    let line = self.b[self.i..].iter().position(|&c| c == b'\n');
                    self.i = line.map_or(self.len, |at| self.i + at);
                }
                (Some(b'/'), Some(b'*')) => {
                    let close = self.s[self.i + 2..]
                        .find("*/")
                        .ok_or_else(|| self.not_sql("unterminated comment", self.i, self.i))?;
                    self.i += 2 + close + 2;
                }
                _ => return Ok(()),
            }
        }
    }

    pub(super) fn next(&mut self) -> PResult<Tok<'a>> {
        self.skip_ws()?;
        let start = self.i;
        let Some(c) = self.bump() else {
            return Ok(Tok {
                kind: TokKind::Eof,
                start,
                lex: "",
            });
        };

        let kind = match c {
            b'(' => TokKind::LParen,
            b')' => TokKind::RParen,
            b',' => TokKind::Comma,
            b'.' => TokKind::Dot,
            b';' => TokKind::Semi,
            b'*' => TokKind::Star,
            b'/' => TokKind::Slash,
            b'%' => TokKind::Percent,
            b'+' => TokKind::Plus,
            b':' if self.peek_byte() == Some(b':') => {
                self.i += 1;
                TokKind::DoubleColon
            }
            b'|' if self.peek_byte() == Some(b'|') => {
                self.i += 1;
                TokKind::Concat
            }
            b'-' => {
                // could be negative int; we treat '-' as token, parser can handle unary if desired
                TokKind::Minus
            }
            b'=' => TokKind::Eq,
            b'!' if self.peek_byte() == Some(b'=') => {
                self.i += 1;
                TokKind::Ne
            }
            b'!' if self.peek_byte() == Some(b'~') => {
                self.i += 1;
                TokKind::NotTilde
            }
            b'~' => TokKind::Tilde,
            b'<' => {
                if self.peek_byte() == Some(b'=') {
                    self.i += 1;
                    TokKind::Le
                } else if self.peek_byte() == Some(b'>') {
                    self.i += 1;
                    TokKind::Ne
                } else {
                    TokKind::Lt
                }
            }
            b'>' => {
                if self.peek_byte() == Some(b'=') {
                    self.i += 1;
                    TokKind::Ge
                } else {
                    TokKind::Gt
                }
            }
            b'"' => return self.quoted_ident(start),
            b'\'' => {
                // String literal; `''` is a quote inside it.
                let mut closed = false;
                while let Some(n) = self.peek_byte() {
                    self.i += 1;
                    if n == b'\'' {
                        if self.peek_byte() == Some(b'\'') {
                            self.i += 1;
                            continue;
                        }
                        closed = true;
                        break;
                    }
                }
                if !closed {
                    // To the text's end: a backslash in the literal may be DuckDB's escape of
                    // the quote this lexer pairs with the next, and so end it there.
                    return Err(self.not_sql("unterminated string literal", start, self.len));
                }
                TokKind::Str
            }
            _ if is_ident_start(c) => {
                while let Some(n) = self.peek_byte() {
                    if is_ident_continue(n) {
                        self.i += 1;
                    } else {
                        break;
                    }
                }
                TokKind::Ident
            }
            _ if is_digit(c) => {
                while let Some(n) = self.peek_byte() {
                    if is_digit(n) {
                        self.i += 1;
                    } else {
                        break;
                    }
                }
                let mut is_float = false;
                if self.peek_byte() == Some(b'.')
                    && self.b.get(self.i + 1).is_some_and(|d| is_digit(*d))
                {
                    is_float = true;
                    self.i += 1;
                    while let Some(n) = self.peek_byte() {
                        if is_digit(n) {
                            self.i += 1;
                        } else {
                            break;
                        }
                    }
                }
                if matches!(self.peek_byte(), Some(b'e' | b'E')) {
                    let mut exp = self.i + 1;
                    if matches!(self.b.get(exp).copied(), Some(b'+' | b'-')) {
                        exp += 1;
                    }
                    if self.b.get(exp).is_some_and(|d| is_digit(*d)) {
                        is_float = true;
                        self.i = exp + 1;
                        while let Some(n) = self.peek_byte() {
                            if is_digit(n) {
                                self.i += 1;
                            } else {
                                break;
                            }
                        }
                    }
                }
                if is_float {
                    TokKind::Num
                } else {
                    TokKind::Int
                }
            }
            // No SQL has a backslash outside a literal. Any other character may be DuckDB's.
            b'\\' => return Err(self.not_sql("unexpected character", start, start)),
            _ => return Err(ParseError::unsupported("unexpected character", start)),
        };

        let lex = &self.s[start..self.i];

        let kind = if kind == TokKind::Ident {
            match keyword_kind(lex) {
                Some(k) => k,
                None => TokKind::Ident,
            }
        } else {
            kind
        };

        Ok(Tok { kind, start, lex })
    }

    /// `"name"`, from just past its opening quote. Names borrow the SQL text, so one with a `""`
    /// in it is refused.
    fn quoted_ident(&mut self, start: usize) -> PResult<Tok<'a>> {
        let close = self.s[self.i..]
            .find('"')
            .ok_or_else(|| self.not_sql("unterminated quoted identifier", start, start))?;
        let name = &self.s[self.i..self.i + close];
        self.i += close + 1;
        if self.peek_byte() == Some(b'"') {
            let msg = "quotes inside quoted identifiers are not supported";
            return Err(ParseError::unsupported(msg, start));
        }
        if name.is_empty() {
            return Err(self.not_sql("empty quoted identifier", start, start));
        }
        Ok(Tok {
            kind: TokKind::Quoted,
            start,
            lex: name,
        })
    }
}

pub(super) fn is_ident_start(c: u8) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_uppercase() || c == b'_'
}
pub(super) fn is_ident_continue(c: u8) -> bool {
    is_ident_start(c) || is_digit(c)
}
pub(super) fn is_digit(c: u8) -> bool {
    c.is_ascii_digit()
}

pub(super) fn eq_kw(lex: &str, kw: &str) -> bool {
    // ASCII case-insensitive, no alloc
    lex.eq_ignore_ascii_case(kw)
}

pub(super) fn keyword_kind(lex: &str) -> Option<TokKind> {
    Some(if eq_kw(lex, "select") {
        TokKind::KwSelect
    } else if eq_kw(lex, "from") {
        TokKind::KwFrom
    } else if eq_kw(lex, "where") {
        TokKind::KwWhere
    } else if eq_kw(lex, "group") {
        TokKind::KwGroup
    } else if eq_kw(lex, "by") {
        TokKind::KwBy
    } else if eq_kw(lex, "having") {
        TokKind::KwHaving
    } else if eq_kw(lex, "order") {
        TokKind::KwOrder
    } else if eq_kw(lex, "asc") {
        TokKind::KwAsc
    } else if eq_kw(lex, "desc") {
        TokKind::KwDesc
    } else if eq_kw(lex, "limit") {
        TokKind::KwLimit
    } else if eq_kw(lex, "offset") {
        TokKind::KwOffset
    } else if eq_kw(lex, "as") {
        TokKind::KwAs
    } else if eq_kw(lex, "distinct") {
        TokKind::KwDistinct
    } else if eq_kw(lex, "and") {
        TokKind::KwAnd
    } else if eq_kw(lex, "or") {
        TokKind::KwOr
    } else if eq_kw(lex, "not") {
        TokKind::KwNot
    } else if eq_kw(lex, "like") {
        TokKind::KwLike
    } else if eq_kw(lex, "in") {
        TokKind::KwIn
    } else if eq_kw(lex, "is") {
        TokKind::KwIs
    } else if eq_kw(lex, "null") {
        TokKind::KwNull
    } else if eq_kw(lex, "true") {
        TokKind::KwTrue
    } else if eq_kw(lex, "false") {
        TokKind::KwFalse
    } else if eq_kw(lex, "between") {
        TokKind::KwBetween
    } else if eq_kw(lex, "case") {
        TokKind::KwCase
    } else if eq_kw(lex, "when") {
        TokKind::KwWhen
    } else if eq_kw(lex, "then") {
        TokKind::KwThen
    } else if eq_kw(lex, "else") {
        TokKind::KwElse
    } else if eq_kw(lex, "end") {
        TokKind::KwEnd
    } else if eq_kw(lex, "count") {
        TokKind::KwCount
    } else if eq_kw(lex, "sum") {
        TokKind::KwSum
    } else if eq_kw(lex, "avg") {
        TokKind::KwAvg
    } else if eq_kw(lex, "min") {
        TokKind::KwMin
    } else if eq_kw(lex, "max") {
        TokKind::KwMax
    } else if eq_kw(lex, "approx_count_distinct") {
        TokKind::KwApproxCountDistinct
    } else {
        return None;
    })
}
