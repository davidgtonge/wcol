//! Tokens and the lexer.

use super::*;
use std::str::FromStr;
use wcol_exec::program::native::NativeHost;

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
    /// `?`, `?1`, `$1` or `$name`, in place of a value ([`super::params`]).
    Param,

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
            b'\'' => self.text(start)?,
            b'?' | b'$' if NativeHost::HERE.is_some() => self.parameter(c, start)?,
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
            _ if is_digit(c) => self.number(),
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

    /// A text, from just past the quote that opens it at `start`; `''` is a quote inside it.
    fn text(&mut self, start: usize) -> PResult<TokKind> {
        while let Some(byte) = self.bump() {
            if byte != b'\'' {
                continue;
            }
            if self.peek_byte() != Some(b'\'') {
                return Ok(TokKind::Str);
            }
            self.i += 1;
        }
        // To the text's end: a backslash in the literal may be DuckDB's escape of the quote this
        // lexer pairs with the next, and so end it there.
        Err(self.not_sql("unterminated string literal", start, self.len))
    }

    /// A parameter, from just past its `mark`, which starts at `start`. As after a number, a letter
    /// that follows its digits starts the next token.
    fn parameter(&mut self, mark: u8, start: usize) -> PResult<TokKind> {
        let of_name: fn(u8) -> bool = match self.peek_byte() {
            Some(c) if is_digit(c) => is_digit,
            Some(c) if mark == b'$' && is_ident_start(c) => is_ident_continue,
            _ if mark == b'?' => return Ok(TokKind::Param),
            _ => return Err(ParseError::unsupported("unexpected character", start)),
        };
        while self.peek_byte().is_some_and(of_name) {
            self.i += 1;
        }
        Ok(TokKind::Param)
    }

    /// A number, from just past its first digit. A letter or a `_` that follows it starts the next
    /// token: DuckDB reads `1a` as `1 AS a`.
    fn number(&mut self) -> TokKind {
        let mut kind = TokKind::Int;
        self.digits();
        if self.peek_byte() == Some(b'.') && self.digit_at(self.i + 1) {
            self.i += 1;
            self.digits();
            kind = TokKind::Num;
        }
        if matches!(self.peek_byte(), Some(b'e' | b'E')) {
            let signed = matches!(self.b.get(self.i + 1), Some(b'+' | b'-'));
            let exponent = self.i + 1 + usize::from(signed);
            if self.digit_at(exponent) {
                self.i = exponent;
                self.digits();
                kind = TokKind::Num;
            }
        }
        kind
    }

    /// Skips digits, and each `_` between two of them.
    fn digits(&mut self) {
        while self.digit_at(self.i) || self.peek_byte() == Some(b'_') && self.digit_at(self.i + 1) {
            self.i += 1;
        }
    }

    fn digit_at(&self, at: usize) -> bool {
        self.b.get(at).is_some_and(|&c| is_digit(c))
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

/// The number `lex` writes, without the `_`s between its digits.
pub(super) fn number<T: FromStr>(lex: &str) -> Result<T, T::Err> {
    match lex.contains('_') {
        true => lex.replace('_', "").parse(),
        false => lex.parse(),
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
    } else {
        return None;
    })
}
