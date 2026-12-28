//! `WINDOW name AS (...)`: windows a query names once, for its functions to be `OVER name`. The
//! clause is after them, so it is read first, from where the query begins.

use super::super::lower::same_name;
use super::super::walk::has_query;
use super::*;

impl<'a> Parser<'a> {
    /// The windows that the WINDOW clause of the query being read names, which is after the
    /// functions over them.
    pub(super) fn windows_ahead(&self) -> PResult<Vec<(Ident<'a>, Over<'a>)>> {
        // Few queries have the word, and only those are read twice.
        let mut words = self.lx.b[self.lx.i..].windows(b"window".len());
        if !words.any(|word| word.eq_ignore_ascii_case(b"window")) {
            return Ok(Vec::new());
        }
        let mut ahead = self.clone();
        let mut open = 0usize;
        loop {
            match ahead.cur.kind {
                TokKind::Eof => return Ok(Vec::new()),
                TokKind::LParen => open += 1,
                TokKind::RParen if open == 0 => return Ok(Vec::new()),
                TokKind::RParen => open -= 1,
                _ if open > 0 => {}
                _ if ["union", "intersect", "except"]
                    .iter()
                    .any(|op| ahead.cur_is(op)) =>
                {
                    return Ok(Vec::new())
                }
                _ if ahead.names_window() => return ahead.parse_windows(),
                _ => {}
            }
            // What does not lex is for the clause it is in to say.
            if ahead.bump().is_err() {
                return Ok(Vec::new());
            }
        }
    }

    /// Whether a WINDOW clause is next, and no column of that name.
    fn names_window(&self) -> bool {
        let mut ahead = self.clone();
        let mut names = || {
            Ok::<_, ParseError>(
                ahead.eat_ident_word("window")? && {
                    ahead.parse_ident()?;
                    ahead.eat(TokKind::KwAs)? && ahead.cur.kind == TokKind::LParen
                },
            )
        };
        names().unwrap_or(false)
    }

    /// `WINDOW name AS (...) [, name AS (...)]`, or nothing.
    pub(super) fn parse_windows(&mut self) -> PResult<Vec<(Ident<'a>, Over<'a>)>> {
        let mut windows: Vec<(Ident<'a>, Over<'a>)> = Vec::new();
        if !self.eat_ident_word("window")? {
            return Ok(windows);
        }
        loop {
            let at = self.cur.start;
            let name = self.parse_ident()?;
            if windows.iter().any(|(other, _)| same_name(*other, name)) {
                return Err(ParseError::unsupported("a window named twice", at));
            }
            self.expect(TokKind::KwAs)?;
            let over = self.parse_window()?;
            let order = over.order.iter().map(|item| &item.expr);
            // Each window of that name would hold a copy, of one number.
            if over.partition.iter().chain(order).any(has_query) {
                return Err(ParseError::unsupported("a subquery in a WINDOW clause", at));
            }
            windows.push((name, over));
            if !self.eat(TokKind::Comma)? {
                return Ok(windows);
            }
        }
    }
}
