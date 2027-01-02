//! `SELECT DISTINCT ON (key, ...) ... ORDER BY ...`: of the rows alike in the keys, the first in
//! the query's own order. It is read as that query with
//! `QUALIFY ROW_NUMBER() OVER (PARTITION BY key, ... ORDER BY ...) = 1`.

use super::super::lower::same_name;
use super::super::walk::{children, has_query, size};
use super::*;
use wcol_predicate::CmpOp;

impl<'a> Parser<'a> {
    /// `(key, ...)` after `DISTINCT ON`, if that is next.
    pub(super) fn parse_distinct_on(&mut self) -> PResult<Vec<Expr<'a>>> {
        let opens = self.peek().is_some_and(|next| next.kind == TokKind::LParen);
        if !(opens && self.eat_ident_word("on")?) {
            return Ok(Vec::new());
        }
        self.expect(TokKind::LParen)?;
        let at = self.cur.start;
        let keys = self.parse_expr_list()?;
        self.check_keys(at, &keys)?;
        self.expect(TokKind::RParen)?;
        Ok(keys)
    }

    /// `query`, its ORDER BY read, of the first row alone of those alike in `keys`: all its rows
    /// without keys.
    pub(super) fn keep_first_of(
        &mut self,
        query: &mut Written<'a>,
        keys: Vec<Expr<'a>>,
    ) -> PResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        if matches!(query.from.source, Source::SetOp(_)) {
            return Err(self.first_of_operand());
        }
        let refused = |msg| ParseError::unsupported(msg, self.cur.start);
        if query.qualify.is_some() {
            return Err(refused("DISTINCT ON beside QUALIFY"));
        }
        let written = |expr: &Expr<'a>| selected(expr, &query.select).map_err(refused);
        let partition = keys.iter().map(written).collect::<PResult<Vec<_>>>()?;
        let order = (query.order_by.iter())
            .map(|item| {
                let expr = written(&item.expr)?;
                Ok(OrderItem { expr, ..*item })
            })
            .collect::<PResult<Vec<_>>>()?;
        let nodes: usize = (partition.iter())
            .chain(order.iter().map(|item| &item.expr))
            .map(size)
            .sum();
        for _ in 0..nodes {
            self.grow()?;
        }
        let row = Window::new(Expr::call("row_number", []), partition, order);
        let row = Expr::Window(Box::new(row));
        query.qualify = Some(Expr::compare(CmpOp::Eq, row, Expr::Int(1)));
        Ok(())
    }

    /// Its ORDER BY would be the whole set operation's.
    pub(super) fn first_of_operand(&self) -> ParseError {
        ParseError::unsupported(
            "DISTINCT ON in a query of a set operation, but in brackets",
            self.cur.start,
        )
    }
}

/// `key`, of a DISTINCT ON or an ORDER BY, as a window can have it: what `select` has at its place
/// or last under its name, which goes before a column of that name.
fn selected<'a>(key: &Expr<'a>, select: &[SelectItem<'a>]) -> Result<Expr<'a>, &'static str> {
    let named = |name: Ident<'_>| {
        let is_it = |item: &&SelectItem<'_>| item.alias.is_some_and(|own| same_name(own, name));
        select.iter().rfind(is_it)
    };
    let expr = match key {
        Expr::Int(place) => {
            let at = usize::try_from(*place)
                .ok()
                .and_then(|at| at.checked_sub(1));
            let before = at
                .map(|at| &select[..select.len().min(at + 1)])
                .unwrap_or(&[]);
            let star =
                |item: &SelectItem<'_>| matches!(item.expr, Expr::Star | Expr::StarOf { .. });
            if before.iter().any(star) {
                return Err("DISTINCT ON a place after a *");
            }
            let item = at.and_then(|at| select.get(at));
            item.ok_or("DISTINCT ON a place that SELECT does not have")?
                .expr
                .clone()
        }
        Expr::Name(Name::Bare(name)) => named(*name).map_or(key, |item| &item.expr).clone(),
        key if reads_alias(key, &|name| named(name).is_some()) => {
            return Err("DISTINCT ON with an expression of a SELECT item's name")
        }
        key => key.clone(),
    };
    match has_query(&expr) {
        true => Err("DISTINCT ON of a subquery, or in the order of one"),
        false => Ok(expr),
    }
}

fn reads_alias(expr: &Expr<'_>, is_one: &impl Fn(Ident<'_>) -> bool) -> bool {
    match expr {
        Expr::Name(Name::Bare(name)) => is_one(*name),
        expr => children(expr)
            .into_iter()
            .any(|part| reads_alias(part, is_one)),
    }
}
