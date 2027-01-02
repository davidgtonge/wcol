//! A query's parameters, `?`, `$1` and `$name`, which stand for values that its host was given
//! beside the text. Each becomes a literal of the syntax tree: nothing of a value is read as SQL.
//! Only native hosts take any: each holds a [`NativeHost`].

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use super::clock::name_as_written;
use super::lexer::{is_digit, Lexer, Tok, TokKind};
use super::walk::{exprs_mut, visit_mut, visit_queries};
use super::{CastKind, Expr, Ident, Names, NumberKind, Sql, Value, Written};
use crate::plan::refusal::bad_input;
use wcol_data::error::WcolResult;
use wcol_exec::program::native::NativeHost;

/// The values of a query's parameters, by their names: a `?`'s or a `$1`'s is its number.
#[derive(Clone, Debug, PartialEq)]
pub struct Params {
    values: BTreeMap<String, Value>,
    host: NativeHost,
}

impl Params {
    pub fn new(values: BTreeMap<String, Value>, host: NativeHost) -> Self {
        Self { values, host }
    }
}

/// Those a host makes for one.
impl Value {
    /// NULL, as SQL writes it.
    pub fn null() -> Self {
        Self::Null(CastKind::Other)
    }

    /// The DOUBLE `value`, if it is finite.
    pub fn double(value: f64) -> Option<Self> {
        Self::float(value, NumberKind::Double)
    }
}

/// A parameter in a query's text, and what it stands for.
#[derive(Debug, Clone, PartialEq)]
pub struct Param<'a> {
    /// Where it starts.
    pub(super) at: usize,
    /// As DuckDB names it: a `?` by its number, `$1`.
    pub(super) name: Ident<'a>,
    pub(super) value: &'a Value,
    host: NativeHost,
}

/// A query's parameters, in order, if it may have any.
#[derive(Clone, Default)]
pub struct Bound<'a>(Option<(Rc<[Param<'a>]>, NativeHost)>);

impl<'a> Bound<'a> {
    /// The one that starts at `at`.
    pub fn at(&self, at: usize) -> Option<Param<'a>> {
        let (params, _) = self.0.as_ref()?;
        let place = params.binary_search_by_key(&at, |param| param.at);
        place.ok().map(|place| params[place].clone())
    }
}

/// How a query writes its parameters. DuckDB has `?` and `$1` in one query too, where which value
/// a `?` is depends on what is before it.
#[derive(Clone, Copy, PartialEq)]
enum Style {
    InOrder,
    Numbered,
    Named,
}

/// Where `text` has parameters, in order, and the style and the name of each.
fn marks(text: &str) -> WcolResult<Vec<(usize, Style, String)>> {
    let (mut lexer, mut marks) = (Lexer::new(text), Vec::new());
    loop {
        let Tok { kind, start, lex } = lexer.next()?;
        let (style, name) = match (kind, lex.get(1..)) {
            (TokKind::Eof, _) => return Ok(marks),
            (TokKind::Param, Some("")) => (Style::InOrder, (marks.len() + 1).to_string()),
            (TokKind::Param, Some(name)) if name.bytes().all(is_digit) => {
                (Style::Numbered, name.into())
            }
            (TokKind::Param, Some(name)) => (Style::Named, name.into()),
            _ => continue,
        };
        marks.push((start, style, name));
    }
}

/// The parameters of `sql`, each with its value, and its name kept in `names`. Each has
/// one, and each value a parameter. None where the host takes none: the parser refuses them.
pub(crate) fn bind<'a>(sql: Sql<'a>, names: &'a Names) -> WcolResult<Bound<'a>> {
    let Some((Params { values, .. }, host)) = sql.params.zip(NativeHost::HERE) else {
        return Ok(Bound::default());
    };
    let marks = marks(sql.text)?;
    if marks.windows(2).any(|pair| pair[0].1 != pair[1].1) {
        return Err(bad_input(
            "a query's parameters are all ?, all numbered, as $1, or all named, as $name",
        ));
    }
    let mut unused: BTreeSet<&str> = values.keys().map(String::as_str).collect();
    let bound = |(at, _, name): (usize, Style, String)| {
        let none = || bad_input(format!("the query's parameter ${name} has no value"));
        let value = values.get(&name).ok_or_else(none)?;
        unused.remove(name.as_str());
        let name = names.add(format!("${name}"));
        Ok(Param {
            at,
            name,
            value,
            host,
        })
    };
    let params = marks.into_iter().map(bound).collect::<WcolResult<_>>()?;
    match unused.first() {
        Some(name) => Err(bad_input(format!(
            "a value for ${name}, which is no parameter of the query"
        ))),
        None => Ok(Bound(Some((params, host)))),
    }
}

/// Make each parameter in `query`, and in the queries it nests, the literal of its value. A SELECT
/// item without an alias is named in `names`, where there are any, by its parameters and not by
/// their values, as DuckDB names it.
pub(crate) fn set_params<'a>(query: &mut Written<'a>, names: Option<&'a Names>) {
    if NativeHost::HERE.is_none() {
        return;
    }
    visit_queries(query, &mut |query| {
        name_as_written(query, names, &|expr| matches!(expr, Expr::Param(_)));
        for expr in exprs_mut(query) {
            visit_mut(expr, &mut |expr| {
                if let Expr::Param(param) = expr {
                    *expr = param.value.expr();
                }
                true
            });
        }
    });
}

#[cfg(all(test, feature = "native"))]
mod tests;
