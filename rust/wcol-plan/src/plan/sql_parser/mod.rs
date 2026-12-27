//! Hand-written parser for the small SQL dialect WCOL plans from.
//! No dependencies, so it stays small in Wasm; strict about what it accepts.

mod plan;
#[cfg(test)]
pub use plan::plan_query;
#[cfg(feature = "iceberg")]
pub use plan::read_filters;
pub use plan::{
    break_ties_at_limit, plan_lowered, plan_lowered_join, Column, JoinOn, NumberKind, Numbers,
    OutputItem, OutputSource, PlanError,
};

mod ast;
mod beside;
mod constants;
mod cut;
mod exists;
mod fold;
mod functions;
mod fuse;
mod grouping_sets;
mod inline;
mod kept_rows;
mod lexer;
mod lift;
mod lower;
mod nest_join;
mod one_row;
mod order_joins;
mod over_groups;
mod parser;
mod qualify;
mod quantiles;
mod ranks;
#[cfg(feature = "native")]
mod result_types;
mod scalar;
mod split;
#[cfg(test)]
mod tests;
#[cfg(feature = "trino")]
mod trino;
mod union;
mod unnest;
mod walk;

pub use ast::*;
pub use beside::{excluded, set_joined};
pub use functions::Function;
pub use inline::{inline, listed, subquery, Answer, Inlined, Nesting, Value};
use lexer::*;
pub use lower::one_value;
pub(crate) use nest_join::UNEQUATED;
use parser::*;
#[cfg(feature = "native")]
pub use result_types::{result_types, ResultType};
#[cfg(feature = "trino")]
pub use trino::{from_trino, Alike};
pub use unnest::unnest;

/// Whose SQL a query is written in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Dialect {
    #[default]
    DuckDb,
    /// And so Athena's: [`from_trino`] reads it, all that knows of it.
    #[cfg(feature = "trino")]
    Trino,
}

/// A query's text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sql<'a> {
    pub text: &'a str,
    pub dialect: Dialect,
}

impl<'a> From<&'a str> for Sql<'a> {
    fn from(text: &'a str) -> Self {
        let dialect = Dialect::default();
        Self { text, dialect }
    }
}

/// What a query's rewrites know of a table before it is planned: its columns' names, its rows,
/// and, by a column's place, whether a join takes it as a key ([`joins_on`]) and a bound on how
/// many values it has, where the footers give one.
///
/// [`joins_on`]: wcol_exec::tasks::join::joins_on
pub struct TableShape<'t> {
    pub name: &'t str,
    pub columns: Vec<&'t str>,
    /// How Trino differs in each column's type.
    #[cfg(feature = "trino")]
    pub alike: Vec<Alike>,
    pub joins_on: Vec<bool>,
    pub rows: u64,
    /// Asked of a join's keys alone, as it reads the statistics of every row group.
    pub values: Box<dyn Fn(usize) -> Option<u64> + 't>,
}

/// `query`, as parsed, of `tables`: each column named with its table ([`qualify`]) and its JOINs
/// in the order they run ([`order_joins`]). The names it makes up are kept in `names`.
pub fn arrange<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
) -> Result<(), PlanError> {
    qualify::qualify(query, tables, names)?;
    order_joins::order_joins(query, tables);
    Ok(())
}

pub fn parse_query(input: &str) -> PResult<Written<'_>> {
    Parser::new(input)?.parse_query()
}

/// Refuses `sql`, which parses, where it writes a name that only the rewrites make up
/// ([`is_made_up`]): it would read what they hold under it. Only a name in quotes can be one.
pub fn check_names(sql: &str) -> PResult<()> {
    let mut lexer = Lexer::new(sql);
    loop {
        let token = lexer.next()?;
        match token.kind {
            TokKind::Eof => return Ok(()),
            TokKind::Quoted if is_made_up(token.lex) => {
                let what = "a name such as \"#k0\", which WCOL gives a column of its own";
                return Err(ParseError::unsupported(what, token.start));
            }
            _ => {}
        }
    }
}

pub fn parse_statement(input: &str) -> PResult<Statement<'_>> {
    let mut parser = Parser::new(input)?;
    if parser.cur.is("CREATE") {
        parser.parse_create_model()
    } else {
        parser
            .parse_query()
            .map(|query| Statement::Query(Box::new(query)))
    }
}
