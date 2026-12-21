//! Hand-written parser for the small SQL dialect WCOL plans from.
//! No dependencies, so it stays small in Wasm; strict about what it accepts.

mod plan;
#[cfg(test)]
pub use plan::plan_query;
pub use plan::{
    break_ties_at_limit, plan_lowered, plan_lowered_join, Column, JoinOn, OutputItem, OutputSource,
    PlanError,
};

mod ast;
mod fuse;
mod inline;
mod lexer;
mod lift;
mod lower;
mod parser;
mod split;
#[cfg(test)]
mod tests;
mod unnest;
mod walk;

pub use ast::*;
pub use inline::{inline, subquery, Answer, Inlined, Nesting, Value};
use lexer::*;
use parser::*;
pub use unnest::unnest;

/// `input` parsed, the names its rewrites make up kept in `names`.
pub fn parse_query<'a>(input: &'a str, names: &'a Names) -> PResult<Written<'a>> {
    Parser::new(input, names)?.parse_query()
}

/// [`parse_query`], the names it makes up kept for the rest of the test.
#[cfg(test)]
pub fn parse_sql_v0(input: &str) -> PResult<Written<'_>> {
    parse_query(input, Box::leak(Box::default()))
}

pub fn parse_statement<'a>(input: &'a str, names: &'a Names) -> PResult<Statement<'a>> {
    let mut parser = Parser::new(input, names)?;
    if parser.cur.kind == TokKind::Ident && parser.cur.lex.eq_ignore_ascii_case("CREATE") {
        parser.parse_create_model()
    } else {
        parser
            .parse_query()
            .map(|query| Statement::Query(Box::new(query)))
    }
}
