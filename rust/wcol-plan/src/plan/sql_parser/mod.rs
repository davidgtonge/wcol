//! Hand-written parser for the small SQL dialect WCOL plans from.
//! No dependencies, so it stays small in Wasm; strict about what it accepts.

mod plan;
#[cfg(test)]
pub use plan::plan_query;
pub use plan::{
    break_ties_at_limit, plan_lowered, plan_lowered_join, Column, JoinOn, NumberKind, OutputItem,
    OutputSource, PlanError,
};

mod ast;
mod beside;
mod constants;
mod cut;
mod fold;
mod fuse;
mod inline;
mod lexer;
mod lift;
mod lower;
mod nest_join;
mod one_row;
mod over_groups;
mod parser;
mod ranks;
#[cfg(feature = "native")]
mod result_types;
mod scalar;
mod split;
#[cfg(test)]
mod tests;
mod union;
mod unnest;
mod walk;

pub use ast::*;
pub use beside::{excluded, set_joined};
pub use inline::{inline, subquery, Answer, Inlined, Nesting, Value};
use lexer::*;
pub use lower::one_value;
use parser::*;
#[cfg(feature = "native")]
pub use result_types::{result_types, ResultType};
pub use unnest::unnest;

pub fn parse_query(input: &str) -> PResult<Written<'_>> {
    Parser::new(input)?.parse_query()
}

#[cfg(test)]
pub use parse_query as parse_sql_v0;

pub fn parse_statement(input: &str) -> PResult<Statement<'_>> {
    let mut parser = Parser::new(input)?;
    if parser.cur.kind == TokKind::Ident && parser.cur.lex.eq_ignore_ascii_case("CREATE") {
        parser.parse_create_model()
    } else {
        parser
            .parse_query()
            .map(|query| Statement::Query(Box::new(query)))
    }
}
