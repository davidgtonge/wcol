//! Hand-written parser for the small SQL dialect WCOL plans from.
//! No dependencies, so it stays small in Wasm; strict about what it accepts.

mod plan;
#[cfg(test)]
pub use plan::plan_query;
#[cfg(feature = "iceberg")]
pub use plan::read_filters;
pub use plan::{
    break_ties_at_limit, null_print, null_type, plan_lowered, plan_lowered_join, Column, JoinOn,
    NumberKind, Numbers, OutputItem, OutputSource, PlanError,
};

mod ast;
mod beside;
mod calls;
mod clock;
mod constants;
mod cut;
mod exists;
mod fold;
mod free_names;
mod functions;
mod fuse;
mod group_first;
mod grouping_sets;
mod groups_once;
mod implied;
mod in_schema;
mod inline;
mod kept_rows;
mod keys_within;
mod lexer;
mod lift;
mod looked_up;
mod lower;
mod names;
mod nest_join;
mod no_from;
mod one_row;
mod order_joins;
mod over_groups;
mod params;
mod parser;
mod qualify;
mod quantiles;
mod ranks;
#[cfg(feature = "native")]
mod result_types;
mod scalar;
mod series;
mod settle;
mod split;
mod tested;
#[cfg(test)]
mod tests;
#[cfg(feature = "trino")]
mod trino;
mod union;
mod unnest;
mod values;
mod walk;

pub use ast::*;
pub use beside::{excluded, set_joined};
use clock::reads_clock;
pub(crate) use clock::set_clock;
pub use clock::JobTime;
use free_names::FreeNames;
pub use functions::Function;
pub use implied::{implied_most, left_out};
pub use in_schema::at_home;
use in_schema::{is_end_of, is_with_schema, own_name, visit_tables, with_schema};
pub use inline::{inline, listed, subquery, Answer, Inlined, Nesting, Value};
use lexer::*;
pub use looked_up::{hashed, FoundColumn, LookupTable};
pub use lower::one_value;
pub use names::Names;
use names::{is_made_up, Stem};
pub(crate) use nest_join::UNEQUATED;
pub(in crate::plan) use order_joins::FILTER_KEEPS;
pub(crate) use params::{bind, set_params};
pub use params::{Bound, Param, Params};
use parser::*;
#[cfg(feature = "native")]
pub use result_types::{result_types, ResultType};
pub use series::{name_unnested, Series};
pub use settle::{settle, AsWritten};
pub use tested::tested;
#[cfg(feature = "trino")]
pub use trino::{from_trino, Alike};
pub use unnest::unnest;
pub use values::written;
use wcol_data::catalog::PhysicalType;

/// The most values a set is listed as, for an IN to test.
pub const MAX_LISTED: u64 = 65_536;

/// Whose SQL a query is written in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Dialect {
    #[default]
    DuckDb,
    /// And so Athena's: [`from_trino`] reads it, all that knows of it.
    #[cfg(feature = "trino")]
    Trino,
}

/// A query's text, and what says what it means.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sql<'a> {
    pub text: &'a str,
    pub dialect: Dialect,
    /// The catalog and schema that its tables are all in ([`at_home`]), or empty.
    pub home: &'a [String],
    /// What it reads the clock as: none where it may not.
    pub now: Option<JobTime>,
    /// The values its parameters stand for: `None` where it may have none.
    pub params: Option<&'a Params>,
}

impl<'a> From<&'a str> for Sql<'a> {
    fn from(text: &'a str) -> Self {
        Self {
            text,
            dialect: Dialect::default(),
            home: &[],
            now: None,
            params: None,
        }
    }
}

/// What a query's rewrites know of a table before it is planned: its columns' names, its rows,
/// and, by a column's place, what it is as a join's key, how its files store it, and a bound on how
/// many values it has, where the footers give one.
pub struct TableShape<'t> {
    pub name: &'t str,
    pub columns: Vec<&'t str>,
    /// How Trino differs in each column's type.
    #[cfg(feature = "trino")]
    pub alike: Vec<Alike>,
    /// `None` of a column no join takes as a key.
    pub key: Box<dyn Fn(usize) -> Option<KeyKind> + 't>,
    pub stored: Vec<PhysicalType>,
    pub rows: u64,
    /// Asked of a join's keys alone, as it reads the statistics of every row group.
    pub values: Box<dyn Fn(usize) -> Option<u64> + 't>,
}

/// What a column's values are as a join's keys. Two columns of a kind but `Other` are equal in a
/// join just where IN finds one's value among the other's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    Integer,
    Text,
    Date,
    Other,
}

/// `query`, as parsed, of `tables`: its names settled ([`settle`]), each column named with its
/// table ([`qualify`]) and its JOINs in the order they run ([`order_joins`]), and tested for the
/// sets they imply where that repays the graphs it takes, each worth `graph_rows` rows
/// ([`implied`]). The names it makes up are kept in `names`.
pub fn arrange<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
    graph_rows: Option<u64>,
) -> Result<(), PlanError> {
    settle(query);
    qualify::qualify(query, tables, names)?;
    let ctes = Vec::new();
    let free = FreeNames::of(query, tables, &ctes);
    order_joins::order_joins(query, tables, names, graph_rows);
    free.check(query, "order_joins");
    Ok(())
}

#[cfg(test)]
pub fn parse(input: &str) -> PResult<Written<'_>> {
    Parser::new(input, InSchema::Refused, Bound::default())?.parse_query()
}

#[cfg(test)]
pub fn parse_query(input: &str) -> PResult<Written<'_>> {
    let mut query = parse(input)?;
    settle(&mut query);
    Ok(query)
}

/// `sql`, whose tables are all in the schema `home`, parsed: each is called by its name there
/// ([`at_home`]), however much of it `sql` says. Those of no schema, an empty `home`, are named alone.
/// Its parameters are `params`.
fn parse_at<'a>(
    sql: &'a str,
    home: &'a [String],
    params: Bound<'a>,
    names: &'a Names,
) -> PResult<Written<'a>> {
    if home.is_empty() {
        return Parser::new(sql, InSchema::Refused, params)?.parse_query();
    }
    let mut query = Parser::new(sql, InSchema::Home(home, names), params)?.parse_query()?;
    visit_tables(&mut query, &[], &mut |name| {
        if !is_with_schema(name.0) {
            *name = names.add(at_home(home, name.0));
        }
    });
    Ok(query)
}

/// `sql`, of `tables` and parameters `params`, parsed: where any of them is named with its schema
/// ([`with_schema`]), so may those it reads be, but in no other than `home`, if there is one. The
/// names are kept in `names`.
pub fn parse_of<'a>(
    sql: &'a str,
    home: &'a [String],
    tables: &[TableShape<'_>],
    params: Bound<'a>,
    names: &'a Names,
) -> PResult<Written<'a>> {
    match home.is_empty() && tables.iter().any(|table| is_with_schema(table.name)) {
        true => Parser::new(sql, InSchema::Any(names), params)?.parse_query(),
        false => parse_at(sql, home, params, names),
    }
}

/// Whether `sql`, of parameters `params`, reads the clock, or a column so named, whatever its
/// tables are.
pub fn sql_reads_clock<'a>(sql: &'a str, params: Bound<'a>) -> PResult<bool> {
    Ok(reads_clock(
        &mut Parser::new(sql, InSchema::Refused, params)?.parse_whole()?,
    ))
}

/// The own names of what `sql` reads rows by: its tables, all in the schema `home`, or in none if
/// that is empty, and the queries of its WITH.
#[cfg(feature = "iceberg")]
pub fn names_read(sql: &str, home: &[String]) -> PResult<Vec<String>> {
    let (kept, mut names) = (Names::default(), Vec::new());
    unnest::names_read(
        &mut parse_at(sql, home, Bound::default(), &kept)?,
        &mut names,
    );
    Ok((names.into_iter())
        .map(|name| own_name(name).0.into())
        .collect())
}

/// The tables that `sql` reads, each once, in whatever schemas, by the parts of their names. The
/// queries of its WITH are none.
#[cfg(feature = "iceberg")]
pub fn tables_read(sql: &str) -> PResult<Vec<Vec<String>>> {
    let kept = Names::default();
    let mut query = Parser::new(sql, InSchema::Any(&kept), Bound::default())?.parse_query()?;
    let mut read: Vec<Ident<'_>> = Vec::new();
    visit_tables(&mut query, &[], &mut |name| {
        if !read.iter().any(|other| lower::same_name(*other, *name)) {
            read.push(*name);
        }
    });
    let parts = |name: Ident<'_>| in_schema::parts(name.0).map(String::from).collect();
    Ok(read.into_iter().map(parts).collect())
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
    let mut parser = Parser::new(input, InSchema::Refused, Bound::default())?;
    if parser.cur.is("CREATE") {
        parser.parse_create_model()
    } else {
        parser
            .parse_query()
            .map(|query| Statement::Query(Box::new(query)))
    }
}
