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
mod functions;
mod fuse;
mod grouping_sets;
mod implied;
mod in_schema;
mod inline;
mod kept_rows;
mod lexer;
mod lift;
mod lower;
mod names;
mod nest_join;
mod no_from;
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
mod series;
mod split;
#[cfg(test)]
mod tests;
#[cfg(feature = "trino")]
mod trino;
mod union;
mod unnest;
mod values;
mod walk;

#[cfg(feature = "iceberg")]
use std::borrow::Cow;

pub use ast::*;
pub use beside::{excluded, set_joined};
use clock::reads_clock;
pub(crate) use clock::set_clock;
pub use clock::JobTime;
pub use functions::Function;
pub use implied::{implied_most, left_out};
pub use in_schema::with_schema;
use in_schema::{is_with_schema, own_name};
pub use inline::{inline, listed, subquery, Answer, Inlined, Nesting, Value};
use lexer::*;
pub use lower::one_value;
pub use names::Names;
use names::{is_made_up, Stem};
pub(crate) use nest_join::UNEQUATED;
use parser::*;
#[cfg(feature = "native")]
pub use result_types::{result_types, ResultType};
pub use series::{name_unnested, Series};
#[cfg(feature = "trino")]
pub use trino::{from_trino, Alike};
pub use unnest::unnest;
pub use values::written;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sql<'a> {
    pub text: &'a str,
    pub dialect: Dialect,
    /// What it reads the clock as: none where it may not.
    pub now: Option<JobTime>,
}

impl<'a> From<&'a str> for Sql<'a> {
    fn from(text: &'a str) -> Self {
        Self {
            text,
            dialect: Dialect::default(),
            now: None,
        }
    }
}

/// What a query's rewrites know of a table before it is planned: its columns' names, its rows,
/// and, by a column's place, what it is as a join's key, whether it is stored as bytes, whose MIN
/// and MAX take a text's room in a group, and a bound on how many values it has, where the footers
/// give one.
pub struct TableShape<'t> {
    pub name: &'t str,
    pub columns: Vec<&'t str>,
    /// How Trino differs in each column's type.
    #[cfg(feature = "trino")]
    pub alike: Vec<Alike>,
    /// `None` of a column no join takes as a key.
    pub key: Box<dyn Fn(usize) -> Option<KeyKind> + 't>,
    pub is_bytes: Vec<bool>,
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

/// `query`, as parsed, of `tables`: each column named with its table ([`qualify`]) and its JOINs
/// in the order they run ([`order_joins`]), and tested for the sets they imply where that repays
/// the graphs it takes, each worth `graph_rows` rows ([`implied`]). The names it makes up are kept
/// in `names`.
pub fn arrange<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
    graph_rows: Option<u64>,
) -> Result<(), PlanError> {
    qualify::qualify(query, tables, names)?;
    order_joins::order_joins(query, tables, graph_rows);
    Ok(())
}

pub fn parse_query(input: &str) -> PResult<Written<'_>> {
    Parser::new(input)?.parse_query()
}

/// `sql`, of `tables`, parsed: where any of them is named with its schema ([`with_schema`]), so may
/// those it reads be. Such a name is kept in `names`.
pub fn parse_of<'a>(
    sql: &'a str,
    tables: &[TableShape<'_>],
    names: &'a Names,
) -> PResult<Written<'a>> {
    match tables.iter().any(|table| is_with_schema(table.name)) {
        true => Parser::with_schemas(sql, names)?.parse_whole(),
        false => parse_query(sql),
    }
}

/// Whether `sql` reads the clock, or a column so named, whatever its tables are.
pub fn sql_reads_clock(sql: &str) -> PResult<bool> {
    Ok(reads_clock(&mut Parser::new(sql)?.parse_whole()?))
}

/// The names `sql` reads rows by: its tables', and those its WITH gives its own queries.
#[cfg(feature = "iceberg")]
pub fn names_read(sql: &str) -> PResult<Vec<Ident<'_>>> {
    let mut names = Vec::new();
    unnest::names_read(&mut parse_query(sql)?, &mut names);
    Ok(names)
}

/// The names `sql` reads rows by, as [`names_read`], each once: those of a table named with its
/// schema as [`with_schema`] has them, by their parts.
#[cfg(feature = "iceberg")]
pub fn tables_read(sql: &str) -> PResult<Vec<Vec<String>>> {
    let (kept, mut names) = (Names::default(), Vec::new());
    let mut query = Parser::with_schemas(sql, &kept)?.parse_whole()?;
    unnest::names_read(&mut query, &mut names);
    let mut read: Vec<Ident<'_>> = Vec::new();
    for name in names {
        if !read.iter().any(|other| lower::same_name(*other, name)) {
            read.push(name);
        }
    }
    let parts = |name: Ident<'_>| in_schema::parts(name.0).map(String::from).collect();
    Ok(read.into_iter().map(parts).collect())
}

/// `sql` with each table named alone that it names `within` a catalog and database, or the last of
/// these. Blanks stand for what is left out, so that all else keeps its place. An error if a table is
/// in another, or if a query of a WITH has its name, which it would then be read as.
#[cfg(feature = "iceberg")]
pub fn tables_alone<'a>(sql: &'a str, within: &[&str]) -> PResult<Cow<'a, str>> {
    let mut parser = Parser::new(sql)?;
    parser.parse_whole()?;
    let mut alone = Cow::Borrowed(sql);
    for Within { at, path, table } in &parser.within {
        let refused = |msg| Err(ParseError::unsupported(msg, at.start));
        let is_ours = within.len().checked_sub(path.len()).is_some_and(|from| {
            let ours = within[from..].iter();
            (ours.zip(path)).all(|(ours, name)| ours.eq_ignore_ascii_case(name.0))
        });
        if !is_ours {
            return refused("a table of another database is not supported");
        }
        if parser
            .with
            .iter()
            .any(|name| lower::same_name(*name, *table))
        {
            return refused("a table with the name of a WITH query is not supported");
        }
        // Of as many bytes, whatever they were.
        let blank = " ".repeat(at.len());
        alone.to_mut().replace_range(at.clone(), &blank);
    }
    Ok(alone)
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
