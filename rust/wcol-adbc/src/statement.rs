//! The statements that make and drop tables and schemas. The engine reads queries alone, and its
//! lexer is its own, so what comes before a query is read here, by the same rules for names and
//! comments.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::change::{Existing, NothingToDo};
use crate::names::{SchemaName, TableName};

/// A table to make or drop.
#[derive(Debug, PartialEq, Eq)]
pub struct At {
    /// The connection's, if it is not said.
    pub schema: Option<SchemaName>,
    pub table: TableName,
}

/// What a client asks for.
#[derive(Debug, PartialEq, Eq)]
pub enum Statement<'a> {
    /// Anything that is not the others: the engine reads it, and says what is wrong with it.
    Query(&'a str),
    CreateTable {
        at: At,
        existing: Existing,
        /// Its query, after as many blanks as there were bytes before it, so that where the engine
        /// says an error is, it is in the whole statement.
        query: String,
    },
    DropTable {
        at: At,
        missing: NothingToDo,
    },
    CreateSchema {
        schema: SchemaName,
        existing: NothingToDo,
    },
    DropSchema {
        schema: SchemaName,
        missing: NothingToDo,
    },
}

const SHAPES: &str = "of statements that change tables, WCOL runs CREATE [OR REPLACE] TABLE \
                      [schema.]name AS query, DROP TABLE [IF EXISTS] [schema.]name, CREATE SCHEMA \
                      [IF NOT EXISTS] name, and DROP SCHEMA [IF EXISTS] name";

/// A statement of a shape that is not known.
fn unknown() -> WcolError {
    WcolError::new(ErrorClass::Refused, SHAPES)
}

impl<'a> Statement<'a> {
    pub fn read(sql: &'a str) -> WcolResult<Self> {
        let mut head = Head { sql, at: 0 };
        match head.next() {
            Token::Word(word) if word.eq_ignore_ascii_case("create") => head.create(),
            Token::Word(word) if word.eq_ignore_ascii_case("drop") => head.dropped(),
            _ => Ok(Self::Query(sql)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token<'a> {
    Word(&'a str),
    /// A name in quotes, which is no keyword: what is between them.
    Quoted(&'a str),
    /// Any other character.
    Other(char),
    End,
}

/// A statement up to `at`, where what is not read yet begins.
#[derive(Clone, Copy)]
struct Head<'a> {
    sql: &'a str,
    at: usize,
}

impl<'a> Head<'a> {
    /// What follows `CREATE`.
    fn create(mut self) -> WcolResult<Statement<'a>> {
        if self.eat("schema") {
            let existing = self.nothing_to_do(&["if", "not", "exists"]);
            let schema = SchemaName::new(self.name()?)?;
            self.end()?;
            return Ok(Statement::CreateSchema { schema, existing });
        }
        let existing = match self.eat("or") {
            true => {
                self.expect("replace")?;
                Existing::Replaced
            }
            false => Existing::Refused,
        };
        self.expect("table")?;
        let at = self.table()?;
        self.expect("as")?;
        Ok(Statement::CreateTable {
            at,
            existing,
            query: format!("{:at$}{}", "", &self.sql[self.at..], at = self.at),
        })
    }

    /// What follows `DROP`.
    fn dropped(mut self) -> WcolResult<Statement<'a>> {
        let is_schema = self.eat("schema");
        if !is_schema {
            self.expect("table")?;
        }
        let missing = self.nothing_to_do(&["if", "exists"]);
        let dropped = match is_schema {
            true => Statement::DropSchema {
                schema: SchemaName::new(self.name()?)?,
                missing,
            },
            false => Statement::DropTable {
                at: self.table()?,
                missing,
            },
        };
        self.end()?;
        Ok(dropped)
    }

    /// Whether `words`, all of them, are next, which say that nothing to do is fine: a table may be
    /// called `if`.
    fn nothing_to_do(&mut self, words: &[&str]) -> NothingToDo {
        let mut after = *self;
        match words.iter().all(|word| after.eat(word)) {
            true => {
                *self = after;
                NothingToDo::Fine
            }
            false => NothingToDo::Failure,
        }
    }

    /// `[schema.]name`.
    fn table(&mut self) -> WcolResult<At> {
        let first = self.name()?;
        let mut after = *self;
        let (schema, table) = match after.next() {
            Token::Other('.') => {
                *self = after;
                (Some(SchemaName::new(first)?), self.name()?)
            }
            _ => (None, first),
        };
        let table = TableName::new(table)?;
        Ok(At { schema, table })
    }

    fn name(&mut self) -> WcolResult<&'a str> {
        match self.next() {
            Token::Word(name) | Token::Quoted(name) => Ok(name),
            Token::Other(_) | Token::End => Err(unknown()),
        }
    }

    /// The end of the statement, after a `;` or without.
    fn end(&mut self) -> WcolResult<()> {
        let end = match self.next() {
            Token::Other(';') => self.next(),
            other => other,
        };
        (end == Token::End).then_some(()).ok_or_else(unknown)
    }

    fn expect(&mut self, word: &str) -> WcolResult<()> {
        self.eat(word).then_some(()).ok_or_else(unknown)
    }

    /// Go past `word` if it is next.
    fn eat(&mut self, word: &str) -> bool {
        let mut after = *self;
        let is_next = matches!(after.next(), Token::Word(next) if next.eq_ignore_ascii_case(word));
        if is_next {
            *self = after;
        }
        is_next
    }

    fn next(&mut self) -> Token<'a> {
        let rest = past_blanks(&self.sql[self.at..]);
        let is_of_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
        let (token, after) = match rest.chars().next() {
            None => (Token::End, rest),
            Some('"') => match rest[1..].split_once('"') {
                // One with a quote in it is no name of the engine's.
                Some((name, after)) if !name.is_empty() && !after.starts_with('"') => {
                    (Token::Quoted(name), after)
                }
                _ => (Token::Other('"'), &rest[1..]),
            },
            Some(first) if is_of_word(first) && !first.is_ascii_digit() => {
                let end = rest.find(|c| !is_of_word(c)).unwrap_or(rest.len());
                (Token::Word(&rest[..end]), &rest[end..])
            }
            Some(other) => (Token::Other(other), &rest[other.len_utf8()..]),
        };
        self.at = self.sql.len() - after.len();
        token
    }
}

/// `sql` from its first character that is no blank and in no comment. A comment that is not closed
/// is left, and is then of no shape.
fn past_blanks(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start_matches([' ', '\n', '\r', '\t']);
        let after = if sql.starts_with("--") {
            Some(sql.find('\n').map_or("", |end| &sql[end..]))
        } else if let Some(comment) = sql.strip_prefix("/*") {
            comment.split_once("*/").map(|(_, after)| after)
        } else {
            None
        };
        match after {
            Some(after) => sql = after,
            None => return sql,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(schema: Option<&str>, table: &str) -> At {
        At {
            schema: schema.map(|name| SchemaName::new(name).unwrap()),
            table: TableName::new(table).unwrap(),
        }
    }

    #[test]
    fn a_table_is_made_of_whatever_follows_as() {
        use Existing::{Refused, Replaced};
        for (sql, made, how, of) in [
            (
                "CREATE TABLE t AS SELECT 1",
                at(None, "t"),
                Refused,
                "SELECT 1",
            ),
            (
                "create or replace table S . T as (select 1);",
                at(Some("s"), "t"),
                Replaced,
                "(select 1);",
            ),
            (
                "/* a */ -- CREATE\n CREATE/**/TABLE \"s\".\"as-1\"AS\nWITH x AS (SELECT 1) SELECT 2",
                at(Some("s"), "as-1"),
                Refused,
                "WITH x AS (SELECT 1) SELECT 2",
            ),
        ] {
            let Ok(Statement::CreateTable {
                at,
                existing,
                query,
            }) = Statement::read(sql)
            else {
                panic!("{sql}");
            };
            assert_eq!(query.len(), sql.len(), "{sql}: every byte keeps its place");
            assert_eq!((at, existing, query.trim_start()), (made, how, of), "{sql}");
        }
    }

    #[test]
    fn a_schema_is_made_and_dropped_and_a_table_dropped_by_name_alone() {
        use NothingToDo::{Failure, Fine};
        let schema = |name| SchemaName::new(name).unwrap();
        for (sql, read) in [
            (
                "DROP TABLE t",
                Statement::DropTable {
                    at: at(None, "t"),
                    missing: Failure,
                },
            ),
            (
                "drop table if exists s.\"a-b\" ; -- gone",
                Statement::DropTable {
                    at: at(Some("s"), "a-b"),
                    missing: Fine,
                },
            ),
            (
                "DROP TABLE if",
                Statement::DropTable {
                    at: at(None, "if"),
                    missing: Failure,
                },
            ),
            (
                "CREATE SCHEMA Main;",
                Statement::CreateSchema {
                    schema: schema("main"),
                    existing: Failure,
                },
            ),
            (
                "create schema if not exists \"main\"",
                Statement::CreateSchema {
                    schema: schema("main"),
                    existing: Fine,
                },
            ),
            (
                "DROP SCHEMA IF EXISTS main",
                Statement::DropSchema {
                    schema: schema("main"),
                    missing: Fine,
                },
            ),
        ] {
            assert_eq!(Statement::read(sql), Ok(read), "{sql}");
        }
    }

    #[test]
    fn a_name_or_a_comment_makes_no_statement() {
        for sql in [
            "SELECT * FROM \"DROP TABLE t\"",
            "-- DROP TABLE t\nSELECT 1",
            "/* CREATE TABLE t AS */ SELECT 1",
            "\"DROP\" TABLE t",
            "SELECT 'x; DROP TABLE t'",
            "/* DROP TABLE t",
            "",
        ] {
            assert_eq!(Statement::read(sql), Ok(Statement::Query(sql)), "{sql}");
        }
    }

    #[test]
    fn a_statement_of_another_shape_is_refused() {
        for sql in [
            "CREATE TABLE t (a INTEGER)",
            "CREATE VIEW v AS SELECT 1",
            "CREATE TEMP TABLE t AS SELECT 1",
            "CREATE TABLE IF NOT EXISTS t AS SELECT 1",
            "CREATE TABLE db.s.t AS SELECT 1",
            "CREATE TABLE s. AS SELECT 1",
            "CREATE TABLE \"a\"\"b\" AS SELECT 1",
            "CREATE TABLE \"or\" \"as\" SELECT 1",
            "CREATE \"TABLE\" t AS SELECT 1",
            "CREATE OR TABLE t AS SELECT 1",
            "CREATE OR REPLACE SCHEMA s",
            "CREATE SCHEMA s.t",
            "CREATE SCHEMA IF EXISTS s",
            "DROP TABLE t, u",
            "DROP TABLE t; DROP TABLE u",
            "DROP TABLE t CASCADE",
            "DROP TABLE db.s.t",
            "DROP SCHEMA s CASCADE",
            "DROP VIEW v",
            "DROP TABLE t /* not closed",
            "DROP",
        ] {
            assert_eq!(Statement::read(sql), Err(unknown()), "{sql}");
        }
    }

    #[test]
    fn a_name_that_leads_elsewhere_is_refused_wherever_it_is() {
        for name in ["..", "../t", "a/b", "/etc", ".wcol-schema", "a b"] {
            for sql in [
                format!("CREATE TABLE \"{name}\" AS SELECT 1"),
                format!("CREATE OR REPLACE TABLE s.\"{name}\" AS SELECT 1"),
                format!("CREATE TABLE \"{name}\".t AS SELECT 1"),
                format!("DROP TABLE \"{name}\".t"),
                format!("DROP TABLE IF EXISTS s.\"{name}\""),
                format!("CREATE SCHEMA \"{name}\""),
                format!("DROP SCHEMA \"{name}\""),
            ] {
                let why = Statement::read(&sql).unwrap_err();
                assert_eq!(why.class(), ErrorClass::Refused, "{sql}");
                assert!(why.as_str().contains(&format!("{name:?}")), "{why}");
            }
        }
    }
}
