//! The statements that make and drop tables. The engine reads queries alone, and its lexer is its
//! own, so what comes before a query is read here, by the same rules for names and comments.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// What a client asks for.
#[derive(Debug, PartialEq, Eq)]
pub enum Statement<'a> {
    /// Anything that is not the others: the engine reads it, and says what is wrong with it.
    Query(&'a str),
    Create {
        table: &'a str,
        existing: Existing,
        /// Its query, after as many blanks as there were bytes before it, so that where the engine
        /// says an error is, it is in the whole statement.
        query: String,
    },
    Drop {
        table: &'a str,
        missing: Missing,
    },
}

/// What becomes of a table that has the new one's name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Existing {
    Refused,
    Replaced,
}

/// What a table to drop that is not there is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missing {
    Failure,
    Fine,
}

const SHAPES: &str = "of statements that change tables, WCOL runs CREATE [OR REPLACE] TABLE name \
                      AS query, and DROP TABLE [IF EXISTS] name";

impl<'a> Statement<'a> {
    pub fn read(sql: &'a str) -> WcolResult<Self> {
        let mut head = Head { sql, at: 0 };
        let read = match head.next() {
            Token::Word(word) if word.eq_ignore_ascii_case("create") => head.create(),
            Token::Word(word) if word.eq_ignore_ascii_case("drop") => head.dropped(),
            _ => return Ok(Self::Query(sql)),
        };
        read.ok_or_else(|| WcolError::new(ErrorClass::Refused, SHAPES))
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
    /// What follows `CREATE`: `None` if it is of no shape that is known.
    fn create(mut self) -> Option<Statement<'a>> {
        let existing = match self.eat("or") {
            true => self.eat("replace").then_some(Existing::Replaced)?,
            false => Existing::Refused,
        };
        self.eat("table").then_some(())?;
        let table = self.name()?;
        self.eat("as").then_some(())?;
        Some(Statement::Create {
            table,
            existing,
            query: format!("{:at$}{}", "", &self.sql[self.at..], at = self.at),
        })
    }

    /// What follows `DROP`, likewise.
    fn dropped(mut self) -> Option<Statement<'a>> {
        self.eat("table").then_some(())?;
        // Two words, as a table may be called `if`.
        let mut after = self;
        let missing = match after.eat("if") && after.eat("exists") {
            true => {
                self = after;
                Missing::Fine
            }
            false => Missing::Failure,
        };
        let table = self.name()?;
        let end = match self.next() {
            Token::Other(';') => self.next(),
            other => other,
        };
        (end == Token::End).then_some(Statement::Drop { table, missing })
    }

    fn name(&mut self) -> Option<&'a str> {
        match self.next() {
            Token::Word(name) | Token::Quoted(name) => Some(name),
            Token::Other(_) | Token::End => None,
        }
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

    fn create(table: &str, existing: Existing, query: &str) -> Option<(String, Existing, String)> {
        Some((table.into(), existing, query.into()))
    }

    fn created(sql: &str) -> Option<(String, Existing, String)> {
        match Statement::read(sql) {
            Ok(Statement::Create {
                table,
                existing,
                query,
            }) => {
                assert_eq!(query.len(), sql.len(), "{sql}: every byte keeps its place");
                Some((table.into(), existing, query.trim_start().into()))
            }
            _ => None,
        }
    }

    #[test]
    fn a_table_is_made_of_whatever_follows_as() {
        use Existing::{Refused, Replaced};
        for (sql, made) in [
            (
                "CREATE TABLE t AS SELECT 1",
                create("t", Refused, "SELECT 1"),
            ),
            (
                "create or replace table t as (select 1);",
                create("t", Replaced, "(select 1);"),
            ),
            (
                "/* a */ -- CREATE\n CREATE/**/TABLE \"as é\"AS\nWITH x AS (SELECT 1) SELECT 2",
                create("as é", Refused, "WITH x AS (SELECT 1) SELECT 2"),
            ),
            // The second name is a keyword only without quotes.
            ("CREATE TABLE \"or\" \"as\" SELECT 1", None),
            ("CREATE \"TABLE\" t AS SELECT 1", None),
        ] {
            assert_eq!(created(sql), made, "{sql}");
        }
    }

    #[test]
    fn a_table_is_dropped_by_its_name_alone() {
        use Missing::{Failure, Fine};
        for (sql, table, missing) in [
            ("DROP TABLE t", "t", Failure),
            ("drop table if exists \"a b\" ; -- gone", "a b", Fine),
            ("DROP TABLE if", "if", Failure),
        ] {
            assert_eq!(
                Statement::read(sql),
                Ok(Statement::Drop { table, missing }),
                "{sql}"
            );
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
            "CREATE TABLE s.t AS SELECT 1",
            "CREATE TABLE \"a\"\"b\" AS SELECT 1",
            "CREATE OR TABLE t AS SELECT 1",
            "DROP TABLE t, u",
            "DROP TABLE t; DROP TABLE u",
            "DROP TABLE t CASCADE",
            "DROP TABLE s.t",
            "DROP VIEW v",
            "DROP TABLE t /* not closed",
            "DROP",
        ] {
            let why = Statement::read(sql).unwrap_err();
            assert_eq!(
                (why.class(), why.as_str()),
                (ErrorClass::Refused, SHAPES),
                "{sql}"
            );
        }
    }
}
