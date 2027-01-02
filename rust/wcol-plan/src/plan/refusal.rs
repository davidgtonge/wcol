//! Why WCOL cannot run a job: a query reading a column WCOL does not read as its file means
//! it, or a plan the scan task, the reducer or the finaliser
//! (`rust/wcol-aggregate/docs/one-host.md`) cannot run, fails planning. And the class of each
//! planner failure, set here once for the host to match on.

use std::borrow::Cow;

use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::tasks::reduce::Unsupported;
use wcol_exec::tasks::scan::task::ScanTaskError;

use crate::plan::physical_plan;
use crate::plan::sql_parser;

/// Why WCOL cannot run a job. Such a job fails planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The query reads column `name`, which WCOL does not read as its file means it.
    Column { name: String, why: Unread },
    /// A scan program the scan task cannot run yet, such as one that combines.
    ScanTask(ScanTaskError),
    /// The reducer cannot run the job's aggregate.
    Reducer(Unsupported),
    /// The job turned spill off, and a reducer runs only where it may spill.
    GroupsMayNotSpill,
    /// The finaliser cannot read the job's partials.
    Finaliser(Unsupported),
}

/// Why WCOL does not read a column as its file means it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unread {
    /// Repeated, or under more than one optional level: the scanner reads flat columns only.
    Nested,
    /// A logical type WCOL does not honour, or one its physical type cannot carry.
    Type {
        logical: Logical,
        physical: PhysicalType,
    },
    /// An unsigned integer of its physical type's full width, whose statistics do not prove
    /// every value below the sign bit, from which WCOL's signed integers would read it wrong.
    Unsigned { bits: u8 },
    /// Its value in a data file is in the file's partition alone, which does not say what it is: a
    /// time without its zone, or a type that WCOL does not take from one.
    Partition,
    /// Of a table in memory, of a type that WCOL has none for.
    #[cfg(feature = "native")]
    Held { ty: String },
    /// Of a Vortex file, of a type or in a layout that is not read, as its reader says.
    #[cfg(feature = "vortex")]
    Vortex { why: String },
}

impl core::fmt::Display for Refusal {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("WCOL cannot run this job: ")?;
        match self {
            Self::Column { name, why } => match why {
                Unread::Nested => write!(f, "column {name} is nested; WCOL reads flat columns"),
                Unread::Type { logical, physical } => write!(
                    f,
                    "column {name} is {logical} in {}, which WCOL does not read",
                    physical.name()
                ),
                Unread::Unsigned { bits } => write!(
                    f,
                    "column {name} is INT({bits}, unsigned), and its statistics do not prove \
                     every value below 2^{}",
                    bits - 1
                ),
                Unread::Partition => write!(
                    f,
                    "column {name} has a value that a data file leaves to its partition, where \
                     WCOL cannot tell what it is, as of a time without its zone"
                ),
                #[cfg(feature = "native")]
                Unread::Held { ty } => {
                    write!(f, "column {name} is {ty}, which WCOL does not read")
                }
                #[cfg(feature = "vortex")]
                Unread::Vortex { why } => write!(f, "column {name}: {why}"),
            },
            Self::ScanTask(why) => write!(f, "{why}"),
            Self::GroupsMayNotSpill => f.write_str(
                "groupSpill is false, and WCOL groups on reducers only where they may spill",
            ),
            Self::Reducer(why) | Self::Finaliser(why) => write!(f, "{why}"),
        }
    }
}

impl From<Refusal> for WcolError {
    /// An aggregate of a column that is not there, or of a text where it takes numbers, is a bug
    /// here: the planner refuses such a query before, by the function's name.
    fn from(refusal: Refusal) -> Self {
        use Unsupported::{NoSuchColumn, NotANumber};
        let class = match &refusal {
            Refusal::ScanTask(ScanTaskError::Combine(why))
            | Refusal::Reducer(why)
            | Refusal::Finaliser(why)
                if matches!(why, NoSuchColumn(_) | NotANumber(_)) =>
            {
                ErrorClass::Bug
            }
            _ => ErrorClass::Refused,
        };
        Self::new(class, refusal.to_string())
    }
}

/// A valid job WCOL does not run.
pub(crate) fn refused(message: impl Into<Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::Refused, message)
}

/// A job, or the data it reads, that is invalid: whoever sent it must change it.
pub(crate) fn bad_input(message: impl Into<Cow<'static, str>>) -> WcolError {
    WcolError::new(ErrorClass::BadInput, message)
}

/// What a job says before why the planner does not run its SQL.
pub(crate) const UNSUPPORTED: &str = "sql is not supported by the planner";

/// SQL the parser stops at is refused where it may be SQL outside what the parser reads, and
/// the request's where no SQL reads so: the one place a parse error gets its class and words.
impl From<sql_parser::ParseError> for WcolError {
    fn from(error: sql_parser::ParseError) -> Self {
        let sql_parser::ParseError { kind, msg, at } = error;
        match kind {
            sql_parser::ParseErrorKind::Unsupported => {
                refused(format!("{UNSUPPORTED}: {msg} at {at}"))
            }
            sql_parser::ParseErrorKind::Invalid => bad_input(format!("invalid sql: {msg} at {at}")),
        }
    }
}

/// SQL the planner cannot read, or asks for what it does not run, is refused; SQL that names
/// what the table lacks, or compares across types, is the request's.
impl From<sql_parser::PlanError> for WcolError {
    fn from(error: sql_parser::PlanError) -> Self {
        let class = match error {
            sql_parser::PlanError::Unsupported(_)
            | sql_parser::PlanError::UnsupportedFor(..)
            | sql_parser::PlanError::NotNumbers(_) => ErrorClass::Refused,
            sql_parser::PlanError::UnknownColumn(_)
            | sql_parser::PlanError::TextForNumber
            | sql_parser::PlanError::NumberForText
            | sql_parser::PlanError::LiteralType(_)
            | sql_parser::PlanError::UnknownTable(_)
            | sql_parser::PlanError::AmbiguousColumn { .. }
            | sql_parser::PlanError::Invalid(_) => ErrorClass::BadInput,
            sql_parser::PlanError::Bug(_) => ErrorClass::Bug,
        };
        WcolError::new(class, error.to_string())
    }
}

/// Footers that disagree are the request's; the
/// planner's own settings and checks are its bugs, as a logical plan that does not hold
/// together is: only the SQL planner builds one. A sort whose boundaries the footers do not
/// give WCOL is a valid query: WCOL refuses it.
impl From<physical_plan::PlaceError> for WcolError {
    fn from(error: physical_plan::PlaceError) -> Self {
        use physical_plan::PlaceError as E;
        let class = match error {
            // Chunks that overlap past the fetch limit: WCOL cannot fetch them, however often.
            E::Unsupported(_)
            | E::ReducersPastHost { .. }
            | E::OverlappingChunks
            | E::RangeSort(_) => ErrorClass::Refused,
            E::DuplicateObject(_)
            | E::MissingColumn { .. }
            | E::DuplicateColumn { .. }
            | E::InconsistentRows { .. }
            | E::Overflow => ErrorClass::BadInput,
            E::BadConfig(_) | E::Invariant(_) | E::RangeSortInvariant(_) => ErrorClass::Bug,
        };
        WcolError::new(class, error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::physical_plan::PlaceError;
    use super::*;

    #[test]
    fn a_valid_request_wcol_cannot_plan_is_refused_and_an_invalid_one_is_bad_input() {
        let refused = PlaceError::RangeSort("sort-key sample is empty".into());
        assert_eq!(WcolError::from(refused).class(), ErrorClass::Refused);
        let invalid = PlaceError::DuplicateObject("t".into());
        assert_eq!(WcolError::from(invalid).class(), ErrorClass::BadInput);
        let wrong = WcolError::from(PlaceError::Invariant("empty aggregate"));
        assert_eq!(
            (wrong.class(), wrong.as_str()),
            (ErrorClass::Bug, "empty aggregate")
        );
    }

    /// What a parse error of `sql` is to a job: its class and words.
    fn said(sql: &str) -> (ErrorClass, String) {
        let error = sql_parser::parse_query(sql).map(drop).unwrap_err();
        let error = WcolError::from(error);
        (error.class(), error.as_str().to_owned())
    }

    /// Text DuckDB's parser refuses too is the request's to change, and says it is invalid.
    #[test]
    fn sql_that_no_sql_is_is_bad_input() {
        let cases = [
            (
                "SELECT a FROM t WHERE b = 'x",
                "unterminated string literal at 26",
            ),
            ("SELECT \"a FROM t", "unterminated quoted identifier at 7"),
            ("SELECT a FROM t /* why", "unterminated comment at 16"),
            ("SELECT \"\" FROM t", "empty quoted identifier at 7"),
            ("SELECT a AS \"\" FROM t", "empty quoted identifier at 12"),
            ("SELECT a \\ b FROM t", "unexpected character at 9"),
            ("SELECT CASE a END FROM t", "CASE needs a WHEN at 14"),
            ("SELECT CASE a ELSE 1 END FROM t", "CASE needs a WHEN at 14"),
            ("SELECT CASE END FROM t", "CASE needs a WHEN at 12"),
            ("SELECT CASE ELSE 1 END FROM t", "CASE needs a WHEN at 12"),
        ];
        for (sql, why) in cases {
            let invalid = (ErrorClass::BadInput, format!("invalid sql: {why}"));
            assert_eq!(said(sql), invalid, "{sql:?}");
        }
    }

    /// Text that may be SQL the parser does not read stays refused, in the words it had: what
    /// DuckDB reads, and what it may read otherwise than the lexer does.
    #[test]
    fn sql_the_parser_does_not_read_stays_refused() {
        let cases = [
            // DuckDB has integers past 64 bits, and a quote in a quoted name.
            (
                "SELECT 9223372036854775808 FROM t",
                "an integer above 9223372036854775807 at 7",
            ),
            (
                "SELECT -9223372036854775809 FROM t",
                "an integer below -9223372036854775808 at 7",
            ),
            (
                "SELECT a FROM t LIMIT 18446744073709551616",
                "an integer past 64 bits at 22",
            ),
            (
                "SELECT \"a\"\"b\" FROM t",
                "quotes inside quoted identifiers are not supported at 7",
            ),
            // Characters DuckDB's SQL has: operators, parameters, lists, structs, a column by its
            // place, a backtick around a name, letters past ASCII, a form feed as white space.
            ("SELECT {'a': 1} FROM t", "unexpected character at 7"),
            ("SELECT [a] FROM t", "unexpected character at 7"),
            ("SELECT a] FROM t", "unexpected character at 8"),
            ("SELECT a} FROM t", "unexpected character at 8"),
            ("SELECT ? FROM t", "unexpected character at 7"),
            ("SELECT $1 FROM t", "unexpected character at 7"),
            ("SELECT #1 FROM t", "unexpected character at 7"),
            ("SELECT @ a FROM t", "unexpected character at 7"),
            ("SELECT a ^ 2 FROM t", "unexpected character at 9"),
            ("SELECT a ! FROM t", "unexpected character at 9"),
            ("SELECT a & 1 FROM t", "unexpected character at 9"),
            ("SELECT a | 1 FROM t", "unexpected character at 9"),
            ("SELECT a ` b FROM t", "unexpected character at 9"),
            ("SELECT a[1:2] FROM t", "unexpected character at 8"),
            ("SELECT caf\u{e9} FROM t", "unexpected character at 10"),
            ("SELECT a\u{c}FROM t", "unexpected character at 8"),
            // Control characters: DuckDB reads one as part of a name, a vertical tab as white
            // space, and a NUL ends the text its command line reads.
            ("SELECT a\u{1} FROM t", "unexpected character at 8"),
            ("SELECT a \u{8}FROM t", "unexpected character at 9"),
            ("SELECT a\u{b}FROM t", "unexpected character at 8"),
            ("SELECT a \u{e}FROM t", "unexpected character at 9"),
            ("SELECT a FROM t\u{1f}", "unexpected character at 15"),
            ("\u{7f}SELECT a FROM t", "unexpected character at 0"),
            ("SELECT a FROM t\0 nothing", "unexpected character at 15"),
            ("SELECT ~a FROM t", "expected expression at 7"),
            // Where the parser stops, not knowing whether the text is SQL.
            ("SELEKT a FROM t", "unexpected token at 0"),
            ("SELECT FROM t", "expected expression at 7"),
            ("SELECT a FROM", "expected identifier at 13"),
            ("SELECT a FROM t WHERE", "expected expression at 21"),
            ("SELECT * AS x FROM t", "a name or REPLACE after a * at 14"),
            ("SELECT * FROM t JOIN u", "a JOIN without ON or USING at 22"),
            (
                "SELECT CASE a COLLATE nocase WHEN 'x' THEN 1 END FROM t",
                "CASE needs a WHEN at 14",
            ),
            // After a backslash or a `/*`, DuckDB may read on where the lexer stops: an escaped
            // quote in an `E'...'` literal, a comment inside a comment.
            (
                "SELECT /* /* */ ' */ 'x' FROM t",
                "unterminated string literal at 23",
            ),
            (
                "SELECT a /* /* */ \\ */ FROM t",
                "unexpected character at 18",
            ),
            (
                "SELECT a FROM t WHERE b = E'a\\''",
                "unterminated string literal at 27",
            ),
            (
                "SELECT a FROM t WHERE b = '\\' OR c = 'x",
                "unterminated string literal at 37",
            ),
            (
                "SELECT a /* b */ FROM t WHERE c = \"",
                "unterminated quoted identifier at 34",
            ),
            ("SELECT '\\', CASE a END FROM t", "CASE needs a WHEN at 19"),
        ];
        for (sql, why) in cases {
            let words = format!("sql is not supported by the planner: {why}");
            assert_eq!(said(sql), (ErrorClass::Refused, words), "{sql:?}");
        }
    }
}
