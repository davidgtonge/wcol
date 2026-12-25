//! Why WCOL cannot run a job: a query reading a column WCOL does not read as its file means
//! it, or a plan the scan task, the reducer or the finaliser
//! (`rust/wcol-aggregate/docs/one-host.md`) cannot run, fails planning. And the class of each
//! planner failure, set here once for the host to match on.

use std::borrow::Cow;

use wcol_data::catalog::Logical;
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
    /// The finaliser cannot read the job's partials.
    Finaliser(Unsupported),
}

/// Why WCOL does not read a column as its file means it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unread {
    /// Repeated, or under more than one optional level: the scanner reads flat columns only.
    Nested,
    /// A logical type WCOL does not honour, or one its physical type cannot carry.
    Type { logical: Logical, physical: i32 },
    /// An unsigned integer of its physical type's full width, whose statistics do not prove
    /// every value below the sign bit, from which WCOL's signed integers would read it wrong.
    Unsigned { bits: u8 },
}

/// A Parquet physical type's name, by its Thrift code.
pub(crate) fn physical_name(code: i32) -> String {
    let name = match code {
        0 => "BOOLEAN",
        1 => "INT32",
        2 => "INT64",
        3 => "INT96",
        4 => "FLOAT",
        5 => "DOUBLE",
        6 => "BYTE_ARRAY",
        7 => "FIXED_LEN_BYTE_ARRAY",
        code => return format!("physical type {code}"),
    };
    name.to_string()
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
                    physical_name(*physical)
                ),
                Unread::Unsigned { bits } => write!(
                    f,
                    "column {name} is INT({bits}, unsigned), and its statistics do not prove \
                     every value below 2^{}",
                    bits - 1
                ),
            },
            Self::ScanTask(why) => write!(f, "{why}"),
            Self::Reducer(why) => write!(f, "the reducer cannot run its aggregate ({why:?})"),
            Self::Finaliser(why) => {
                write!(f, "the finaliser cannot read its partials ({why:?})")
            }
        }
    }
}

impl From<Refusal> for WcolError {
    fn from(refusal: Refusal) -> Self {
        refused(refusal.to_string())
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

/// SQL the planner cannot read, or asks for what it does not run, is refused; SQL that names
/// what the table lacks, or compares across types, is the request's.
impl From<sql_parser::PlanError> for WcolError {
    fn from(error: sql_parser::PlanError) -> Self {
        let class = match error {
            sql_parser::PlanError::Unsupported(_) | sql_parser::PlanError::UnsupportedFor(..) => {
                ErrorClass::Refused
            }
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

/// Footers that disagree, or a table the request does not give, are the request's; the
/// planner's own settings and checks are its bugs. A sort whose boundaries the footers do not
/// give WCOL is a valid query: WCOL refuses it.
impl From<physical_plan::PlaceError> for WcolError {
    fn from(error: physical_plan::PlaceError) -> Self {
        use physical_plan::PlaceError as E;
        let class = match error {
            // Chunks that overlap past the fetch limit: WCOL cannot fetch them, however often.
            E::Unsupported(_) | E::Aggregates(_) | E::OverlappingChunks | E::RangeSort(_) => {
                ErrorClass::Refused
            }
            E::UnknownTable(_)
            | E::DuplicateTable(_)
            | E::DuplicateObject(_)
            | E::MissingColumn { .. }
            | E::DuplicateColumn { .. }
            | E::InconsistentRows { .. }
            | E::Overflow => ErrorClass::BadInput,
            E::EmptyNodes | E::DuplicateNode | E::BadConfig(_) | E::RangeSortInvariant(_) => {
                ErrorClass::Bug
            }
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
        let invalid = PlaceError::UnknownTable("t".into());
        assert_eq!(WcolError::from(invalid).class(), ErrorClass::BadInput);
    }
}
