//! Why WCOL cannot run a job: a query reading a column WCOL does not read as its file means
//! it, or a plan the scan task, the reducer or the finaliser
//! (`rust/wcol-aggregate/docs/one-host.md`) cannot run, fails planning.

use wcol_data::catalog::Logical;
use wcol_exec::tasks::reduce::Unsupported;
use wcol_exec::tasks::scan::task::ScanTaskError;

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
fn physical_name(code: i32) -> String {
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
