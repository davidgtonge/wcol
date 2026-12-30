//! What a program that cannot be read is refused with: which kind of program, and why.

use std::fmt;

use wcol_data::error::WcolError;

/// A program that cannot be read. Its planner encoded the bytes, so the fault is WCOL's own: a
/// bug, or two versions of it at work on one job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireError {
    pub program: ProgramKind,
    pub why: Malformed,
}

/// What a host hands over as bytes for WCOL to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgramKind {
    /// What every task's program starts with: its kind is not known yet.
    Header,
    Scan,
    Join,
    Reduce,
    Finalise,
    PageCopy,
    /// A result's columns, which a host lends beside its rows.
    ResultColumns,
}

/// Why a program's bytes are not one. The readers of its parts return this; the kind is added
/// once, where the program's reading begins ([`ProgramKind::malformed`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Malformed {
    /// It was written in another version of its wire than the one read here.
    Version { written: u8, expected: u8 },
    /// Its bytes end before it does.
    CutShort,
    /// It ends before its bytes do.
    TrailingBytes,
    /// `tag` stands for no `what`.
    UnknownTag { what: &'static str, tag: u8 },
    /// A value it cannot have, and which.
    Invalid(&'static str),
    /// ORs nested deeper than a program's may be.
    TooDeep,
}

impl ProgramKind {
    /// A program of this kind that cannot be read, and `why`.
    pub fn malformed(self, why: Malformed) -> WireError {
        WireError { program: self, why }
    }
}

/// `tag` stands for no `what`.
pub(crate) fn unknown<T>(what: &'static str, tag: u8) -> Result<T, Malformed> {
    Err(Malformed::UnknownTag { what, tag })
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.program {
            ProgramKind::Header => "program header: ",
            ProgramKind::Scan => "scan program: ",
            ProgramKind::Join => "join program: ",
            ProgramKind::Reduce => "reducer program: ",
            ProgramKind::Finalise => "finaliser program: ",
            ProgramKind::PageCopy => "page copy program: ",
            ProgramKind::ResultColumns => "result columns: ",
        })?;
        match self.why {
            Malformed::Version { written, expected } => {
                write!(f, "version {written}, expected {expected}")
            }
            Malformed::CutShort => f.write_str("cut short"),
            Malformed::TrailingBytes => f.write_str("trailing bytes"),
            Malformed::UnknownTag { what, tag } => write!(f, "{tag} is no {what}"),
            Malformed::Invalid(why) => f.write_str(why),
            Malformed::TooDeep => f.write_str("ORs nested too deep"),
        }
    }
}

impl std::error::Error for WireError {}

impl From<WireError> for WcolError {
    /// A bug, as every bare message is.
    fn from(error: WireError) -> Self {
        error.to_string().into()
    }
}

#[cfg(test)]
pub(crate) mod tests;
