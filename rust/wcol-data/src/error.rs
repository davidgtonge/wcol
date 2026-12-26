//! The error tasks, codecs and the planner return, and its class: what a failure means to
//! whoever decides whether to try again. The class crosses every host boundary beside the
//! message (`wcs_last_error_class`, `wcs_sp_error_class`); the message is for people, and no
//! host reads it to decide anything.

use std::borrow::Cow;
use std::fmt;

pub type WcolResult<T> = Result<T, WcolError>;

/// What a failure means for the job. Set where the failure starts; every decision matches on
/// it exhaustively.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorClass {
    /// WCOL cannot run the job: the planner refuses it, or a scan meets a column it cannot
    /// decode. Permanent.
    Refused,
    /// The job, or the data it reads, is invalid: the same input fails again. Permanent.
    BadInput,
    /// Infrastructure failed (memory, storage, a peer): another attempt may succeed.
    Retryable,
    /// An invariant of the engine broke. Never caused by input; permanent until it is fixed.
    Bug,
}

impl ErrorClass {
    /// The class on the Wasm boundary. 0 is no error.
    pub const fn code(self) -> u32 {
        match self {
            Self::Refused => 1,
            Self::BadInput => 2,
            Self::Retryable => 3,
            Self::Bug => 4,
        }
    }
}

/// A failure and its [`ErrorClass`]. A bare message converts to [`ErrorClass::Bug`]: an
/// error nobody classed is a broken invariant, such as a host breaking its contract or a
/// program that does not decode. Failures of any other class say so with [`Self::new`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WcolError {
    class: ErrorClass,
    message: Cow<'static, str>,
}

impl fmt::Display for WcolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WcolError {}

impl WcolError {
    pub fn new(class: ErrorClass, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            class,
            message: message.into(),
        }
    }

    pub fn class(&self) -> ErrorClass {
        self.class
    }

    pub fn as_str(&self) -> &str {
        &self.message
    }

    /// The same failure, its message led by `what`.
    pub fn context(self, what: impl fmt::Display) -> Self {
        Self::new(self.class, format!("{what}: {}", self.message))
    }
}

impl From<&'static str> for WcolError {
    fn from(value: &'static str) -> Self {
        Self::new(ErrorClass::Bug, value)
    }
}

impl From<String> for WcolError {
    fn from(value: String) -> Self {
        Self::new(ErrorClass::Bug, value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_class_survives_context_and_a_bare_message_is_a_bug() {
        let err = WcolError::new(ErrorClass::BadInput, "row too large").context("wcs");
        assert_eq!(err.class(), ErrorClass::BadInput);
        assert_eq!(err.as_str(), "wcs: row too large");
        assert_eq!(WcolError::from("slot busy").class(), ErrorClass::Bug);
        let codes = [
            ErrorClass::Refused,
            ErrorClass::BadInput,
            ErrorClass::Retryable,
            ErrorClass::Bug,
        ]
        .map(ErrorClass::code);
        assert_eq!(codes, [1, 2, 3, 4]);
    }
}
