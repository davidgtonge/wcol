//! Why an answer ended early.

use arrow_schema::ArrowError;
use pyo3::exceptions::{PyException, PyKeyboardInterrupt};
use pyo3::prelude::*;
use wcol::package::code;
use wcol_data::error::WcolError as Why;

pyo3::create_exception!(
    wcol,
    WcolError,
    PyException,
    "Why a query failed: `code` says what kind of failure it is."
);

impl WcolError {
    pub fn with(code: &str, message: String) -> PyErr {
        let error = Self::new_err(message);
        Python::attach(|py| error.value(py).setattr("code", code))
            .map_or_else(|err| err, |()| error)
    }
}

pub enum Failure {
    /// The query's own.
    Query(Why),
    /// What a signal's handler raised, as Ctrl-C's does.
    Signal(PyErr),
}

impl Failure {
    /// What ended an answer's record batches.
    pub fn of(why: ArrowError) -> Self {
        let ArrowError::ExternalError(why) = why else {
            return Self::Query(why.to_string().into());
        };
        Self::Query(match why.downcast::<Why>() {
            Ok(why) => *why,
            Err(why) => why.to_string().into(),
        })
    }

    /// The text for a reader that raises an error of its own, and has only this to say why. A
    /// program may catch that error and go on, so Ctrl-C then comes a second time.
    #[expect(unsafe_code, reason = "Python's C API")]
    pub fn told(&self) -> String {
        match self {
            Self::Query(why) => format!("{}: {why}", code(why.class())),
            Self::Signal(raised) => Python::attach(|py| {
                let told = raised.to_string();
                if raised.is_instance_of::<PyKeyboardInterrupt>(py) {
                    // SAFETY: any thread that is attached may call it.
                    unsafe { pyo3::ffi::PyErr_SetInterrupt() };
                }
                told
            }),
        }
    }
}

impl From<Why> for Failure {
    fn from(why: Why) -> Self {
        Self::Query(why)
    }
}

impl From<Failure> for PyErr {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Query(why) => WcolError::with(code(why.class()), why.to_string()),
            Failure::Signal(raised) => raised,
        }
    }
}

#[cfg(test)]
mod tests {
    use wcol_data::error::ErrorClass;

    use super::*;

    /// The query's own failure in `failure`.
    fn query(failure: Failure) -> Why {
        match failure {
            Failure::Query(why) => why,
            Failure::Signal(_) => panic!("a signal"),
        }
    }

    #[test]
    fn a_querys_failure_keeps_its_class_through_arrow() {
        for class in [
            ErrorClass::Refused,
            ErrorClass::BadInput,
            ErrorClass::Retryable,
        ] {
            let why = Why::new(class, "column X1: it holds text that is not UTF-8");
            let why = query(Failure::of(ArrowError::ExternalError(Box::new(why))));
            assert_eq!(why.class(), class);
            assert_eq!(why.as_str(), "column X1: it holds text that is not UTF-8");
        }
    }

    #[test]
    fn a_failure_that_is_not_a_querys_is_a_bug_with_what_it_says() {
        let other = std::io::Error::other("no such pipe");
        let why = query(Failure::of(ArrowError::ExternalError(Box::new(other))));
        assert_eq!(
            (why.class(), why.as_str()),
            (ErrorClass::Bug, "no such pipe")
        );

        let arrow = ArrowError::SchemaError("two columns of one name".into());
        let why = query(Failure::of(arrow));
        assert_eq!(why.class(), ErrorClass::Bug);
        assert_eq!(why.as_str(), "Schema error: two columns of one name");
    }

    #[test]
    fn a_reader_with_an_error_of_its_own_is_told_the_code_and_the_message() {
        let why = Why::new(ErrorClass::Refused, "a sum is past 64 bits");
        assert_eq!(
            Failure::Query(why).told(),
            "WCOL_REFUSED: a sum is past 64 bits"
        );
        let why = Failure::of(ArrowError::ComputeError("overflow".into()));
        assert_eq!(why.told(), "WCOL_BUG: Compute error: overflow");
    }
}
