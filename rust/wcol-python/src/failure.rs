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
    #[allow(unsafe_code, reason = "Python's C API")]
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

impl From<Failure> for PyErr {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Query(why) => WcolError::with(code(why.class()), why.to_string()),
            Failure::Signal(raised) => raised,
        }
    }
}
