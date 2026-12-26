//! WCOL as a Python extension module: the native half of the `wcol` Python package
//! (`python/wcol/__init__.py`), the only code that imports it.
//!
//! - [`connection`]: tables, whose queries run one at a time.
//! - [`answer`]: a query as it is read, by another library or as Python's values.
//! - [`values`]: what a column's values are in Python.
//! - [`failure`]: why an answer ended early, as Python sees it.
//! - [`wait`]: how a thread waits: without the GIL, and looking for Ctrl-C.
//! - [`rest`]: the memory queries have freed, given back.

#![deny(unused, dead_code)]
#![deny(unsafe_code)]
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

mod answer;
mod connection;
mod failure;
mod rest;
mod values;
mod wait;

use pyo3::ffi;
use pyo3::prelude::*;
use wcol::package::cpu_runs_this;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// `wcol._native`, once [`PyInit__native`] has looked at the CPU.
#[pymodule]
mod _checked {
    #[pymodule_export]
    use crate::connection::Connection;
    #[pymodule_export]
    use crate::failure::WcolError;
}

#[expect(unsafe_code, reason = "Python's entry point")]
unsafe extern "C" {
    /// What `#[pymodule]` makes of [`_checked`].
    fn PyInit__checked() -> *mut ffi::PyObject;
}

/// Python's way in, for `import wcol._native`. It runs nothing of PyO3's before it knows that the
/// CPU can ([`cpu_runs_this`]).
///
/// # Safety
/// For Python alone to call, as it imports the module.
#[expect(unsafe_code, reason = "Python's entry point")]
#[no_mangle]
pub unsafe extern "C" fn PyInit__native() -> *mut ffi::PyObject {
    // SAFETY: Python calls this attached, and so may this.
    unsafe {
        if cpu_runs_this() {
            return PyInit__checked();
        }
        let why = c"WCOL needs a CPU with AVX2, BMI2 and FMA: Intel since 2013, AMD since 2015.";
        ffi::PyErr_SetString(ffi::PyExc_ImportError, why.as_ptr());
        std::ptr::null_mut()
    }
}
