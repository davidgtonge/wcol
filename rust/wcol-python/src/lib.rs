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
#![warn(clippy::unwrap_used)]

mod answer;
mod connection;
mod failure;
mod rest;
mod values;
mod wait;

use pyo3::prelude::*;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[pymodule]
mod _native {
    #[pymodule_export]
    use crate::connection::Connection;
    #[pymodule_export]
    use crate::failure::WcolError;
}
