//! WCOL as an [ADBC](https://arrow.apache.org/adbc/) driver, a shared library that any ADBC client
//! loads: SQL over a folder of Parquet files, in the client's process (`docs/adbc.md`). A
//! prototype.
//!
//! - [`driver`]: ADBC's objects, and what a failure is to its client.
//! - [`session`]: what a connection's statements do, by the names of tables.
//! - [`folder`]: the database, a folder whose Parquet files are tables, which is only read.
//! - [`schema`]: a folder in it that the driver made, the one place where it changes anything.
//! - [`change`]: whether it may, without a look at the disk, and [`names`], which lead nowhere else.
//! - [`statement`]: the statements that make and drop tables, which the engine does not read.
//! - [`objects`]: the tables as `GetObjects` lists them.
//!
//! `adbc_ffi` makes the C functions of the traits that [`driver`] implements, so ADBC's pointers
//! are its to check and to free, a panic ends there, and this crate has no `unsafe`.

#![deny(unused, dead_code)]
#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod change;
mod driver;
mod folder;
mod names;
mod objects;
mod schema;
mod session;
mod statement;
#[cfg(test)]
mod tests;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// What a client looks for, by the library's name, and by the one it falls back on.
mod exported {
    adbc_ffi::export_driver!(AdbcDriverWcolInit, crate::driver::Driver);
}
