//! Columnar execution engine.
//!
//! Plans and SQL text stay in `wcol-plan`. This crate runs IR and the
//! fragment / PWCL / WCS wire formats.

#![deny(unused, dead_code)]

pub mod exec;
pub mod for_v2;
pub mod formats;
pub mod ops;
pub mod program;
pub mod spill;
