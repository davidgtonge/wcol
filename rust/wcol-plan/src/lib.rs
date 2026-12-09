//! Coordinator planner: SQL parsing, logical and physical planning, and the job graph. It
//! emits the programs `wcol-exec` runs; `wcol-exec` does not depend on it.

#![deny(unused, dead_code)]

pub mod plan;
