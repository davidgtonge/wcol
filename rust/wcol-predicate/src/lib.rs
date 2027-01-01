#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]
//! Typed predicates, packed selection masks, and batch filter evaluation.
//!
//! The planner writes [`Predicate`]s and task programs carry them; callers compile
//! them for the physical types of their columns.

mod batch;
mod compile;
pub mod float;
pub mod float_key;
pub mod integer;
mod list;
pub mod mask;
mod spec;
pub mod text;

pub use batch::{retain_text_by, CompiledPredicate, Conjunction, Filter, Tested, FILTER_BYTES};
pub use compile::{compile, in_bytes, in_value_bytes};
pub use float::FloatPred;
pub use integer::IntPred;
pub use list::{Bits, List};
pub use spec::{CmpOp, Literal, Predicate};
pub use text::{like, TextPred};
