#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]
//! Typed predicates, packed selection masks, and batch filter evaluation.
//!
//! The planner writes [`Predicate`]s and task programs carry them; callers describe their
//! columns as [`ColumnMeta`].

mod batch;
mod compile;
pub mod float;
pub mod float_key;
pub mod integer;
pub mod mask;
mod spec;
pub mod text;

pub use batch::{
    evaluate_conjunction, retain_text_by, scratch_for, CompiledPredicate, DictScratch, Filter,
    Tested,
};
pub use compile::{compile, in_bytes, in_value_bytes};
pub use float::FloatPred;
pub use integer::IntPred;
pub use spec::{CmpOp, ColumnMeta, Literal, Predicate};
pub use text::TextPred;
