#![cfg_attr(feature = "simd", feature(portable_simd))]
#![forbid(unsafe_code)]
//! Typed predicates, packed selection masks, and batch filter evaluation.
//!
//! No engine IR or `WcolBatch` types. Callers adapt their catalog and predicates into
//! [`PredicateSpec`] / [`ColumnMeta`].

pub mod batch;
pub mod compile;
pub mod float;
pub mod float_key;
pub mod integer;
pub mod mask;
pub mod simd;
pub mod spec;
pub mod text;

pub use batch::{
    evaluate_conjunction, evaluate_dictionary, scratch_for, ColView, Cols, ColumnFilter,
    CompiledPredicate, DictScratch, Filter,
};
pub use compile::compile;
pub use float::FloatPred;
pub use integer::IntPred;
pub use spec::{CmpOp, ColumnKind, ColumnMeta, PredicateSpec, ScalarSpec};
pub use text::TextPred;
