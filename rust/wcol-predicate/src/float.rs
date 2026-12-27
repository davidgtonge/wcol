//! Compiled float predicates on DuckDB [`float_key`](crate::float_key::float_key) order.

use rustc_hash::FxHashSet;

use crate::float_key::{float_key, float_text_literal};
use crate::spec::{CmpOp, Literal};

/// A predicate over `f64` values, compiled to inclusive ranges on [`float_key`].
#[derive(Clone, Debug)]
pub enum FloatPred {
    Range {
        lo: u64,
        hi: u64,
    },
    NotEq(u64),
    Never,
    /// The listed values, or, `negated`, all others.
    In {
        keys: FxHashSet<u64>,
        negated: bool,
    },
}

impl FloatPred {
    #[inline]
    pub fn test(&self, v: f64) -> bool {
        let key = float_key(v);
        match self {
            FloatPred::Range { lo, hi } => key >= *lo && key <= *hi,
            FloatPred::NotEq(x) => key != *x,
            FloatPred::Never => false,
            FloatPred::In { keys, negated } => keys.contains(&key) != *negated,
        }
    }
}

fn literal_f64(value: &Literal) -> Option<f64> {
    match value {
        Literal::Int(v) => Some(*v as f64),
        Literal::Float(bits) => Some(f64::from_bits(*bits)),
        Literal::Text(text) => float_text_literal(text),
    }
}

pub fn compile_compare(op: CmpOp, value: &Literal) -> Option<FloatPred> {
    let Some(v) = literal_f64(value) else {
        return Some(FloatPred::Never);
    };
    let key = float_key(v);
    Some(match op {
        CmpOp::Eq => FloatPred::Range { lo: key, hi: key },
        CmpOp::NotEq => FloatPred::NotEq(key),
        CmpOp::Lt => {
            if key == 0 {
                FloatPred::Never
            } else {
                FloatPred::Range { lo: 0, hi: key - 1 }
            }
        }
        CmpOp::LtEq => FloatPred::Range { lo: 0, hi: key },
        CmpOp::Gt => {
            if key == u64::MAX {
                FloatPred::Never
            } else {
                FloatPred::Range {
                    lo: key + 1,
                    hi: u64::MAX,
                }
            }
        }
        CmpOp::GtEq => FloatPred::Range {
            lo: key,
            hi: u64::MAX,
        },
    })
}

pub fn compile_in(values: &[Literal], negated: bool) -> FloatPred {
    let keys: FxHashSet<u64> = values
        .iter()
        .filter_map(literal_f64)
        .map(float_key)
        .collect();
    if !negated && keys.is_empty() {
        FloatPred::Never
    } else {
        FloatPred::In { keys, negated }
    }
}
