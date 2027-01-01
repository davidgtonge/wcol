//! Compiled float predicates, in DuckDB's order of DOUBLE: -0.0 equals 0.0, and a NaN equals
//! any other and is above all numbers.

use wcol_data::float_key::float_key;

use crate::float_key::float_text_literal;
use crate::integer::in_range;
use crate::list::List;
use crate::spec::{CmpOp, Literal};

#[derive(Clone, Debug)]
pub enum FloatPred {
    /// The numbers from `lo` to `hi`, none if `lo` is above it, and, with `nan`, a NaN.
    Range {
        lo: f64,
        hi: f64,
        nan: bool,
    },
    /// All but this number.
    NotEq(f64),
    Never,
    /// The values listed by their [`float_key`], or, `negated`, all others.
    In {
        list: List,
        negated: bool,
    },
}

/// Whether `v` passes a [`FloatPred::Range`], tested without a branch, as [`in_range`] is.
#[inline(always)]
pub(crate) fn in_span(lo: f64, hi: f64, nan: bool, v: f64) -> bool {
    in_range(lo, hi, v) | (nan & v.is_nan())
}

/// `v`'s [`float_key`] as a [`List`] holds it.
#[inline(always)]
fn listed_key(v: f64) -> i64 {
    float_key(v).cast_signed()
}

impl FloatPred {
    #[inline]
    pub fn test(&self, v: f64) -> bool {
        match self {
            FloatPred::Range { lo, hi, nan } => in_span(*lo, *hi, *nan, v),
            FloatPred::NotEq(x) => v != *x,
            FloatPred::Never => false,
            FloatPred::In { list, negated } => list.holds(listed_key(v)) != *negated,
        }
    }
}

/// The number `value` is; `None` for a text that names none.
fn literal_f64(value: &Literal) -> Option<f64> {
    match value {
        Literal::Int(v) => Some(*v as f64),
        Literal::Float(bits) => Some(f64::from_bits(*bits)),
        Literal::Text(text) => float_text_literal(text),
        Literal::Ints(_) => None,
    }
}

/// The floats that compare so with `value`; `None` where it is a text that names none.
pub(crate) fn compile_compare(op: CmpOp, value: &Literal) -> Option<FloatPred> {
    const LEAST: f64 = f64::NEG_INFINITY;
    const MOST: f64 = f64::INFINITY;
    let v = literal_f64(value)?;
    let range = |lo, hi, nan| FloatPred::Range { lo, hi, nan };
    let only_nan = range(MOST, LEAST, true);
    if v.is_nan() {
        return Some(match op {
            CmpOp::Eq | CmpOp::GtEq => only_nan,
            CmpOp::NotEq | CmpOp::Lt => range(LEAST, MOST, false),
            CmpOp::LtEq => range(LEAST, MOST, true),
            CmpOp::Gt => FloatPred::Never,
        });
    }
    Some(match op {
        CmpOp::Eq => range(v, v, false),
        CmpOp::NotEq => FloatPred::NotEq(v),
        CmpOp::Lt if v == LEAST => FloatPred::Never,
        CmpOp::Lt => range(LEAST, v.next_down(), false),
        CmpOp::LtEq => range(LEAST, v, false),
        CmpOp::Gt if v == MOST => only_nan,
        CmpOp::Gt => range(v.next_up(), MOST, true),
        CmpOp::GtEq => range(v, MOST, true),
    })
}

/// The floats `values` lists, or, `negated`, all others; `None` where one is a text that names
/// none.
pub(crate) fn compile_in(values: &[Literal], negated: bool) -> Option<FloatPred> {
    let keys = values
        .iter()
        .map(|value| literal_f64(value).map(listed_key));
    let list = List::of(keys.collect::<Option<Vec<_>>>()?);
    Some(if !negated && list.is_empty() {
        FloatPred::Never
    } else {
        FloatPred::In { list, negated }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiled_float_pred_variants_cover_the_enum() {
        let one = Literal::float(1.0);
        let compare = |op| compile_compare(op, &one).unwrap();
        assert!(matches!(compare(CmpOp::Eq), FloatPred::Range { .. }));
        assert!(matches!(compare(CmpOp::NotEq), FloatPred::NotEq(_)));
        let one = [one.clone()];
        let of = |values: &[Literal], negated| compile_in(values, negated).unwrap();
        assert!(matches!(of(&[], false), FloatPred::Never));
        assert!(matches!(
            of(&one, false),
            FloatPred::In { negated: false, .. }
        ));
        assert!(matches!(
            of(&one, true),
            FloatPred::In { negated: true, .. }
        ));
    }
}
