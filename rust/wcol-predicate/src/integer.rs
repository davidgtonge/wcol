//! Compiled integer predicates.

use rustc_hash::FxHashSet;

use crate::spec::{CmpOp, Literal};

/// Exclusive `f64` magnitude of values that are not `i64` (`2^63`).
pub const I64_BOUND: f64 = 9_223_372_036_854_775_808.0;

/// A predicate over integer values, compiled to exact `i64` comparisons.
#[derive(Clone, Debug)]
pub enum IntPred {
    /// Inclusive range.
    Range {
        lo: i64,
        hi: i64,
    },
    NotEq(i64),
    /// Matches every non-null row.
    AnyValid,
    /// Matches no row.
    Never,
    InSmall(Vec<i64>),
    InSet(FxHashSet<i64>),
}

/// Whether `v` is within `lo..=hi`: both bounds tested without a branch, so a loop over values
/// tests them in vector lanes. [`IntPred::test`] is too large to inline into such a loop, so a
/// caller testing many values against a range matches it once and calls this, at the values' width.
#[inline(always)]
pub fn in_range<T: PartialOrd>(lo: T, hi: T, v: T) -> bool {
    (lo <= v) & (v <= hi)
}

impl IntPred {
    #[inline]
    pub fn test(&self, v: i64) -> bool {
        match self {
            IntPred::Range { lo, hi } => in_range(*lo, *hi, v),
            IntPred::NotEq(x) => v != *x,
            IntPred::AnyValid => true,
            IntPred::Never => false,
            IntPred::InSmall(values) => values.contains(&v),
            IntPred::InSet(values) => values.contains(&v),
        }
    }

    /// Whether no value in `min..=max` passes: so that rows whose values are known to lie there,
    /// as a footer or a page header bounds them, all fail unread. A NULL passes no predicate.
    pub fn excludes(&self, min: i64, max: i64) -> bool {
        match self {
            IntPred::Range { lo, hi } => *hi < min || max < *lo,
            IntPred::NotEq(x) => min == *x && max == *x,
            IntPred::AnyValid => false,
            IntPred::Never => true,
            IntPred::InSmall(values) => !values.iter().any(|&v| in_range(min, max, v)),
            IntPred::InSet(values) => !values.iter().any(|&v| in_range(min, max, v)),
        }
    }

    /// Drop thresholds that an INT32 column can never produce.
    pub fn narrow_i32(self) -> Self {
        const LO: i64 = i32::MIN as i64;
        const HI: i64 = i32::MAX as i64;
        match self {
            IntPred::Range { lo, hi } => {
                let lo = lo.max(LO);
                let hi = hi.min(HI);
                if lo > hi {
                    IntPred::Never
                } else {
                    IntPred::Range { lo, hi }
                }
            }
            IntPred::NotEq(x) => {
                if (LO..=HI).contains(&x) {
                    IntPred::NotEq(x)
                } else {
                    IntPred::AnyValid
                }
            }
            IntPred::AnyValid | IntPred::Never => self,
            IntPred::InSmall(values) => {
                from_values(values.into_iter().filter(|v| (LO..=HI).contains(v)))
            }
            IntPred::InSet(values) => {
                from_values(values.into_iter().filter(|v| (LO..=HI).contains(v)))
            }
        }
    }
}

/// Exact `i64` when `v` is an integer in `i64` range, including `i64::MIN`.
pub fn exact_i64_from_f64(v: f64) -> Option<i64> {
    if !v.is_finite() || v.fract() != 0.0 {
        return None;
    }
    if !(-I64_BOUND..I64_BOUND).contains(&v) {
        return None;
    }
    if v == -I64_BOUND {
        return Some(i64::MIN);
    }
    let n = v as i64;
    (n as f64 == v).then_some(n)
}

pub fn compile_compare(op: CmpOp, value: &Literal) -> Option<IntPred> {
    match value {
        Literal::Int(v) => Some(int_pred(op, *v)),
        Literal::Float(bits) => number_pred(op, f64::from_bits(*bits)),
        Literal::Text(_) => Some(IntPred::Never),
    }
}

pub fn int_pred(op: CmpOp, v: i64) -> IntPred {
    match op {
        CmpOp::Eq => IntPred::Range { lo: v, hi: v },
        CmpOp::NotEq => IntPred::NotEq(v),
        CmpOp::Lt => match v.checked_sub(1) {
            Some(hi) => IntPred::Range { lo: i64::MIN, hi },
            None => IntPred::Never,
        },
        CmpOp::LtEq => IntPred::Range {
            lo: i64::MIN,
            hi: v,
        },
        CmpOp::Gt => match v.checked_add(1) {
            Some(lo) => IntPred::Range { lo, hi: i64::MAX },
            None => IntPred::Never,
        },
        CmpOp::GtEq => IntPred::Range {
            lo: v,
            hi: i64::MAX,
        },
    }
}

pub fn number_pred(op: CmpOp, v: f64) -> Option<IntPred> {
    if v.is_nan() {
        return None;
    }
    if let Some(n) = exact_i64_from_f64(v) {
        return Some(int_pred(op, n));
    }
    if !v.is_finite() || !(-I64_BOUND..I64_BOUND).contains(&v) {
        let above = v >= I64_BOUND;
        return Some(match op {
            CmpOp::Eq => IntPred::Never,
            CmpOp::NotEq => IntPred::AnyValid,
            CmpOp::Lt | CmpOp::LtEq => {
                if above {
                    IntPred::AnyValid
                } else {
                    IntPred::Never
                }
            }
            CmpOp::Gt | CmpOp::GtEq => {
                if above {
                    IntPred::Never
                } else {
                    IntPred::AnyValid
                }
            }
        });
    }
    let floor = v.floor() as i64;
    let ceil = v.ceil() as i64;
    Some(match op {
        CmpOp::Eq => IntPred::Never,
        CmpOp::NotEq => IntPred::AnyValid,
        CmpOp::Lt | CmpOp::LtEq => IntPred::Range {
            lo: i64::MIN,
            hi: floor,
        },
        CmpOp::Gt | CmpOp::GtEq => IntPred::Range {
            lo: ceil,
            hi: i64::MAX,
        },
    })
}

pub fn compile_in(values: &[Literal]) -> IntPred {
    from_values(values.iter().filter_map(|value| match value {
        Literal::Int(v) => Some(*v),
        Literal::Float(bits) => exact_i64_from_f64(f64::from_bits(*bits)),
        Literal::Text(_) => None,
    }))
}

/// Intersection of two predicates on the same column. `None` when they cannot fold into one.
pub fn intersect(a: &IntPred, b: &IntPred) -> Option<IntPred> {
    match (a, b) {
        (IntPred::Never, _) | (_, IntPred::Never) => Some(IntPred::Never),
        (IntPred::AnyValid, other) | (other, IntPred::AnyValid) => Some(other.clone()),
        (IntPred::Range { lo: l1, hi: h1 }, IntPred::Range { lo: l2, hi: h2 }) => {
            Some(range((*l1).max(*l2), (*h1).min(*h2)))
        }
        (IntPred::Range { lo, hi }, IntPred::NotEq(x))
        | (IntPred::NotEq(x), IntPred::Range { lo, hi }) => intersect_range_not_eq(*lo, *hi, *x),
        (IntPred::Range { lo, hi }, IntPred::InSmall(values))
        | (IntPred::InSmall(values), IntPred::Range { lo, hi }) => Some(from_values(
            values.iter().copied().filter(|v| *v >= *lo && *v <= *hi),
        )),
        (IntPred::Range { lo, hi }, IntPred::InSet(values))
        | (IntPred::InSet(values), IntPred::Range { lo, hi }) => Some(from_values(
            values.iter().copied().filter(|v| *v >= *lo && *v <= *hi),
        )),
        (IntPred::InSmall(a), IntPred::InSmall(b)) => {
            Some(from_values(a.iter().copied().filter(|v| b.contains(v))))
        }
        (IntPred::InSmall(a), IntPred::InSet(b)) | (IntPred::InSet(b), IntPred::InSmall(a)) => {
            Some(from_values(a.iter().copied().filter(|v| b.contains(v))))
        }
        (IntPred::InSet(a), IntPred::InSet(b)) => {
            Some(from_values(a.iter().copied().filter(|v| b.contains(v))))
        }
        (IntPred::NotEq(x), IntPred::InSmall(values))
        | (IntPred::InSmall(values), IntPred::NotEq(x)) => {
            Some(from_values(values.iter().copied().filter(|v| *v != *x)))
        }
        (IntPred::NotEq(x), IntPred::InSet(values))
        | (IntPred::InSet(values), IntPred::NotEq(x)) => {
            Some(from_values(values.iter().copied().filter(|v| *v != *x)))
        }
        (IntPred::NotEq(_), IntPred::NotEq(_)) => None,
    }
}

fn intersect_range_not_eq(lo: i64, hi: i64, x: i64) -> Option<IntPred> {
    if x < lo || x > hi {
        return Some(IntPred::Range { lo, hi });
    }
    if x == lo {
        return Some(match lo.checked_add(1) {
            Some(next) => range(next, hi),
            None => IntPred::Never,
        });
    }
    if x == hi {
        return Some(match hi.checked_sub(1) {
            Some(prev) => range(lo, prev),
            None => IntPred::Never,
        });
    }
    None
}

fn range(lo: i64, hi: i64) -> IntPred {
    if lo > hi {
        IntPred::Never
    } else {
        IntPred::Range { lo, hi }
    }
}

fn from_values(values: impl IntoIterator<Item = i64>) -> IntPred {
    let mut ints: Vec<i64> = values.into_iter().collect();
    ints.sort_unstable();
    ints.dedup();
    match ints.len() {
        0 => IntPred::Never,
        1..=8 => IntPred::InSmall(ints),
        _ => IntPred::InSet(ints.into_iter().collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A predicate excludes a range exactly when none of its values passes, for every kind of
    /// predicate, over every small range.
    #[test]
    fn a_range_is_excluded_when_none_of_its_values_passes() {
        let preds = [
            range(2, 4),
            range(i64::MIN, 0),
            range(5, i64::MAX),
            IntPred::NotEq(3),
            IntPred::AnyValid,
            IntPred::Never,
            from_values([-1, 4, 6]),
            from_values(-6..4),
        ];
        assert!(matches!(preds[7], IntPred::InSet(_)));
        for pred in &preds {
            for min in -8..8 {
                for max in min..8 {
                    let none = !(min..=max).any(|v| pred.test(v));
                    assert_eq!(pred.excludes(min, max), none, "{pred:?} {min}..={max}");
                }
            }
        }
    }

    #[test]
    fn float_literals_fold_to_integer_bounds() {
        let lt = number_pred(CmpOp::Lt, 2.5).unwrap();
        assert!(lt.test(2) && !lt.test(3));
        let ge = number_pred(CmpOp::GtEq, -1.5).unwrap();
        assert!(ge.test(-1) && !ge.test(-2));
        assert!(!number_pred(CmpOp::Eq, 2.5).unwrap().test(2));
        assert!(number_pred(CmpOp::Lt, 1e30).unwrap().test(i64::MAX));
        assert!(number_pred(CmpOp::Eq, f64::NAN).is_none());
    }

    #[test]
    fn eq_and_gt_specialize() {
        assert!(matches!(
            int_pred(CmpOp::Eq, 7),
            IntPred::Range { lo: 7, hi: 7 }
        ));
        assert!(matches!(
            int_pred(CmpOp::Gt, 7),
            IntPred::Range {
                lo: 8,
                hi: i64::MAX
            }
        ));
    }

    #[test]
    fn exact_i64_includes_values_between_9e18_and_i64_max() {
        // `2^63 - 2048` is exactly representable in f64 and larger than the old `9e18` cutoff.
        let near_max = 9_223_372_036_854_773_760.0;
        assert_eq!(
            exact_i64_from_f64(near_max),
            Some(9_223_372_036_854_773_760)
        );
        assert_eq!(exact_i64_from_f64(-I64_BOUND), Some(i64::MIN));
        assert_eq!(exact_i64_from_f64(I64_BOUND), None);
        assert_eq!(exact_i64_from_f64(2.5), None);
        let pred = compile_in(&[Literal::float(near_max)]);
        assert!(pred.test(9_223_372_036_854_773_760));
        assert!(number_pred(CmpOp::Eq, -I64_BOUND).unwrap().test(i64::MIN));
    }

    #[test]
    fn intersect_ranges_on_one_column() {
        let lower = int_pred(CmpOp::Gt, 20);
        let upper = int_pred(CmpOp::Lt, 60);
        let merged = intersect(&lower, &upper).unwrap();
        assert!(matches!(merged, IntPred::Range { lo: 21, hi: 59 }));
        assert!(merged.test(21) && merged.test(59) && !merged.test(20) && !merged.test(60));
    }

    #[test]
    fn narrow_i32_drops_out_of_range_thresholds() {
        let wide = IntPred::Range {
            lo: i64::MIN,
            hi: 10,
        };
        assert!(matches!(
            wide.narrow_i32(),
            IntPred::Range {
                lo: -2147483648,
                hi: 10
            }
        ));
        assert!(matches!(
            IntPred::Range {
                lo: i32::MAX as i64 + 1,
                hi: i64::MAX
            }
            .narrow_i32(),
            IntPred::Never
        ));
        assert!(matches!(
            IntPred::NotEq(i32::MAX as i64 + 1).narrow_i32(),
            IntPred::AnyValid
        ));
    }
}
