//! Compiled integer predicates.

use wcol_data::IntValues;

use crate::list::{Bits, List};
use crate::mask;
use crate::spec::{CmpOp, Literal};

/// Exclusive `f64` magnitude of values that are not `i64` (`2^63`).
const I64_BOUND: f64 = 9_223_372_036_854_775_808.0;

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
    /// Matches every non-null row whose value is listed, or, `negated`, is not.
    ///
    /// [`IntPred::test`] applies the flag, so no kernel has it to remember. A case of its own for
    /// `NOT IN` cost any compare 3 to 12 instructions more for each row (arm64, 2026-12-27): the
    /// test was then too large to inline.
    In {
        list: List,
        negated: bool,
    },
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
            IntPred::In { list, negated } => list.holds(v) != *negated,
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
            IntPred::In {
                list,
                negated: false,
            } => !list.any_within(min, max),
            // Each number between them is listed: a list holds each once, so one of fewer is
            // not counted through for every page.
            IntPred::In {
                list,
                negated: true,
            } => {
                let between = i128::from(max) - i128::from(min) + 1;
                list.len() as i128 >= between && list.count_within(min, max) as i128 == between
            }
        }
    }

    /// Drop thresholds that an INT32 column can never produce.
    pub(crate) fn narrow_i32(self) -> Self {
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
            // A number no value is costs a list nothing.
            IntPred::AnyValid | IntPred::Never | IntPred::In { .. } => self,
        }
    }
}

/// Exact `i64` when `v` is an integer in `i64` range, including `i64::MIN`.
fn exact_i64_from_f64(v: f64) -> Option<i64> {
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

/// The integers that compare so with `value`; `None` for a text, which is no number, a NaN, or
/// more than one number.
pub(crate) fn compile_compare(op: CmpOp, value: &Literal) -> Option<IntPred> {
    match value {
        Literal::Int(v) => Some(int_pred(op, *v)),
        Literal::Float(bits) => number_pred(op, f64::from_bits(*bits)),
        Literal::Text(_) | Literal::Ints(_) => None,
    }
}

pub(crate) fn int_pred(op: CmpOp, v: i64) -> IntPred {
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

fn number_pred(op: CmpOp, v: f64) -> Option<IntPred> {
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

/// The integers `values` lists, or, `negated`, all others; `None` where one is a text. A number
/// that is no integer equals none. Integers held as bits are not copied.
pub(crate) fn compile_in(values: &[Literal], negated: bool) -> Option<IntPred> {
    if let [Literal::Ints(bits)] = values {
        return Some(listed(bits.clone().into(), negated));
    }
    let mut list = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Literal::Int(v) => list.push(*v),
            Literal::Float(bits) => list.extend(exact_i64_from_f64(f64::from_bits(*bits))),
            Literal::Text(_) | Literal::Ints(_) => return None,
        }
    }
    Some(listed(List::of(list), negated))
}

/// Intersection of two predicates on the same column. `None` when they cannot fold into one.
pub(crate) fn intersect(a: &IntPred, b: &IntPred) -> Option<IntPred> {
    match (a, b) {
        (IntPred::Never, _) | (_, IntPred::Never) => Some(IntPred::Never),
        (IntPred::AnyValid, other) | (other, IntPred::AnyValid) => Some(other.clone()),
        (IntPred::Range { lo: l1, hi: h1 }, IntPred::Range { lo: l2, hi: h2 }) => {
            Some(range((*l1).max(*l2), (*h1).min(*h2)))
        }
        (IntPred::Range { lo, hi }, IntPred::NotEq(x))
        | (IntPred::NotEq(x), IntPred::Range { lo, hi }) => intersect_range_not_eq(*lo, *hi, *x),
        (
            IntPred::In {
                list,
                negated: false,
            },
            other,
        )
        | (
            other,
            IntPred::In {
                list,
                negated: false,
            },
        ) => Some(listed(list.keeping(|v| other.test(v))?, false)),
        (IntPred::NotEq(_), IntPred::NotEq(_))
        | (IntPred::In { negated: true, .. }, _)
        | (_, IntPred::In { negated: true, .. }) => None,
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

fn listed(list: List, negated: bool) -> IntPred {
    if !negated && list.is_empty() {
        IntPred::Never
    } else {
        IntPred::In { list, negated }
    }
}

/// Clear the rows from `start` whose value of `values` fails `pred`, or that `present` says are
/// NULL. The scanner's rows and the executor's both come here, and it is inlined in both: one
/// compiled copy for the two saved 2.6 KB of the Node module, gzipped, and cost a scan's `=` on
/// an id 1.7% more instructions (2026-12-27).
#[inline(always)]
pub fn retain_ints(
    mask: &mut [u32],
    start: usize,
    values: IntValues<'_>,
    present: &[u8],
    pred: &IntPred,
) {
    match values {
        IntValues::I64(v) => retain_values(mask, start, v, present, pred),
        IntValues::I32(v) => retain_values(mask, start, v, present, pred),
        IntValues::Bools(v) => retain_values(mask, start, v, present, pred),
    }
}

/// [`retain_ints`] from the mask's first row, testing only the rows selected: for a caller that
/// knows them to be few.
pub(crate) fn retain_few_ints(
    mask: &mut [u32],
    values: IntValues<'_>,
    present: &[u8],
    pred: &IntPred,
) {
    match values {
        IntValues::I64(v) => retain_any(mask, 0, v, present, pred),
        IntValues::I32(v) => retain_any(mask, 0, v, present, pred),
        IntValues::Bools(v) => retain_any(mask, 0, v, present, pred),
    }
}

/// [`retain_ints`] of one width whatever `pred` is, a selected row at a time. Not inlined, as
/// [`retain_values`] comes here seldom.
#[inline(never)]
fn retain_any<T: Copy + Into<i64>>(
    mask: &mut [u32],
    start: usize,
    values: &[T],
    present: &[u8],
    pred: &IntPred,
) {
    retain_selected(mask, start, values, present, |v| pred.test(v));
}

/// [`retain_ints`] of one width. A range, as `=`, `<` and BETWEEN compile to, or all but one
/// number, is matched once for all the values and tested at their width, 32 rows at a time, so
/// that its test has no branch and runs in vector lanes.
#[inline(always)]
fn retain_values<T: Copy + PartialOrd + Into<i64> + TryFrom<i64>>(
    mask: &mut [u32],
    start: usize,
    values: &[T],
    present: &[u8],
    pred: &IntPred,
) {
    let range = match *pred {
        IntPred::Range { lo, hi } => Some((lo, hi, true)),
        IntPred::NotEq(x) => Some((x, x, false)),
        IntPred::In { ref list, negated } => {
            if let Some(bits) = list.bits() {
                return retain_bits(mask, start, values, present, bits, !negated);
            }
            let test = |v| list.holds(v) != negated;
            return retain_selected(mask, start, values, present, test);
        }
        IntPred::AnyValid | IntPred::Never => None,
    };
    let fitted = range.and_then(|(lo, hi, within)| {
        let (lo, hi) = (T::try_from(lo).ok()?, T::try_from(hi).ok()?);
        Some((lo, hi, within))
    });
    let Some((lo, hi, within)) = fitted else {
        return retain_any(mask, start, values, present, pred);
    };
    let test = |v| in_range(lo, hi, v);
    mask::retain_each(mask, start, values, present, within, test);
}

/// [`retain_ints`] of one width against a list's bits, 32 rows at a time. Not inlined, so that
/// the loops of a range around it compile as they would alone.
#[inline(never)]
fn retain_bits<T: Copy + Into<i64>>(
    mask: &mut [u32],
    start: usize,
    values: &[T],
    present: &[u8],
    bits: &Bits,
    wanted: bool,
) {
    let test = |v: T| bits.holds(v.into());
    mask::retain_each(mask, start, values, present, wanted, test);
}

/// [`retain_ints`] of one width, a selected row at a time. Generic over the test so that each has
/// a compiled loop of its own: an `IN` that asked the whole predicate in each row, and not its
/// list alone, cost a query 4% to 8% more (2026-12-27).
fn retain_selected<T: Copy + Into<i64>>(
    mask: &mut [u32],
    start: usize,
    values: &[T],
    present: &[u8],
    test: impl Fn(i64) -> bool,
) {
    debug_assert_eq!(present.len(), values.len());
    mask::retain_range(mask, start, start + values.len(), |row| {
        let i = row - start;
        present[i] != 0 && test(values[i].into())
    });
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
            listed(List::of([-1, 4, 6]), false),
            listed(List::of(-6..4), false),
            listed(List::of([]), true),
            listed(List::of([3, 3]), true),
            listed(List::of([-1, 4, 5, 6]), true),
            listed(List::of(-6..4), true),
        ];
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
    fn compiled_int_pred_variants_cover_the_enum() {
        let compare = |op| compile_compare(op, &Literal::Int(1)).unwrap();
        assert!(matches!(
            compare(CmpOp::Eq),
            IntPred::Range { lo: 1, hi: 1 }
        ));
        assert!(matches!(compare(CmpOp::NotEq), IntPred::NotEq(1)));
        let one = [Literal::Int(1)];
        let of = |values: &[Literal], negated| compile_in(values, negated).unwrap();
        assert!(matches!(of(&[], false), IntPred::Never));
        assert!(matches!(
            of(&one, false),
            IntPred::In { negated: false, .. }
        ));
        assert!(matches!(of(&one, true), IntPred::In { negated: true, .. }));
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
        let pred = compile_in(&[Literal::float(near_max)], false).unwrap();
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

    /// Two predicates that fold into one keep the values both keep, for every kind of each, and
    /// so does each narrowed to an `i32`.
    #[test]
    fn an_intersection_keeps_what_both_keep() {
        let far = i64::from(i32::MAX) + 1;
        let preds = [
            range(2, 4),
            range(3, 3),
            IntPred::NotEq(3),
            IntPred::AnyValid,
            IntPred::Never,
            listed(List::of([3, 7, far]), false),
            listed(List::of(-6..4), false),
            listed(List::of([]), true),
            listed(List::of([3, 5, far]), true),
            listed(List::of(-6..4), true),
        ];
        for a in &preds {
            let narrowed = a.clone().narrow_i32();
            for v in -8..10 {
                assert_eq!(narrowed.test(v), a.test(v), "{a:?} on {v}");
            }
            for b in &preds {
                let both = intersect(a, b);
                let in_list = |pred: &IntPred| matches!(pred, IntPred::In { negated: false, .. });
                assert!(both.is_some() || !(in_list(a) || in_list(b)), "{a:?} {b:?}");
                for v in (-8..10).chain([far]) {
                    let kept = both
                        .as_ref()
                        .is_none_or(|both| both.test(v) == (a.test(v) && b.test(v)));
                    assert!(kept, "{a:?} and {b:?} on {v}");
                }
            }
        }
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
