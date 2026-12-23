//! The predicate vocabulary: a `WHERE` conjunct as the planner writes it, a task program
//! carries it and [`compile`](crate::compile) turns it into a [`Filter`](crate::Filter); and
//! what compiling needs to know of a column.

use wcol_data::catalog::{CatalogColumn, ColumnKind};

use crate::float_key::float_key;

/// Minimal column metadata for compile. `physical` is the Parquet physical type tag
/// (`4` FLOAT, `5` DOUBLE).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnMeta {
    pub kind: ColumnKind,
    pub physical: i32,
}

impl ColumnMeta {
    pub fn of(column: &CatalogColumn) -> Self {
        Self {
            kind: column.kind,
            physical: column.physical,
        }
    }

    pub fn is_float(self) -> bool {
        matches!(self.physical, 4 | 5)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl CmpOp {
    /// The comparison with its sides swapped: `a < b` is `b > a`.
    pub fn mirror(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    /// The comparison that holds where this one fails: `NOT a < b` is `a >= b`. Both are NULL
    /// where a side is NULL, and floats are ordered with NaN above every number, as DuckDB
    /// orders them, so that no value is on neither side.
    pub fn negated(self) -> Self {
        match self {
            Self::Eq => Self::NotEq,
            Self::NotEq => Self::Eq,
            Self::Lt => Self::GtEq,
            Self::LtEq => Self::Gt,
            Self::Gt => Self::LtEq,
            Self::GtEq => Self::Lt,
        }
    }

    /// Whether the comparison holds of two values in this order.
    #[inline]
    pub fn holds(self, order: std::cmp::Ordering) -> bool {
        match self {
            Self::Eq => order.is_eq(),
            Self::NotEq => order.is_ne(),
            Self::Lt => order.is_lt(),
            Self::LtEq => order.is_le(),
            Self::Gt => order.is_gt(),
            Self::GtEq => order.is_ge(),
        }
    }
}

/// A value: a predicate's literal, or a range split's bound. Integers stay exact, not rounded
/// through `f64`; floats are IEEE-754 bits so that a plan stays comparable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Literal {
    Int(i64),
    Float(u64),
    Text(String),
}

impl Literal {
    pub fn float(value: f64) -> Self {
        Self::Float(value.to_bits())
    }

    /// Values of one kind in sort order: floats in [`float_key`] order, text by bytes. Values
    /// of different kinds compare equal.
    pub fn cmp_value(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => {
                float_key(f64::from_bits(*a)).cmp(&float_key(f64::from_bits(*b)))
            }
            (Self::Text(a), Self::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

/// One `WHERE` predicate. A filter is the conjunction of these.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Predicate {
    Compare {
        column: u32,
        op: CmpOp,
        value: Literal,
    },
    In {
        column: u32,
        values: Vec<Literal>,
        negated: bool,
    },
    Like {
        column: u32,
        pattern: String,
        negated: bool,
    },
    /// `IS NULL`, or `IS NOT NULL` when negated: the one predicate a NULL passes.
    IsNull { column: u32, negated: bool },
    /// A regular expression found in the column's text, or when negated not found; NULL on
    /// NULL. The planner writes a match of the whole text and DuckDB's options into `pattern`,
    /// which the executor's regex engine compiles: no kernel here runs it.
    Regex {
        column: u32,
        pattern: String,
        negated: bool,
    },
    /// SQL's OR: the rows any branch keeps, each branch a conjunction. A branch NULL on a row
    /// does not keep it, so a row is kept only where a branch holds. The planner splices a
    /// branch that is itself one OR into this one, so ORs nest only under an AND, as deep as
    /// the query's parentheses.
    Or(Vec<Vec<Predicate>>),
}

impl Predicate {
    /// The column a predicate tests: an OR's first, as [`Self::columns`] gives each one it
    /// tests, and `u32::MAX`, past any catalog, for an OR of nothing, which nothing builds.
    pub fn column(&self) -> u32 {
        match self {
            Self::Compare { column, .. }
            | Self::In { column, .. }
            | Self::Like { column, .. }
            | Self::IsNull { column, .. }
            | Self::Regex { column, .. } => *column,
            Self::Or(_) => self.columns().next().unwrap_or(u32::MAX),
        }
    }

    /// Every column it tests, an OR's branch by branch: walked with a stack, not recursion, which
    /// only an OR allocates, as a scan opens with each of its predicates' columns.
    pub fn columns(&self) -> impl Iterator<Item = u32> + '_ {
        let (mut next, mut stack) = (Some(self), Vec::new());
        std::iter::from_fn(move || loop {
            match next.take().or_else(|| stack.pop())? {
                Self::Or(branches) => stack.extend(branches.iter().flatten().rev()),
                test => return Some(test.column()),
            }
        })
    }

    /// Remap the catalog column id to a planned (scan) index: an OR's every column.
    pub fn set_column(&mut self, column: u32) {
        match self {
            Self::Compare { column: c, .. }
            | Self::In { column: c, .. }
            | Self::Like { column: c, .. }
            | Self::IsNull { column: c, .. }
            | Self::Regex { column: c, .. } => *c = column,
            Self::Or(branches) => {
                (branches.iter_mut().flatten()).for_each(|p| p.set_column(column))
            }
        }
    }

    /// Whether a value in `[min, max]` may pass: `false` only where none can, so that rows
    /// whose column a footer bounds by them are skipped unread. A NULL passes no predicate this
    /// says `false` of. Only integer comparisons and `IN` lists of integers say `false`; an
    /// OR's branches may test other columns than the one bounded.
    pub fn may_pass_int_range(&self, min: i64, max: i64) -> bool {
        match self {
            Self::Compare {
                op,
                value: Literal::Int(value),
                ..
            } => !crate::integer::int_pred(*op, *value).excludes(min, max),
            Self::In {
                values,
                negated: false,
                ..
            } => values
                .iter()
                .any(|value| !matches!(value, Literal::Int(value) if !(min..=max).contains(value))),
            Self::Compare { .. }
            | Self::In { .. }
            | Self::Like { .. }
            | Self::IsNull { .. }
            | Self::Regex { .. }
            | Self::Or(_) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compare(op: CmpOp, value: i64) -> Predicate {
        Predicate::Compare {
            column: 0,
            op,
            value: Literal::Int(value),
        }
    }

    #[test]
    fn an_int_range_fails_only_predicates_no_value_in_it_passes() {
        let may = |predicate: Predicate| predicate.may_pass_int_range(4, 6);
        assert!(may(compare(CmpOp::Eq, 4)) && !may(compare(CmpOp::Eq, 7)));
        assert!(may(compare(CmpOp::NotEq, 5)));
        assert!(!compare(CmpOp::NotEq, 4).may_pass_int_range(4, 4));
        assert!(may(compare(CmpOp::Lt, 5)) && !may(compare(CmpOp::Lt, 4)));
        assert!(may(compare(CmpOp::LtEq, 4)) && !may(compare(CmpOp::LtEq, 3)));
        assert!(may(compare(CmpOp::Gt, 5)) && !may(compare(CmpOp::Gt, 6)));
        assert!(may(compare(CmpOp::GtEq, 6)) && !may(compare(CmpOp::GtEq, 7)));
        let listed = |values: &[i64], negated| Predicate::In {
            column: 0,
            values: values.iter().map(|&v| Literal::Int(v)).collect(),
            negated,
        };
        assert!(may(listed(&[1, 5], false)) && !may(listed(&[1, 9], false)));
        assert!(may(listed(&[4, 5, 6], true)), "NOT IN says nothing");
        // Other literals and kinds say nothing.
        let text = Predicate::Compare {
            column: 0,
            op: CmpOp::Eq,
            value: Literal::Text("x".into()),
        };
        let like = Predicate::Like {
            column: 0,
            pattern: "%x%".into(),
            negated: false,
        };
        assert!(may(text) && may(like));
        // Statistics bound the values, not where the NULLs are.
        for negated in [false, true] {
            assert!(may(Predicate::IsNull { column: 0, negated }));
        }
        // An OR's branches may test other columns than the one bounded.
        assert!(may(Predicate::Or(vec![vec![compare(CmpOp::Eq, 9)]])));
    }

    /// An OR tests every column of its branches, nested ORs' too, in order.
    #[test]
    fn an_or_tests_each_column_of_its_branches() {
        let on = |column| Predicate::IsNull {
            column,
            negated: false,
        };
        let nested = Predicate::Or(vec![vec![on(1)], vec![on(4), on(1)]]);
        let mut or = Predicate::Or(vec![vec![on(3), nested], vec![on(5)]]);
        assert_eq!(or.columns().collect::<Vec<_>>(), [3, 1, 4, 1, 5]);
        assert_eq!(
            (or.column(), on(9).columns().collect::<Vec<_>>()),
            (3, vec![9])
        );
        or.set_column(2);
        assert!(or.columns().all(|column| column == 2));
    }
}
