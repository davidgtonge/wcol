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
    /// The one column it tests: `None` for an OR that tests more than one, or of nothing, which
    /// nothing builds. [`Self::columns`] gives each column an OR tests.
    pub fn column(&self) -> Option<u32> {
        match self {
            Self::Compare { column, .. }
            | Self::In { column, .. }
            | Self::Like { column, .. }
            | Self::IsNull { column, .. }
            | Self::Regex { column, .. } => Some(*column),
            // Only an OR walks its branches: a planner asks this of every chunk it reads.
            Self::Or(_) => {
                let mut columns = self.columns();
                let column = columns.next()?;
                columns.all(|other| other == column).then_some(column)
            }
        }
    }

    /// Every column it tests, an OR's branch by branch: walked with a stack, not recursion, which
    /// only an OR allocates, as a scan opens with each of its predicates' columns.
    pub fn columns(&self) -> impl Iterator<Item = u32> + '_ {
        let (mut next, mut stack) = (Some(self), Vec::new());
        std::iter::from_fn(move || loop {
            match next.take().or_else(|| stack.pop())? {
                Self::Or(branches) => stack.extend(branches.iter().flatten().rev()),
                Self::Compare { column, .. }
                | Self::In { column, .. }
                | Self::Like { column, .. }
                | Self::IsNull { column, .. }
                | Self::Regex { column, .. } => return Some(*column),
            }
        })
    }

    /// Renumber each column it tests to `to` of it, as from a catalog's ids to a scan's planned
    /// indexes: an OR's every column, each to its own.
    pub fn map_columns(&mut self, to: &impl Fn(u32) -> u32) {
        match self {
            Self::Compare { column, .. }
            | Self::In { column, .. }
            | Self::Like { column, .. }
            | Self::IsNull { column, .. }
            | Self::Regex { column, .. } => *column = to(*column),
            Self::Or(branches) => (branches.iter_mut().flatten()).for_each(|p| p.map_columns(to)),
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

    /// Whether a text from `min` to `max`, by their bytes, may pass, as
    /// [`Self::may_pass_int_range`] says of an integer. Only comparisons with a text, `IN` lists
    /// of texts and a LIKE of a text's beginning say `false`.
    pub fn may_pass_text_range(&self, min: &[u8], max: &[u8]) -> bool {
        let within = |value: &[u8]| min <= value && value <= max;
        match self {
            Self::Compare {
                op,
                value: Literal::Text(value),
                ..
            } => match op {
                CmpOp::Eq => within(value.as_bytes()),
                CmpOp::NotEq => true,
                CmpOp::Lt => min < value.as_bytes(),
                CmpOp::LtEq => min <= value.as_bytes(),
                CmpOp::Gt => max > value.as_bytes(),
                CmpOp::GtEq => max >= value.as_bytes(),
            },
            Self::In {
                values,
                negated: false,
                ..
            } => (values.iter())
                .any(|value| !matches!(value, Literal::Text(value) if !within(value.as_bytes()))),
            Self::Like {
                pattern,
                negated: false,
                ..
            } => {
                let begins = pattern.split(['%', '_', '\\']).next().unwrap_or("");
                let begins = begins.as_bytes();
                begins <= max && &min[..min.len().min(begins.len())] <= begins
            }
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

    /// Against every text of a few letters between the bounds.
    #[test]
    fn a_text_range_is_ruled_out_only_where_none_in_it_passes() {
        let letters = ["", "a", "b", "c"];
        let texts: Vec<String> = (letters.iter())
            .flat_map(|a| letters.iter().map(move |b| [*a, *b]))
            .flat_map(|two| letters.iter().map(move |c| [two[0], two[1], c].concat()))
            .collect();
        let text = |value: &str| Literal::Text(value.into());
        let ops = [
            CmpOp::Eq,
            CmpOp::NotEq,
            CmpOp::Lt,
            CmpOp::LtEq,
            CmpOp::Gt,
            CmpOp::GtEq,
        ];
        type Passes<'a> = Box<dyn Fn(&str) -> bool + 'a>;
        let mut cases: Vec<(Predicate, Passes<'_>)> = Vec::new();
        for value in &texts {
            for op in ops {
                let compare = Predicate::Compare {
                    column: 0,
                    op,
                    value: text(value),
                };
                cases.push((
                    compare,
                    Box::new(move |it| op.holds(it.cmp(value.as_str()))),
                ));
            }
            for negated in [false, true] {
                let like = Predicate::Like {
                    column: 0,
                    pattern: format!("{value}%"),
                    negated,
                };
                cases.push((
                    like,
                    Box::new(move |it| it.starts_with(value.as_str()) != negated),
                ));
                let values = vec![text(value), text("zz")];
                let listed = Predicate::In {
                    column: 0,
                    values,
                    negated,
                };
                cases.push((listed, Box::new(move |it| (it == value) != negated)));
            }
        }
        let mut ruled_out = 0;
        for min in &texts {
            for max in texts.iter().filter(|max| *max >= min) {
                let within: Vec<_> = texts.iter().filter(|it| (min..=max).contains(it)).collect();
                for (predicate, passes) in &cases {
                    let may = predicate.may_pass_text_range(min.as_bytes(), max.as_bytes());
                    let any = within.iter().any(|it| passes(it));
                    assert!(may || !any, "{predicate:?} in {min}..={max}");
                    ruled_out += usize::from(!may);
                }
            }
        }
        assert!(ruled_out > 1000);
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
        assert_eq!(on(9).columns().collect::<Vec<_>>(), [9]);
        or.map_columns(&|column| column + 10);
        assert_eq!(or.columns().collect::<Vec<_>>(), [13, 11, 14, 11, 15]);
    }

    /// A predicate has a column only where every test in it is of that one: a caller that reads
    /// it cannot take an OR over several columns for a test of its first.
    #[test]
    fn only_a_predicate_of_one_column_has_a_column() {
        let on = |column| Predicate::IsNull {
            column,
            negated: false,
        };
        let or = |branches: &[&[u32]]| {
            let branch = |columns: &&[u32]| columns.iter().map(|&column| on(column)).collect();
            Predicate::Or(branches.iter().map(branch).collect())
        };
        assert_eq!(on(9).column(), Some(9));
        assert_eq!(or(&[&[3, 3], &[3]]).column(), Some(3));
        assert_eq!(or(&[&[3], &[5]]).column(), None);
        assert_eq!(or(&[&[3, 5]]).column(), None);
        assert_eq!(or(&[]).column(), None);
        let nested = Predicate::Or(vec![vec![on(3), or(&[&[3], &[4]])]]);
        assert_eq!(nested.column(), None);
    }
}
