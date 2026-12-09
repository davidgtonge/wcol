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
}

impl Predicate {
    pub fn column(&self) -> u32 {
        match self {
            Self::Compare { column, .. } | Self::In { column, .. } | Self::Like { column, .. } => {
                *column
            }
        }
    }

    /// Remap the catalog column id to a planned (scan) index.
    pub fn set_column(&mut self, column: u32) {
        match self {
            Self::Compare { column: c, .. }
            | Self::In { column: c, .. }
            | Self::Like { column: c, .. } => *c = column,
        }
    }
}
