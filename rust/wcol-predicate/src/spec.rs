//! Engine-agnostic filter AST. Callers map their IR into these types.

/// What a scan column is, for filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Number,
    Text,
}

/// Minimal column metadata for compile. `physical` is the Parquet physical type tag
/// (`4` FLOAT, `5` DOUBLE).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnMeta {
    pub kind: ColumnKind,
    pub physical: i32,
}

impl ColumnMeta {
    pub fn is_float(self) -> bool {
        matches!(self.physical, 4 | 5)
    }
}

/// Owned comparison literal. Integers stay exact; they are not rounded through `f64`.
#[derive(Clone, Debug, PartialEq)]
pub enum ScalarSpec {
    Int(i64),
    Number(f64),
    Text(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// One `WHERE` predicate. A filter is the conjunction of these.
#[derive(Clone, Debug, PartialEq)]
pub enum PredicateSpec {
    Compare {
        column: u32,
        op: CmpOp,
        value: ScalarSpec,
    },
    In {
        column: u32,
        values: Vec<ScalarSpec>,
        negated: bool,
    },
    Like {
        column: u32,
        pattern: String,
        negated: bool,
    },
}

impl PredicateSpec {
    pub fn column(&self) -> u32 {
        match self {
            PredicateSpec::Compare { column, .. }
            | PredicateSpec::In { column, .. }
            | PredicateSpec::Like { column, .. } => *column,
        }
    }

    /// Remap the catalog column id to a planned (scan) index.
    pub fn set_column(&mut self, column: u32) {
        match self {
            PredicateSpec::Compare { column: c, .. }
            | PredicateSpec::In { column: c, .. }
            | PredicateSpec::Like { column: c, .. } => *c = column,
        }
    }
}
