//! Columns a scan computes from the columns it reads (`docs/scan-task.md`). Each has a catalog
//! id of its own, after the table's columns, and once computed is an ordinary column of the
//! batch its outputs see.

use std::sync::Arc;

use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_predicate::{CmpOp, Predicate};

use super::lookup::{FoundValues, Lookup};

/// What a computed column's rows are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    Int,
    Float,
    Text,
}

/// The operator of a [`ColumnExpr::Arith`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    /// `left` to the power `right`, of floats only: DuckDB's `pow`.
    Pow,
}

/// What a [`ColumnExpr::Math`] takes of a number, a float, as DuckDB's function of its name does:
/// outside its domain a NaN or an infinity, as IEEE 754 has it and DuckDB 2 gives them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MathFn {
    Floor,
    Sqrt,
    Ln,
    Log10,
    Exp,
}

/// A field of a date or time, as DuckDB's `EXTRACT` and `DATE_TRUNC` name it. A week is ISO
/// 8601's: it starts on a Monday, and is its year's first if that year has its Thursday. The
/// days of a week count from 0, a Sunday, or in ISO 8601 from 1, a Monday.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateField {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Week,
    Quarter,
    DayOfWeek,
    IsoDayOfWeek,
    DayOfYear,
    /// Of a minute, its seconds' among them.
    Millisecond,
    /// The number of its month or quarter, counted on through the years: how many of either lie
    /// between two dates is one such number less the other.
    MonthNumber,
    QuarterNumber,
}

/// What a date or time column counts since 1970-01-01: a DATE's days, or a TIMESTAMP's unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ticks {
    Days,
    Of(TimeUnit),
}

impl Ticks {
    /// How many make a day.
    pub fn per_day(self) -> i64 {
        match self {
            Self::Days => 1,
            Self::Of(unit) => 86_400 * 10i64.pow(u32::from(unit.digits())),
        }
    }

    /// The greatest a column of them holds, a DATE an `i32` and a TIMESTAMP an `i64`: DuckDB's
    /// `infinity`, and negated its `-infinity`.
    pub fn infinity(self) -> i64 {
        match self {
            Self::Days => i32::MAX.into(),
            Self::Of(_) => i64::MAX,
        }
    }

    /// Whether `value` is one of the two infinities.
    pub fn is_infinite(self, value: i64) -> bool {
        value == self.infinity() || value == -self.infinity()
    }
}

/// A date or time column that has a text, as DuckDB casts one to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrintedTime {
    /// Days since 1970-01-01.
    Date,
    /// So many of `unit` since 1970-01-01 00:00, an instant if `utc`.
    Timestamp { unit: TimeUnit, utc: bool },
}

/// What a [`ColumnExpr::Cast`] makes: DuckDB's INTEGER, BIGINT or DOUBLE, or, of an integer
/// counting a DECIMAL's units, one that a shorter DECIMAL holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastTo {
    Int32,
    Int64,
    Float,
    /// [`Self::Int32`], [`Self::Int64`] or [`Self::Float`], NULL past the type's range, or of a
    /// text that is no number of it: DuckDB's `TRY_CAST`.
    TryInt32,
    TryInt64,
    TryFloat,
    /// The integer, if it has no more than this many digits, up to 18.
    Digits(u8),
    /// [`Self::Digits`], NULL where it has more.
    TryDigits(u8),
    /// The integer without its last digits, this many, up to 18: rounded half away from zero, as
    /// DuckDB casts a DECIMAL to one of fewer places. It never fails.
    Shortened(u8),
}

impl CastTo {
    /// It, NULL where it would fail.
    pub fn or_null(self) -> Self {
        match self {
            Self::Int32 => Self::TryInt32,
            Self::Int64 => Self::TryInt64,
            Self::Float => Self::TryFloat,
            Self::Digits(digits) => Self::TryDigits(digits),
            Self::TryInt32
            | Self::TryInt64
            | Self::TryFloat
            | Self::TryDigits(_)
            | Self::Shortened(_) => self,
        }
    }
}

/// A literal, which a constant column holds on every row: a float by its bits, as
/// [`wcol_predicate::Literal`] holds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Float(u64),
    Text(String),
}

/// How a [`ColumnExpr::MapText`] maps each value, as DuckDB's function of its name does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextMap {
    /// Those `matches` of `pattern` replaced by `replacement`, as DuckDB's `REGEXP_REPLACE`
    /// (RE2) does: `\0` to `\9` in it are the match and its groups, `\\` a backslash. A value
    /// with no match is itself.
    RegexpReplace {
        pattern: String,
        replacement: String,
        matches: Matches,
    },
    /// Each code point in lower case, or upper: one code point for one, as DuckDB maps them.
    Lower,
    Upper,
    /// Without the code points at its `ends` that are among `of`.
    Trim {
        ends: Ends,
        of: String,
    },
    /// Each `from`, left to right, replaced by `to`; an empty `from` replaces nothing.
    Replace {
        from: String,
        to: String,
    },
    /// `length` code points from the `start`th, the first 1, or all after it without one.
    Substring {
        start: u32,
        length: Option<u32>,
    },
    /// The `part`th, the first 1, of the pieces between each `separator`, left to right, or
    /// between code points where it is empty: a negative `part` counts from the last, and a
    /// part there is none of, 0 among them, is empty. DuckDB's `split_part`.
    SplitPart {
        separator: String,
        part: i64,
    },
    /// The MD5 of its bytes, in 32 lower-case hexadecimal digits.
    Md5,
    /// `before`, the value, then `after`: `||` of one text column and constants.
    Affix {
        before: String,
        after: String,
    },
}

/// Which matches a [`TextMap::RegexpReplace`] replaces: DuckDB's option `g` is all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matches {
    First,
    All,
}

/// Which ends of a text a [`TextMap::Trim`] strips.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ends {
    Both,
    Start,
    End,
}

/// `WHEN when THEN then` of a [`ColumnExpr::Case`]: the column whose value a row takes when
/// every predicate holds on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Branch {
    pub when: Vec<Predicate>,
    pub then: u32,
}

/// What a computed column holds for each row. The columns it reads are columns the scan reads
/// or ones it computes before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnExpr {
    /// Each row's id ([`crate::program::row_id`]): the scan's source knows where its rows are,
    /// so it fills this column, before the filter, which may read it.
    RowId,
    /// The same value on every row, written once.
    Constant(Value),
    /// `left op right`, two numbers, of type `of`: a float where either is, or `op` divides,
    /// as DuckDB's `/` does. Integers are computed at the wider operand's width, a constant's
    /// the narrowest that holds it, as DuckDB fits a literal to the other operand: past it the
    /// scan fails, as DuckDB does. An integer's remainder by zero is NULL. A float is as IEEE 754
    /// has it, an infinity or NaN too.
    Arith {
        op: ArithOp,
        left: u32,
        right: u32,
        of: Type,
    },
    /// A text as the number of type `to` it is ([`wcol_data::number`]); one that is none fails
    /// the scan. Or a number as type `to`: a float rounded half to even, as DuckDB casts one; past
    /// `to`'s range the scan fails.
    Cast { column: u32, to: CastTo },
    /// The day a TIMESTAMP counting `unit` is in: DuckDB's DATE of it.
    Day { column: u32, unit: TimeUnit },
    /// `f` of a number, a float.
    Math { column: u32, f: MathFn },
    /// A float rounded to `places` decimal places, as DuckDB's `round`
    /// ([`crate::program::types::round`]).
    Round { column: u32, places: i32 },
    /// Two numbers' or two texts' comparison as a value: 1 where it holds, 0 where not, NULL
    /// where either is.
    Compare { op: CmpOp, left: u32, right: u32 },
    /// Whether a text is LIKE the pattern of its own row ([`wcol_predicate::like`]): 1 where it
    /// is, 0 where not, NULL where either is. A pattern that is one for every row is a
    /// [`Predicate::Like`], compiled once.
    Like { text: u32, pattern: u32 },
    /// The minute of the hour, 0 to 59, of seconds since the epoch, UTC.
    MinuteOfHour { seconds: u32 },
    /// A field of a date or time: DuckDB's `EXTRACT`, an integer.
    DatePart {
        column: u32,
        field: DateField,
        ticks: Ticks,
    },
    /// A date or time down to the start of its `field`: DuckDB's `DATE_TRUNC`, a TIMESTAMP
    /// of a TIMESTAMP's unit, or of seconds of a DATE.
    DateTrunc {
        column: u32,
        field: DateField,
        ticks: Ticks,
    },
    /// How many whole `field`s lie from one date or time to another, below 0 where `to` is the
    /// earlier: DuckDB's `DATE_SUB`. From a day that the last month does not have, months are
    /// whole on its last day. `ticks` are what `from` and `to` count.
    DateSub {
        field: DateField,
        from: u32,
        to: u32,
        ticks: [Ticks; 2],
    },
    /// A date or time moved by an INTERVAL, a TIMESTAMP counting `unit`, no coarser than
    /// `ticks`: `months` on, the day of the month clamped to a shorter month's end, and then
    /// `add` of `unit` ([`wcol_data::date::shift`]). Past `i64` the scan fails, as DuckDB does.
    AddInterval {
        column: u32,
        ticks: Ticks,
        unit: TimeUnit,
        months: i32,
        add: i64,
    },
    /// A DATE so many `days` on, an integer column: DuckDB's DATE and INTEGER
    /// ([`wcol_data::date::add_days`]). Past a DATE's range the scan fails, as DuckDB does.
    AddDays { column: u32, days: u32 },
    /// A date or time written out by one format: DuckDB's `STRFTIME`
    /// ([`crate::kernels::compute::Format`]).
    Strftime {
        column: u32,
        ticks: Ticks,
        format: String,
    },
    /// A date or time as the text it prints as: DuckDB's cast to VARCHAR.
    Printed { column: u32, print: PrintedTime },
    /// The bytes of a text column: DuckDB's `strlen`.
    ByteLength { text: u32 },
    /// The characters (Unicode code points) of a text column: DuckDB's `length`.
    CharLength { text: u32 },
    /// The low half of a text column's 128-bit fingerprint ([`wcol_aggregate::fingerprint`]):
    /// with [`Self::FingerprintHigh`], a fixed-width stand-in for the text as a group key.
    Fingerprint { text: u32 },
    /// The high half of the fingerprint whose low half computed column `low` holds.
    FingerprintHigh { low: u32 },
    /// Each value of a text column mapped by `map`.
    MapText { text: u32, map: TextMap },
    /// Its parts' text back to back, NULL where any part is: DuckDB's `||`. A part is text, or
    /// an integer, which writes its decimal digits as DuckDB casts it to VARCHAR. Or a float,
    /// which writes its 8 bytes, little-endian: two are the pair a covariance reads.
    Concat { parts: Vec<u32> },
    /// `CASE WHEN .. THEN .. ELSE otherwise END`: each row takes the value of the first branch
    /// whose predicates all hold on it, else `otherwise`'s, NULL without one. A predicate on
    /// NULL does not hold. Its values are all of type `of`. Of no branches it is always NULL.
    Case {
        branches: Vec<Branch>,
        otherwise: Option<u32>,
        of: Type,
    },
    /// The place in `of` of the row whose key is integer column `key`'s, NULL where it has none
    /// ([`Lookup::place`]). A program with one is opened as it was planned, never from its bytes, so
    /// that its scans share the rows.
    Place { key: u32, of: Arc<Lookup> },
    /// Column `column` of the row of `of` at the place that column `place` holds.
    Found {
        place: u32,
        of: Arc<Lookup>,
        column: u32,
    },
}

/// A computed column: its catalog id and what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Computed {
    pub id: u32,
    pub expr: ColumnExpr,
}

impl ColumnExpr {
    /// The table it looks rows up in, if it does.
    pub fn lookup(&self) -> Option<&Arc<Lookup>> {
        match self {
            Self::Place { of, .. } => Some(of),
            _ => None,
        }
    }

    /// The one column whose values it maps value by value, if any: a dictionary's entries are
    /// mapped once each, the rows keeping their ids.
    pub fn input(&self) -> Option<u32> {
        match *self {
            Self::RowId
            | Self::Constant(_)
            | Self::Case { .. }
            | Self::Arith { .. }
            | Self::Compare { .. }
            | Self::Like { .. }
            | Self::DateSub { .. }
            | Self::AddDays { .. }
            | Self::Concat { .. } => None,
            Self::Cast { column, .. } | Self::Math { column, .. } | Self::Round { column, .. } => {
                Some(column)
            }
            Self::MinuteOfHour { seconds } => Some(seconds),
            Self::Day { column, .. }
            | Self::DatePart { column, .. }
            | Self::DateTrunc { column, .. }
            | Self::AddInterval { column, .. }
            | Self::Strftime { column, .. }
            | Self::Printed { column, .. } => Some(column),
            Self::ByteLength { text }
            | Self::CharLength { text }
            | Self::Fingerprint { text }
            | Self::FingerprintHigh { low: text }
            | Self::MapText { text, .. } => Some(text),
            Self::Place { key: column, .. } | Self::Found { place: column, .. } => Some(column),
        }
    }

    /// It, each column it reads numbered `to`: `None` where a CASE's predicate tests more than
    /// one column.
    pub fn renumbered(&self, to: impl Fn(u32) -> u32) -> Option<Self> {
        let mut expr = self.clone();
        match &mut expr {
            Self::RowId | Self::Constant(_) => {}
            Self::Arith { left, right, .. }
            | Self::Compare { left, right, .. }
            | Self::Like {
                text: left,
                pattern: right,
            }
            | Self::DateSub {
                from: left,
                to: right,
                ..
            }
            | Self::AddDays {
                column: left,
                days: right,
            } => {
                (*left, *right) = (to(*left), to(*right));
            }
            Self::Cast { column, .. }
            | Self::Math { column, .. }
            | Self::Round { column, .. }
            | Self::Day { column, .. }
            | Self::DatePart { column, .. }
            | Self::DateTrunc { column, .. }
            | Self::AddInterval { column, .. }
            | Self::Strftime { column, .. }
            | Self::Printed { column, .. }
            | Self::MinuteOfHour { seconds: column }
            | Self::ByteLength { text: column }
            | Self::CharLength { text: column }
            | Self::Fingerprint { text: column }
            | Self::FingerprintHigh { low: column }
            | Self::MapText { text: column, .. }
            | Self::Place { key: column, .. }
            | Self::Found { place: column, .. } => *column = to(*column),
            Self::Concat { parts } => parts.iter_mut().for_each(|part| *part = to(*part)),
            Self::Case {
                branches,
                otherwise,
                ..
            } => {
                for branch in branches {
                    branch.then = to(branch.then);
                    for test in &mut branch.when {
                        test.column()?;
                        test.map_columns(&to);
                    }
                }
                *otherwise = otherwise.map(&to);
            }
        }
        Some(expr)
    }

    /// Every column it reads: its input or operands or values, then those its predicates test.
    pub fn inputs(&self) -> impl Iterator<Item = u32> + '_ {
        let (branches, otherwise) = match self {
            Self::Case {
                branches,
                otherwise,
                ..
            } => (&branches[..], *otherwise),
            _ => (&[][..], None),
        };
        let operands = match *self {
            Self::Arith { left, right, .. }
            | Self::Compare { left, right, .. }
            | Self::Like {
                text: left,
                pattern: right,
            }
            | Self::DateSub {
                from: left,
                to: right,
                ..
            }
            | Self::AddDays {
                column: left,
                days: right,
            } => [Some(left), Some(right)],
            _ => [None, None],
        };
        let parts = match self {
            Self::Concat { parts } => &parts[..],
            _ => &[],
        };
        let values = (branches.iter().map(|branch| branch.then))
            .chain(otherwise)
            .chain(parts.iter().copied());
        let tested = (branches.iter().flat_map(|branch| &branch.when)).flat_map(Predicate::columns);
        (self
            .input()
            .into_iter()
            .chain(operands.into_iter().flatten()))
        .chain(values)
        .chain(tested)
    }

    /// NULL on every row, of type `of`: a `CASE` without a branch.
    pub fn null(of: Type) -> Self {
        Self::Case {
            branches: Vec::new(),
            otherwise: None,
            of,
        }
    }

    pub fn ty(&self) -> Type {
        match self {
            Self::Constant(Value::Text(_))
            | Self::MapText { .. }
            | Self::Strftime { .. }
            | Self::Printed { .. }
            | Self::Concat { .. } => Type::Text,
            Self::Case { of, .. } | Self::Arith { of, .. } => *of,
            Self::Found { of, column, .. } => match of.column(*column).map(|found| &found.values) {
                Some(FoundValues::Floats(_)) => Type::Float,
                Some(FoundValues::Words { .. } | FoundValues::Texts { .. }) => Type::Text,
                Some(FoundValues::Ints(_)) | None => Type::Int,
            },
            Self::Constant(Value::Float(_))
            | Self::Math { .. }
            | Self::Round { .. }
            | Self::Cast {
                to: CastTo::Float | CastTo::TryFloat,
                ..
            } => Type::Float,
            Self::RowId
            | Self::Constant(Value::Int(_))
            | Self::Cast { .. }
            | Self::Compare { .. }
            | Self::Like { .. }
            | Self::Day { .. }
            | Self::MinuteOfHour { .. }
            | Self::DatePart { .. }
            | Self::DateTrunc { .. }
            | Self::DateSub { .. }
            | Self::AddInterval { .. }
            | Self::AddDays { .. }
            | Self::ByteLength { .. }
            | Self::CharLength { .. }
            | Self::Fingerprint { .. }
            | Self::FingerprintHigh { .. }
            | Self::Place { .. } => Type::Int,
        }
    }

    pub fn kind(&self) -> ColumnKind {
        match self.ty() {
            Type::Text => ColumnKind::Text,
            Type::Int | Type::Float => ColumnKind::Number,
        }
    }
}

mod wire;
pub use wire::{decode_computed, encode_computed};

#[cfg(test)]
mod tests;
