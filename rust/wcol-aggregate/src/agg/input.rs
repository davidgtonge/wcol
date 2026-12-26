//! What an aggregate reads of a scan's batch: its raw input, at the column's physical width.

use super::{float_key, Agg, AggError, Reads};

/// One aggregate's raw input for a batch, as the scan's columns hold it: row `i`'s value is at
/// `i`, at the column's physical width, or for a dictionary column at entry `ids[i]`, and NULL
/// when `present[i]` is zero.
#[derive(Clone, Copy, Debug)]
pub enum Input<'a> {
    /// COUNT(*): every row counts.
    Rows,
    /// A column only COUNT reads, and only whether each value is NULL: a text one, say.
    Present(&'a [u8]),
    Int {
        values: IntRows<'a>,
        present: &'a [u8],
    },
    Float {
        values: FloatRows<'a>,
        present: &'a [u8],
    },
    IntDict {
        ids: &'a [u32],
        entries: IntEntries<'a>,
        present: &'a [u8],
    },
    FloatDict {
        ids: &'a [u32],
        entries: FloatEntries<'a>,
        present: &'a [u8],
    },
    Text {
        values: TextRows<'a>,
        present: &'a [u8],
    },
    TextDict {
        ids: &'a [u32],
        entries: TextEntries<'a>,
        present: &'a [u8],
    },
}

impl<'a> Input<'a> {
    /// Which rows have a value: `None` for COUNT(*)'s, which counts every row.
    pub(crate) fn present(self) -> Option<&'a [u8]> {
        use Input::*;
        match self {
            Rows => None,
            Present(present)
            | Int { present, .. }
            | Float { present, .. }
            | IntDict { present, .. }
            | FloatDict { present, .. }
            | Text { present, .. }
            | TextDict { present, .. } => Some(present),
        }
    }
}

/// A batch's integers, a row each, at their physical width: INT64, INT32, and booleans a byte
/// each (0 or 1). Read as `i64`; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntRows<'a> {
    I64(&'a [i64]),
    I32(&'a [i32]),
    Bools(&'a [u8]),
}

/// A batch's floats, a row each, at their physical width: DOUBLE and FLOAT. Read as `f64`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FloatRows<'a> {
    F64(&'a [f64]),
    F32(&'a [f32]),
}

/// `$body` with `$v` bound to the slice an [`IntRows`] or [`FloatRows`] holds, whatever its
/// width: one match outside a loop, so the loop is compiled for each width rather than
/// matching each row. The body reads a row as `i64::from(v[i])` or `f64::from(v[i])`, which is
/// no conversion at all for the 64-bit widths. For [`IntEntries`], `$v` is a function reading
/// entry `id` as an `i64`, at the dictionary's width.
macro_rules! by_width {
    (IntRows, $rows:expr, |$v:ident| $body:expr) => {
        match $rows {
            #[expect(
                clippy::useless_conversion,
                reason = "the body converts every width alike"
            )]
            IntRows::I64($v) => $body,
            IntRows::I32($v) => $body,
            IntRows::Bools($v) => $body,
        }
    };
    (FloatRows, $rows:expr, |$v:ident| $body:expr) => {
        match $rows {
            #[expect(
                clippy::useless_conversion,
                reason = "the body converts every width alike"
            )]
            $crate::agg::FloatRows::F64($v) => $body,
            $crate::agg::FloatRows::F32($v) => $body,
        }
    };
    (IntEntries, $entries:expr, |$v:ident| $body:expr) => {
        match $entries {
            IntEntries::Bools(e) => {
                let $v = |id: usize| i64::from(e[id]);
                $body
            }
            IntEntries::Int32(e) => {
                let (e, _) = e.as_chunks::<4>();
                let $v = |id: usize| i64::from(i32::from_le_bytes(e[id]));
                $body
            }
            IntEntries::Int64(e) => {
                let (e, _) = e.as_chunks::<8>();
                let $v = |id: usize| i64::from_le_bytes(e[id]);
                $body
            }
        }
    };
}

pub(crate) use by_width;

impl IntRows<'_> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> i64 {
        by_width!(IntRows, self, |v| i64::from(v[i]))
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => eq(a, b),
            (Self::I32(a), Self::I32(b)) => eq(a, b),
            (Self::Bools(a), Self::Bools(b)) => eq(a, b),
            _ => false,
        }
    }
}

impl FloatRows<'_> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> f64 {
        by_width!(FloatRows, self, |v| f64::from(v[i]))
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (Self::F64(a), Self::F64(b)) => eq(a, b),
            (Self::F32(a), Self::F32(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A dictionary's integers as their Parquet page holds them, little-endian: booleans a byte
/// each, INT32 four bytes, INT64 eight. Read in place; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntEntries<'a> {
    Bools(&'a [u8]),
    Int32(&'a [u8]),
    Int64(&'a [u8]),
}

impl IntEntries<'_> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(&self, id: usize) -> i64 {
        by_width!(IntEntries, *self, |entry| entry(id))
    }

    /// Whether both lend the same bytes, so one fold serves both.
    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (IntEntries::Bools(a), IntEntries::Bools(b))
            | (IntEntries::Int32(a), IntEntries::Int32(b))
            | (IntEntries::Int64(a), IntEntries::Int64(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A dictionary's floats as their Parquet page holds them, little-endian: FLOAT four bytes,
/// DOUBLE eight. Read in place; nothing widens them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloatEntries<'a> {
    Float(&'a [u8]),
    Double(&'a [u8]),
}

impl FloatEntries<'_> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(&self, id: usize) -> f64 {
        match *self {
            FloatEntries::Float(e) => f64::from(f32::from_le_bytes(fixed(e, id))),
            FloatEntries::Double(e) => f64::from_le_bytes(fixed(e, id)),
        }
    }

    fn same(self, other: Self) -> bool {
        use core::ptr::eq;
        match (self, other) {
            (FloatEntries::Float(a), FloatEntries::Float(b))
            | (FloatEntries::Double(a), FloatEntries::Double(b)) => eq(a, b),
            _ => false,
        }
    }
}

/// A batch's text values, a row each: row `i`'s bytes start at `starts[i]` in `bytes` and are
/// `lengths[i]` long, or without lengths, end where row `i + 1`'s start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextRows<'a> {
    pub starts: &'a [u32],
    pub lengths: Option<&'a [u32]>,
    pub bytes: &'a [u8],
}

impl<'a> TextRows<'a> {
    /// Row `i`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, i: usize) -> &'a [u8] {
        let start = self.starts[i] as usize;
        let end = match self.lengths {
            Some(lengths) => start + lengths[i] as usize,
            None => self.starts[i + 1] as usize,
        };
        &self.bytes[start..end]
    }
}

/// A dictionary's text entries: entry `id` ends at `ends[id]` in `bytes`, where the entry
/// before it ends, or at 0, it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextEntries<'a> {
    pub ends: &'a [u32],
    pub bytes: &'a [u8],
}

impl<'a> TextEntries<'a> {
    /// Entry `id`. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, id: usize) -> &'a [u8] {
        let start = match id {
            0 => 0,
            _ => self.ends[id - 1] as usize,
        };
        &self.bytes[start..self.ends[id] as usize]
    }
}

/// The `N` bytes of fixed-width entry `id`.
#[inline]
pub(super) fn fixed<const N: usize>(entries: &[u8], id: usize) -> [u8; N] {
    entries[id * N..id * N + N].try_into().expect("N bytes")
}

/// `Mismatch` unless there is an input for each aggregate and each reads its input
/// ([`Agg::reads`]). A COUNT takes any but text, whose presence it is given alone
/// ([`Input::Present`]).
pub fn check_inputs(aggs: &[Agg], inputs: &[(Input, i8)]) -> Result<(), AggError> {
    use Input::*;
    let reads = |agg: Agg, input: Input| match agg.reads() {
        Reads::Presence => !matches!(input, Text { .. } | TextDict { .. }),
        Reads::Ints => matches!(input, Int { .. } | IntDict { .. }),
        Reads::Floats => matches!(input, Float { .. } | FloatDict { .. }),
        Reads::Numbers => matches!(
            input,
            Int { .. } | IntDict { .. } | Float { .. } | FloatDict { .. }
        ),
        Reads::Text => matches!(input, Text { .. } | TextDict { .. }),
        Reads::Pairs => !matches!(input, Rows | Present(_) | TextDict { .. }),
    };
    let reads_all = aggs
        .iter()
        .zip(inputs)
        .all(|(&agg, &(input, _))| reads(agg, input));
    match aggs.len() == inputs.len() && reads_all {
        true => Ok(()),
        false => Err(AggError::Mismatch),
    }
}

/// Whether two inputs are the same slices, so the aggregates reading them share a fold.
pub(crate) fn same(a: Input, b: Input) -> bool {
    use core::ptr::eq;
    use Input::*;
    match (a, b) {
        (Rows, Rows) => true,
        (Present(p), Present(q)) => eq(p, q),
        (
            Int { values, present },
            Int {
                values: v,
                present: p,
            },
        ) => values.same(v) && eq(present, p),
        (
            Float { values, present },
            Float {
                values: v,
                present: p,
            },
        ) => values.same(v) && eq(present, p),
        (
            IntDict {
                ids,
                entries,
                present,
            },
            IntDict {
                ids: i,
                entries: e,
                present: p,
            },
        ) => eq(ids, i) && entries.same(e) && eq(present, p),
        (
            FloatDict {
                ids,
                entries,
                present,
            },
            FloatDict {
                ids: i,
                entries: e,
                present: p,
            },
        ) => eq(ids, i) && entries.same(e) && eq(present, p),
        _ => false,
    }
}

/// Row `i`'s value of `input` as a sketch hashes it, `None` when NULL: an integer as it is, a
/// float by its order key. `Mismatch` for an input with no values.
///
/// A NULL's value is not read: a dictionary's id for it need not be an entry's, and a chunk
/// NULL in every row has an empty dictionary.
pub(crate) fn sketched(input: Input, i: usize) -> Result<Option<i64>, AggError> {
    use Input::*;
    Ok(match input {
        Int { values, present } => (present[i] != 0).then(|| values.get(i)),
        IntDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| entries.get(ids[i] as usize)),
        Float { values, present } => (present[i] != 0).then(|| float_key(values.get(i)) as i64),
        FloatDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| float_key(entries.get(ids[i] as usize)) as i64),
        Rows | Present(_) | Text { .. } | TextDict { .. } => return Err(AggError::Mismatch),
    })
}

/// Row `i`'s text value of `input`, `None` when NULL, not read, as in [`sketched`]. `Mismatch`
/// for an input that is not text.
pub(crate) fn text_at<'a>(input: Input<'a>, i: usize) -> Result<Option<&'a [u8]>, AggError> {
    Ok(match input {
        Input::Text { values, present } => (present[i] != 0).then(|| values.get(i)),
        Input::TextDict {
            ids,
            entries,
            present,
        } => (present[i] != 0).then(|| entries.get(ids[i] as usize)),
        _ => return Err(AggError::Mismatch),
    })
}
