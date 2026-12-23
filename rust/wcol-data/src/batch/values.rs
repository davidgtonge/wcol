//! A column's numbers at their physical width: lent ([`IntValues`], [`FloatValues`]) and
//! owned ([`IntVec`], [`FloatVec`]). Scans, kernels and owned batches keep them so; only row
//! frames widen them, as they are encoded (`projection`).

use std::ops::Range;

/// A column's integers at their physical width, each read as an `i64`: INT64, INT32, and
/// booleans a byte each (0 or 1).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum IntValues<'a> {
    I64(&'a [i64]),
    I32(&'a [i32]),
    Bools(&'a [u8]),
}

impl<'a> IntValues<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::I64(v) => v.len(),
            Self::I32(v) => v.len(),
            Self::Bools(v) => v.len(),
        }
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Row `row`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, row: usize) -> i64 {
        match self {
            Self::I64(v) => v[row],
            Self::I32(v) => i64::from(v[row]),
            Self::Bools(v) => i64::from(v[row]),
        }
    }

    /// Each row's value, widened as it is read.
    pub fn iter(self) -> impl Iterator<Item = i64> + 'a {
        (0..self.len()).map(move |row| self.get(row))
    }

    /// Rows `rows`, at the same width.
    pub fn slice(self, rows: Range<usize>) -> Self {
        match self {
            Self::I64(v) => Self::I64(&v[rows]),
            Self::I32(v) => Self::I32(&v[rows]),
            Self::Bools(v) => Self::Bools(&v[rows]),
        }
    }
}

/// A column's floats at their physical width, each read as an `f64`: DOUBLE and FLOAT.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FloatValues<'a> {
    F64(&'a [f64]),
    F32(&'a [f32]),
}

impl<'a> FloatValues<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::F64(v) => v.len(),
            Self::F32(v) => v.len(),
        }
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Row `row`'s value. Panics past the last, as a slice index does.
    #[inline]
    pub fn get(self, row: usize) -> f64 {
        match self {
            Self::F64(v) => v[row],
            Self::F32(v) => f64::from(v[row]),
        }
    }

    /// Each row's value, widened as it is read.
    pub fn iter(self) -> impl Iterator<Item = f64> + 'a {
        (0..self.len()).map(move |row| self.get(row))
    }

    /// Rows `rows`, at the same width.
    pub fn slice(self, rows: Range<usize>) -> Self {
        match self {
            Self::F64(v) => Self::F64(&v[rows]),
            Self::F32(v) => Self::F32(&v[rows]),
        }
    }
}

/// Integers owned at the width [`IntValues`] lends them.
#[derive(Clone, Debug, PartialEq)]
pub enum IntVec {
    I64(Vec<i64>),
    I32(Vec<i32>),
    Bools(Vec<u8>),
}

impl IntVec {
    /// A copy of `values`, at their width.
    pub fn copy(values: IntValues<'_>) -> Self {
        match values {
            IntValues::I64(v) => Self::I64(v.to_vec()),
            IntValues::I32(v) => Self::I32(v.to_vec()),
            IntValues::Bools(v) => Self::Bools(v.to_vec()),
        }
    }

    /// None yet, at `values`' width.
    pub fn empty_like(values: IntValues<'_>) -> Self {
        match values {
            IntValues::I64(_) => Self::I64(Vec::new()),
            IntValues::I32(_) => Self::I32(Vec::new()),
            IntValues::Bools(_) => Self::Bools(Vec::new()),
        }
    }

    /// Append `values`' rows `rows`: at 64 bits, these and those it holds, where the widths
    /// differ. A column's do from batch to batch: an INT32 dictionary's entries keep their width
    /// in a row frame, and plain values do not.
    pub fn gather(&mut self, values: IntValues<'_>, rows: &[usize]) {
        match (&mut *self, values) {
            (Self::I64(v), IntValues::I64(from)) => gather(v, from, rows),
            (Self::I32(v), IntValues::I32(from)) => gather(v, from, rows),
            (Self::Bools(v), IntValues::Bools(from)) => gather(v, from, rows),
            (Self::I64(v), from) => v.extend(rows.iter().map(|&row| from.get(row))),
            (_, from) => {
                self.widen();
                self.gather(from, rows);
            }
        }
    }

    /// Append `values`, all of them, as [`Self::gather`] does.
    pub fn append(&mut self, values: IntValues<'_>) {
        match (&mut *self, values) {
            (Self::I64(v), IntValues::I64(from)) => v.extend_from_slice(from),
            (Self::I32(v), IntValues::I32(from)) => v.extend_from_slice(from),
            (Self::Bools(v), IntValues::Bools(from)) => v.extend_from_slice(from),
            (Self::I64(v), from) => v.extend(from.iter()),
            (_, from) => {
                self.widen();
                self.append(from);
            }
        }
    }

    /// Hold its values at 64 bits.
    pub fn widen(&mut self) {
        *self = Self::I64(self.widened());
    }

    /// Give back the room its values do not fill.
    pub fn shrink(&mut self) {
        match self {
            Self::I64(v) => v.shrink_to_fit(),
            Self::I32(v) => v.shrink_to_fit(),
            Self::Bools(v) => v.shrink_to_fit(),
        }
    }

    /// Its values at 64 bits, with room for as many rows as it has room for.
    fn widened(&self) -> Vec<i64> {
        let mut wide = Vec::with_capacity(match self {
            Self::I64(v) => v.capacity(),
            Self::I32(v) => v.capacity(),
            Self::Bools(v) => v.capacity(),
        });
        wide.extend(self.view().iter());
        wide
    }

    /// None yet, at this width, with room for `rows`.
    pub fn with_capacity(&self, rows: usize) -> Self {
        match self {
            Self::I64(_) => Self::I64(Vec::with_capacity(rows)),
            Self::I32(_) => Self::I32(Vec::with_capacity(rows)),
            Self::Bools(_) => Self::Bools(Vec::with_capacity(rows)),
        }
    }

    /// Emptied, its room kept.
    pub fn clear(&mut self) {
        match self {
            Self::I64(v) => v.clear(),
            Self::I32(v) => v.clear(),
            Self::Bools(v) => v.clear(),
        }
    }

    /// Bytes its room takes on the heap.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::I64(v) => v.capacity() * size_of::<i64>(),
            Self::I32(v) => v.capacity() * size_of::<i32>(),
            Self::Bools(v) => v.capacity(),
        }
    }

    /// Emptied, its room kept, if it is of `values`' width; untouched if not.
    pub fn clear_for(&mut self, values: IntValues<'_>) -> bool {
        match (self, values) {
            (Self::I64(v), IntValues::I64(_)) => v.clear(),
            (Self::I32(v), IntValues::I32(_)) => v.clear(),
            (Self::Bools(v), IntValues::Bools(_)) => v.clear(),
            _ => return false,
        }
        true
    }

    /// Move rows `rows` to row `to`, as [`slice::copy_within`].
    pub fn copy_within(&mut self, rows: Range<usize>, to: usize) {
        match self {
            Self::I64(v) => v.copy_within(rows, to),
            Self::I32(v) => v.copy_within(rows, to),
            Self::Bools(v) => v.copy_within(rows, to),
        }
    }

    pub fn view(&self) -> IntValues<'_> {
        match self {
            Self::I64(v) => IntValues::I64(v),
            Self::I32(v) => IntValues::I32(v),
            Self::Bools(v) => IntValues::Bools(v),
        }
    }
}

/// Floats owned at the width [`FloatValues`] lends them.
#[derive(Clone, Debug, PartialEq)]
pub enum FloatVec {
    F64(Vec<f64>),
    F32(Vec<f32>),
}

impl FloatVec {
    pub fn copy(values: FloatValues<'_>) -> Self {
        match values {
            FloatValues::F64(v) => Self::F64(v.to_vec()),
            FloatValues::F32(v) => Self::F32(v.to_vec()),
        }
    }

    pub fn empty_like(values: FloatValues<'_>) -> Self {
        match values {
            FloatValues::F64(_) => Self::F64(Vec::new()),
            FloatValues::F32(_) => Self::F32(Vec::new()),
        }
    }

    /// Append `values`' rows `rows`, as [`IntVec::gather`] does.
    pub fn gather(&mut self, values: FloatValues<'_>, rows: &[usize]) {
        match (&mut *self, values) {
            (Self::F64(v), FloatValues::F64(from)) => gather(v, from, rows),
            (Self::F32(v), FloatValues::F32(from)) => gather(v, from, rows),
            (Self::F64(v), from) => v.extend(rows.iter().map(|&row| from.get(row))),
            (_, from) => {
                self.widen();
                self.gather(from, rows);
            }
        }
    }

    /// Append `values`, all of them, as [`Self::gather`] does.
    pub fn append(&mut self, values: FloatValues<'_>) {
        match (&mut *self, values) {
            (Self::F64(v), FloatValues::F64(from)) => v.extend_from_slice(from),
            (Self::F32(v), FloatValues::F32(from)) => v.extend_from_slice(from),
            (Self::F64(v), from) => v.extend(from.iter()),
            (_, from) => {
                self.widen();
                self.append(from);
            }
        }
    }

    /// Hold its values at 64 bits.
    pub fn widen(&mut self) {
        *self = Self::F64(self.widened());
    }

    /// Give back the room its values do not fill.
    pub fn shrink(&mut self) {
        match self {
            Self::F64(v) => v.shrink_to_fit(),
            Self::F32(v) => v.shrink_to_fit(),
        }
    }

    /// Its values at 64 bits, with room for as many rows as it has room for.
    fn widened(&self) -> Vec<f64> {
        let mut wide = Vec::with_capacity(match self {
            Self::F64(v) => v.capacity(),
            Self::F32(v) => v.capacity(),
        });
        wide.extend(self.view().iter());
        wide
    }

    pub fn with_capacity(&self, rows: usize) -> Self {
        match self {
            Self::F64(_) => Self::F64(Vec::with_capacity(rows)),
            Self::F32(_) => Self::F32(Vec::with_capacity(rows)),
        }
    }

    pub fn clear(&mut self) {
        match self {
            Self::F64(v) => v.clear(),
            Self::F32(v) => v.clear(),
        }
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::F64(v) => v.capacity() * size_of::<f64>(),
            Self::F32(v) => v.capacity() * size_of::<f32>(),
        }
    }

    /// Emptied, its room kept, if it is of `values`' width; untouched if not.
    pub fn clear_for(&mut self, values: FloatValues<'_>) -> bool {
        match (self, values) {
            (Self::F64(v), FloatValues::F64(_)) => v.clear(),
            (Self::F32(v), FloatValues::F32(_)) => v.clear(),
            _ => return false,
        }
        true
    }

    pub fn copy_within(&mut self, rows: Range<usize>, to: usize) {
        match self {
            Self::F64(v) => v.copy_within(rows, to),
            Self::F32(v) => v.copy_within(rows, to),
        }
    }

    pub fn view(&self) -> FloatValues<'_> {
        match self {
            Self::F64(v) => FloatValues::F64(v),
            Self::F32(v) => FloatValues::F32(v),
        }
    }
}

/// Append `from`'s rows `rows` to `to`. An iterator of known length reserves its room once.
pub(crate) fn gather<T: Copy>(to: &mut Vec<T>, from: &[T], rows: &[usize]) {
    to.extend(rows.iter().map(|&row| from[row]));
}
