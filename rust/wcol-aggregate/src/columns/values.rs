//! A column's storage: an integer column's values at its one width ([`Values`]), or a float or
//! held state's words ([`Store`]).

use super::layout::Op;
use crate::agg::{self, MAX_COUNT};
use crate::{vec_with, ConfigError};

/// An integer type a column holds, read and written as `i128`.
pub(super) trait Value: Copy + Ord {
    const ZERO: Self;
    const LEAST: Self;
    const GREATEST: Self;
    fn get(self) -> i128;
    fn fit(v: i128) -> Option<Self>;
    /// This value little-endian, over `out`, which is its width.
    fn put_le(self, out: &mut [u8]);
    /// What a column of this type adds from a partial `row` whose state starts at word `w`: an
    /// unsigned column is a count ([`Values::new`]), and takes the count; a signed one a SUM,
    /// and takes the sum ([`value_at`]).
    fn addend(row: &[u64], w: usize) -> i128;

    /// What a state of `op` that has seen no values holds.
    fn identity(op: Op) -> Self {
        match op {
            Op::Min => Self::GREATEST,
            Op::Max => Self::LEAST,
            Op::Count | Op::Sum | Op::Words(_) => Self::ZERO,
        }
    }
}

macro_rules! values {
    ($addend:ident: $($t:ty),*) => {$(
        impl Value for $t {
            const ZERO: Self = 0;
            const LEAST: Self = <$t>::MIN;
            const GREATEST: Self = <$t>::MAX;
            #[inline]
            fn get(self) -> i128 {
                i128::from(self)
            }
            #[inline]
            fn fit(v: i128) -> Option<Self> {
                <$t>::try_from(v).ok()
            }
            #[inline]
            fn put_le(self, out: &mut [u8]) {
                out.copy_from_slice(&self.to_le_bytes());
            }
            #[inline]
            fn addend(row: &[u64], w: usize) -> i128 {
                $addend(row, w)
            }
        }
    )*};
}

values!(count_at: u8, u16, u32);
values!(value_at: i8, i16, i32, i64, i128);

/// Only counts are `u64`, and none passes [`MAX_COUNT`]: partials carry counts as `i64`.
impl Value for u64 {
    const ZERO: Self = 0;
    const LEAST: Self = 0;
    const GREATEST: Self = MAX_COUNT;
    #[inline]
    fn get(self) -> i128 {
        i128::from(self)
    }
    #[inline]
    fn fit(v: i128) -> Option<Self> {
        (0..=i128::from(MAX_COUNT)).contains(&v).then_some(v as u64)
    }
    #[inline]
    fn put_le(self, out: &mut [u8]) {
        out.copy_from_slice(&self.to_le_bytes());
    }
    #[inline]
    fn addend(row: &[u64], w: usize) -> i128 {
        count_at(row, w)
    }
}

/// A partial row's count at word `w`.
#[inline]
fn count_at(row: &[u64], w: usize) -> i128 {
    i128::from(row[w])
}

/// A partial row's integer value, in the state whose count is at word `w`: 0 when the state is
/// empty, whose words may be stale.
#[inline]
pub(super) fn value_at(row: &[u64], w: usize) -> i128 {
    let s = &row[w..w + 3];
    match s[0] {
        0 => 0,
        _ => agg::int_at(s),
    }
}

/// One integer column's values, every group's at one width: unsigned for counts, signed for
/// SUM, MIN and MAX values.
#[derive(Debug)]
pub(super) enum Values {
    U8(Vec<u8>),
    U16(Vec<u16>),
    U32(Vec<u32>),
    U64(Vec<u64>),
    I8(Vec<i8>),
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    I128(Vec<i128>),
}

/// `$body` with `$v` bound to the vector a [`Values`] holds: one match outside a loop, so the
/// loop is compiled for each width.
macro_rules! each {
    ($values:expr, $v:ident => $body:expr) => {
        match $values {
            Values::U8($v) => $body,
            Values::U16($v) => $body,
            Values::U32($v) => $body,
            Values::U64($v) => $body,
            Values::I8($v) => $body,
            Values::I16($v) => $body,
            Values::I32($v) => $body,
            Values::I64($v) => $body,
            Values::I128($v) => $body,
        }
    };
}
pub(super) use each;

impl Values {
    /// An `op` column `width` bytes a group, with room for `groups`: a width it takes
    /// ([`Op::widths`]).
    pub(super) fn new(op: Op, width: usize, groups: usize) -> Result<Self, ConfigError> {
        Ok(match (op, width) {
            (Op::Count, 1) => Values::U8(vec_with(groups)?),
            (Op::Count, 2) => Values::U16(vec_with(groups)?),
            (Op::Count, 4) => Values::U32(vec_with(groups)?),
            (Op::Count, 8) => Values::U64(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 1) => Values::I8(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 2) => Values::I16(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 4) => Values::I32(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 8) => Values::I64(vec_with(groups)?),
            (Op::Sum | Op::Min | Op::Max, 16) => Values::I128(vec_with(groups)?),
            _ => unreachable!("an {op:?} column of {width} bytes a group"),
        })
    }

    /// This column's width, empty and with room for nothing.
    pub(super) fn emptied(&self) -> Self {
        match self {
            Values::U8(_) => Values::U8(Vec::new()),
            Values::U16(_) => Values::U16(Vec::new()),
            Values::U32(_) => Values::U32(Vec::new()),
            Values::U64(_) => Values::U64(Vec::new()),
            Values::I8(_) => Values::I8(Vec::new()),
            Values::I16(_) => Values::I16(Vec::new()),
            Values::I32(_) => Values::I32(Vec::new()),
            Values::I64(_) => Values::I64(Vec::new()),
            Values::I128(_) => Values::I128(Vec::new()),
        }
    }

    pub(super) fn width(&self) -> usize {
        each!(self, v => value_bytes(v))
    }

    pub(super) fn get(&self, i: usize) -> i128 {
        each!(self, v => v[i].get())
    }

    /// These values `width` bytes wide, with room for `groups`: an empty MIN or MAX state, one
    /// `empty` says, at the new width's identity.
    pub(super) fn widened(
        &self,
        op: Op,
        width: usize,
        groups: usize,
        empty: impl Fn(usize) -> bool,
    ) -> Result<Self, ConfigError> {
        let mut wider = Values::new(op, width, groups)?;
        let n = each!(self, v => v.len());
        each!(&mut wider, w => {
            for i in 0..n {
                w.push(match op {
                    Op::Min | Op::Max if empty(i) => Value::identity(op),
                    _ => Value::fit(self.get(i)).expect("a wider column holds every value"),
                });
            }
        });
        Ok(wider)
    }
}

/// Bytes a group of a column of `T` takes.
fn value_bytes<T>(_: &[T]) -> usize {
    size_of::<T>()
}

/// A column's storage.
#[derive(Debug)]
pub(super) enum Store {
    Values(Values),
    /// States end to end, of as many words a group as the column's kind takes ([`Op::words`]).
    Words(Vec<u64>),
}

impl Store {
    /// Bytes a group.
    pub(super) fn width(&self, op: Op) -> usize {
        match self {
            Store::Values(v) => v.width(),
            Store::Words(_) => 8 * op.words(),
        }
    }

    pub(super) fn allocated(&self) -> usize {
        match self {
            Store::Values(v) => each!(v, v => v.capacity()) * v.width(),
            Store::Words(w) => w.capacity() * 8,
        }
    }

    pub(super) fn int(&self, id: usize) -> i128 {
        match self {
            Store::Values(v) => v.get(id),
            Store::Words(w) => i128::from(w[2 * id]),
        }
    }
}
