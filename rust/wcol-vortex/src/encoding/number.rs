//! Numbers and booleans, decoded straight into the type their column is lent as.

use std::ops::Range;

use wcol_data::error::WcolResult;

use super::{bitpacked, usize_of, Cache, Decoder, Shape};
use crate::proto::{Message, Scalar};
use crate::segment::{Encoding, Node};
use crate::types::PType;
use crate::{damaged, refused};

pub(crate) trait Value: Copy + Default {
    fn from_bits(bits: u64) -> Self;
    /// Sign-extended if signed, so that [`PType::extend`] finds the low bytes as they were.
    fn to_bits(self) -> u64;
}

macro_rules! integer {
    ($($type:ty)*) => {$(
        impl Value for $type {
            fn from_bits(bits: u64) -> Self {
                bits as $type
            }
            fn to_bits(self) -> u64 {
                self as u64
            }
        }
    )*};
}
integer!(u8 u16 u32 i32 i64 u64);

impl Value for f32 {
    fn from_bits(bits: u64) -> Self {
        f32::from_bits(bits as u32)
    }
    fn to_bits(self) -> u64 {
        u64::from(f32::to_bits(self))
    }
}

impl Value for f64 {
    fn from_bits(bits: u64) -> Self {
        f64::from_bits(bits)
    }
    fn to_bits(self) -> u64 {
        f64::to_bits(self)
    }
}

/// Decoded rows: a value and a presence (1, or 0 for NULL) for each.
#[derive(Default)]
pub(crate) struct Out<T> {
    pub values: Vec<T>,
    pub present: Vec<u8>,
}

impl<T: Value> Out<T> {
    pub fn clear(&mut self) {
        self.values.clear();
        self.present.clear();
    }

    pub fn fill(&mut self, value: Option<T>, rows: usize) {
        let len = self.values.len() + rows;
        self.values.resize(len, value.unwrap_or_default());
        self.present.resize(len, u8::from(value.is_some()));
    }

    /// Appends `source`'s rows that `rows` names, NULL where `valid` says so.
    pub fn gather(&mut self, source: &Self, rows: &[u64], valid: Option<&[u8]>) -> WcolResult<()> {
        self.values.reserve(rows.len());
        self.present.reserve(rows.len());
        for (i, &row) in rows.iter().enumerate() {
            if valid.is_some_and(|valid| valid[i] == 0) {
                self.fill(None, 1);
                continue;
            }
            let row = usize_of(row)?;
            let (Some(&value), Some(&present)) = (source.values.get(row), source.present.get(row))
            else {
                return Err(damaged("a code past its dictionary"));
            };
            self.values.push(value);
            self.present.push(present);
        }
        Ok(())
    }
}

/// Appends rows `range` of the array `node`, of `ptype` (a boolean is `U8`), to `out`.
pub(crate) fn numbers<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    if range.start > range.end || range.end > shape.len {
        return Err(damaged("rows past an array's end"));
    }
    let start = out.values.len();
    let rows = range.len();
    let value = |bits| T::from_bits(ptype.extend(bits));
    match node.encoding {
        Encoding::Primitive => {
            let buffer = decoder.buffer(node, 0)?;
            let width = ptype.width();
            if shape.len.checked_mul(width) != Some(buffer.len()) {
                return Err(damaged("a buffer of another length than its array"));
            }
            let mut bytes = [0; 8];
            out.values.extend(
                buffer[range.start * width..range.end * width]
                    .chunks_exact(width)
                    .map(|held| {
                        bytes[..width].copy_from_slice(held);
                        value(u64::from_le_bytes(bytes))
                    }),
            );
            out.present.resize(start + rows, 1);
            set_validity(decoder, node, 0, shape, range, &mut out.present[start..])?;
        }
        Encoding::Bool => {
            let buffer = decoder.buffer(node, 0)?;
            let offset = usize_of(Message(node.metadata).uint(1)?)?;
            let bits = offset
                .checked_add(shape.len)
                .filter(|bits| bits.div_ceil(8) <= buffer.len());
            if ptype != PType::U8 || bits.is_none() {
                return Err(damaged("a boolean array of the wrong size or place"));
            }
            out.values.extend(range.clone().map(|row| {
                let bit = offset + row;
                T::from_bits(u64::from((buffer[bit / 8] >> (bit % 8)) & 1))
            }));
            out.present.resize(start + rows, 1);
            set_validity(decoder, node, 0, shape, range, &mut out.present[start..])?;
        }
        Encoding::Constant => {
            let held = match decoder.scalar(decoder.buffer(node, 0)?)? {
                Scalar::Bits(bits) => Some(value(bits)),
                Scalar::Null if shape.nullable => None,
                _ => return Err(damaged("a constant of another type than its array")),
            };
            out.fill(held, rows);
        }
        Encoding::Sequence => {
            let metadata = Message(node.metadata);
            let bits = |number| -> WcolResult<u64> {
                let held = metadata
                    .message(number)?
                    .ok_or_else(|| damaged("a sequence without base and step"))?;
                match decoder.scalar(held.0)? {
                    Scalar::Bits(bits) => Ok(bits),
                    _ => Err(damaged("a sequence of other than numbers")),
                }
            };
            let (base, step) = (bits(1)?, bits(2)?);
            out.values
                .extend(range.map(|row| value(base.wrapping_add(step.wrapping_mul(row as u64)))));
            out.present.resize(start + rows, 1);
        }
        Encoding::ZigZag => {
            let unsigned = match ptype {
                PType::I8 => PType::U8,
                PType::I16 => PType::U16,
                PType::I32 => PType::U32,
                PType::I64 => PType::U64,
                _ => return Err(damaged("zigzag of other than signed integers")),
            };
            let child = decoder.child(node, 0)?;
            numbers(decoder, child, unsigned, shape, range, out, cache)?;
            for held in &mut out.values[start..] {
                let bits = unsigned.extend(held.to_bits());
                *held = value((bits >> 1) ^ (bits & 1).wrapping_neg());
            }
        }
        Encoding::FrameOfReference => {
            let Scalar::Bits(reference) = decoder.scalar(node.metadata)? else {
                return Err(damaged("a frame of reference that is no number"));
            };
            let child = decoder.child(node, 0)?;
            numbers(decoder, child, ptype, shape, range, out, cache)?;
            for held in &mut out.values[start..] {
                *held = value(held.to_bits().wrapping_add(reference));
            }
        }
        Encoding::BitPacked => bitpacked::numbers(decoder, node, ptype, shape, range, out, cache)?,
        Encoding::RunEnd => {
            let (runs, rows) = decoder.runs(node, range)?;
            let count = usize_of(Message(node.metadata).uint(2)?)?;
            let mut values = Out::default();
            let of = Shape {
                len: count,
                ..shape
            };
            let child = decoder.child(node, 1)?;
            numbers(decoder, child, ptype, of, runs, &mut values, cache)?;
            out.gather(&values, &rows, None)?;
        }
        Encoding::Dict => {
            // Each step of a search decodes one number, and of a dictionary would decode every
            // entry. A writer searches run ends and patch indices, which ascend and repeat
            // nothing.
            if decoder.searching() {
                return Err(refused("a dictionary within a search"));
            }
            let metadata = Message(node.metadata);
            let len = usize_of(metadata.uint(1)?)?;
            let codes_ptype = PType::from_code(metadata.uint(2)?)?;
            if !codes_ptype.is_unsigned() {
                return Err(refused("a dictionary of signed codes"));
            }
            let nullable_codes = metadata.field(3)?.map_or(Ok(shape.nullable), |_| {
                metadata.uint(3).map(|flag| flag != 0)
            })?;
            let codes_shape = Shape {
                len: shape.len,
                nullable: nullable_codes,
            };
            let mut codes = Out::<u64>::default();
            let child = decoder.child(node, 0)?;
            numbers(
                decoder,
                child,
                codes_ptype,
                codes_shape,
                range,
                &mut codes,
                &mut Cache::new(),
            )?;
            if !cache.contains_key(&node.key()) {
                let bytes = len.saturating_mul(size_of::<T>() + 1);
                decoder.room.take(bytes, "a dictionary")?;
                let mut values = Out::default();
                let of = Shape { len, ..shape };
                let child = decoder.child(node, 1)?;
                numbers(decoder, child, ptype, of, 0..len, &mut values, cache)?;
                cache.insert(node.key(), values);
            }
            out.gather(&cache[&node.key()], &codes.values, Some(&codes.present))?;
        }
        Encoding::Sparse => {
            let metadata = Message(node.metadata)
                .message(1)?
                .ok_or_else(|| damaged("a sparse array without patches"))?;
            let fill = match decoder.scalar(decoder.buffer(node, 0)?)? {
                Scalar::Bits(bits) => Some(value(bits)),
                Scalar::Null if shape.nullable => None,
                _ => return Err(damaged("a fill of another type than its array")),
            };
            let patches = decoder.patches(node, metadata, range)?;
            out.fill(fill, rows);
            patch(
                decoder,
                node,
                ptype,
                shape,
                &patches,
                &mut out_from(out, start),
                cache,
            )?;
        }
        Encoding::VarBin | Encoding::VarBinView | Encoding::Fsst | Encoding::OnPair => {
            return Err(damaged("numbers held as text"));
        }
        Encoding::Struct => return Err(damaged("numbers held as a struct")),
    }
    Ok(())
}

/// The rows of `out` from `start` on.
pub(super) fn out_from<T>(out: &mut Out<T>, start: usize) -> (&mut [T], &mut [u8]) {
    (&mut out.values[start..], &mut out.present[start..])
}

/// Writes the patches of `node`, whose values are its second child, over a range's rows.
pub(super) fn patch<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    patches: &super::Patches,
    into: &mut (&mut [T], &mut [u8]),
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let mut values = Out::default();
    let of = Shape {
        len: patches.len,
        ..shape
    };
    let child = decoder.child(node, 1)?;
    numbers(
        decoder,
        child,
        ptype,
        of,
        patches.which.clone(),
        &mut values,
        cache,
    )?;
    for (i, &row) in patches.rows.iter().enumerate() {
        into.0[row] = values.values[i];
        into.1[row] = values.present[i];
    }
    Ok(())
}

/// Marks NULL the rows of `range` that `node`'s validity child, if at `i`, says are.
pub(super) fn set_validity<'a>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    i: usize,
    shape: Shape,
    range: Range<usize>,
    present: &mut [u8],
) -> WcolResult<()> {
    if let Some(valid) = decoder.validity(node, i, shape, range)? {
        present.copy_from_slice(&valid);
    }
    Ok(())
}
