//! Numbers and booleans, decoded straight into the type their column is lent as.

use std::ops::Range;

use wcol_data::error::WcolResult;
use wcol_data::holds_null;

use super::{bitpacked, float, logical, usize_of, Cache, Decoder, Shape};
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

    /// Appends `source`'s rows that `codes` name, NULL where they are.
    pub fn gather(&mut self, source: &Self, codes: &Out<u32>) -> WcolResult<()> {
        let len = source.values.len().min(source.present.len());
        codes.within(len)?;
        if len == 0 {
            self.fill(None, codes.values.len());
            return Ok(());
        }
        // A NULL's code may be past the dictionary too.
        let of = |code: u32| (code as usize).min(len - 1);
        let (values, present) = (&source.values[..len], &source.present[..len]);
        (self.values).extend(codes.values.iter().map(|&code| values[of(code)]));
        match holds_null(present) {
            false => self.present.extend_from_slice(&codes.present),
            true => {
                let rows = codes.values.iter().zip(&codes.present);
                (self.present).extend(rows.map(|(&code, &valid)| valid & present[of(code)]));
            }
        }
        Ok(())
    }
}

impl Out<u32> {
    /// Refuses a code that is no place in a dictionary of `len` entries, unless it is NULL.
    pub fn within(&self, len: usize) -> WcolResult<()> {
        // Each presence as a mask of all bits, as a loop without a branch takes many rows at once.
        let codes = self.values.iter().zip(&self.present);
        let most = codes.fold(0, |most, (&code, &valid)| {
            most.max(code & u32::from(valid != 0).wrapping_neg())
        });
        // What is NULL counts as the first entry.
        if most as usize >= len && holds_value(&self.present) {
            return Err(damaged("a code past its dictionary"));
        }
        Ok(())
    }
}

fn holds_value(present: &[u8]) -> bool {
    present.iter().any(|&present| present != 0)
}

/// Appends numbers of `ptype` of which each of `bits` has the low bytes, and zeros above them.
pub(super) fn append<T: Value>(ptype: PType, bits: impl Iterator<Item = u64>, out: &mut Vec<T>) {
    // Only a wider type has bits to tell a negative number by.
    if !ptype.is_unsigned() && ptype.width() < size_of::<T>() {
        out.extend(bits.map(|bits| T::from_bits(ptype.extend(bits))));
    } else {
        out.extend(bits.map(T::from_bits));
    }
}

/// The bits of little-endian numbers of `N` bytes each.
fn words<const N: usize>(bytes: &[u8]) -> impl Iterator<Item = u64> + '_ {
    bytes.chunks_exact(N).map(|held| {
        let mut bits = [0; 8];
        bits[..N].copy_from_slice(held);
        u64::from_le_bytes(bits)
    })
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
            primitive(decoder, node, ptype, shape, range, out)?;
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
            let held = fill(decoder.scalar(decoder.buffer(node, 0)?)?, ptype, shape)?;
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
            let values = &mut out.values[start..];
            if ptype.width() == size_of::<T>() {
                for held in values {
                    *held = T::from_bits(held.to_bits().wrapping_add(reference));
                }
            } else {
                for held in values {
                    *held = value(held.to_bits().wrapping_add(reference));
                }
            }
        }
        Encoding::BitPacked => bitpacked::numbers(decoder, node, ptype, shape, range, out, cache)?,
        Encoding::Alp => float::alp(decoder, node, ptype, shape, range, out, cache)?,
        Encoding::AlpRd => float::alprd(decoder, node, ptype, shape, range, out, cache)?,
        Encoding::Extension => {
            let child = decoder.child(node, 0)?;
            numbers(decoder, child, ptype, shape, range, out, cache)?;
        }
        Encoding::DateTimeParts => {
            logical::time_parts(decoder, node, ptype, shape, range, out, cache)?
        }
        Encoding::Decimal => logical::decimal(decoder, node, ptype, shape, range, out)?,
        Encoding::DecimalParts => {
            logical::decimal_parts(decoder, node, ptype, shape, range, out, cache)?
        }
        Encoding::RunEnd => {
            let (runs, lengths) = decoder.runs(node, range)?;
            let count = usize_of(Message(node.metadata).uint(2)?)?;
            let mut values = Out::default();
            let of = Shape {
                len: count,
                ..shape
            };
            let child = decoder.child(node, 1)?;
            numbers(decoder, child, ptype, of, runs, &mut values, cache)?;
            out.values.reserve(rows);
            out.present.reserve(rows);
            for (run, rows) in lengths.into_iter().enumerate() {
                let rows = out.values.len() + rows;
                out.values.resize(rows, values.values[run]);
                out.present.resize(rows, values.present[run]);
            }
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
            check_codes(codes_ptype)?;
            let nullable_codes = metadata.field(3)?.map_or(Ok(shape.nullable), |_| {
                metadata.uint(3).map(|flag| flag != 0)
            })?;
            let codes_shape = Shape {
                len: shape.len,
                nullable: nullable_codes,
            };
            let mut codes = Out::<u32>::default();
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
            out.gather(&cache[&node.key()], &codes)?;
        }
        Encoding::Sparse => {
            let metadata = Message(node.metadata)
                .message(1)?
                .ok_or_else(|| damaged("a sparse array without patches"))?;
            let fill = fill(decoder.scalar(decoder.buffer(node, 0)?)?, ptype, shape)?;
            let patches = decoder.patches(node, 0, metadata, shape, range)?;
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

/// Refuses the codes of a dictionary that are no unsigned numbers of 32 bits at most.
pub(crate) fn check_codes(ptype: PType) -> WcolResult<()> {
    match ptype {
        PType::U8 | PType::U16 | PType::U32 => Ok(()),
        _ => Err(refused("a dictionary of signed or 64-bit codes")),
    }
}

/// Appends the rows `range` of `node`, a buffer of numbers of `ptype` with a validity.
pub(super) fn primitive<T: Value>(
    decoder: Decoder<'_>,
    node: Node<'_>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
) -> WcolResult<()> {
    let buffer = decoder.buffer(node, 0)?;
    let width = ptype.width();
    if shape.len.checked_mul(width) != Some(buffer.len()) {
        return Err(damaged("a buffer of another length than its array"));
    }
    let bytes = &buffer[range.start * width..range.end * width];
    match width {
        1 => append(ptype, words::<1>(bytes), &mut out.values),
        2 => append(ptype, words::<2>(bytes), &mut out.values),
        4 => append(ptype, words::<4>(bytes), &mut out.values),
        _ => append(ptype, words::<8>(bytes), &mut out.values),
    }
    let start = out.present.len();
    out.present.resize(start + range.len(), 1);
    set_validity(decoder, node, 0, shape, range, &mut out.present[start..])
}

/// The value of a constant, or of the rows of a sparse array that are not patched.
fn fill<T: Value>(scalar: Scalar<'_>, ptype: PType, shape: Shape) -> WcolResult<Option<T>> {
    match scalar {
        Scalar::Bits(bits) => Ok(Some(T::from_bits(ptype.extend(bits)))),
        Scalar::Null if shape.nullable => Ok(None),
        // Only decimals are written as bytes among numbers.
        Scalar::Bytes(bytes) if !ptype.is_unsigned() && !ptype.is_float() => {
            let bits = logical::decimal_bits(bytes, ptype);
            let bits = bits.ok_or_else(|| damaged("a decimal past its digits"))?;
            Ok(Some(T::from_bits(bits)))
        }
        _ => Err(damaged("a constant of another type than its array")),
    }
}

/// The rows of `out` from `start` on.
pub(super) fn out_from<T>(out: &mut Out<T>, start: usize) -> (&mut [T], &mut [u8]) {
    (&mut out.values[start..], &mut out.present[start..])
}

/// Writes the patches of `node` over a range's rows.
pub(super) fn patch<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    patches: &super::Patches,
    into: &mut (&mut [T], &mut [u8]),
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let values = patch_values(decoder, node, ptype, shape, patches, cache)?;
    for (i, &row) in patches.rows.iter().enumerate() {
        into.0[row] = values.values[i];
        into.1[row] = values.present[i];
    }
    Ok(())
}

/// The values of `patches`, which are `node`'s.
pub(super) fn patch_values<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    patches: &super::Patches,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<Out<T>> {
    let mut values = Out::default();
    let of = Shape {
        len: patches.len,
        ..shape
    };
    let child = decoder.child(node, patches.values)?;
    numbers(
        decoder,
        child,
        ptype,
        of,
        patches.which.clone(),
        &mut values,
        cache,
    )?;
    Ok(values)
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
