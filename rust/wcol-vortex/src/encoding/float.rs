//! `vortex.alp` and `vortex.alprd`: floats of few decimals held as integers, and others held as
//! their leading bits, which are of few kinds, and the rest. Those that neither fits are patched
//! over. Each gives back the bits it was made of.

use std::ops::Range;

use wcol_data::error::WcolResult;

use super::number::{numbers, patch_values};
use super::{usize_of, Cache, Decoder, Out, Shape, Value};
use crate::damaged;
use crate::proto::Message;
use crate::segment::Node;
use crate::types::PType;

/// A value's bits are those of an integer, times the one and then the other power of ten, each
/// rounded. They are not one power: what it rounds to differs, and with it the value's last bit.
const TENS: [f64; 19] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];
const TENTHS: [f64; 19] = [
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17, 1e-18,
];
/// The same of 32 bits, rounded once from the decimal.
const TENS_32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];
const TENTHS_32: [f32; 11] = [
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10,
];

/// Appends the rows `range` of `node`, a `vortex.alp` array.
pub(super) fn alp<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let integers = match ptype {
        PType::F32 => PType::I32,
        PType::F64 => PType::I64,
        _ => return Err(damaged("integers held as floats")),
    };
    let metadata = Message(node.metadata);
    let (down, up) = (usize_of(metadata.uint(1)?)?, usize_of(metadata.uint(2)?)?);
    let past = || damaged("an exponent past its type's");

    let start = out.values.len();
    let child = decoder.child(node, 0)?;
    numbers(decoder, child, integers, shape, range.clone(), out, cache)?;
    let values = &mut out.values[start..];
    if integers == PType::I32 {
        let up = TENS_32.get(up).ok_or_else(past)?;
        let down = TENTHS_32.get(down).ok_or_else(past)?;
        for held in values.iter_mut() {
            let value = held.to_bits() as i32 as f32 * up * down;
            *held = T::from_bits(u64::from(value.to_bits()));
        }
    } else {
        let up = TENS.get(up).ok_or_else(past)?;
        let down = TENTHS.get(down).ok_or_else(past)?;
        for held in values.iter_mut() {
            let value = held.to_bits() as i64 as f64 * up * down;
            *held = T::from_bits(value.to_bits());
        }
    }

    if let Some(metadata) = metadata.message(3)? {
        let patches = decoder.patches(node, 1, metadata, shape, range)?;
        let patched = patch_values(decoder, node, ptype, shape, &patches, cache)?;
        // Whether a row is NULL is the integers' to say.
        for (&row, &value) in patches.rows.iter().zip(&patched.values) {
            values[row] = value;
        }
    }
    Ok(())
}

/// The most kinds of leading bits there are.
const MAX_PARTS: usize = 8;

/// Appends the rows `range` of `node`, a `vortex.alprd` array.
pub(super) fn alprd<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let rights = match ptype {
        PType::F32 => PType::U32,
        PType::F64 => PType::U64,
        _ => return Err(damaged("integers held as floats")),
    };
    let metadata = Message(node.metadata);
    let bits = 8 * ptype.width() as u64;
    let right_bits = metadata.uint(1)?;
    let left_bits = bits.saturating_sub(right_bits);
    let lefts = PType::from_code(metadata.uint(4)?)?;
    if !(1..=16).contains(&left_bits) || lefts != PType::U16 {
        return Err(damaged("parts of an impossible width"));
    }
    let fits = |part: u64| match part >> left_bits {
        0 => Ok(part as u16),
        _ => Err(damaged("a part wider than its bits")),
    };
    let (parts, len) = parts(metadata, fits)?;
    let parts = &parts[..len];

    let mut left = Out::<u16>::default();
    let child = decoder.child(node, 0)?;
    let codes = &mut Cache::new();
    numbers(
        decoder,
        child,
        lefts,
        shape,
        range.clone(),
        &mut left,
        codes,
    )?;
    for (held, &present) in left.values.iter_mut().zip(&left.present) {
        *held = match parts.get(usize::from(*held)) {
            Some(&part) => part,
            // A NULL's code may be any.
            None if present == 0 => 0,
            None => return Err(damaged("a code past its dictionary")),
        };
    }
    if let Some(metadata) = metadata.message(5)? {
        let patches = decoder.patches(node, 2, metadata, shape, range.clone())?;
        let none_null = Shape {
            nullable: false,
            ..shape
        };
        let values = &mut Cache::new();
        let patched = patch_values::<u16>(decoder, node, lefts, none_null, &patches, values)?;
        for (&row, &part) in patches.rows.iter().zip(&patched.values) {
            left.values[row] = fits(u64::from(part))?;
        }
    }

    let start = out.values.len();
    let child = decoder.child(node, 1)?;
    numbers(decoder, child, rights, shape, range, out, cache)?;
    for (held, &part) in out.values[start..].iter_mut().zip(&left.values) {
        *held = T::from_bits(u64::from(part) << right_bits | held.to_bits());
    }
    out.present[start..].copy_from_slice(&left.present);
    Ok(())
}

/// The leading bits that an `alprd` array's codes name, and how many there are.
fn parts(
    metadata: Message<'_>,
    fits: impl Fn(u64) -> WcolResult<u16>,
) -> WcolResult<([u16; MAX_PARTS], usize)> {
    let wrong = || damaged("parts of a dictionary of the wrong size");
    let len = usize_of(metadata.uint(2)?)?;
    let (mut parts, mut held) = ([0; MAX_PARTS], 0);
    metadata.each(3, |entries| {
        entries.varints(|part| {
            *parts.get_mut(held).ok_or_else(wrong)? = fits(part)?;
            held += 1;
            Ok(())
        })
    })?;
    match len <= held {
        true => Ok((parts, len)),
        false => Err(wrong()),
    }
}
