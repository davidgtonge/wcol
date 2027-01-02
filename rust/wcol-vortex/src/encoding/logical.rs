//! Arrays of types that are numbers with a meaning: timestamps held in parts, and decimals. Each is
//! read as the integers its column is lent as.

use std::ops::Range;

use wcol_data::error::{WcolError, WcolResult};

use super::number::{numbers, primitive};
use super::{usize_of, Cache, Decoder, Out, Shape, Value};
use crate::proto::Message;
use crate::segment::Node;
use crate::types::PType;
use crate::{damaged, refused};

/// Appends the rows `range` of `node`, a `vortex.datetimeparts` array: days, seconds of the day and
/// units of the second.
pub(super) fn time_parts<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let (Some(second), PType::I64) = (decoder.second, ptype) else {
        return Err(damaged("a time in parts in a column of another type"));
    };
    // The parts are plain numbers.
    let decoder = Decoder {
        second: None,
        ..decoder
    };
    let metadata = Message(node.metadata);
    let mut part = |at, nullable, out: &mut Out<T>| {
        let ptype = PType::from_code(metadata.uint(at as u64 + 1)?)?;
        if matches!(ptype, PType::U64) || ptype.is_float() {
            return Err(refused("a time in parts of this type"));
        }
        let shape = Shape { nullable, ..shape };
        let child = decoder.child(node, at)?;
        numbers(decoder, child, ptype, shape, range.clone(), out, cache)
    };
    let start = out.values.len();
    let (mut seconds, mut rest) = (Out::default(), Out::default());
    part(0, shape.nullable, out)?;
    part(1, false, &mut seconds)?;
    part(2, false, &mut rest)?;

    let parts = seconds.values.iter().zip(&rest.values);
    let days = out.values[start..].iter_mut().zip(&out.present[start..]);
    for ((held, &present), (seconds, rest)) in days.zip(parts) {
        let [days, seconds, rest] = [*held, *seconds, *rest].map(|part| part.to_bits() as i64);
        let time = days
            .checked_mul(86_400)
            .and_then(|days| days.checked_add(seconds)?.checked_mul(second))
            .and_then(|seconds| seconds.checked_add(rest));
        *held = match time {
            Some(time) => T::from_bits(time as u64),
            // A NULL's parts may be any.
            None if present == 0 => T::default(),
            None => return Err(damaged("a time past its type's")),
        };
    }
    Ok(())
}

/// Appends the rows `range` of `node`, a `vortex.decimal` array: a buffer of integers, and a
/// validity.
pub(super) fn decimal<T: Value>(
    decoder: Decoder<'_>,
    node: Node<'_>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
) -> WcolResult<()> {
    let held = match Message(node.metadata).uint(1)? {
        0 => PType::I8,
        1 => PType::I16,
        2 => PType::I32,
        3 => PType::I64,
        // 128 and 256 bits.
        4 | 5 => return Err(wide()),
        _ => return Err(damaged("decimals of an unknown width")),
    };
    primitive(decoder, node, fits(held, ptype)?, shape, range, out)
}

/// Appends the rows `range` of `node`, a `vortex.decimal_byte_parts` array: an array of integers.
pub(super) fn decimal_parts<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let metadata = Message(node.metadata);
    let held = PType::from_code(metadata.uint(1)?)?;
    if held.is_unsigned() || held.is_float() {
        return Err(damaged("decimals of other than signed integers"));
    }
    if usize_of(metadata.uint(2)?)? > 0 {
        return Err(refused("decimals in several parts"));
    }
    let child = decoder.child(node, 0)?;
    let held = fits(held, ptype)?;
    numbers(decoder, child, held, shape, range, out, cache)
}

/// `held`, if a column of `ptype` holds its values: the writer's are as wide as their digits need.
fn fits(held: PType, ptype: PType) -> WcolResult<PType> {
    match held.width() <= ptype.width() {
        true => Ok(held),
        false => Err(wide()),
    }
}

fn wide() -> WcolError {
    refused("a column of decimals wider than their digits")
}

/// The bits of a decimal written as `bytes`, little-endian, if a number of `ptype` holds it.
pub(super) fn decimal_bits(bytes: &[u8], ptype: PType) -> Option<u64> {
    if !matches!(bytes.len(), 1 | 2 | 4 | 8 | 16 | 32) {
        return None;
    }
    let sign = if bytes.last()? & 0x80 == 0 { 0 } else { 0xff };
    let (low, high) = bytes.split_at(bytes.len().min(8));
    let mut held = [sign; 8];
    held[..low.len()].copy_from_slice(low);
    let bits = u64::from_le_bytes(held);
    let whole = high.iter().all(|&byte| byte == sign) && ptype.extend(bits) == bits;
    // And the sign is the low bits' too.
    (whole && (bits >> 63 == u64::from(sign & 1))).then_some(bits)
}
