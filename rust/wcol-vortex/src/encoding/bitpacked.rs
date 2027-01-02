//! `fastlanes.bitpacked`: blocks of 1,024 numbers, each packed in the same number of bits, with
//! those that did not fit patched over.

use std::ops::Range;

use fastlanes::BitPacking;
use wcol_data::error::WcolResult;

use super::number::{append, out_from, patch, set_validity};
use super::{usize_of, Cache, Decoder, Out, Shape, Value};
use crate::damaged;
use crate::proto::Message;
use crate::segment::Node;
use crate::types::PType;

pub(super) const BLOCK: usize = 1024;
/// A block's bytes are this many times its width in bits.
const BYTES_PER_BIT: usize = BLOCK / 8;

/// A block of the unsigned type as wide as the array's.
trait Packed: BitPacking + Default + Into<u64> {
    /// The numbers at `places` of the block of `width` bits a number that `bytes` are.
    fn of_block(width: usize, bytes: &[u8], places: Range<usize>, each: impl FnMut(&[Self]));
}

/// As few numbers as are sooner looked up one by one than unpacked with their block.
const FEW: usize = 8;

/// Each width is its own function of the codec's, over an array of its own length, so that none is
/// `unsafe`.
macro_rules! packed {
    ($type:ty, $bits:literal, $($w:literal)*) => {
        impl Packed for $type {
            fn of_block(
                width: usize,
                bytes: &[u8],
                places: Range<usize>,
                mut each: impl FnMut(&[Self]),
            ) {
                match width {
                    $($w => {
                        let mut words = [0; BLOCK * $w / $bits];
                        for (word, bytes) in words.iter_mut().zip(bytes.chunks_exact($bits / 8)) {
                            *word = Self::from_le_bytes(bytes.try_into().unwrap_or_default());
                        }
                        if places.len() <= FEW {
                            for place in places {
                                each(&[Self::unpack_single::<$w, { BLOCK * $w / $bits }>(
                                    &words, place,
                                )]);
                            }
                            return;
                        }
                        let mut block = [0; BLOCK];
                        Self::unpack::<$w, { BLOCK * $w / $bits }>(&words, &mut block);
                        each(&block[places]);
                    })*
                    _ => places.for_each(|_| each(&[0])),
                }
            }
        }
    };
}
packed!(u8, 8, 1 2 3 4 5 6 7 8);
packed!(u16, 16, 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16);
packed!(u32, 32, 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29
    30 31 32);
packed!(u64, 64, 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29
    30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60
    61 62 63 64);

/// Appends the values at places `held` of `buffer`, which holds blocks of `width` bits a value.
fn unpack<P: Packed, T: Value>(
    buffer: &[u8],
    width: usize,
    held: Range<usize>,
    ptype: PType,
    out: &mut Vec<T>,
) {
    for at in held.start / BLOCK..held.end.div_ceil(BLOCK) {
        let bytes = &buffer[at * BYTES_PER_BIT * width..][..BYTES_PER_BIT * width];
        let first = at * BLOCK;
        let of = held.start.max(first) - first..held.end.min(first + BLOCK) - first;
        P::of_block(width, bytes, of, |values| {
            append(ptype, values.iter().map(|&value| value.into()), out);
        });
    }
}

pub(super) fn numbers<'a, T: Value>(
    decoder: Decoder<'a>,
    node: Node<'a>,
    ptype: PType,
    shape: Shape,
    range: Range<usize>,
    out: &mut Out<T>,
    cache: &mut Cache<Out<T>>,
) -> WcolResult<()> {
    let metadata = Message(node.metadata);
    let width = usize_of(metadata.uint(1)?)?;
    let offset = usize_of(metadata.uint(2)?)?;
    let patches = metadata.message(3)?;
    let buffer = decoder.buffer(node, 0)?;
    let bytes = ptype.width();
    if width > 8 * bytes || offset >= BLOCK || matches!(ptype, PType::F32 | PType::F64) {
        return Err(damaged("bit-packing of an impossible width, place or type"));
    }
    let blocks = shape
        .len
        .checked_add(offset)
        .map(|places| places.div_ceil(BLOCK));
    if blocks.and_then(|blocks| blocks.checked_mul(BYTES_PER_BIT * width)) != Some(buffer.len()) {
        return Err(damaged("a buffer of another length than its array"));
    }

    let start = out.values.len();
    let held = offset + range.start..offset + range.end;
    if width == 0 {
        out.values.resize(start + range.len(), T::default());
    } else {
        match bytes {
            1 => unpack::<u8, T>(buffer, width, held, ptype, &mut out.values),
            2 => unpack::<u16, T>(buffer, width, held, ptype, &mut out.values),
            4 => unpack::<u32, T>(buffer, width, held, ptype, &mut out.values),
            _ => unpack::<u64, T>(buffer, width, held, ptype, &mut out.values),
        }
    }
    out.present.resize(start + range.len(), 1);

    // The children are the patches' indices and values, their chunk offsets if the writer kept
    // them (a search of the indices does without), and the validity.
    let mut validity_at = 0;
    if let Some(metadata) = patches {
        validity_at = if metadata.field(4)?.is_some() || metadata.field(5)?.is_some() {
            3
        } else {
            2
        };
        let patches = decoder.patches(node, 0, metadata, shape, range.clone())?;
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
    let present = &mut out.present[start..];
    set_validity(decoder, node, validity_at, shape, range, present)
}
