use super::*;
use crate::testing::{pack, uleb, Rng};

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// `values` as DELTA_BINARY_PACKED with `block` values a block in `miniblocks` miniblocks:
/// the last needed miniblock padded, later ones left out but their widths written.
fn encode(values: &[i64], block: usize, miniblocks: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for v in [block as u64, miniblocks as u64, values.len() as u64] {
        uleb(v, &mut out);
    }
    uleb(zigzag(values.first().copied().unwrap_or(0)), &mut out);
    let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
    let per = block / miniblocks;
    for chunk in deltas.chunks(block) {
        let min = *chunk.iter().min().unwrap();
        uleb(zigzag(min), &mut out);
        let minis: Vec<&[i64]> = chunk.chunks(per).collect();
        let widths: Vec<usize> = (0..miniblocks)
            .map(|m| {
                minis.get(m).map_or(0, |d| {
                    d.iter()
                        .map(|&x| 64 - (x.wrapping_sub(min) as u64).leading_zeros() as usize)
                        .max()
                        .unwrap()
                })
            })
            .collect();
        out.extend(widths.iter().map(|&w| w as u8));
        for (m, mini) in minis.iter().enumerate() {
            // The last miniblock is padded to its full size.
            let deltas = mini.iter().map(|&d| d.wrapping_sub(min) as u64);
            out.extend(pack(
                deltas.chain(std::iter::repeat(0)).take(per),
                widths[m],
            ));
        }
    }
    out
}

/// Decode `n` values `slice` at a time.
fn decode_in(input: &[u8], n: usize, slice: usize) -> Result<Vec<i64>, Malformed> {
    let mut d = DeltaInts::new(input, 0, input.len())?;
    let mut out = vec![0i64; n];
    for chunk in out.chunks_mut(slice) {
        d.decode(input, chunk, |v| v)?;
    }
    Ok(out)
}

fn walk(rng: &mut Rng, n: usize, step: i64) -> Vec<i64> {
    let mut v = rng.below(1000) as i64;
    (0..n)
        .map(|_| {
            v = v.wrapping_add(rng.below(2 * step as u64 + 1) as i64 - step);
            v
        })
        .collect()
}

#[test]
fn integers_round_trip_in_any_block_shape_and_slice() {
    let mut rng = Rng(0x5eed);
    let extremes = [i64::MAX, i64::MIN, 0, -1, i64::MAX, 1, i64::MIN];
    let cases: Vec<Vec<i64>> = vec![
        vec![],
        vec![42],
        walk(&mut rng, 1000, 5),
        walk(&mut rng, 777, 1 << 40),
        (0..300).map(|i| i * 3).collect(),
        extremes.iter().cycle().take(200).copied().collect(),
    ];
    for values in &cases {
        for (block, miniblocks) in [(128, 4), (128, 1), (256, 8), (1024, 8)] {
            let input = encode(values, block, miniblocks);
            for slice in [1, 7, 8, 33, 1000] {
                let got = decode_in(&input, values.len(), slice.max(1));
                assert_eq!(
                    got.as_ref(),
                    Ok(values),
                    "block {block}/{miniblocks}, slice {slice}"
                );
            }
            let d = DeltaInts::new(&input, 0, input.len()).unwrap();
            assert_eq!(
                d.encoded_end(&input),
                Ok(input.len()),
                "the end of {} values",
                values.len()
            );
        }
    }
}

#[test]
fn int32_values_wrap_as_32_bits() {
    // Deltas computed with 32-bit wrapping, as an INT32 writer does.
    let values: Vec<i32> = vec![i32::MAX, i32::MIN, 0, i32::MAX, -5];
    let wide: Vec<i64> = values.iter().map(|&v| i64::from(v)).collect();
    let input = encode(&wide, 128, 4);
    let mut d = DeltaInts::new(&input, 0, input.len()).unwrap();
    let mut out = vec![0i32; 5];
    d.decode(&input, &mut out, |v| v as i32).unwrap();
    assert_eq!(out, values);
}

#[test]
fn decoding_stops_at_the_value_count() {
    let values: Vec<i64> = (0..50).collect();
    let input = encode(&values, 128, 4);
    let mut d = DeltaInts::new(&input, 0, input.len()).unwrap();
    assert_eq!(
        d.decode(&input, &mut [0i64; 51], |v| v),
        Err(Malformed::Truncated)
    );
    let mut out = vec![0i64; 50];
    d.decode(&input, &mut out, |v| v).unwrap();
    assert_eq!((out, d.left()), (values, 0));
}

#[test]
fn invalid_headers_and_widths_are_rejected() {
    let header = |b: u64, m: u64| {
        let mut out = Vec::new();
        for v in [b, m, 10, 0] {
            uleb(v, &mut out);
        }
        out
    };
    for (b, m) in [(0, 1), (100, 1), (128, 0), (128, 3), (128, 8), (1 << 17, 4)] {
        let input = header(b, m);
        assert_eq!(
            DeltaInts::new(&input, 0, input.len()),
            Err(Malformed::DeltaHeader),
            "{b}/{m}"
        );
    }
    // A miniblock width of 65.
    let mut input = header(128, 4);
    input.extend([0, 65, 0, 0, 0]);
    input.extend([0; 64]);
    assert_eq!(decode_in(&input, 10, 10), Err(Malformed::BitWidth(65)));
}

#[test]
fn every_truncation_fails_or_decodes_exactly() {
    // Only bytes the values need are read: a truncation in the last miniblock's padding
    // still decodes every value exactly; any other fails.
    let mut rng = Rng(9);
    let values = walk(&mut rng, 300, 1000);
    let input = encode(&values, 128, 4);
    let mut failed = 0;
    for end in 0..input.len() {
        let mut out = vec![0i64; values.len()];
        let r = DeltaInts::new(&input, 0, end).and_then(|mut d| d.decode(&input, &mut out, |v| v));
        match r {
            Err(_) => failed += 1,
            Ok(()) => assert_eq!(out, values, "{end} bytes"),
        }
    }
    assert!(
        failed + 64 > input.len(),
        "only {failed} of {} truncations failed",
        input.len()
    );
}

fn strings(rng: &mut Rng, n: usize) -> Vec<Vec<u8>> {
    // Shared prefixes, as sorted URLs have, and some empty values.
    let mut prev = Vec::new();
    (0..n)
        .map(|_| {
            let keep = rng.below(prev.len() as u64 + 1) as usize;
            let mut v = prev[..keep].to_vec();
            v.extend((0..rng.below(12)).map(|_| b'a' + rng.below(26) as u8));
            prev = v.clone();
            v
        })
        .collect()
}

fn length_bytes(values: &[Vec<u8>]) -> Vec<u8> {
    let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
    let mut out = encode(&lengths, 128, 4);
    out.extend(values.concat());
    out
}

fn prefixed_bytes(values: &[Vec<u8>]) -> Vec<u8> {
    let mut prefixes = Vec::new();
    let mut suffixes = Vec::new();
    let mut prev: &[u8] = &[];
    for v in values {
        let p = prev.iter().zip(v).take_while(|(a, b)| a == b).count();
        prefixes.push(p as i64);
        suffixes.push(v[p..].to_vec());
        prev = v;
    }
    let mut out = encode(&prefixes, 128, 4);
    out.extend(length_bytes(&suffixes));
    out
}

/// Decode every value through a `room`-byte output buffer, emptied between calls.
fn drain(
    values: usize,
    room: usize,
    mut next: impl FnMut(&mut [u32], &mut [u8], &mut usize) -> Result<usize, Malformed>,
) -> Result<Vec<Vec<u8>>, Malformed> {
    let mut got = Vec::new();
    let mut ends = vec![0u32; values];
    while got.len() < values {
        let (mut bytes, mut used) = (vec![0u8; room], 0);
        let left = values - got.len();
        let n = next(&mut ends[..left], &mut bytes, &mut used)?;
        assert!(n > 0, "no progress with {room} bytes of room");
        let mut start = 0;
        for &e in &ends[..n] {
            got.push(bytes[start..e as usize].to_vec());
            start = e as usize;
        }
    }
    Ok(got)
}

#[test]
fn length_prefixed_byte_arrays_round_trip_through_small_buffers() {
    let mut rng = Rng(3);
    let values = strings(&mut rng, 500);
    let input = length_bytes(&values);
    let longest = values.iter().map(Vec::len).max().unwrap();
    for room in [longest, longest + 50, 10_000] {
        let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
        let got = drain(values.len(), room, |e, b, u| d.decode(&input, e, b, u));
        assert_eq!(got.as_ref(), Ok(&values), "room {room}");
    }
}

#[test]
fn prefix_shared_byte_arrays_round_trip_through_small_buffers() {
    let mut rng = Rng(4);
    let values = strings(&mut rng, 500);
    let input = prefixed_bytes(&values);
    let longest = values.iter().map(Vec::len).max().unwrap();
    for room in [longest, longest + 50, 10_000] {
        let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
        let mut previous = vec![0u8; longest];
        let got = drain(values.len(), room, |e, b, u| {
            d.decode(&input, e, b, u, &mut previous)
        });
        assert_eq!(got.as_ref(), Ok(&values), "room {room}");
    }
    let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
    let mut short = vec![0u8; longest - 1];
    let r = drain(values.len(), 10_000, |e, b, u| {
        d.decode(&input, e, b, u, &mut short)
    });
    assert_eq!(r, Err(Malformed::ValueTooLong));
}

#[test]
fn malformed_byte_arrays_are_rejected() {
    // A prefix longer than the value before it: "ab", then 3 bytes of it.
    let mut input = encode(&[0, 3], 128, 4);
    input.extend(length_bytes(&[b"ab".to_vec(), b"c".to_vec()]));
    let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
    let mut previous = [0u8; 8];
    let r = d.decode(&input, &mut [0; 2], &mut [0; 16], &mut 0, &mut previous);
    assert_eq!(r, Err(Malformed::Prefix));
    // A negative length.
    let mut input = encode(&[-1], 128, 4);
    input.extend(b"x");
    let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
    assert_eq!(
        d.decode(&input, &mut [0; 1], &mut [0; 8], &mut 0),
        Err(Malformed::Length)
    );
    // Values past the end.
    let input = length_bytes(&[b"abcdef".to_vec()]);
    let mut d = DeltaLengthBytes::new(&input, 0, input.len() - 1).unwrap();
    assert_eq!(
        d.decode(&input, &mut [0; 1], &mut [0; 8], &mut 0),
        Err(Malformed::Truncated)
    );
}

#[test]
fn a_huge_length_is_truncated_on_every_target() {
    // Checked against the page before the output: on 32-bit, adding it to the bytes used
    // would overflow.
    let huge = i64::from(u32::MAX - 15);
    let input = encode(&[huge], 128, 4);
    let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
    let r = d.decode(&input, &mut [0; 1], &mut [0; 32], &mut 16);
    assert_eq!(r, Err(Malformed::Truncated));
    let input = [encode(&[0], 128, 4), encode(&[huge], 128, 4)].concat();
    let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
    let r = d.decode(&input, &mut [0; 1], &mut [0; 32], &mut 16, &mut [0; 32]);
    assert_eq!(r, Err(Malformed::Truncated));
}

#[test]
fn a_header_means_the_same_on_every_target() {
    // A block of 2^32 + 128 values, which a 32-bit `as usize` would read as 128.
    let mut input = Vec::new();
    for field in [(1 << 32) + 128, 4, 1, 0] {
        uleb(field, &mut input);
    }
    let header = DeltaInts::new(&input, 0, input.len());
    assert_eq!(header, Err(Malformed::DeltaHeader));
}
