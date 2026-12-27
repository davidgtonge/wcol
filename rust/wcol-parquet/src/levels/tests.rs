use super::*;
use crate::testing::{pack, uleb, Rng};

/// Encode `values` as a random mix of repeated runs (of equal neighbours) and bit-packed
/// runs; only the last group is padded.
fn encode(values: &[u32], width: usize, rng: &mut Rng) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < values.len() {
        let same = values[i..].iter().take_while(|&&v| v == values[i]).count();
        let left = values.len() - i;
        if rng.below(3) == 0 || left < 8 && rng.below(2) == 0 {
            let n = same.min(1 + rng.below(40) as usize);
            uleb((n as u64) << 1, &mut out);
            out.extend_from_slice(&values[i].to_le_bytes()[..width.div_ceil(8)]);
            i += n;
        } else {
            // Whole groups mid-stream; the last group may be padded.
            let groups = if left < 8 {
                1
            } else {
                1 + rng.below((left / 8) as u64) as usize
            };
            uleb((groups as u64) << 1 | 1, &mut out);
            let group = (0..groups * 8).map(|k| values.get(i + k).map_or(0, |&v| v.into()));
            out.extend(pack(group, width));
            i += (groups * 8).min(left);
        }
    }
    out
}

/// Values of `width` bits, with runs of repeats.
fn values(width: usize, n: usize, rng: &mut Rng) -> Vec<u32> {
    let max = if width == 32 {
        u64::from(u32::MAX) + 1
    } else {
        1u64 << width
    };
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        let v = rng.below(max) as u32;
        let repeat = if rng.below(4) == 0 {
            1 + rng.below(30) as usize
        } else {
            1
        };
        out.extend(std::iter::repeat_n(v, repeat.min(n - out.len())));
    }
    out
}

/// Decode `n` values `slice` at a time, as a caller resuming between steps would.
fn decode_in(input: &[u8], width: u8, n: usize, slice: usize) -> Result<Vec<u32>, Malformed> {
    let mut h = Hybrid::new(0, input.len(), width)?;
    let mut out = vec![0; n];
    let mut done = 0;
    while done < n {
        let end = (done + slice).min(n);
        let got = h.decode(input, &mut out[done..end])?;
        done += got;
        if got < end - (done - got) {
            break;
        }
    }
    out.truncate(done);
    Ok(out)
}

#[test]
fn the_specifications_example_decodes() {
    // Values 0 to 7 bit-packed at width 3: one group, header 0b11.
    let input = [3, 0x88, 0xc6, 0xfa];
    assert_eq!(decode_in(&input, 3, 8, 8), Ok((0..8).collect()));
}

#[test]
fn every_width_round_trips_in_any_slice_size() {
    let mut rng = Rng(0x5eed);
    for width in 0..=32u8 {
        let want = values(usize::from(width), 1000, &mut rng);
        let input = encode(&want, usize::from(width), &mut rng);
        for slice in [1, 3, 7, 8, 9, 29, 64, 1000] {
            assert_eq!(
                decode_in(&input, width, 1000, slice),
                Ok(want.clone()),
                "width {width}, slice {slice}"
            );
        }
    }
}

#[test]
fn a_decoder_stops_at_its_end_and_resumes_where_it_left_off() {
    let mut rng = Rng(7);
    let want = values(5, 300, &mut rng);
    let mut input = vec![0xee; 3];
    input.extend(encode(&want, 5, &mut rng));
    let end = input.len();
    input.extend([0xff; 5]);
    // The runs start at byte 3 and end where the input says, not where the slice ends.
    let mut h = Hybrid::new(3, end, 5).unwrap();
    let mut out = vec![0; 400];
    let (a, b) = out.split_at_mut(123);
    assert_eq!(h.decode(&input, a), Ok(123));
    let got = h.decode(&input, b).unwrap();
    assert!(got >= 300 - 123, "{got}");
    assert_eq!(out[..300], want[..]);
    assert_eq!(h.decode(&input, &mut [0; 4]), Ok(0), "nothing past the end");
}

#[test]
fn every_truncation_fails_or_runs_short() {
    let mut rng = Rng(11);
    for width in [1u8, 3, 8, 13, 32] {
        let want = values(usize::from(width), 200, &mut rng);
        let input = encode(&want, usize::from(width), &mut rng);
        for len in 0..input.len() {
            if let Ok(got) = decode_in(&input[..len], width, 200, 17) {
                assert!(
                    got.len() < 200 || len == input.len(),
                    "width {width}, {len} bytes"
                );
                assert_eq!(got[..], want[..got.len()]);
            }
        }
    }
}

#[test]
fn invalid_widths_and_values_are_rejected() {
    assert_eq!(Hybrid::new(0, 0, 33), Err(Malformed::BitWidth(33)));
    // A repeated run of 4 copies of 5, which needs 3 bits, at width 2.
    assert_eq!(decode_in(&[8, 5], 2, 4, 4), Err(Malformed::LevelOverflow));
    // A bit-packed run declaring more groups than the input holds.
    assert_eq!(decode_in(&[5, 0xff], 1, 16, 16), Err(Malformed::Truncated));
    // The decoder's end lies past the input.
    let mut h = Hybrid::new(0, 9, 1).unwrap();
    assert_eq!(h.decode(&[2, 1], &mut [0; 1]), Err(Malformed::Truncated));
}

#[test]
fn a_width_0_run_of_any_count_is_no_panic() {
    // Width 0 takes no bytes, so only its value count bounds a run: a one-entry
    // dictionary's ids. 2^29 groups overflow a 32-bit count of values; 2^61 a 64-bit one.
    for groups in [1u64 << 29, 1 << 61] {
        let mut input = Vec::new();
        uleb(groups << 1 | 1, &mut input);
        let mut h = Hybrid::new(0, input.len(), 0).unwrap();
        let mut out = [9; 16];
        let values = groups.checked_mul(8).and_then(|n| usize::try_from(n).ok());
        if values.is_some() {
            assert_eq!(h.decode(&input, &mut out), Ok(16));
            assert_eq!(out, [0; 16]);
        } else {
            assert_eq!(h.decode(&input, &mut out), Err(Malformed::Varint));
        }
    }
}

#[test]
fn consume_emits_repeat_runs() {
    let mut input = Vec::new();
    uleb(6u64 << 1, &mut input);
    input.push(3);
    let mut h = Hybrid::new(0, input.len(), 8).unwrap();
    let mut scratch = [0u32; 8];
    let mut runs = Vec::new();
    let mut blocks = 0;
    let n = h
        .consume(&input, 6, &mut scratch, |emit| match emit {
            crate::levels::RunEmit::Repeat { value, count } => runs.push((value, count)),
            crate::levels::RunEmit::Packed(_) => blocks += 1,
        })
        .unwrap();
    assert_eq!(n, 6);
    assert_eq!(runs, vec![(3, 6)]);
    assert_eq!(blocks, 0);
}
