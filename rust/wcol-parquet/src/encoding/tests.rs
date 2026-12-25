#[test]
fn an_encodings_codes_are_those_that_name_it() {
    use super::Encoding::*;
    let all = [
        Plain,
        Dictionary,
        Rle,
        DeltaBinaryPacked,
        DeltaLengthByteArray,
        DeltaByteArray,
    ];
    for encoding in all {
        for code in 0..64 {
            let named = Encoding::from_code(code) == Some(encoding);
            assert_eq!(
                encoding.codes() & 1 << code != 0,
                named,
                "{encoding:?} {code}"
            );
        }
    }
}

use super::*;
use crate::testing::{bit_packed, Rng};

#[test]
fn each_physical_type_takes_its_encodings() {
    // The codes each physical type takes, with the chunk's dictionary.
    let table: [(Physical, &[i32]); 7] = [
        (Physical::Boolean, &[0, 2, 3, 8]),
        (Physical::Int32, &[0, 2, 5, 8]),
        (Physical::Int64, &[0, 2, 5, 8]),
        (Physical::Float, &[0, 2, 8]),
        (Physical::Double, &[0, 2, 8]),
        (Physical::ByteArray, &[0, 2, 6, 7, 8]),
        (Physical::FixedLenByteArray(4), &[0, 2, 8]),
    ];
    for (physical, codes) in table {
        for code in -1..=12 {
            let decodes = Encoding::from_code(code).is_some_and(|e| supported(physical, e));
            assert_eq!(decodes, codes.contains(&code), "{physical:?} code {code}");
        }
    }
    use Encoding::*;
    let codes: Vec<_> = (0..=10).map(Encoding::from_code).collect();
    let want = [
        Some(Plain),
        None,
        Some(Dictionary),
        Some(Rle),
        None,
        Some(DeltaBinaryPacked),
        Some(DeltaLengthByteArray),
        Some(DeltaByteArray),
        Some(Dictionary),
        None,
        None,
    ];
    assert_eq!(codes, want);
}

/// PLAIN values of `T` round trip in any slice size, and fail when truncated.
fn plain_round_trips<T: Copy + PartialEq + std::fmt::Debug, const N: usize>(
    values: &[T],
    to_le: fn(T) -> [u8; N],
    from_le: fn([u8; N]) -> T,
) {
    let input: Vec<u8> = values.iter().flat_map(|&v| to_le(v)).collect();
    for slice in [1, 3, 7, values.len()] {
        let (mut out, mut at) = (values.to_vec(), 0);
        for chunk in out.chunks_mut(slice) {
            plain(&input, &mut at, input.len(), chunk, from_le).unwrap();
        }
        assert_eq!((&out[..], at), (values, input.len()), "slice {slice}");
    }
    let mut out = values.to_vec();
    for end in 0..input.len() {
        let r = plain(&input, &mut 0, end, &mut out, from_le);
        assert_eq!(r, Err(Malformed::Truncated));
    }
}

#[test]
fn plain_fixed_width_values_round_trip() {
    let mut rng = Rng(1);
    let ints: Vec<i32> = (0..50).map(|_| rng.below(u64::MAX) as i32).collect();
    plain_round_trips(&ints, i32::to_le_bytes, i32::from_le_bytes);
    let longs: Vec<i64> = (0..50).map(|_| rng.below(u64::MAX) as i64).collect();
    plain_round_trips(&longs, i64::to_le_bytes, i64::from_le_bytes);
    let floats: Vec<f32> = (0..50).map(|i| i as f32 * -1.25).collect();
    plain_round_trips(&floats, f32::to_le_bytes, f32::from_le_bytes);
    let doubles: Vec<f64> = (0..50).map(|i| i as f64 / 3.0).collect();
    plain_round_trips(&doubles, f64::to_le_bytes, f64::from_le_bytes);
}

#[test]
fn plain_booleans_resume_at_any_bit() {
    let mut rng = Rng(2);
    let bools: Vec<u8> = (0..77).map(|_| rng.below(2) as u8).collect();
    let mut input = vec![0u8; 10];
    for (i, &b) in bools.iter().enumerate() {
        input[i / 8] |= b << (i % 8);
    }
    for slice in [1, 5, 8, 13, 77] {
        let (mut out, mut bit) = (vec![9; 77], 0);
        for chunk in out.chunks_mut(slice) {
            plain_bools(&input, &mut bit, input.len(), chunk).unwrap();
        }
        assert_eq!((out, bit), (bools.clone(), 77), "slice {slice}");
    }
    let mut out = vec![0; 77];
    assert_eq!(
        plain_bools(&input, &mut 0, 9, &mut out),
        Err(Malformed::Truncated)
    );
    assert_eq!(plain_bools(&input, &mut 0, 10, &mut out), Ok(()));
}

#[test]
fn byte_arrays_stop_when_the_buffer_fills_and_resume() {
    let values: Vec<Vec<u8>> = (0..40).map(|i| vec![b'a' + i as u8 % 26; i % 7]).collect();
    let mut input = Vec::new();
    for v in &values {
        input.extend((v.len() as u32).to_le_bytes());
        input.extend(v);
    }
    let want: Vec<u8> = values.concat();
    // A buffer of 9 bytes: each call writes what fits, then the caller empties it.
    let (mut at, mut got, mut ends) = (0, Vec::new(), [0u32; 40]);
    let mut taken = 0;
    while taken < values.len() {
        let (mut bytes, mut used) = ([0u8; 9], 0);
        let left = values.len() - taken;
        let n = plain_bytes(
            Physical::ByteArray,
            &input,
            &mut at,
            input.len(),
            &mut ends[..left],
            &mut bytes,
            &mut used,
        )
        .unwrap();
        assert!(n > 0 && used <= 9);
        assert_eq!(ends[n - 1] as usize, used);
        got.extend_from_slice(&bytes[..used]);
        taken += n;
    }
    assert_eq!((got, at), (want, input.len()));
    let (mut bytes, mut ends) = ([0u8; 200], [0u32; 40]);
    for end in 0..input.len() {
        let r = plain_bytes(
            Physical::ByteArray,
            &input,
            &mut 0,
            end,
            &mut ends,
            &mut bytes,
            &mut 0,
        );
        assert_eq!(r, Err(Malformed::Truncated), "{end} bytes");
    }
}

#[test]
fn fixed_length_byte_arrays_take_their_width() {
    let input: Vec<u8> = (0..30).collect();
    let (mut bytes, mut ends, mut at, mut used) = ([0u8; 30], [0u32; 10], 0, 0);
    let n = plain_bytes(
        Physical::FixedLenByteArray(3),
        &input,
        &mut at,
        30,
        &mut ends,
        &mut bytes,
        &mut used,
    );
    assert_eq!((n, at, used), (Ok(10), 30, 30));
    assert_eq!((bytes.to_vec(), ends[..3].to_vec()), (input, vec![3, 6, 9]));
}

#[test]
fn dictionary_ids_are_checked_against_the_dictionary() {
    let ids: Vec<u32> = (0..100).map(|i| i * 7 % 13).collect();
    let mut input = vec![0xee, 4];
    input.extend(bit_packed(&ids, 4));
    let mut decoder = Ids::new(&input, 1, input.len(), 13).unwrap();
    let mut out = vec![0; 100];
    let (a, b) = out.split_at_mut(41);
    decoder.decode(&input, a).unwrap();
    decoder.decode(&input, b).unwrap();
    assert_eq!(out, ids);
    let mut small = Ids::new(&input, 1, input.len(), 12).unwrap();
    assert_eq!(
        small.decode(&input, &mut [0; 100]),
        Err(Malformed::DictionaryId(12))
    );
    let mut short = Ids::new(&input, 1, input.len(), 13).unwrap();
    assert_eq!(
        short.decode(&input, &mut [0; 200]),
        Err(Malformed::Truncated)
    );
    // With no width byte there are no ids: none decode, and one is past the end.
    let mut none = Ids::new(&input, 1, 1, 13).unwrap();
    assert_eq!(none.decode(&input, &mut []), Ok(()));
    assert_eq!(none.skip(&input, 0), Ok(()));
    assert_eq!(none.skip(&input, 1), Err(Malformed::Truncated));
    assert_eq!(none.decode(&input, &mut [0]), Err(Malformed::Truncated));
    assert_eq!(Ids::new(&input[..1], 1, 2, 13), Err(Malformed::Truncated));
}

#[test]
fn rle_booleans_take_their_length_prefix() {
    let mut rng = Rng(3);
    let bools: Vec<u32> = (0..150).map(|_| rng.below(2) as u32).collect();
    let hybrid = bit_packed(&bools, 1);
    let mut input = (hybrid.len() as u32).to_le_bytes().to_vec();
    input.extend(&hybrid);
    input.extend([0xff; 3]);
    let mut decoder = RleBools::new(&input, 0, input.len()).unwrap();
    let mut out = vec![9u8; 150];
    decoder.decode(&input, &mut out).unwrap();
    assert_eq!(out, bools.iter().map(|&b| b as u8).collect::<Vec<_>>());
    // The length prefix bounds the hybrid: the trailing bytes are never read as values.
    assert_eq!(
        decoder.decode(&input, &mut [0; 8]),
        Err(Malformed::Truncated)
    );
    let mut long = input.clone();
    long[..4].copy_from_slice(&1000u32.to_le_bytes());
    assert_eq!(
        RleBools::new(&long, 0, long.len()),
        Err(Malformed::Truncated)
    );
}
