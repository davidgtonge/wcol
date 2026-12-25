use super::*;
use crate::key;
use crate::testutil::Rng;

/// A pair of (INT32 nullable, float) and an INT64 value, as canonical bytes.
fn canonical(mask: u32, int: i64, float: f64, value_mask: u32, value: i64) -> Vec<u8> {
    let mut key = mask.to_be_bytes().to_vec();
    key.extend(int.to_be_bytes());
    key.extend(float.to_bits().to_be_bytes());
    key.extend(value_mask.to_be_bytes());
    key.extend(value.to_be_bytes());
    key
}

fn fixed() -> Fixed {
    Fixed::new(&[
        Segment {
            nullable: true,
            widths: &[4, 8],
        },
        Segment {
            nullable: false,
            widths: &[8],
        },
    ])
}

fn pack(f: &Fixed, key: &[u8]) -> Option<Vec<u8>> {
    let mut out = [0; MAX_FIXED];
    f.pack(key, &mut out).map(|()| out[..f.key_len()].to_vec())
}

#[test]
fn packed_keys_unpack_to_their_canonical_bytes_and_keep_their_order() {
    let f = fixed();
    assert_eq!(f.key_len(), 1 + 4 + 8 + 8);
    let p = Packing::Fixed(f.clone());
    let mut rng = Rng::new(7);
    let ints = [0, 1, -1, 127, -128, 255, i32::MAX as i64, i32::MIN as i64];
    let floats = [0.0, -1.5, 2.0, f64::MAX];
    let keys: Vec<Vec<u8>> = (0..400)
        .map(|i| {
            let x = rng.next();
            let null = x.is_multiple_of(5);
            let int = if null { 0 } else { ints[i % ints.len()] };
            let value = (x >> 8) as i64 - (1 << 40);
            canonical(u32::from(null), int, floats[i % 4], 0, value)
        })
        .collect();
    let packed: Vec<Vec<u8>> = keys.iter().map(|k| pack(&f, k).unwrap()).collect();
    for (k, s) in keys.iter().zip(&packed) {
        let mut out = [0; MAX_FIXED];
        assert_eq!(p.unpack(s, &mut out), &k[..]);
        assert_eq!(CANONICAL.stored_len(&p, s), k.len());
        CANONICAL.store(&p, s, &mut out);
        assert_eq!(&out[..k.len()], &k[..]);
        assert_eq!(p.stored_len(&CANONICAL, k), s.len());
        p.store(&CANONICAL, k, &mut out);
        assert_eq!(&out[..s.len()], &s[..]);
    }
    for (a, pa) in keys.iter().zip(&packed) {
        for (b, pb) in keys.iter().zip(&packed) {
            assert_eq!(key::cmp(pa, pb), key::cmp(a, b), "{a:?} vs {b:?}");
        }
    }
}

#[test]
fn a_key_that_breaks_a_proof_is_refused() {
    let f = fixed();
    let fits = canonical(0b10, i32::MIN as i64, 1.0, 0, -5);
    assert!(pack(&f, &fits).is_some());
    for broken in [
        canonical(0, i32::MAX as i64 + 1, 1.0, 0, 0),
        canonical(0, i32::MIN as i64 - 1, 1.0, 0, 0),
        canonical(0x100, 0, 1.0, 0, 0),
        canonical(0, 0, 1.0, 1, 0),
    ] {
        assert_eq!(pack(&f, &broken), None, "{broken:?}");
    }
    assert_eq!(pack(&f, &fits[..fits.len() - 1]), None, "short");
    let mut long = fits.clone();
    long.push(0);
    assert_eq!(pack(&f, &long), None, "long");
}

#[test]
fn a_column_of_words_puts_the_fields_its_keys_pack() {
    // A mask of 9 parts, 2 bytes, then a field of each width.
    let widths = [1, 2, 3, 4, 5, 6, 7, 8, 8];
    let f = Fixed::new(&[Segment {
        nullable: true,
        widths: &widths,
    }]);
    let mut rng = Rng::new(11);
    let n = 50;
    let words: Vec<Vec<u64>> = (0..n)
        .map(|_| {
            let mask = rng.next() & 0x1ff;
            let mut value = |w: u8| ((rng.next() as i64) >> (64 - 8 * u32::from(w))) as u64;
            core::iter::once(mask)
                .chain(widths.iter().map(|&w| value(w)))
                .collect()
        })
        .collect();
    let mut keys = vec![0; n * f.key_len()];
    for i in 0..f.fields().len() {
        let column: Vec<u64> = words.iter().map(|k| k[i]).collect();
        assert!(f.put_column(i, &column, &mut keys));
    }
    for (k, key) in words.iter().zip(keys.chunks(f.key_len())) {
        let mut canonical = (k[0] as u32).to_be_bytes().to_vec();
        k[1..]
            .iter()
            .for_each(|w| canonical.extend(w.to_be_bytes()));
        assert_eq!(pack(&f, &canonical).unwrap(), key);
    }
    for (i, wide) in [(0, 0x1_0000), (1, 0x80), (4, 1 << 31), (7, 1 << 55)] {
        let mut column = vec![0; n];
        column[n / 2] = wide;
        assert!(!f.put_column(i, &column, &mut keys), "field {i}: {wide:#x}");
    }
}

#[test]
fn each_field_reads_back_its_word_in_keys_shorter_and_longer_than_a_word() {
    // Keys of 3, 7, 8 and 9 bytes: a field ending before the eighth byte, of a key shorter
    // or longer than 8, and one ending past it.
    for widths in [
        &[1, 1][..],
        &[2, 4],
        &[1, 2, 4],
        &[8],
        &[4, 4],
        &[2, 2, 2, 2],
    ] {
        let f = Fixed::new(&[Segment {
            nullable: true,
            widths,
        }]);
        let mut rng = Rng::new(widths.len() as u64);
        for _ in 0..200 {
            let mask = rng.next() & ((1 << widths.len()) - 1);
            let words: Vec<u64> = core::iter::once(mask)
                .chain(
                    widths
                        .iter()
                        .map(|&w| ((rng.next() as i64) >> (64 - 8 * u32::from(w))) as u64),
                )
                .collect();
            let mut canonical = (mask as u32).to_be_bytes().to_vec();
            words[1..]
                .iter()
                .for_each(|w| canonical.extend(w.to_be_bytes()));
            let packed = pack(&f, &canonical).unwrap();
            for (i, &word) in words.iter().enumerate() {
                assert_eq!(f.field(&packed, i), word, "{widths:?} field {i}");
            }
            let mut out = [0; MAX_FIXED];
            assert_eq!(
                Packing::Fixed(f.clone()).unpack(&packed, &mut out),
                canonical
            );
        }
    }
}

#[test]
fn canonical_keys_are_stored_as_they_are() {
    let key = b"\0\0\0\0\0\0\0\x02ab";
    let mut out = [0; MAX_FIXED];
    assert_eq!(CANONICAL.unpack(key, &mut out), &key[..]);
    assert_eq!(CANONICAL.stored_len(&CANONICAL, key), key.len());
    CANONICAL.store(&CANONICAL, key, &mut out);
    assert_eq!(&out[..key.len()], key);
}
