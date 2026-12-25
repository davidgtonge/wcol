use super::*;
use crate::testutil::Rng;

/// The hash of a key of numeric parts, none NULL, as a scan folds them.
fn hash(words: &[u64]) -> u64 {
    words
        .iter()
        .fold(Fold::START.word(0), |f, &w| f.word(w))
        .finish()
}

/// Pearson's statistic of `n` buckets' counts, at most five deviations past its mean for
/// the hash to pass as uniform.
fn uniform(what: &str, counts: &[u64]) {
    let (n, total) = (counts.len() as f64, counts.iter().sum::<u64>() as f64);
    let expected = total / n;
    let chi2: f64 = counts
        .iter()
        .map(|&c| (c as f64 - expected).powi(2) / expected)
        .sum();
    let df = n - 1.0;
    assert!(
        chi2 < df + 5.0 * (2.0 * df).sqrt(),
        "{what}: chi-square {chi2:.0} over {df} degrees of freedom"
    );
}

/// Keys a plan meets: dense, strided, dates, floats, correlated composite keys and grids.
fn key_sets() -> Vec<(&'static str, Vec<Vec<u64>>)> {
    let n = 1u64 << 16;
    let float = |v: f64| crate::agg::canonical(v).to_bits();
    vec![
        ("dense", (0..n).map(|i| vec![i]).collect()),
        (
            "negative",
            (0..n).map(|i| vec![(-(i as i64)) as u64]).collect(),
        ),
        ("stride 1024", (0..n).map(|i| vec![i << 10]).collect()),
        ("stride 2^32", (0..n).map(|i| vec![i << 32]).collect()),
        ("stride 2^48", (0..n).map(|i| vec![i << 48]).collect()),
        (
            "dates",
            (0..n).map(|i| vec![1_600_000_000 + i * 86_400]).collect(),
        ),
        ("floats", (0..n).map(|i| vec![float(i as f64)]).collect()),
        (
            "tenths",
            (0..n).map(|i| vec![float(i as f64 / 10.0)]).collect(),
        ),
        ("(i, i)", (0..n).map(|i| vec![i, i]).collect()),
        (
            "(i, -i)",
            (0..n).map(|i| vec![i, i.wrapping_neg()]).collect(),
        ),
        ("(i, i + 1)", (0..n).map(|i| vec![i, i + 1]).collect()),
        ("grid", (0..n).map(|i| vec![i >> 8, i & 255]).collect()),
        ("(0, i)", (0..n).map(|i| vec![0, i]).collect()),
        ("(i, 0, i)", (0..n).map(|i| vec![i, 0, i]).collect()),
    ]
}

/// A key's reducer, its table slot and its tag each spread evenly, and a reducer's keys
/// still spread over slots and tags: the bits each use reads are uniform on keys a plan
/// meets.
#[test]
fn hashes_spread_over_reducers_slots_and_tags() {
    for (what, keys) in key_sets() {
        let hashes: Vec<u64> = keys.iter().map(|k| hash(k)).collect();
        let mut reducers = vec![0; 128];
        let (mut slots, mut tags) = (vec![0; 1024], vec![0; 128]);
        let (mut slots_of_one, mut tags_of_one) = (vec![0; 64], vec![0; 32]);
        for &h in &hashes {
            let reducer = crate::combine::route(h, 128);
            reducers[reducer as usize] += 1;
            slots[h as usize % 1024] += 1;
            tags[usize::from(crate::table::tag_of(h))] += 1;
            if reducer < 4 {
                slots_of_one[h as usize % 64] += 1;
                tags_of_one[usize::from(crate::table::tag_of(h)) % 32] += 1;
            }
        }
        uniform(&format!("{what}: reducers"), &reducers);
        uniform(&format!("{what}: slots"), &slots);
        uniform(&format!("{what}: tags"), &tags);
        uniform(&format!("{what}: a reducer's slots"), &slots_of_one);
        uniform(&format!("{what}: a reducer's tags"), &tags_of_one);
    }
}

/// Flipping any bit of a key's words flips each bit of its hash half the time.
#[test]
fn every_key_bit_reaches_every_hash_bit() {
    let mut rng = Rng::new(17);
    let samples = 4000;
    let mut flips = vec![[0u32; 64]; 128];
    for _ in 0..samples {
        let key = [rng.next(), rng.next()];
        let h = hash(&key);
        for bit in 0..128 {
            let mut flipped = key;
            flipped[bit / 64] ^= 1 << (bit % 64);
            let diff = h ^ hash(&flipped);
            for (out, count) in flips[bit].iter_mut().enumerate() {
                *count += (diff >> out) as u32 & 1;
            }
        }
    }
    for (bit, counts) in flips.iter().enumerate() {
        for (out, &count) in counts.iter().enumerate() {
            let p = f64::from(count) / f64::from(samples);
            assert!(
                (0.45..=0.55).contains(&p),
                "key bit {bit} flips hash bit {out} with probability {p:.3}"
            );
        }
    }
}

#[test]
fn parts_are_found_where_the_layout_puts_them() {
    // (int, string, float, string) as (numeric, numeric, string, string): the mask, two
    // words, then "ab" and the empty string.
    let layout = Layout::new(2, 2);
    let mut key = 0b0100u32.to_be_bytes().to_vec();
    key.extend(7u64.to_be_bytes());
    key.extend(9u64.to_be_bytes());
    key.extend(2u32.to_be_bytes());
    key.extend(b"ab");
    key.extend(0u32.to_be_bytes());
    let mut written = vec![0; key.len()];
    put_mask(&mut written, 0b0100);
    layout.put_numeric(&mut written, 1, 9);
    layout.put_numeric(&mut written, 0, 7);
    let len = layout.put_strings(&mut written, [&b"ab"[..], b""]);
    assert_eq!(written, key, "written as built by hand");
    assert_eq!(len, key.len(), "put_strings gives the key's length");
    assert_eq!(layout.fixed(), 4 + 16 + 8);
    assert_eq!(key.len() - layout.fixed(), 2);
    let mut longer = key.clone();
    longer.extend(b"next key");
    assert_eq!(
        layout.len_of(&longer),
        key.len(),
        "a key's length, read from its bytes"
    );
    assert_eq!(mask(&key), 0b0100);
    assert_eq!((layout.numeric(&key, 0), layout.numeric(&key, 1)), (7, 9));
    assert_eq!(
        (layout.string(&key, 0), layout.string(&key, 1)),
        (&b"ab"[..], &b""[..])
    );
}

#[test]
fn an_ungrouped_key_has_no_bytes() {
    assert_eq!(Layout::new(0, 0).fixed(), 0);
    assert_eq!(Layout::new(0, 0).len_of(b"a pair's value"), 0);
}

#[test]
fn keys_compare_as_their_bytes_do() {
    let mut rng = Rng::new(3);
    let mut keys: Vec<Vec<u8>> = (0..300)
        .map(|_| {
            let x = rng.next();
            // Short alphabets and lengths, so many keys share prefixes or are prefixes.
            let len = (x % 21) as usize;
            (0..len).map(|i| (x >> (i % 8 * 3)) as u8 % 3).collect()
        })
        .collect();
    keys.push(Vec::new());
    for a in &keys {
        for b in &keys {
            assert_eq!(cmp(a, b), a.cmp(b), "{a:?} vs {b:?}");
        }
    }
}
