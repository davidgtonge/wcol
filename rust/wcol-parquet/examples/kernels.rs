//! Throughput of the decoding kernels, from memory: each decodes about a million values, 4,096
//! at a time as the scanner would, best of 5 runs.
//!
//! ```text
//! cargo run --release --example kernels
//! ```

use std::hint::black_box;
use std::time::{Duration, Instant};

use wcol_parquet::internals::delta::{DeltaBytes, DeltaInts, DeltaLengthBytes};
use wcol_parquet::internals::encoding;
use wcol_parquet::internals::encoding::{Ids, RleBools};
use wcol_parquet::internals::levels::Hybrid;
use wcol_parquet::Physical;

const N: usize = 1 << 20;
const SLICE: usize = 4096;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn uleb(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// `values` as the hybrid: repeated runs where at least 8 neighbours are equal, bit-packed runs
/// of whole groups otherwise, the last group padded.
fn hybrid(values: &[u32], width: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < values.len() {
        let same = values[i..].iter().take_while(|&&v| v == values[i]).count();
        if same >= 8 {
            uleb((same as u64) << 1, &mut out);
            out.extend_from_slice(&values[i].to_le_bytes()[..width.div_ceil(8)]);
            i += same;
            continue;
        }
        // Bit-pack groups up to the next run of 8 equal values.
        let mut j = i;
        while j < values.len() && values[j..].iter().take_while(|&&v| v == values[j]).count() < 8 {
            j += 1;
        }
        let groups = (j - i).div_ceil(8);
        uleb((groups as u64) << 1 | 1, &mut out);
        let mut bits = vec![0u8; groups * width];
        for k in 0..groups * 8 {
            let v = u64::from(values.get(i + k).copied().unwrap_or(0));
            for b in 0..width {
                if v >> b & 1 == 1 {
                    bits[(k * width + b) / 8] |= 1 << ((k * width + b) % 8);
                }
            }
        }
        out.extend(bits);
        i += (groups * 8).min(values.len() - i);
    }
    out
}

/// `values` as DELTA_BINARY_PACKED, 128 values a block in 4 miniblocks.
fn delta(values: &[i64]) -> Vec<u8> {
    let mut out = Vec::new();
    let zigzag = |v: i64| ((v << 1) ^ (v >> 63)) as u64;
    for v in [128, 4, values.len() as u64, zigzag(values[0])] {
        uleb(v, &mut out);
    }
    let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
    for block in deltas.chunks(128) {
        let min = *block.iter().min().unwrap();
        uleb(zigzag(min), &mut out);
        let minis: Vec<&[i64]> = block.chunks(32).collect();
        let widths: Vec<usize> = (0..4)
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
        for (mini, &width) in minis.iter().zip(&widths) {
            let mut bits = vec![0u8; 32 * width / 8];
            for (k, &d) in mini.iter().enumerate() {
                let v = d.wrapping_sub(min) as u64;
                for b in 0..width {
                    if v >> b & 1 == 1 {
                        bits[(k * width + b) / 8] |= 1 << ((k * width + b) % 8);
                    }
                }
            }
            out.extend(bits);
        }
    }
    out
}

/// The best of 5 runs of `f`.
fn best(mut f: impl FnMut()) -> Duration {
    (0..5)
        .map(|_| {
            let start = Instant::now();
            f();
            start.elapsed()
        })
        .min()
        .unwrap()
}

fn report(name: &str, values: usize, bytes: usize, time: Duration) {
    let secs = time.as_secs_f64();
    println!(
        "{name:<40} {:>9.0} {:>9.0}",
        values as f64 / secs / 1e6,
        bytes as f64 / secs / 1e6
    );
}

fn main() {
    let mut rng = Rng(0x5eed);
    println!("{:<40} {:>9} {:>9}", "kernel", "Mvals/s", "in MB/s");
    let mut out = vec![0u32; SLICE];
    for width in [1usize, 4, 8, 12, 16, 20] {
        for (shape, repeat) in [("bit-packed", 1u64), ("runs of ~20", 20)] {
            let mut values = Vec::with_capacity(N);
            while values.len() < N {
                let v = rng.below(1 << width) as u32;
                let n = if repeat == 1 {
                    1
                } else {
                    1 + rng.below(2 * repeat) as usize
                };
                values.extend(std::iter::repeat_n(v, n.min(N - values.len())));
            }
            let input = hybrid(&values, width);
            let time = best(|| {
                let mut h = Hybrid::new(0, input.len(), width as u8).unwrap();
                for _ in 0..N / SLICE {
                    black_box(h.decode(&input, &mut out).unwrap());
                }
            });
            report(
                &format!("hybrid, width {width:>2}, {shape}"),
                N,
                input.len(),
                time,
            );
        }
    }

    // Dictionary ids: 12 bits, as a mid-size dictionary, with the range check.
    let ids: Vec<u32> = (0..N).map(|_| rng.below(4000) as u32).collect();
    let mut input = vec![12u8];
    input.extend(hybrid(&ids, 12));
    let time = best(|| {
        let mut d = Ids::new(&input, 0, input.len(), 4000).unwrap();
        for _ in 0..N / SLICE {
            d.decode(&input, &mut out).unwrap();
        }
        black_box(&out);
    });
    report("dictionary ids, 12 bits", N, input.len(), time);

    let ints: Vec<u8> = (0..N).flat_map(|i| (i as i32).to_le_bytes()).collect();
    let mut i32s = vec![0i32; SLICE];
    let time = best(|| {
        let mut at = 0;
        for _ in 0..N / SLICE {
            encoding::plain(&ints, &mut at, ints.len(), &mut i32s, i32::from_le_bytes).unwrap();
        }
        black_box(&i32s);
    });
    report("PLAIN int32", N, ints.len(), time);
    // Widened to 64 bits as they are decoded, as batches took them before physical widths.
    let mut wide = vec![0i64; SLICE];
    let time = best(|| {
        let mut at = 0;
        for _ in 0..N / SLICE {
            let int32 = |b| i64::from(i32::from_le_bytes(b));
            encoding::plain(&ints, &mut at, ints.len(), &mut wide, int32).unwrap();
        }
        black_box(&wide);
    });
    report("PLAIN int32, widened to i64", N, ints.len(), time);

    let longs: Vec<u8> = (0..N).flat_map(|i| (i as i64).to_le_bytes()).collect();
    let mut i64s = vec![0i64; SLICE];
    let time = best(|| {
        let mut at = 0;
        for _ in 0..N / SLICE {
            encoding::plain(&longs, &mut at, longs.len(), &mut i64s, i64::from_le_bytes).unwrap();
        }
        black_box(&i64s);
    });
    report("PLAIN int64", N, longs.len(), time);

    let bits: Vec<u8> = (0..N / 8).map(|_| rng.below(256) as u8).collect();
    let mut bools = vec![0u8; SLICE];
    let time = best(|| {
        let mut bit = 0;
        for _ in 0..N / SLICE {
            encoding::plain_bools(&bits, &mut bit, bits.len(), &mut bools).unwrap();
        }
        black_box(&bools);
    });
    report("PLAIN booleans", N, bits.len(), time);
    let time = best(|| {
        let mut bit = 0;
        for _ in 0..N / SLICE {
            encoding::plain_bools(&bits, &mut bit, bits.len(), &mut wide).unwrap();
        }
        black_box(&wide);
    });
    report("PLAIN booleans, widened to i64", N, bits.len(), time);

    let hybrid_bools = hybrid(&(0..N).map(|_| rng.below(2) as u32).collect::<Vec<_>>(), 1);
    let mut rle = (hybrid_bools.len() as u32).to_le_bytes().to_vec();
    rle.extend(&hybrid_bools);
    let time = best(|| {
        let mut d = RleBools::new(&rle, 0, rle.len()).unwrap();
        for _ in 0..N / SLICE {
            d.decode(&rle, &mut bools).unwrap();
        }
        black_box(&bools);
    });
    report("RLE booleans", N, rle.len(), time);
    let time = best(|| {
        let mut d = RleBools::new(&rle, 0, rle.len()).unwrap();
        for _ in 0..N / SLICE {
            d.decode(&rle, &mut wide).unwrap();
        }
        black_box(&wide);
    });
    report("RLE booleans, widened to i64", N, rle.len(), time);

    // Strings of 0 to 80 bytes, 40 on average, as URLs and titles are.
    let mut strings = Vec::new();
    for i in 0..N {
        let len = rng.below(81) as usize;
        strings.extend((len as u32).to_le_bytes());
        strings.extend(std::iter::repeat_n(b'a' + (i % 26) as u8, len));
    }
    let (mut ends, mut bytes) = (vec![0u32; SLICE], vec![0u8; SLICE * 80]);
    let time = best(|| {
        let mut at = 0;
        for _ in 0..N / SLICE {
            let mut used = 0;
            let n = encoding::plain_bytes(
                Physical::ByteArray,
                &strings,
                &mut at,
                strings.len(),
                &mut ends,
                &mut bytes,
                &mut used,
            )
            .unwrap();
            assert_eq!(n, SLICE);
        }
        black_box(&bytes);
    });
    report("PLAIN byte arrays, ~40 bytes", N, strings.len(), time);

    // Timestamps a second or so apart, as EventTime is.
    let mut t = 1_400_000_000i64;
    let times: Vec<i64> = (0..N)
        .map(|_| {
            t += rng.below(3) as i64;
            t
        })
        .collect();
    let input = delta(&times);
    let mut i64s = vec![0i64; SLICE];
    let time = best(|| {
        let mut d = DeltaInts::new(&input, 0, input.len()).unwrap();
        for _ in 0..N / SLICE {
            d.decode(&input, &mut i64s, |v| v).unwrap();
        }
        black_box(&i64s);
    });
    report(
        "DELTA_BINARY_PACKED int64, timestamps",
        N,
        input.len(),
        time,
    );

    // Strings of 0 to 80 bytes, then the same as URLs sharing long prefixes.
    let mut values: Vec<Vec<u8>> = (0..N)
        .map(|i| vec![b'a' + (i % 26) as u8; rng.below(81) as usize])
        .collect();
    let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
    let mut input = delta(&lengths);
    input.extend(values.concat());
    let time = best(|| {
        let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
        for _ in 0..N / SLICE {
            let mut used = 0;
            assert_eq!(
                d.decode(&input, &mut ends, &mut bytes, &mut used).unwrap(),
                SLICE
            );
        }
        black_box(&bytes);
    });
    report("DELTA_LENGTH_BYTE_ARRAY, ~40 bytes", N, input.len(), time);

    for (i, v) in values.iter_mut().enumerate() {
        *v = format!("https://example.com/section/{}/item/{i}", i / 1000).into_bytes();
    }
    let (mut prefixes, mut suffixes) = (Vec::new(), Vec::new());
    let mut prev: &[u8] = &[];
    for v in &values {
        let p = prev.iter().zip(v).take_while(|(a, b)| a == b).count();
        prefixes.push(p as i64);
        suffixes.push(&v[p..]);
        prev = v;
    }
    let mut input = delta(&prefixes);
    input.extend(delta(
        &suffixes.iter().map(|s| s.len() as i64).collect::<Vec<_>>(),
    ));
    input.extend(suffixes.concat());
    let raw: usize = values.iter().map(Vec::len).sum();
    let mut previous = vec![0u8; 256];
    let time = best(|| {
        let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
        for _ in 0..N / SLICE {
            let mut used = 0;
            assert_eq!(
                d.decode(&input, &mut ends, &mut bytes, &mut used, &mut previous)
                    .unwrap(),
                SLICE
            );
        }
        black_box(&bytes);
    });
    report("DELTA_BYTE_ARRAY, URLs (raw MB/s)", N, raw, time);
}
