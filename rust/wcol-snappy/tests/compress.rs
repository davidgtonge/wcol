//! What is compressed decompresses to what it was, and takes no more room than it may.

mod support;

use support::random;
use wcol_snappy::{compress, decompress, decompressed_len, max_compressed_len, CompressError};

/// `input` as a block, compressed with a table of `slots`, having checked that it decompresses to
/// `input` and that it takes its room exactly.
fn block(input: &[u8], slots: usize) -> Vec<u8> {
    // What the table holds does not matter.
    let mut table = vec![0xa5a5_a5a5; slots];
    let mut out = vec![0; max_compressed_len(input.len())];
    let len = compress(input, &mut out, &mut table).unwrap();
    out.truncate(len);
    assert_eq!(decompressed_len(&out), Ok(input.len()));
    let mut back = vec![0xa5; input.len()];
    assert_eq!(decompress(&out, &mut back), Ok(()));
    assert!(back == input, "{} bytes, {slots} slots", input.len());
    let mut exact = vec![0; len];
    assert_eq!(compress(input, &mut exact, &mut table), Ok(len));
    assert!(exact == out, "the same each time");
    if let Some((_, short)) = exact.split_last_mut() {
        let got = compress(input, short, &mut table);
        assert_eq!(got, Err(CompressError::OutputFull));
    }
    out
}

/// A block's bytes, as the format has them.
#[test]
fn repeats_are_copies_and_the_rest_literals() {
    assert_eq!(block(b"", 64), [0]);
    assert_eq!(block(b"abc", 64), b"\x03\x08abc");
    assert_eq!(
        block(b"abcdabcdabcd!", 64),
        b"\x0d\x0cabcd\x1e\x04\x00\x00!"
    );
    // With no slots, literals alone, of 60 bytes at most.
    let long = [7; 130];
    let literals = [
        &[130, 1, 59 << 2][..],
        &long[..60],
        &[59 << 2],
        &long[..60],
        &[9 << 2],
        &long[..10],
    ];
    assert_eq!(block(&long, 0), literals.concat());
}

/// Random texts of few letters and of many, with earlier parts of them again, each through tables
/// of every kind of size.
#[test]
fn random_texts_round_trip() {
    let mut below = random(0x2545_f491_4f6c_dd1d);
    for _ in 0..300 {
        let (size, letters) = (below(3000), [1, 2, 20, 256][below(4)]);
        let mut text: Vec<u8> = Vec::new();
        while text.len() < size {
            let len = 1 + below(100);
            if text.is_empty() || below(2) == 0 {
                text.extend((0..len).map(|_| below(letters) as u8));
            } else {
                let from = below(text.len());
                let to = text.len().min(from + len);
                text.extend_from_within(from..to);
            }
        }
        for slots in [0, 1, 2, 3, 256, 1000, 1 << 14, (1 << 16) + 1] {
            block(&text, slots);
        }
    }
}

/// Bytes with nothing to find take all the room there is but for a shorter length, and no cut of
/// them in two makes them longer.
#[test]
fn the_longest_block_is_of_literals() {
    let mut below = random(0x9e37_79b9_7f4a_7c15);
    let noise: Vec<u8> = (0..6000).map(|_| below(256) as u8).collect();
    for len in [1, 59, 60, 61, 120, 121, 6000] {
        let bytes_of_len = if len < 128 { 1 } else { 2 };
        let got = block(&noise[..len], 1 << 14).len();
        assert_eq!(got, max_compressed_len(len) - 5 + bytes_of_len, "{len}");
    }
    // The shortest copies there are, each after the longest literal or a byte more.
    for between in [60, 61] {
        let text: Vec<u8> = noise
            .chunks(between)
            .flat_map(|part| [b"wcol", part].concat())
            .collect();
        assert!(block(&text, 1 << 14).len() <= max_compressed_len(text.len()));
    }
}

/// A copy reaches 65,535 bytes back and no farther.
#[test]
fn repeats_are_found_as_far_back_as_a_copy_reaches() {
    let mut below = random(0x1234_5678_9abc_def1);
    let noise: Vec<u8> = (0..65_536).map(|_| below(256) as u8).collect();
    let near = block(&noise[1..].repeat(2), 1 << 16).len();
    assert!(near < 130_000, "{near}");
    let far = block(&noise.repeat(2), 1 << 16).len();
    assert!(far > 131_072, "{far}");
}

/// Of a table whose length is not a power of two, as much is used as is one.
#[test]
fn a_table_of_any_length_finds_repeats() {
    let text = b"the cat sat on the mat and the cat ran ".repeat(50);
    assert_eq!(block(&text, 1023), block(&text, 512));
    assert!(block(&text, 1023).len() < text.len() / 4);
}
