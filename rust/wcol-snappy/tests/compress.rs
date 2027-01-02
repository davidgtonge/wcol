//! What is compressed decompresses to what it was, and takes no more room than it may.

mod support;

use support::random;
use wcol_snappy::{compress, decompress, decompressed_len, max_compressed_len, CompressError};

/// `input` as a block, compressed with a table of `slots`, having checked that it decompresses to
/// `input` and that it takes its room exactly.
fn block(input: &[u8], slots: usize) -> Vec<u8> {
    // What the table holds does not matter.
    let mut table = vec![0xa5a5; slots];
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
    for room in [0, len / 2, len - 1] {
        let got = compress(input, &mut exact[..room], &mut table);
        assert_eq!(got, Err(CompressError::OutputFull));
    }
    out
}

/// A block's bytes, as the format has them.
#[test]
fn repeats_are_copies_and_the_rest_literals() {
    assert_eq!(block(b"", 64), [0]);
    assert_eq!(block(b"abc", 64), b"\x03\x08abc");
    assert_eq!(block(b"wcolwcolwcol!", 64), b"\x0d\x0cwcol\x11\x04\x00!");
    assert_eq!(block(&[7; 65], 64), [65, 0, 7, 63 << 2 | 2, 1, 0]);
}

/// With no slots, literals alone: one for every 64 KiB, its length in the tag or in one or two bytes
/// after it.
#[test]
fn literals_of_any_length() {
    let bytes = [7; (1 << 16) + 1];
    let literals = |len: usize, tags: &[u8]| {
        let got = block(&bytes[..len], 0);
        assert_eq!(got.len(), len + tags.len(), "{len}");
        assert!(got.starts_with(tags), "{len}: {:?}", &got[..tags.len()]);
    };
    literals(60, &[60, 59 << 2]);
    literals(61, &[61, 60 << 2, 60]);
    literals(256, &[0x80, 2, 60 << 2, 255]);
    literals(257, &[0x81, 2, 61 << 2, 0, 1]);
    literals(1 << 16, &[0x80, 0x80, 4, 61 << 2, 0xff, 0xff]);
    let two = block(&bytes, 0);
    assert_eq!(
        (two.len(), &two[two.len() - 2..]),
        (bytes.len() + 7, &[0, 7][..])
    );
}

/// A repeat's copies, as the format has them: of 64 bytes at most and 4 at least, in two bytes where
/// they say it.
#[test]
fn copies_of_any_length_and_offset() {
    let mut below = random(0x0123_4567_89ab_cdef);
    let noise: Vec<u8> = (0..200).map(|_| 1 + below(255) as u8).collect();
    // `noise`'s first `len` bytes again, `offset` after them, past a run of zeros.
    let copies = |offset: usize, len: usize| {
        let mut text = noise.clone();
        text.resize(offset, 0);
        text.extend_from_slice(&noise[..len]);
        let before = block(&text[..offset], 1 << 14);
        let got = block(&text, 1 << 14);
        // All that differs before them is the uncompressed length, in the first three bytes.
        assert_eq!(got[3..before.len()], before[3..]);
        got[before.len()..].to_vec()
    };
    // 50,000 is 0xc350, and 1,000 is 0x3e8.
    let far = |len: u8| [(len - 1) << 2 | 2, 0x50, 0xc3];
    assert_eq!(copies(50_000, 4), far(4));
    assert_eq!(copies(50_000, 64), far(64));
    assert_eq!(copies(50_000, 65), [far(61), far(4)].concat());
    assert_eq!(copies(50_000, 130), [far(64), far(62), far(4)].concat());
    assert_eq!(copies(1000, 4), [3 << 5 | 1, 0xe8]);
    assert_eq!(copies(1000, 11), [3 << 5 | 7 << 2 | 1, 0xe8]);
    assert_eq!(copies(1000, 12), [11 << 2 | 2, 0xe8, 3]);
    assert_eq!(copies(2047, 5), [7 << 5 | 1 << 2 | 1, 0xff]);
    assert_eq!(copies(2048, 5), [4 << 2 | 2, 0, 8]);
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

/// Columns of numbers in no order, as most are: each like an earlier one but for its low bytes, or
/// the same as one not long before; and cut anywhere in the last few.
#[test]
fn numbers_round_trip() {
    let mut below = random(0x6a09_e667_f3bc_c909);
    for _ in 0..60 {
        let (width, kinds) = ([4, 8][below(2)], [30, 3000, 1 << 24][below(3)]);
        let again = [2, 10, 50][below(3)];
        let mut column: Vec<u8> = Vec::new();
        while column.len() < 6000 {
            let last = column.len() / width;
            if last > 0 && below(again) == 0 {
                let from = (last - 1 - below(last.min(100))) * width;
                column.extend_from_within(from..from + width);
            } else {
                let number = 0x0102_0304_0000_0000 + below(kinds) as u64;
                column.extend(&number.to_le_bytes()[..width]);
            }
        }
        for len in column.len() - 40..=column.len() {
            block(&column[..len], 1 << 14);
        }
    }
}

/// With room for less than a block takes, whatever is missing, the error says so.
#[test]
fn every_lack_of_room_is_an_error() {
    let text = b"the cat sat on the mat and the cat ran ".repeat(3);
    let text = [&text, &[7; 200][..], &text, b"and then it stopped"].concat();
    let (len, mut table) = (block(&text, 256).len(), [0; 256]);
    for room in 0..len {
        let got = compress(&text, &mut vec![0; room], &mut table);
        assert_eq!(got, Err(CompressError::OutputFull), "{room} of {len}");
    }
}

/// Bytes with nothing to find take a literal for every 64 KiB.
#[test]
fn noise_is_literals() {
    let mut below = random(0x9e37_79b9_7f4a_7c15);
    let noise: Vec<u8> = (0..70_000).map(|_| below(256) as u8).collect();
    for (len, tags) in [
        (1, 1),
        (60, 1),
        (61, 2),
        (257, 3),
        (1 << 16, 3),
        (70_000, 6),
    ] {
        let bytes_of_len = [0x80, 0x4000].iter().filter(|&&next| len >= next).count() + 1;
        let got = block(&noise[..len], 1 << 14).len();
        assert_eq!(got, bytes_of_len + len + tags, "{len}");
    }
}

/// However long nothing repeats, what does after it is found: from the next 64 KiB on at the latest.
#[test]
fn repeats_are_found_after_noise() {
    let mut below = random(0x1234_5678_9abc_def1);
    let noise: Vec<u8> = (0..60_000).map(|_| below(256) as u8).collect();
    let text: String = (0..1000)
        .map(|n| format!("{n}: the cat sat on the mat and the cat ran\n"))
        .collect();
    for (len, most) in [(2000, 2200), (60_000, 1 << 16)] {
        let got = block(&[&noise[..len], text.as_bytes()].concat(), 1 << 14).len();
        assert!(got < most + text.len() / 5, "{len}: {got}");
    }
}

/// Of a table whose length is not a power of two, as much is used as is one.
#[test]
fn a_table_of_any_length_finds_repeats() {
    let text = b"the cat sat on the mat and the cat ran ".repeat(50);
    assert_eq!(block(&text, 1023), block(&text, 512));
    assert!(block(&text, 1023).len() < text.len() / 4);
}
