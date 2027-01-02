use super::*;

/// A Snappy block of `len` uncompressed bytes made of `elements`.
fn block(len: usize, elements: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut v = len as u64;
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
    out.extend(elements.concat());
    out
}

/// A literal element, using the tag for up to 60 bytes and `extra` length bytes past it.
fn literal(bytes: &[u8], extra: usize) -> Vec<u8> {
    let n = bytes.len() - 1;
    let mut out = match extra {
        0 => vec![(n as u8) << 2],
        k => {
            let mut t = vec![((59 + k) as u8) << 2];
            t.extend(&(n as u32).to_le_bytes()[..k]);
            t
        }
    };
    out.extend(bytes);
    out
}

/// A copy element with a 1-, 2- or 4-byte offset.
fn copy(len: usize, offset: usize, width: usize) -> Vec<u8> {
    match width {
        1 => vec![
            (((offset >> 8) as u8) << 5) | (((len - 4) as u8) << 2) | 1,
            offset as u8,
        ],
        2 => [
            vec![(((len - 1) as u8) << 2) | 2],
            (offset as u16).to_le_bytes().to_vec(),
        ]
        .concat(),
        _ => [
            vec![(((len - 1) as u8) << 2) | 3],
            (offset as u32).to_le_bytes().to_vec(),
        ]
        .concat(),
    }
}

/// What a copy produces, a byte at a time.
fn reference(out: &mut Vec<u8>, len: usize, offset: usize) {
    for _ in 0..len {
        out.push(out[out.len() - offset]);
    }
}

#[test]
fn literals_of_every_length_form_decompress() {
    let data: Vec<u8> = (0..300u32).map(|i| (i * 7) as u8).collect();
    for (n, extra) in [(1, 0), (60, 0), (61, 1), (256, 2), (300, 3), (300, 4)] {
        let input = block(n, &[literal(&data[..n], extra)]);
        let mut out = vec![0; n];
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
            Ok(()),
            "{n}, {extra}"
        );
        assert_eq!(out, &data[..n]);
    }
}

#[test]
fn copies_repeat_earlier_output_with_any_overlap() {
    let seed = b"abcdefghij".to_vec();
    for width in [1, 2, 4] {
        for (len, offset) in [
            (4, 10),
            (11, 10),
            (4, 1),
            (64, 1),
            (9, 2),
            (12, 3),
            (40, 7),
            (8, 8),
        ] {
            if width == 1 && !(4..=11).contains(&len) {
                continue;
            }
            let input = block(10 + len, &[literal(&seed, 0), copy(len, offset, width)]);
            let mut want = seed.clone();
            reference(&mut want, len, offset);
            let mut out = vec![0; want.len()];
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
                Ok(())
            );
            assert_eq!(out, want, "len {len}, offset {offset}, width {width}");
        }
    }
}

/// A short literal or copy is moved a whole piece at a time only where the piece stays
/// within the page: pages of every length up to 40 ending in each. One-byte literals
/// leave more input than output, all the way to the page's end.
#[test]
fn pieces_never_run_past_the_page() {
    let data: Vec<u8> = (0..64u32).map(|i| (i * 13 + 1) as u8).collect();
    for n in 1..=40 {
        let ones: Vec<Vec<u8>> = data[..n].iter().map(|&b| literal(&[b], 0)).collect();
        let mut out = vec![0; n];
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &block(n, &ones), &mut out),
            Ok(()),
            "{n} one-byte literals"
        );
        assert_eq!(out, &data[..n], "{n} one-byte literals");
        let len = n + 3;
        let input = block(20 + len, &[literal(&data[..20], 0), copy(len, 20, 2)]);
        let mut want = data[..20].to_vec();
        reference(&mut want, len, 20);
        let mut out = vec![0; want.len()];
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
            Ok(()),
            "a copy of {len}"
        );
        assert_eq!(out, want, "a copy of {len}");
    }
}

/// Every way a copy moves (one or two pieces of 32, a value over and over, pieces of 16 or 8, a
/// pattern doubled, exactly) for every offset up to 64 and every length, each meeting the
/// page's end: 0 to 80 one-byte literals after it. These leave more input than page, so from 39
/// on the copy has the input to move in pieces, and only the page's end decides.
#[test]
fn copies_of_every_offset_and_length_meet_the_page_end() {
    let data: Vec<u8> = (0..80u32).map(|i| (i * 13 + 1) as u8).collect();
    for offset in 1..=64 {
        for len in 1..=64 {
            for after in 0..=80 {
                let mut want = data[..64].to_vec();
                reference(&mut want, len, offset);
                want.extend(&data[..after]);
                let mut elements = vec![literal(&data[..64], 1), copy(len, offset, 2)];
                elements.extend(data[..after].iter().map(|&b| literal(&[b], 0)));
                let mut out = vec![0; want.len()];
                assert_eq!(
                    Decompressor::default().decompress(
                        Codec::Snappy,
                        &block(want.len(), &elements),
                        &mut out
                    ),
                    Ok(()),
                    "offset {offset}, len {len}, {after} after"
                );
                assert_eq!(out, want, "offset {offset}, len {len}, {after} after");
            }
        }
    }
}

/// With room for whole pieces before the page's end and the input's, every literal of up to
/// 64 bytes and every copy of every length up to 64 from every offset up to 80, in each
/// width, moves as a byte at a time would: copies that overlap what they write and copies
/// that do not, either side of a piece's 32 bytes; the page whole, and fed in pieces.
#[test]
fn elements_with_room_move_in_pieces() {
    let data: Vec<u8> = (0..256u32).map(|i| (i * 13 + 1) as u8).collect();
    let (mut elements, mut want) = (vec![literal(&data[..200], 1)], data[..200].to_vec());
    for len in 1..=64 {
        elements.push(literal(&data[..len], usize::from(len > 60)));
        want.extend(&data[..len]);
        for offset in 1..=80 {
            for width in [1, 2, 4] {
                if width == 1 && !(4..=11).contains(&len) {
                    continue;
                }
                elements.push(copy(len, offset, width));
                reference(&mut want, len, offset);
            }
        }
    }
    // Room after the last copy.
    elements.push(literal(&data[..100], 1));
    want.extend(&data[..100]);
    let input = block(want.len(), &elements);
    let mut out = vec![0; want.len()];
    assert_eq!(
        Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
        Ok(())
    );
    assert_eq!(out, want);
    for step in [1, 97, 4093] {
        let cuts: Vec<usize> = (step..input.len()).step_by(step).collect();
        let got = in_pieces(Codec::Snappy, &input, &cuts, want.len());
        assert_eq!(got.as_ref(), Ok(&want), "pieces of {step}");
    }
}

/// Forty literals and copies in turn, as numbers like an earlier one but for their low bytes
/// are: of few enough bytes to move as one word, and a few more; from every offset up to 24, and
/// one of two bytes; in each width; up to the page's end, and with room after; whole, and fed in
/// pieces.
#[test]
fn literals_and_copies_in_turn_decompress() {
    let data: Vec<u8> = (0..300u32).map(|i| ((i * i * 31) >> 3) as u8).collect();
    let copies = (1..=10).flat_map(|len| (1..=24).chain([300]).map(move |offset| (len, offset)));
    for (low, (len, offset)) in (1..=5).flat_map(|low| copies.clone().map(move |c| (low, c))) {
        for (width, after) in [(1, 1), (1, 100), (2, 1), (2, 100), (4, 100)] {
            if width == 1 && len < 4 {
                continue;
            }
            let (mut elements, mut want) = (vec![literal(&data, 2)], data.clone());
            for i in 0..40 {
                elements.extend([literal(&data[i..i + low], 0), copy(len, offset, width)]);
                want.extend(&data[i..i + low]);
                reference(&mut want, len, offset);
            }
            elements.push(literal(&data[..after], 1));
            want.extend(&data[..after]);
            let input = block(want.len(), &elements);
            let cuts: Vec<usize> = (61..input.len()).step_by(61).collect();
            for cuts in [&[][..], &cuts] {
                assert_eq!(
                    in_pieces(Codec::Snappy, &input, cuts, want.len()).as_ref(),
                    Ok(&want),
                    "{low} bytes, then {len} from {offset} back, width {width}, {after} after"
                );
            }
        }
    }
}

/// A Snappy block of `size` bytes decoded a byte at a time, as the format says; `None` if it
/// is corrupt or of another size.
fn decode_slowly(input: &[u8], size: usize) -> Option<Vec<u8>> {
    let mut input = input.iter().copied();
    let (mut declared, mut shift) = (0u64, 0);
    loop {
        let byte = input.next()?;
        if shift == 28 && byte > 0xf {
            return None;
        }
        declared |= u64::from(byte & 0x7f) << shift;
        shift += 7;
        if byte < 0x80 {
            break;
        }
    }
    let mut out = Vec::new();
    let mut le =
        |n: usize| (0..n).try_fold(0, |v, k| Some(v | usize::from(input.next()?) << (8 * k)));
    while let Some(tag) = le(1) {
        let (len, offset) = match tag & 3 {
            0 if tag >> 2 < 60 => (1 + (tag >> 2), 0),
            0 => (1 + le((tag >> 2) - 59)?, 0),
            1 => (4 + (tag >> 2 & 7), (tag >> 5) << 8 | le(1)?),
            2 => (1 + (tag >> 2), le(2)?),
            _ => (1 + (tag >> 2), le(4)?),
        };
        if out.len() + len > size {
            return None;
        }
        if tag & 3 == 0 {
            for _ in 0..len {
                out.push(le(1)? as u8);
            }
        } else if offset == 0 || offset > out.len() {
            return None;
        } else {
            reference(&mut out, len, offset);
        }
    }
    (declared == size as u64 && out.len() == size).then_some(out)
}

/// Random pages of literals in every form and copies in every width, near and far, short and
/// long, overlapping what they write or not, decompress as a byte at a time would: whole,
/// into a page holding other bytes, and fed in random pieces. With a few bytes changed at
/// random, each is rejected exactly when it is corrupt, and decompresses as a byte at a time
/// would otherwise.
#[test]
fn random_pages_decompress_as_a_byte_at_a_time() {
    let mut rng = crate::testing::Rng(0x2545_f491_4f6c_dd1d);
    let mut below = |n: usize| rng.below(n as u64) as usize;
    for _ in 0..500 {
        let size = 1 + below(3000);
        let (mut elements, mut want) = (Vec::new(), Vec::new());
        while want.len() < size {
            if want.is_empty() || below(3) == 0 {
                let longest = [16, 64, 300][below(3)];
                let len = 1 + below(longest);
                let bytes: Vec<u8> = (0..len).map(|_| below(256) as u8).collect();
                let least = [0, 1, 2][usize::from(len > 60) + usize::from(len > 256)];
                elements.push(literal(&bytes, least + below(5 - least)));
                want.extend(bytes);
            } else {
                let width = [1, 2, 4][below(3)];
                let len = if width == 1 {
                    4 + below(8)
                } else {
                    1 + below(64)
                };
                let farthest = [8, 40, 70, 2047][below(4)];
                let offset = 1 + below(farthest.min(want.len()));
                elements.push(copy(len, offset, width));
                reference(&mut want, len, offset);
            }
        }
        let mut input = block(want.len(), &elements);
        let mut out = vec![0xa5; want.len()];
        let got = Decompressor::default().decompress(Codec::Snappy, &input, &mut out);
        assert_eq!((got, &out), (Ok(()), &want));
        let mut cuts: Vec<usize> = (0..4).map(|_| below(input.len())).collect();
        cuts.sort_unstable();
        assert_eq!(
            in_pieces(Codec::Snappy, &input, &cuts, want.len()).as_ref(),
            Ok(&want)
        );
        for _ in 0..1 + below(3) {
            let at = below(input.len());
            input[at] = below(256) as u8;
        }
        let slowly = decode_slowly(&input, want.len());
        let got = Decompressor::default().decompress(Codec::Snappy, &input, &mut out);
        assert_eq!(got.ok().map(|()| &out), slowly.as_ref());
        let got = in_pieces(Codec::Snappy, &input, &cuts, want.len());
        assert_eq!(got.ok(), slowly);
    }
}

/// Copies from before the page or of offset 0, and a literal longer than the page, are
/// errors with room for whole pieces too, and so are such copies among literals and copies in
/// turn.
#[test]
fn corrupt_elements_with_room_are_rejected() {
    let tail = literal(&[1; 100], 1);
    for offset in [0, 9 + 20 * 8 + 2, 9 + 20 * 8 + 8] {
        let mut elements = vec![literal(&[7; 9], 0)];
        for _ in 0..20 {
            elements.extend([literal(&[1], 0), copy(7, 8, 2)]);
        }
        elements.extend([literal(&[1], 0), copy(7, offset, 2), tail.clone()]);
        let size = 9 + 21 * 8 + 100;
        assert_eq!(
            Decompressor::default().decompress(
                Codec::Snappy,
                &block(size, &elements),
                &mut vec![0; size]
            ),
            Err(Malformed::Snappy),
            "{offset} back"
        );
    }
    for (seed, element, why) in [
        (100, copy(4, 0, 2), "offset 0"),
        (100, copy(4, 101, 2), "offset before the start"),
        (100, copy(40, 101, 4), "a long copy before the start"),
        (20, copy(40, 21, 2), "an overlapping copy before the start"),
        (100, literal(&[3; 300], 2), "literal past the end"),
    ] {
        let seed = literal(&vec![7; seed], 1);
        let input = block(304, &[seed, element, tail.clone()]);
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut [0; 304]),
            Err(Malformed::Snappy),
            "{why}"
        );
    }
}

#[test]
fn corrupt_blocks_are_rejected() {
    let seed = literal(b"abcd", 0);
    let cases = [
        (
            block(8, &[seed.clone(), copy(4, 0, 2)]),
            Malformed::Snappy,
            "offset 0",
        ),
        (
            block(8, &[seed.clone(), copy(4, 5, 2)]),
            Malformed::Snappy,
            "offset before the start",
        ),
        (
            block(6, &[seed.clone(), copy(4, 4, 2)]),
            Malformed::Snappy,
            "copy past the end",
        ),
        (
            block(3, std::slice::from_ref(&seed)),
            Malformed::Snappy,
            "literal past the end",
        ),
        (
            block(9, &[seed.clone(), copy(4, 4, 2)]),
            Malformed::Truncated,
            "output short of its length",
        ),
    ];
    for (input, want, why) in cases {
        let len = usize::from(input[0]);
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut vec![0; len]),
            Err(want),
            "{why}"
        );
    }
    let input = block(8, &[seed, copy(4, 4, 2)]);
    assert_eq!(
        Decompressor::default().decompress(Codec::Snappy, &input, &mut [0; 7]),
        Err(Malformed::PageSize),
        "declared longer than the page"
    );
    let exact = block(4, &[literal(b"abcd", 0)]);
    assert_eq!(
        Decompressor::default().decompress(Codec::Snappy, &exact, &mut [0; 5]),
        Err(Malformed::PageSize),
        "declared shorter than the page"
    );
    assert_eq!(
        Decompressor::default().decompress(Codec::Uncompressed, b"abc", &mut [0; 2]),
        Err(Malformed::PageSize)
    );
}

#[test]
fn every_truncation_fails() {
    let data: Vec<u8> = (0..200u32).map(|i| (i % 13) as u8).collect();
    let input = block(270, &[literal(&data, 2), copy(30, 13, 2), copy(40, 7, 4)]);
    let mut out = vec![0; 270];
    assert_eq!(
        Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
        Ok(())
    );
    for end in 0..input.len() {
        assert!(
            Decompressor::default()
                .decompress(Codec::Snappy, &input[..end], &mut out)
                .is_err(),
            "{end} bytes"
        );
    }
}

/// Decompress `input` fed in the pieces that `cuts` (positions in it, ascending) make.
pub(super) fn in_pieces(
    codec: Codec,
    input: &[u8],
    cuts: &[usize],
    len: usize,
) -> Result<Vec<u8>, Malformed> {
    let mut out = vec![0; len];
    let mut d = Decompressor::new([codec]).unwrap();
    d.start(codec);
    let mut from = 0;
    for &cut in cuts.iter().chain([&input.len()]) {
        d.feed(&input[from..cut], &mut out)?;
        from = cut;
    }
    d.finish(&out)?;
    Ok(out)
}

/// Small pages of each codec, with every Snappy element form, every gzip header field, and
/// every part of a ZSTD frame: its header with the content size, a compressed block, a raw
/// one and a repeated byte, and a checksum.
fn small_pages() -> Vec<(Codec, Vec<u8>, Vec<u8>)> {
    let data: Vec<u8> = (0..400u32).map(|i| (i % 13) as u8).collect();
    let mut want = data[..200].to_vec();
    reference(&mut want, 30, 13);
    reference(&mut want, 9, 1);
    reference(&mut want, 40, 7);
    reference(&mut want, 5, 200);
    let elements = [
        literal(&data[..3], 0),
        literal(&data[3..70], 1),
        literal(&data[70..200], 4),
        copy(30, 13, 2),
        copy(9, 1, 1),
        copy(40, 7, 4),
        copy(5, 200, 2),
    ];
    let snappy = block(want.len(), &elements);
    vec![
        (Codec::Snappy, snappy, want),
        #[cfg(feature = "gzip")]
        (
            Codec::Gzip,
            gzip::tests::with_header_crc(&data),
            data.clone(),
        ),
        #[cfg(feature = "zstd")]
        {
            let (frame, page) = zstd::tests::every_block_kind();
            (Codec::Zstd, frame, page)
        },
        (Codec::Uncompressed, data.clone(), data),
    ]
}

#[test]
fn pages_decompress_from_pieces_cut_anywhere() {
    for (codec, input, want) in small_pages() {
        let n = input.len();
        for cut in 0..=n {
            let out = in_pieces(codec, &input, &[cut], want.len());
            assert_eq!(out.as_ref(), Ok(&want), "{codec:?} cut at {cut}");
        }
        let every: Vec<usize> = (1..n).collect();
        assert_eq!(
            in_pieces(codec, &input, &every, want.len()),
            Ok(want.clone())
        );
        // Cut short anywhere, a byte at a time: an error, never a panic.
        for end in 0..n {
            let cuts: Vec<usize> = (1..end).collect();
            let short = in_pieces(codec, &input[..end], &cuts, want.len());
            assert!(short.is_err(), "{codec:?} {end} bytes");
        }
    }
}

#[test]
fn only_decoded_codecs_have_a_codec() {
    let codes: Vec<_> = (-1..=8).map(Codec::from_code).collect();
    let mut want = vec![None; 10];
    (want[1], want[2]) = (Some(Codec::Uncompressed), Some(Codec::Snappy));
    want[3] = Some(Codec::Gzip);
    want[7] = Some(Codec::Zstd);
    assert_eq!(codes, want);
    for codec in codes.into_iter().flatten() {
        assert_eq!(Codec::from_code(codec.code()), Some(codec));
    }
    assert_eq!(Codec::Gzip.decodes(), cfg!(feature = "gzip"));
    assert_eq!(Codec::Zstd.decodes(), cfg!(feature = "zstd"));
}
