use wcol_snappy::{compress, max_compressed_len};

use super::*;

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

/// Small pages of each codec, with Snappy literals and copies, every gzip header field, and every
/// part of a ZSTD frame: its header with the content size, a compressed block, a raw
/// one and a repeated byte, and a checksum.
fn small_pages() -> Vec<(Codec, Vec<u8>, Vec<u8>)> {
    let data: Vec<u8> = (0..400u32).map(|i| (i % 13) as u8).collect();
    let mut snappy = vec![0; max_compressed_len(data.len())];
    let len = compress(&data, &mut snappy, &mut [0; 64]).unwrap();
    snappy.truncate(len);
    vec![
        (Codec::Snappy, snappy, data.clone()),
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

/// What is wrong with a Snappy block is what is wrong with its page.
#[test]
fn corrupt_snappy_pages_are_rejected() {
    for (input, why) in [
        (&[0xff; 5][..], Malformed::Varint),
        (&[3, 2 << 2, 1, 2, 3], Malformed::PageSize),
        (&[4, 0, 1, 2 << 2 | 2, 2, 0], Malformed::Snappy),
        (&[4, 3 << 2, 1, 2, 3], Malformed::Truncated),
        (&[4, 2 << 2, 1, 2, 3], Malformed::Truncated),
    ] {
        let got = Decompressor::default().decompress(Codec::Snappy, input, &mut [0; 4]);
        assert_eq!(got, Err(why), "{input:?}");
    }
}

#[test]
fn an_uncompressed_page_has_its_size() {
    for (input, want) in [
        (&b"abc"[..], Err(Malformed::PageSize)),
        (b"ab", Ok(())),
        (b"a", Err(Malformed::Truncated)),
    ] {
        let got = Decompressor::default().decompress(Codec::Uncompressed, input, &mut [0; 2]);
        assert_eq!(got, want, "{input:?}");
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
