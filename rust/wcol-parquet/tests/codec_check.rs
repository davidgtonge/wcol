//! Every compressed page of the test files (Snappy, gzip and ZSTD) decompresses to the same bytes
//! whole and given in pieces of random sizes; a gzip page to what flate2 gives, and a ZSTD page
//! to what libzstd's one-shot decoder gives. That a Snappy page's bytes are right is checked by
//! the values decoded from them (`page_check`).

// Only the file loader is used here; the rest serves the oracle tests.
#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "oracle/planned.rs"]
mod planned;

use std::io::Read;
use std::path::PathBuf;

use compact_parquet_thrift::parquet::page_header;
use wcol_parquet::internals::codec::Decompressor;
use wcol_parquet::Codec;

#[test]
fn every_compressed_page_decompresses_the_same_whole_and_in_pieces() {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let files = [
        here.join("../../data/hits_subset_500k.parquet"),
        here.join("tests/fixtures/nulls_v1.parquet"),
        here.join("tests/fixtures/nulls_gzip.parquet"),
        here.join("tests/fixtures/nulls_zstd.parquet"),
        here.join("../../tests/fixtures/flat.parquet"),
        here.join("../../tests/fixtures/legacy_encodings.parquet"),
    ];
    let (mut pages, mut gzip, mut zstd, mut pieces) = (0, 0, 0, 0);
    let mut decompressor = Decompressor::new([Codec::Zstd]).unwrap();
    let mut rng = 0x5eed_u64;
    let mut below = |n: usize| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        (rng % n as u64) as usize
    };
    for path in files {
        let file = planned::open(&path).unwrap();
        for chunk in file
            .plan
            .chunks
            .iter()
            .filter(|c| matches!(c.pages.codec, 1 | 2 | 6))
        {
            let codec = Codec::from_code(chunk.pages.codec).unwrap();
            let leaf = &file.plan.leaves[chunk.leaf as usize];
            let bytes = file.chunk_bytes(chunk);
            let mut at = 0;
            while at < bytes.len() {
                let (header, len) = page_header(&bytes[at..]).unwrap();
                let body_len = header.compressed_size.unwrap() as usize;
                let body = &bytes[at + len..at + len + body_len];
                at += len + body_len;
                // V1 data pages and dictionary pages are compressed whole.
                if !matches!(header.page_type, Some(0 | 2)) {
                    continue;
                }
                let place = || {
                    format!(
                        "{} {} row group {}",
                        path.display(),
                        leaf.name,
                        chunk.row_group
                    )
                };
                let mut whole = vec![0; header.uncompressed_size.unwrap() as usize];
                decompressor.decompress(codec, body, &mut whole).unwrap();
                if codec == Codec::Gzip {
                    let mut flate2 = Vec::new();
                    flate2::read::GzDecoder::new(body)
                        .read_to_end(&mut flate2)
                        .unwrap();
                    assert_eq!(whole, flate2, "{}", place());
                }
                if codec == Codec::Zstd {
                    let mut libzstd = Vec::with_capacity(whole.len());
                    zstd_safe::decompress(&mut libzstd, body).unwrap();
                    assert_eq!(whole, libzstd, "{}", place());
                }
                // Again in pieces, most short enough to cut headers and elements.
                let mut reassembled = vec![0; whole.len()];
                decompressor.start(codec);
                let mut rest = body;
                while !rest.is_empty() {
                    let most = [8, 100, 5000, 1 << 16][below(4)];
                    let (piece, after) = rest.split_at((1 + below(most)).min(rest.len()));
                    decompressor.feed(piece, &mut reassembled).unwrap();
                    (rest, pieces) = (after, pieces + 1);
                }
                decompressor.finish(&reassembled).unwrap();
                assert_eq!(reassembled, whole, "{} in pieces", place());
                pages += 1;
                gzip += usize::from(codec == Codec::Gzip);
                zstd += usize::from(codec == Codec::Zstd);
            }
        }
    }
    let counts = format!("{pages} pages, {gzip} gzip, {zstd} ZSTD, in {pieces} pieces");
    println!("{counts}");
    assert!(
        pages > 500 && gzip > 50 && zstd > 50 && pieces > 8000,
        "{counts}"
    );
}
