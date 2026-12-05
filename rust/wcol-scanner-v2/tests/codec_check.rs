//! Every compressed page of the test files (Snappy and gzip) decompresses to exactly what the
//! engine's `inflate_page_body` gives, whole, and given in pieces of random sizes.

// Only the file loader is used here; the rest serves the oracle tests.
#[allow(dead_code)]
#[path = "oracle/engine.rs"]
mod engine;

use std::path::PathBuf;

use compact_parquet_thrift::pages::{ColumnSpec, Physical};
use compact_parquet_thrift::parquet::page_header;
use wcol_engine::formats::parquet::{inflate_page_body, PageScratch};
use wcol_scanner_v2::codec::{Codec, Decompressor};

fn physical(code: i32, width: i32) -> Physical {
    match code {
        0 => Physical::Boolean,
        1 => Physical::Int32,
        2 => Physical::Int64,
        4 => Physical::Float,
        5 => Physical::Double,
        6 => Physical::ByteArray,
        _ => Physical::FixedByteArray(width as u32),
    }
}

#[test]
fn every_compressed_page_matches_the_engine() {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let files = [
        here.join("../../data/hits_subset_500k.parquet"),
        here.join("tests/fixtures/nulls_v1.parquet"),
        here.join("tests/fixtures/nulls_gzip.parquet"),
        here.join("../../tests/fixtures/flat.parquet"),
        here.join("../../tests/fixtures/legacy_encodings.parquet"),
    ];
    let (mut pages, mut gzip, mut pieces) = (0, 0, 0);
    let mut decompressor = Decompressor::default();
    let mut rng = 0x5eed_u64;
    let mut below = |n: usize| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        (rng % n as u64) as usize
    };
    for path in files {
        let file = engine::open(&path).unwrap();
        for chunk in file.plan.chunks.iter().filter(|c| matches!(c.codec, 1 | 2)) {
            let codec = Codec::from_code(chunk.codec).unwrap();
            let leaf = &file.plan.leaves[chunk.leaf as usize];
            let mut spec = ColumnSpec::flat(physical(leaf.physical, leaf.type_length), chunk.codec);
            // The hits subset has a 28 MB `Title` page: lift the engine's 16 MiB default.
            spec.max_page_bytes = usize::MAX;
            if leaf.max_def == 1 {
                spec = spec.optional();
            }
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
                let mut scratch = PageScratch {
                    codec_cap: usize::MAX,
                };
                let spec = match header.page_type {
                    Some(2) => spec,
                    _ => spec.with_dictionary(u32::MAX),
                };
                let engine = inflate_page_body(header, spec, chunk.codec, body, &mut scratch)
                    .unwrap_or_else(|e| {
                        panic!("{} {}: {e:?} {header:?}", path.display(), leaf.name)
                    });
                let place = || {
                    format!(
                        "{} {} row group {}",
                        path.display(),
                        leaf.name,
                        chunk.row_group
                    )
                };
                let mut v2 = vec![0; header.uncompressed_size.unwrap() as usize];
                decompressor.decompress(codec, body, &mut v2).unwrap();
                assert_eq!(v2, engine, "{}", place());
                // Again in pieces, most short enough to cut headers and elements.
                v2.fill(0);
                decompressor.start(codec);
                let mut rest = body;
                while !rest.is_empty() {
                    let most = [8, 100, 5000, 1 << 16][below(4)];
                    let (piece, after) = rest.split_at((1 + below(most)).min(rest.len()));
                    decompressor.feed(piece, &mut v2).unwrap();
                    (rest, pieces) = (after, pieces + 1);
                }
                decompressor.finish(&v2).unwrap();
                assert_eq!(v2, engine, "{} in pieces", place());
                pages += 1;
                gzip += usize::from(codec == Codec::Gzip);
            }
        }
    }
    println!("{pages} pages, {gzip} gzip, {pieces} pieces");
    assert!(
        pages > 500 && gzip > 50 && pieces > 8000,
        "only {pages} pages compared, {gzip} of them gzip, in {pieces} pieces"
    );
}
