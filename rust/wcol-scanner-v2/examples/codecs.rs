//! Decompression of every compressed page of a file (by default the hits subset), Snappy or
//! gzip: v2's decoder against the engine's `inflate_page_body`, best of 5 runs each,
//! alternating.
//!
//! ```text
//! cargo run --release --example codecs --config 'profile.release.lto="fat"' \
//!     --config 'profile.release.codegen-units=1' [-- file.parquet]
//! ```

// Only the file loader is used here; the rest serves the oracle tests.
#[allow(dead_code)]
#[path = "../tests/oracle/engine.rs"]
mod engine;

use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use compact_parquet_thrift::pages::{ColumnSpec, Physical};
use compact_parquet_thrift::parquet::{page_header, PageHeader};
use wcol_engine::formats::parquet::{inflate_page_body, PageScratch};
use wcol_scanner_v2::codec::{Codec, Decompressor};

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
        });
    let file = engine::open(&path).expect("a readable parquet file");
    // V1 data and dictionary pages of compressed chunks: their codec, header and body.
    let mut pages: Vec<(i32, PageHeader, &[u8])> = Vec::new();
    for chunk in file.plan.chunks.iter().filter(|c| matches!(c.codec, 1 | 2)) {
        let bytes = file.chunk_bytes(chunk);
        let mut at = 0;
        while at < bytes.len() {
            let (header, len) = page_header(&bytes[at..]).unwrap();
            let body_len = header.compressed_size.unwrap() as usize;
            if matches!(header.page_type, Some(0 | 2)) {
                pages.push((chunk.codec, header, &bytes[at + len..at + len + body_len]));
            }
            at += len + body_len;
        }
    }
    let largest = pages
        .iter()
        .map(|(_, h, _)| h.uncompressed_size.unwrap() as usize)
        .max()
        .unwrap();
    let (compressed, raw): (usize, usize) = pages
        .iter()
        .map(|(_, h, b)| (b.len(), h.uncompressed_size.unwrap() as usize))
        .fold((0, 0), |(c, r), (b, u)| (c + b, r + u));
    println!(
        "{}: {} compressed pages, {:.1} MiB compressed, {:.1} MiB raw, largest page {:.1} MiB",
        path.display(),
        pages.len(),
        compressed as f64 / 1048576.0,
        raw as f64 / 1048576.0,
        largest as f64 / 1048576.0
    );
    let mut out = vec![0u8; largest];
    let spec = ColumnSpec {
        max_page_bytes: usize::MAX,
        ..ColumnSpec::flat(Physical::ByteArray, 1)
    };
    let mut scratch = PageScratch {
        codec_cap: usize::MAX,
    };
    let (mut v2, mut engine) = (Duration::MAX, Duration::MAX);
    let mut decompressor = Decompressor::default();
    for _ in 0..5 {
        let start = Instant::now();
        for (codec, header, body) in &pages {
            let n = header.uncompressed_size.unwrap() as usize;
            let codec = Codec::from_code(*codec).unwrap();
            decompressor.decompress(codec, body, &mut out[..n]).unwrap();
            black_box(&out);
        }
        v2 = v2.min(start.elapsed());
        let start = Instant::now();
        for (codec, header, body) in &pages {
            let spec = ColumnSpec {
                codec: *codec,
                ..spec
            };
            let spec = match header.page_type {
                Some(2) => spec,
                _ => spec.with_dictionary(u32::MAX),
            };
            black_box(inflate_page_body(*header, spec, *codec, body, &mut scratch).unwrap());
        }
        engine = engine.min(start.elapsed());
    }
    let rate = |t: Duration| raw as f64 / t.as_secs_f64() / 1e9;
    println!(
        "v2      {:>7.1} ms  {:.2} GB/s raw",
        v2.as_secs_f64() * 1e3,
        rate(v2)
    );
    println!(
        "engine  {:>7.1} ms  {:.2} GB/s raw",
        engine.as_secs_f64() * 1e3,
        rate(engine)
    );
}
