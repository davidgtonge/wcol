//! PLAIN BYTE_ARRAY decode of decompressed URL pages from a hits parquet file.
//!
//! Compares production offsets-and-bytes materialization, a minimal copy of the same
//! pages, and the borrowed walker used by predicate fusion (no string-buffer copy).
//!
//! ```text
//! cargo run --release -p wcol-parquet --example plain_decode -- [file.parquet]
//! ```

#[allow(dead_code)]
#[path = "../tests/oracle/planned.rs"]
mod planned;

use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use wcol_parquet::codec::Decompressor;
use wcol_parquet::decode;
use wcol_parquet::encoding;
use wcol_parquet::encoding::Physical;
use wcol_parquet::page;
use wcol_parquet::page::Kind;

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_2m.parquet")
        });
    let file = planned::open(&path).expect("a readable parquet file");
    let leaf = file
        .plan
        .leaves
        .iter()
        .position(|l| l.name == "URL")
        .expect("URL column");
    let column = file.column_type(file.chunks(leaf).next().expect("URL chunk"));
    assert_eq!(column.physical, Physical::ByteArray);

    let mut decompressor = Decompressor::new([column.codec]).unwrap();
    let mut pages: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut compressed = 0usize;
    let mut stored_pages = 0usize;
    for chunk in file.chunks(leaf) {
        let bytes = file.chunk_bytes(chunk);
        let mut at = 0;
        while at < bytes.len() {
            let (header, header_len) = page::header(&bytes[at..], column)
                .unwrap()
                .expect("a whole page header");
            let body = &bytes[at + header_len..at + header_len + header.stored];
            compressed += body.len();
            stored_pages += 1;
            at += header_len + header.stored;
            let Kind::Data(data) = header.kind else {
                continue;
            };
            if data.encoding != encoding::Encoding::Plain {
                continue;
            }
            let mut out = vec![0u8; header.size];
            header
                .decompress(body, &mut out, &mut decompressor)
                .unwrap();
            pages.push((data.rows, out));
        }
    }
    let raw: usize = pages.iter().map(|(_, p)| p.len()).sum();
    let rows: u64 = pages.iter().map(|(r, _)| u64::from(*r)).sum();
    println!(
        "{}: URL PLAIN pages {}, {:.1} MiB compressed, {:.1} MiB raw, {rows} rows, optional {}",
        path.display(),
        pages.len(),
        compressed as f64 / 1048576.0,
        raw as f64 / 1048576.0,
        column.optional,
    );
    println!(
        "  (skipped {} non-PLAIN or dictionary pages)",
        stored_pages - pages.len()
    );

    let longest = pages
        .iter()
        .map(|(r, p)| (*r as usize, p.len()))
        .fold((0, 0), |(rows, bytes), (r, b)| (rows.max(r), bytes.max(b)));
    let mut ends = vec![0u32; longest.0];
    let mut dest = vec![0u8; longest.1];

    let production = best(|| {
        for &(n, ref page) in &pages {
            let mut at = 0;
            let mut used = 0;
            let got = encoding::plain_bytes(
                Physical::ByteArray,
                page,
                &mut at,
                page.len(),
                &mut ends[..n as usize],
                &mut dest,
                &mut used,
            )
            .unwrap();
            assert_eq!(got, n as usize);
            black_box((&ends, &dest[..used]));
        }
    });
    let borrowed = best(|| {
        let mut bytes = 0usize;
        for &(n, ref page) in &pages {
            let mut at = 0;
            decode::plain::byte_arrays(page, &mut at, page.len(), n as usize, |s| {
                bytes += s.len();
            })
            .unwrap();
            black_box(bytes);
        }
    });
    let reference = best(|| {
        for &(n, ref page) in &pages {
            let mut at = 0;
            let mut used = 0;
            for end in &mut ends[..n as usize] {
                let len = u32::from_le_bytes(page[at..at + 4].try_into().unwrap()) as usize;
                at += 4;
                dest[used..used + len].copy_from_slice(&page[at..at + len]);
                used += len;
                at += len;
                *end = used as u32;
            }
            black_box((&ends, &dest[..used]));
        }
    });

    let ms = |d: std::time::Duration| d.as_secs_f64() * 1e3;
    let gb = |d: std::time::Duration| raw as f64 / d.as_secs_f64() / 1e9;
    println!(
        "  production plain_bytes     {:>6.1} ms  {:.2} GB/s raw",
        ms(production),
        gb(production)
    );
    println!(
        "  borrowed byte_arrays walk  {:>6.1} ms  {:.2} GB/s raw  vs production {:.2}×",
        ms(borrowed),
        gb(borrowed),
        production.as_secs_f64() / borrowed.as_secs_f64()
    );
    println!(
        "  reference copy             {:>6.1} ms  {:.2} GB/s raw  vs production {:.2}×",
        ms(reference),
        gb(reference),
        production.as_secs_f64() / reference.as_secs_f64()
    );
}

fn best(mut body: impl FnMut()) -> std::time::Duration {
    let mut best = std::time::Duration::MAX;
    for _ in 0..5 {
        let t0 = Instant::now();
        body();
        best = best.min(t0.elapsed());
    }
    best
}
