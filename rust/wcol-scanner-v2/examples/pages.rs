//! Page sizes of a file (by default the hits subset), for sizing page memory: each column's
//! largest page, and the most page memory a scan in batches holds at once when every column
//! keeps the page its next row is in.
//!
//! ```text
//! cargo run --release --example pages [-- file.parquet [batch rows]]
//! ```

// Only the file loader is used here; the rest serves the oracle tests.
#[allow(dead_code)]
#[path = "../tests/oracle/engine.rs"]
mod engine;

use std::path::PathBuf;

use compact_parquet_thrift::parquet::page_header;

/// One data page of a column: the rows it covers and its sizes.
struct Page {
    first_row: u64,
    rows: u64,
    compressed: usize,
    raw: usize,
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / 1048576.0
}

fn main() {
    let mut args = std::env::args().skip(1);
    let path = args.next().map(PathBuf::from).unwrap_or_else(|| {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
    });
    let batch: u64 = args
        .next()
        .map_or(32_768, |b| b.parse().expect("batch rows"));
    let file = engine::open(&path).expect("a readable parquet file");
    // Each column's data pages in row order, and its largest dictionary page.
    let columns = file.plan.leaves.len();
    let mut pages: Vec<Vec<Page>> = (0..columns).map(|_| Vec::new()).collect();
    let mut dictionaries = vec![0usize; columns];
    let mut group_start = 0u64;
    let mut last_group = u32::MAX;
    for chunk in &file.plan.chunks {
        if chunk.row_group != last_group && last_group != u32::MAX {
            group_start += file
                .plan
                .chunks
                .iter()
                .find(|c| c.row_group == last_group)
                .unwrap()
                .rows as u64;
        }
        last_group = chunk.row_group;
        let bytes = file.chunk_bytes(chunk);
        let (mut at, mut row) = (0, group_start);
        while at < bytes.len() {
            let (header, len) = page_header(&bytes[at..]).unwrap();
            let compressed = header.compressed_size.unwrap() as usize;
            let raw = header.uncompressed_size.unwrap() as usize;
            at += len + compressed;
            match header.page_type {
                Some(2) => {
                    dictionaries[chunk.leaf as usize] = dictionaries[chunk.leaf as usize].max(raw)
                }
                _ => {
                    // Flat columns: values, NULLs included, are rows.
                    let rows = header
                        .data_v1_num_values
                        .or(header.data_v2.and_then(|v| v.num_rows))
                        .unwrap() as u64;
                    pages[chunk.leaf as usize].push(Page {
                        first_row: row,
                        rows,
                        compressed,
                        raw,
                    });
                    row += rows;
                }
            }
        }
    }
    println!(
        "{}: {} rows, {} columns, batches of {batch} rows",
        path.display(),
        file.plan.rows,
        columns
    );
    println!(
        "{:<24} {:>6} {:>10} {:>10} {:>10}",
        "column", "pages", "max raw", "max comp", "max dict"
    );
    let mut order: Vec<usize> = (0..columns).collect();
    order.sort_by_key(|&c| std::cmp::Reverse(pages[c].iter().map(|p| p.raw).max().unwrap_or(0)));
    for &c in order.iter().take(12) {
        let raw = pages[c].iter().map(|p| p.raw).max().unwrap_or(0);
        let comp = pages[c].iter().map(|p| p.compressed).max().unwrap_or(0);
        println!(
            "{:<24} {:>6} {:>9.2}M {:>9.2}M {:>9.2}M",
            file.plan.leaves[c].name,
            pages[c].len(),
            mib(raw),
            mib(comp),
            mib(dictionaries[c])
        );
    }
    let sum_max = |f: fn(&Page) -> usize| -> usize {
        pages
            .iter()
            .map(|p| p.iter().map(f).max().unwrap_or(0))
            .sum()
    };
    // Walk the rows a batch at a time: each column holds the page each batch's rows fall in,
    // which for a batch crossing a page boundary is both pages.
    let (mut peak_raw, mut peak_comp) = (0usize, 0usize);
    let mut start = 0;
    while start < file.plan.rows as u64 {
        let end = (start + batch).min(file.plan.rows as u64);
        let held = |f: fn(&Page) -> usize| -> usize {
            pages
                .iter()
                .map(|p| {
                    p.iter()
                        .filter(|pg| pg.first_row < end && pg.first_row + pg.rows > start)
                        .map(f)
                        .sum::<usize>()
                })
                .sum()
        };
        peak_raw = peak_raw.max(held(|p| p.raw));
        peak_comp = peak_comp.max(held(|p| p.compressed));
        start = end;
    }
    println!();
    println!(
        "every column's largest page at once: {:.1} MiB raw, {:.1} MiB compressed",
        mib(sum_max(|p| p.raw)),
        mib(sum_max(|p| p.compressed))
    );
    println!(
        "most held by a batched scan:         {:.1} MiB raw, {:.1} MiB compressed",
        mib(peak_raw),
        mib(peak_comp)
    );
    println!(
        "every column's largest dictionary:   {:.1} MiB",
        mib(dictionaries.iter().sum())
    );
}
