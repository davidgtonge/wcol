//! The scanner's page path, decoding every column of a file from memory into reused buffers, in
//! 32,768-row reads, best of 3; totals are printed by physical type and encoding.
//!
//! Dictionary-encoded numbers are resolved to their values and byte arrays kept as dictionary
//! ids, as the engine's scanner did when this was its baseline, numbers widened to `i64` and
//! `f64` as a batch has them.
//!
//! ```text
//! cargo run --release --example decode [-- file.parquet]
//! ```

#[allow(dead_code)]
#[path = "../tests/oracle/engine.rs"]
mod engine;

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use wcol_parquet::codec::Decompressor;
use wcol_parquet::encoding::{Encoding, Physical};
use wcol_parquet::page;
use wcol_parquet::page::{ColumnType, DataPage, Kind, Out};

const ROWS: usize = 32_768;
const RUNS: usize = 3;
/// Room for a read's byte arrays: more than any 32,768 rows of the hits subset take.
const BYTES: usize = 32 << 20;

/// Every buffer decoding needs, allocated once.
struct Buffers {
    page: Vec<u8>,
    present: Vec<u8>,
    ids: Vec<u32>,
    int64: Vec<i64>,
    double: Vec<f64>,
    ends: Vec<u32>,
    data: Vec<u8>,
    previous: Vec<u8>,
    /// The chunk's dictionary, for the numeric types, widened. A page of `n` bytes holds at
    /// most `n` entries but for booleans, whose dictionaries hold two.
    dict_int: Vec<i64>,
    dict_float: Vec<f64>,
    dict_ends: Vec<u32>,
    dict_data: Vec<u8>,
}

impl Buffers {
    fn new(page: usize) -> Self {
        Self {
            page: vec![0; page],
            present: vec![0; ROWS],
            ids: vec![0; ROWS],
            int64: vec![0; ROWS],
            double: vec![0.0; ROWS],
            ends: vec![0; ROWS],
            data: vec![0; BYTES],
            previous: vec![0; page],
            dict_int: vec![0; page],
            dict_float: vec![0.0; page],
            dict_ends: vec![0; page],
            dict_data: vec![0; page],
        }
    }
}

/// Decode one column chunk with `page.rs`.
fn decode_chunk(column: ColumnType, bytes: &[u8], b: &mut Buffers, d: &mut Decompressor) {
    let mut entries = None;
    let mut at = 0;
    while at < bytes.len() {
        let (header, len) = page::header(&bytes[at..], column).unwrap().unwrap();
        let body = &bytes[at + len..at + len + header.stored];
        at += len + header.stored;
        let page = &mut b.page[..header.size];
        header.decompress(body, page, d).unwrap();
        let data = match header.kind {
            Kind::Dictionary { entries: n } => {
                let (k, mut used) = (n as usize, 0);
                let out = match column.physical {
                    Physical::Boolean | Physical::Int32 | Physical::Int64 => {
                        Out::Int64(&mut b.dict_int[..k])
                    }
                    Physical::Float | Physical::Double => Out::Double(&mut b.dict_float[..k]),
                    _ => Out::Bytes {
                        ends: &mut b.dict_ends[..k],
                        data: &mut b.dict_data,
                        used: &mut used,
                        previous: &mut [],
                    },
                };
                page::dictionary(page, column.physical, n, out).unwrap();
                entries = Some(n);
                continue;
            }
            Kind::Data(data) => data,
        };
        let mut reader = DataPage::new(page, data, entries).unwrap();
        let ids = data.encoding == Encoding::Dictionary;
        while reader.rows_left() > 0 {
            let mut used = 0;
            let out = match (ids, column.physical) {
                (true, _) => Out::Ids(&mut b.ids),
                (_, Physical::Boolean | Physical::Int32 | Physical::Int64) => {
                    Out::Int64(&mut b.int64)
                }
                (_, Physical::Float | Physical::Double) => Out::Double(&mut b.double),
                (_, _) => Out::Bytes {
                    ends: &mut b.ends,
                    data: &mut b.data,
                    used: &mut used,
                    previous: &mut b.previous,
                },
            };
            let rows = reader.read(page, &mut b.present, out).unwrap();
            assert!(rows > 0);
            // Numbers are resolved to their values; byte arrays stay ids.
            // A NULL row's id is 0, which is in the dictionary whenever a row is present.
            if ids {
                let ids = &b.ids[..rows];
                match column.physical {
                    Physical::Boolean | Physical::Int32 | Physical::Int64 => {
                        gather(ids, &b.dict_int, &mut b.int64)
                    }
                    Physical::Float | Physical::Double => gather(ids, &b.dict_float, &mut b.double),
                    _ => {}
                }
            }
            // Every output counts as read, so that none of the work can be optimised away.
            black_box((&b.present, &b.ids, &b.int64, &b.double, &b.ends, &b.data));
        }
    }
}

fn gather<T: Copy>(ids: &[u32], dictionary: &[T], out: &mut [T]) {
    for (o, &id) in out.iter_mut().zip(ids) {
        *o = dictionary[id as usize];
    }
}

fn kind(physical: i32, dictionary: bool) -> String {
    let name = [
        "boolean",
        "int32",
        "int64",
        "int96",
        "float",
        "double",
        "byte_array",
        "fixed_len",
    ];
    let encoding = if dictionary { "dictionary" } else { "plain" };
    format!("{} {encoding}", name[physical as usize])
}

fn main() {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
        });
    let file = engine::open(&path).expect("a readable parquet file");
    let largest = file
        .plan
        .chunks
        .iter()
        .map(|c| c.pages.uncompressed)
        .max()
        .unwrap();
    let mut buffers = Buffers::new(largest as usize);
    let mut decompressor = Decompressor::default();
    let mut totals: BTreeMap<String, Duration> = BTreeMap::new();
    for (leaf, spec) in file.plan.leaves.iter().enumerate() {
        let chunks: Vec<_> = file.chunks(leaf).collect();
        let mut best = Duration::MAX;
        for _ in 0..RUNS {
            let start = Instant::now();
            for chunk in &chunks {
                let column = file.column_type(chunk);
                decode_chunk(
                    column,
                    file.chunk_bytes(chunk),
                    &mut buffers,
                    &mut decompressor,
                );
            }
            best = best.min(start.elapsed());
        }
        let dictionary = chunks.iter().any(|c| c.pages.dictionary.is_some());
        *totals.entry(kind(spec.physical, dictionary)).or_default() += best;
    }
    println!("{}: best of {RUNS}, {ROWS}-row reads", path.display());
    println!("{:<24} {:>10}", "type and encoding", "ms");
    for (kind, time) in &totals {
        println!("{kind:<24} {:>10.1}", time.as_secs_f64() * 1e3);
    }
    let all: Duration = totals.values().sum();
    println!("{:<24} {:>10.1}", "all", all.as_secs_f64() * 1e3);
}
