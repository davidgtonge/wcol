//! Scanner v2's page path against the engine scanner, decoding every column of a file from
//! memory into reused buffers, in 32,768-row reads. Each column is timed with both, one after
//! the other, best of 3, so that both run under the same conditions; totals are printed by
//! physical type and encoding.
//!
//! The engine resolves dictionary-encoded numbers to their values and keeps byte arrays as
//! dictionary ids, so v2 does the same: what the column phase will do with `page.rs`.
//!
//! ```text
//! cargo run --release --example decode --config 'profile.release.lto="fat"' \
//!     --config 'profile.release.codegen-units=1' [-- file.parquet]
//! ```

#[allow(dead_code)]
#[path = "../tests/oracle/engine.rs"]
mod engine;

use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use wcol_scanner_v2::codec::Decompressor;
use wcol_scanner_v2::encoding::{Encoding, Physical};
use wcol_scanner_v2::page::{self, ColumnType, DataPage, Kind, Out};

const ROWS: usize = 32_768;
const RUNS: usize = 3;
/// Room for a read's byte arrays: more than any 32,768 rows of the hits subset take.
const BYTES: usize = 32 << 20;

/// Every buffer decoding needs, allocated once.
struct Buffers {
    page: Vec<u8>,
    present: Vec<u8>,
    ids: Vec<u32>,
    bools: Vec<u8>,
    int32: Vec<i32>,
    int64: Vec<i64>,
    float: Vec<f32>,
    double: Vec<f64>,
    ends: Vec<u32>,
    data: Vec<u8>,
    previous: Vec<u8>,
    /// The chunk's dictionary, for the numeric types.
    dict32: Vec<i32>,
    dict64: Vec<i64>,
    dict_f32: Vec<f32>,
    dict_f64: Vec<f64>,
    dict_ends: Vec<u32>,
    dict_data: Vec<u8>,
}

impl Buffers {
    fn new(page: usize) -> Self {
        Self {
            page: vec![0; page],
            present: vec![0; ROWS],
            ids: vec![0; ROWS],
            bools: vec![0; ROWS],
            int32: vec![0; ROWS],
            int64: vec![0; ROWS],
            float: vec![0.0; ROWS],
            double: vec![0.0; ROWS],
            ends: vec![0; ROWS],
            data: vec![0; BYTES],
            previous: vec![0; page],
            dict32: vec![0; page / 4],
            dict64: vec![0; page / 8],
            dict_f32: vec![0.0; page / 4],
            dict_f64: vec![0.0; page / 8],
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
                    Physical::Int32 => Out::Int32(&mut b.dict32[..k]),
                    Physical::Int64 => Out::Int64(&mut b.dict64[..k]),
                    Physical::Float => Out::Float(&mut b.dict_f32[..k]),
                    Physical::Double => Out::Double(&mut b.dict_f64[..k]),
                    Physical::Boolean => Out::Bools(&mut b.bools[..k]),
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
                (_, Physical::Boolean) => Out::Bools(&mut b.bools),
                (_, Physical::Int32) => Out::Int32(&mut b.int32),
                (_, Physical::Int64) => Out::Int64(&mut b.int64),
                (_, Physical::Float) => Out::Float(&mut b.float),
                (_, Physical::Double) => Out::Double(&mut b.double),
                (_, _) => Out::Bytes {
                    ends: &mut b.ends,
                    data: &mut b.data,
                    used: &mut used,
                    previous: &mut b.previous,
                },
            };
            let rows = reader.read(page, &mut b.present, out).unwrap();
            assert!(rows > 0);
            // Numbers are resolved to their values, as the engine does; byte arrays stay ids.
            // A NULL row's id is 0, which is in the dictionary whenever a row is present.
            if ids {
                let ids = &b.ids[..rows];
                match column.physical {
                    Physical::Int32 => gather(ids, &b.dict32, &mut b.int32),
                    Physical::Int64 => gather(ids, &b.dict64, &mut b.int64),
                    Physical::Float => gather(ids, &b.dict_f32, &mut b.float),
                    Physical::Double => gather(ids, &b.dict_f64, &mut b.double),
                    _ => {}
                }
            }
            // Every output counts as read, so that none of the work can be optimised away.
            black_box((&b.present, &b.ids, &b.bools, &b.int32, &b.int64));
            black_box((&b.float, &b.double, &b.ends, &b.data));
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
        .map(|c| c.uncompressed_size)
        .max()
        .unwrap();
    let mut buffers = Buffers::new(largest as usize);
    let mut decompressor = Decompressor::default();
    let mut batch = engine::Batch::default();
    let mut totals: BTreeMap<String, [Duration; 2]> = BTreeMap::new();
    for (leaf, spec) in file.plan.leaves.iter().enumerate() {
        let chunks: Vec<_> = file.chunks(leaf).collect();
        let mut best = [Duration::MAX; 2];
        for _ in 0..RUNS {
            let start = Instant::now();
            for chunk in &chunks {
                let bytes = file.chunk_bytes(chunk);
                engine::decode_chunk(spec, chunk, bytes, ROWS, &mut batch, |b| {
                    black_box(b.nulls.len());
                })
                .unwrap();
            }
            best[0] = best[0].min(start.elapsed());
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
            best[1] = best[1].min(start.elapsed());
        }
        let dictionary = chunks.iter().any(|c| c.has_dictionary);
        let total = totals.entry(kind(spec.physical, dictionary)).or_default();
        total[0] += best[0];
        total[1] += best[1];
    }
    println!("{}: best of {RUNS}, {ROWS}-row reads", path.display());
    println!(
        "{:<24} {:>10} {:>10} {:>7}",
        "type and encoding", "engine ms", "v2 ms", "v2/eng"
    );
    let mut all = [Duration::ZERO; 2];
    for (kind, [engine, v2]) in &totals {
        println!(
            "{kind:<24} {:>10.1} {:>10.1} {:>7.2}",
            engine.as_secs_f64() * 1e3,
            v2.as_secs_f64() * 1e3,
            v2.as_secs_f64() / engine.as_secs_f64()
        );
        all[0] += *engine;
        all[1] += *v2;
    }
    println!(
        "{:<24} {:>10.1} {:>10.1} {:>7.2}",
        "all",
        all[0].as_secs_f64() * 1e3,
        all[1].as_secs_f64() * 1e3,
        all[1].as_secs_f64() / all[0].as_secs_f64()
    );
}
