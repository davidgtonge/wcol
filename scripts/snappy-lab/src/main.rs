//! Snappy decoder lab (experiment, not for merge).
//!
//! ```text
//! snappy-lab extract <file.parquet> <dir> <Column,...> [groups]   pages of evenly spread row groups
//! snappy-lab stats <dir> <Column,...>                              what the pages' elements are
//! snappy-lab run <dir> <Column,...> <decoder,...> [reps] [check]   time each decoder, interleaved
//! snappy-lab decoders                                              the decoders built in
//! ```
//!
//! A column's pages are in `<dir>/<Column>.pages`: for each, its stored bytes' length and its
//! decompressed size (both `u32`, little-endian), a byte that is 0 for a dictionary page and 1
//! for a data page, then the stored bytes. Every decoder decompresses a whole page into a buffer
//! of exactly its size, as WCOL's scanner gives it the page's room in its arena. `run` prints a
//! JSON line per column and decoder; `none` decodes nothing, for `perf stat` to subtract.
//! Each timed sample is `inner` passes over the column's pages, at least `SNAPPY_LAB_MB` (256)
//! decompressed; set it to 1 for one pass.

use std::fs::{self, File};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Instant;

use wcol_parquet::codec::{Codec, Decompressor};
use wcol_parquet::{footer, page, Error, Malformed};

/// main's `codec.rs`, verbatim, as decoder `wcol-main`, to set beside a branch's in one process.
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "base_codec.rs"]
mod base;

/// Variants of the branch's `codec.rs`, as decoders `v1`, `v2`, ...
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v1.rs"]
mod v1;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v2.rs"]
mod v2;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v3.rs"]
mod v3;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v4.rs"]
mod v4;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v5.rs"]
mod v5;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v7.rs"]
mod v7;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v8.rs"]
mod v8;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v9.rs"]
mod v9;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v10.rs"]
mod v10;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v11.rs"]
mod v11;
#[allow(dead_code, unexpected_cfgs, clippy::all)]
#[path = "v12.rs"]
mod v12;

/// What `base` takes from the crate's private `bytes` module.
mod bytes {
    pub fn le(b: &[u8]) -> u32 {
        b.iter().rev().fold(0, |v, &x| v << 8 | u32::from(x))
    }
}

include!(concat!(env!("OUT_DIR"), "/cpp.rs"));

type Res<T> = Result<T, String>;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |k: usize| args.get(k).map(String::as_str);
    let list = |k: usize| arg(k).unwrap_or("").split(',').map(str::to_owned).collect::<Vec<_>>();
    let result = match arg(0) {
        Some("extract") => extract(
            Path::new(arg(1).unwrap_or("")),
            Path::new(arg(2).unwrap_or("")),
            &list(3),
            arg(4).and_then(|g| g.parse().ok()).unwrap_or(8),
        ),
        Some("stats") => list(2).iter().try_for_each(|c| stats(Path::new(arg(1).unwrap_or("")), c)),
        Some("run") => run(
            Path::new(arg(1).unwrap_or("")),
            &list(2),
            &list(3),
            arg(4).and_then(|r| r.parse().ok()).unwrap_or(5),
            arg(5) != Some("nocheck"),
        ),
        Some("decoders") => {
            let names = ["none", "wcol-main", "wcol", "v1", "v2", "v3", "v4", "v5", "v7", "v8", "v9", "v10", "v11", "v12", "snap"].into_iter().chain(CPP.iter().map(|c| c.0));
            println!("{}", names.collect::<Vec<_>>().join(","));
            Ok(())
        }
        _ => Err("usage: snappy-lab extract|stats|run|decoders ... (see the source)".into()),
    };
    if let Err(why) = result {
        eprintln!("{why}");
        std::process::exit(1);
    }
}

/// The pages of `columns` in `groups` row groups spread evenly over the file.
fn extract(path: &Path, dir: &Path, columns: &[String], groups: usize) -> Res<()> {
    let e = |w: &dyn std::fmt::Debug| format!("{}: {w:?}", path.display());
    let mut file = File::open(path).map_err(|w| e(&w))?;
    let size = file.metadata().map_err(|w| e(&w))?.len();
    let mut tail = [0; 8];
    file.seek(SeekFrom::End(-8)).map_err(|w| e(&w))?;
    file.read_exact(&mut tail).map_err(|w| e(&w))?;
    let range = footer::metadata_range(size, &tail).map_err(|w| e(&w))?;
    let mut metadata = vec![0; (range.end - range.start) as usize];
    file.seek(SeekFrom::Start(range.start)).map_err(|w| e(&w))?;
    file.read_exact(&mut metadata).map_err(|w| e(&w))?;
    let footer = footer::read(&metadata, range.start).map_err(|w| e(&w))?;
    let total = footer.row_groups.len();
    let picked: Vec<usize> = (0..groups.min(total)).map(|k| k * total / groups.min(total)).collect();
    fs::create_dir_all(dir).map_err(|w| e(&w))?;
    for name in columns {
        let column = footer.leaves().iter().position(|l| &l.name == name).ok_or(format!("no column {name}"))?;
        let mut out = BufWriter::new(File::create(dir.join(format!("{name}.pages"))).map_err(|w| e(&w))?);
        let (mut pages, mut stored, mut decompressed) = (0, 0u64, 0u64);
        for &g in &picked {
            let chunk = footer.chunk(g, column);
            let ty = footer.column_type(g, column).map_err(|w| e(&w))?;
            if ty.codec != Codec::Snappy {
                return Err(format!("{name}: row group {g} is {:?}, not Snappy", ty.codec));
            }
            let mut bytes = vec![0; chunk.len as usize];
            file.seek(SeekFrom::Start(chunk.start)).map_err(|w| e(&w))?;
            file.read_exact(&mut bytes).map_err(|w| e(&w))?;
            let mut at = 0;
            while at < bytes.len() {
                let (header, len) = page::header(&bytes[at..], ty).map_err(|w| e(&w))?.ok_or("cut header")?;
                let body = &bytes[at + len..at + len + header.stored];
                // A V2 page's levels are stored raw before its Snappy block: none in hits.
                if varint(body) != Some(header.size as u64) {
                    return Err(format!("{name}: row group {g}: a page is not one whole Snappy block"));
                }
                let kind = matches!(header.kind, page::Kind::Data(_)) as u8;
                out.write_all(&(header.stored as u32).to_le_bytes()).map_err(|w| e(&w))?;
                out.write_all(&(header.size as u32).to_le_bytes()).map_err(|w| e(&w))?;
                out.write_all(&[kind]).map_err(|w| e(&w))?;
                out.write_all(body).map_err(|w| e(&w))?;
                (pages, stored, decompressed) = (pages + 1, stored + header.stored as u64, decompressed + header.size as u64);
                at += len + header.stored;
            }
        }
        out.flush().map_err(|w| e(&w))?;
        println!(
            "{{\"column\":\"{name}\",\"row_groups\":{picked:?},\"pages\":{pages},\"stored\":{stored},\"decompressed\":{decompressed}}}"
        );
    }
    Ok(())
}

/// A Snappy block's leading varint: its decompressed length.
fn varint(bytes: &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for (k, &b) in bytes.iter().take(5).enumerate() {
        value |= u64::from(b & 0x7f) << (7 * k);
        if b & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

struct Page {
    start: usize,
    stored: usize,
    size: usize,
    data: bool,
}

struct Pages {
    bytes: Vec<u8>,
    pages: Vec<Page>,
}

impl Pages {
    fn load(dir: &Path, column: &str) -> Res<Self> {
        let path = dir.join(format!("{column}.pages"));
        let bytes = fs::read(&path).map_err(|w| format!("{}: {w}", path.display()))?;
        let (mut pages, mut at) = (Vec::new(), 0);
        while at < bytes.len() {
            let word = |k: usize| u32::from_le_bytes(bytes[k..k + 4].try_into().unwrap()) as usize;
            let (stored, size, data) = (word(at), word(at + 4), bytes[at + 8] == 1);
            pages.push(Page { start: at + 9, stored, size, data });
            at += 9 + stored;
        }
        Ok(Self { bytes, pages })
    }

    fn input(&self, page: &Page) -> &[u8] {
        &self.bytes[page.start..page.start + page.stored]
    }

    fn decompressed(&self) -> usize {
        self.pages.iter().map(|p| p.size).sum()
    }

    fn largest(&self) -> usize {
        self.pages.iter().map(|p| p.size).max().unwrap_or(0)
    }
}

#[derive(Clone, Copy)]
enum Decoder {
    None,
    WcolMain,
    Wcol,
    V1,
    V2,
    V3,
    V4,
    V5,
    V7,
    V8,
    V9,
    V10,
    V11,
    V12,
    Snap,
    Cpp(unsafe extern "C" fn(*const u8, usize, *mut u8) -> i32),
}

fn decoder(name: &str) -> Res<Decoder> {
    match name {
        "none" => Ok(Decoder::None),
        "wcol-main" => Ok(Decoder::WcolMain),
        "wcol" => Ok(Decoder::Wcol),
        "v1" => Ok(Decoder::V1),
        "v2" => Ok(Decoder::V2),
        "v3" => Ok(Decoder::V3),
        "v4" => Ok(Decoder::V4),
        "v5" => Ok(Decoder::V5),
        "v7" => Ok(Decoder::V7),
        "v8" => Ok(Decoder::V8),
        "v9" => Ok(Decoder::V9),
        "v10" => Ok(Decoder::V10),
        "v11" => Ok(Decoder::V11),
        "v12" => Ok(Decoder::V12),
        "snap" => Ok(Decoder::Snap),
        _ => CPP.iter().find(|c| c.0 == name).map(|c| Decoder::Cpp(c.1)).ok_or(format!("no decoder {name}")),
    }
}

/// Each decoder's state, made once.
struct State {
    main: base::Decompressor,
    v1: v1::Decompressor,
    v2: v2::Decompressor,
    v3: v3::Decompressor,
    v4: v4::Decompressor,
    v5: v5::Decompressor,
    v7: v7::Decompressor,
    v8: v8::Decompressor,
    v9: v9::Decompressor,
    v10: v10::Decompressor,
    v11: v11::Decompressor,
    v12: v12::Decompressor,
    wcol: Decompressor,
    snap: snap::raw::Decoder,
}

fn decode(decoder: Decoder, state: &mut State, input: &[u8], out: &mut [u8]) -> Res<()> {
    match decoder {
        Decoder::None => Ok(()),
        Decoder::WcolMain => state.main.decompress(base::Codec::Snappy, input, out).map_err(|w| format!("wcol-main: {w:?}")),
        Decoder::V1 => state.v1.decompress(v1::Codec::Snappy, input, out).map_err(|w| format!("v1: {w:?}")),
        Decoder::V2 => state.v2.decompress(v2::Codec::Snappy, input, out).map_err(|w| format!("v2: {w:?}")),
        Decoder::V3 => state.v3.decompress(v3::Codec::Snappy, input, out).map_err(|w| format!("v3: {w:?}")),
        Decoder::V4 => state.v4.decompress(v4::Codec::Snappy, input, out).map_err(|w| format!("v4: {w:?}")),
        Decoder::V5 => state.v5.decompress(v5::Codec::Snappy, input, out).map_err(|w| format!("v5: {w:?}")),
        Decoder::V7 => state.v7.decompress(v7::Codec::Snappy, input, out).map_err(|w| format!("v7: {w:?}")),
        Decoder::V8 => state.v8.decompress(v8::Codec::Snappy, input, out).map_err(|w| format!("v8: {w:?}")),
        Decoder::V9 => state.v9.decompress(v9::Codec::Snappy, input, out).map_err(|w| format!("v9: {w:?}")),
        Decoder::V10 => state.v10.decompress(v10::Codec::Snappy, input, out).map_err(|w| format!("v10: {w:?}")),
        Decoder::V11 => state.v11.decompress(v11::Codec::Snappy, input, out).map_err(|w| format!("v11: {w:?}")),
        Decoder::V12 => state.v12.decompress(v12::Codec::Snappy, input, out).map_err(|w| format!("v12: {w:?}")),
        Decoder::Wcol => state.wcol.decompress(Codec::Snappy, input, out).map_err(|w| format!("wcol: {w:?}")),
        Decoder::Snap => match state.snap.decompress(input, out) {
            Ok(n) if n == out.len() => Ok(()),
            other => Err(format!("snap: {other:?}")),
        },
        // Safety: `out` holds the block's whole decompressed length, its leading varint, as
        // `extract` checked; RawUncompress writes no further and reads only `input`.
        Decoder::Cpp(f) => match unsafe { f(input.as_ptr(), input.len(), out.as_mut_ptr()) } {
            1 => Ok(()),
            _ => Err("cpp: corrupt".into()),
        },
    }
}

/// Decompress every page of `pages` once with `decoder`.
#[inline(never)]
fn pass(decoder: Decoder, state: &mut State, pages: &Pages, out: &mut [u8]) -> Res<()> {
    for page in &pages.pages {
        decode(decoder, state, pages.input(page), &mut out[..page.size])?;
    }
    Ok(())
}

fn run(dir: &Path, columns: &[String], names: &[String], reps: usize, check: bool) -> Res<()> {
    let decoders = names.iter().map(|n| decoder(n)).collect::<Res<Vec<_>>>()?;
    let mut state = State {
        main: base::Decompressor::default(),
        v1: v1::Decompressor::default(),
        v2: v2::Decompressor::default(),
        v3: v3::Decompressor::default(),
        v4: v4::Decompressor::default(),
        v5: v5::Decompressor::default(),
        v7: v7::Decompressor::default(),
        v8: v8::Decompressor::default(),
        v9: v9::Decompressor::default(),
        v10: v10::Decompressor::default(),
        v11: v11::Decompressor::default(),
        v12: v12::Decompressor::default(),
        wcol: Decompressor::default(),
        snap: snap::raw::Decoder::new(),
    };
    for column in columns {
        let pages = Pages::load(dir, column)?;
        let mut out = vec![0u8; pages.largest()];
        if check {
            let mut want = vec![0u8; pages.largest()];
            for page in &pages.pages {
                let want = &mut want[..page.size];
                decode(Decoder::Snap, &mut state, pages.input(page), want)?;
                for (name, &d) in names.iter().zip(&decoders) {
                    if matches!(d, Decoder::None) {
                        continue;
                    }
                    let got = &mut out[..page.size];
                    got.fill(0xa5);
                    decode(d, &mut state, pages.input(page), got)?;
                    if got != want {
                        return Err(format!("{column}: {name} decodes a page differently"));
                    }
                }
            }
        }
        // Each decoder's time for each sample of `inner` passes, of at least `SNAPPY_LAB_MB`
        // (256) decompressed, the decoders interleaved sample by sample.
        let mb: usize = std::env::var("SNAPPY_LAB_MB").ok().and_then(|m| m.parse().ok()).unwrap_or(256);
        let inner = (mb << 20).div_ceil(pages.decompressed().max(1)).max(1);
        let mut times = vec![Vec::with_capacity(reps); decoders.len()];
        for _ in 0..reps {
            for (k, &d) in decoders.iter().enumerate() {
                let start = Instant::now();
                for _ in 0..inner {
                    pass(d, &mut state, &pages, &mut out)?;
                }
                times[k].push(start.elapsed().as_secs_f64() / inner as f64);
            }
        }
        let (stored, size) = (pages.pages.iter().map(|p| p.stored).sum::<usize>(), pages.decompressed());
        for (name, mut t) in names.iter().zip(times) {
            t.sort_by(f64::total_cmp);
            let (best, median) = (t.first().copied().unwrap_or(0.0), t.get(t.len() / 2).copied().unwrap_or(0.0));
            let gbps = |s: f64| if s > 0.0 { size as f64 / s / 1e9 } else { 0.0 };
            println!(
                "{{\"column\":\"{column}\",\"decoder\":\"{name}\",\"pages\":{},\"stored\":{stored},\"decompressed\":{size},\"reps\":{reps},\"inner\":{inner},\"best_s\":{best:.6},\"median_s\":{median:.6},\"gbps_best\":{:.3},\"gbps_median\":{:.3}}}",
                pages.pages.len(),
                gbps(best),
                gbps(median)
            );
        }
    }
    Ok(())
}

/// What a column's pages are made of: literals and copies, by length and offset.
fn stats(dir: &Path, column: &str) -> Res<()> {
    let pages = Pages::load(dir, column)?;
    let (mut literals, mut literal_bytes, mut copies, mut copy_bytes) = (0u64, 0u64, 0u64, 0u64);
    let mut literal_len = [0u64; 5]; // <=8, <=16, <=32, <=64, more
    let mut copy_len = [0u64; 4]; // <=8, <=16, <=32, <=64
    let mut offset = [0u64; 5]; // 1, <8, <16, <64, more
    let mut switches = 0u64; // literal followed by copy or the reverse
    let mut dictionary = 0usize;
    for page in &pages.pages {
        dictionary += if page.data { 0 } else { page.size };
        let input = pages.input(page);
        let mut at = input.iter().position(|&b| b & 0x80 == 0).ok_or("no varint")? + 1;
        let mut last = 2u8;
        while at < input.len() {
            let tag = input[at];
            let word = |n: usize| (0..n).fold(0usize, |v, k| v | usize::from(input[at + 1 + k]) << (8 * k));
            let (kind, len, off, extra) = match tag & 3 {
                0 if tag >> 2 < 60 => (0, usize::from(tag >> 2) + 1, 0, 0),
                0 => {
                    let n = usize::from(tag >> 2) - 59;
                    (0, word(n) + 1, 0, n)
                }
                1 => (1, usize::from(tag >> 2 & 7) + 4, usize::from(tag >> 5) << 8 | word(1), 1),
                2 => (1, usize::from(tag >> 2) + 1, word(2), 2),
                _ => (1, usize::from(tag >> 2) + 1, word(4), 4),
            };
            switches += u64::from(last != 2 && last != kind);
            last = kind;
            at += 1 + extra;
            if kind == 0 {
                literals += 1;
                literal_bytes += len as u64;
                literal_len[[8, 16, 32, 64].iter().position(|&m| len <= m).unwrap_or(4)] += 1;
                at += len;
            } else {
                copies += 1;
                copy_bytes += len as u64;
                copy_len[[8, 16, 32, 64].iter().position(|&m| len <= m).unwrap_or(3)] += 1;
                offset[[1, 7, 15, 63].iter().position(|&m| off <= m).unwrap_or(4)] += 1;
            }
        }
    }
    let size = pages.decompressed() as f64;
    let stored: usize = pages.pages.iter().map(|p| p.stored).sum();
    println!(
        "{{\"column\":\"{column}\",\"pages\":{},\"stored\":{stored},\"decompressed\":{},\"dictionary_bytes\":{dictionary},\"ratio\":{:.2},\"largest\":{},\
\"elements_per_kb\":{:.1},\"literals\":{literals},\"literal_bytes\":{literal_bytes},\"copies\":{copies},\"copy_bytes\":{copy_bytes},\
\"bytes_per_literal\":{:.1},\"bytes_per_copy\":{:.1},\"switch_share\":{:.3},\
\"literal_len_le8_16_32_64_more\":{literal_len:?},\"copy_len_le8_16_32_64\":{copy_len:?},\"offset_1_lt8_lt16_lt64_more\":{offset:?}}}",
        pages.pages.len(),
        pages.decompressed(),
        size / stored as f64,
        pages.largest(),
        (literals + copies) as f64 / size * 1024.0,
        literal_bytes as f64 / literals.max(1) as f64,
        copy_bytes as f64 / copies.max(1) as f64,
        switches as f64 / (literals + copies).max(1) as f64,
    );
    Ok(())
}
