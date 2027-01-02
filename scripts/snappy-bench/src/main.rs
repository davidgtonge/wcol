//! `wcol-snappy` beside other Snappy libraries, on the pages of Parquet files: the numbers of
//! https://wcol.dev/how-it-works/snappy/. `run.sh` builds it, with the same processor for all.
//!
//! `snappy-bench SECONDS CUT FILE COLUMN,COLUMN... [FILE COLUMN,...]...` prints a line of CSV for
//! each column and library. It reads the column's Snappy pages, 4 MB or a little more of them. Each
//! library decompresses the pages as the file has them, and compresses what they hold, cut into
//! blocks of CUT bytes (0: whole pages). The libraries take turns, in an order that moves on by one
//! each round, for SECONDS a column, and the median round counts. Time is the thread's own on the
//! processor, so that waiting for other programs is not in it.

use compact_parquet_thrift::parquet::{footer_range, page_header, scan_footer};
use cpu_time::ThreadTime;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::time::{Duration, Instant};

type Fallible<T> = Result<T, Box<dyn Error>>;

/// From a whole block into the caller's buffer, and how many bytes that took.
type Work = Box<dyn FnMut(&[u8], &mut [u8]) -> usize>;

struct Library {
    name: &'static str,
    decompress: Work,
    /// `None` where the library only compresses into a buffer of its own.
    compress: Option<Work>,
}

fn libraries() -> Vec<Library> {
    let mut table = vec![0; 1 << 14];
    let (mut encoder, mut decoder) = (snap::raw::Encoder::new(), snap::raw::Decoder::new());
    vec![
        Library {
            name: "wcol-snappy",
            decompress: Box::new(|block, out| {
                wcol_snappy::decompress(block, out).expect("a sound block");
                out.len()
            }),
            compress: Some(Box::new(move |raw, out| {
                wcol_snappy::compress(raw, out, &mut table).expect("room")
            })),
        },
        Library {
            name: "snap",
            decompress: Box::new(move |block, out| {
                decoder.decompress(block, out).expect("a sound block")
            }),
            compress: Some(Box::new(move |raw, out| {
                encoder.compress(raw, out).expect("room")
            })),
        },
        Library {
            name: "C++ snappy",
            decompress: Box::new(|block, out| {
                let mut len = out.len();
                // SAFETY: each address is a slice's, given with its length, and C++ snappy keeps
                // to both.
                let status = unsafe {
                    let (from, to) = (block.as_ptr().cast(), out.as_mut_ptr().cast());
                    snappy_src::snappy_uncompress(from, block.len(), to, &raw mut len)
                };
                assert_eq!(status, snappy_src::snappy_status_SNAPPY_OK);
                len
            }),
            compress: Some(Box::new(|raw, out| {
                let mut len = out.len();
                // SAFETY: as above. It refuses an output shorter than the most a block may take.
                let status = unsafe {
                    let (from, to) = (raw.as_ptr().cast(), out.as_mut_ptr().cast());
                    snappy_src::snappy_compress(from, raw.len(), to, &raw mut len)
                };
                assert_eq!(status, snappy_src::snappy_status_SNAPPY_OK);
                len
            })),
        },
        Library {
            name: "minlz",
            decompress: Box::new(|block, out| {
                minlz::decode_into(out, block).expect("a sound block")
            }),
            compress: None,
        },
    ]
}

/// A Snappy page as the file has it, and how many bytes it holds.
type Page = (Vec<u8>, usize);

/// Pages of each of `columns`, from the file's start: those of whole chunks, up to 4 MB or past it.
fn pages(path: &str, columns: &[&str]) -> Fallible<BTreeMap<String, Vec<Page>>> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut read = |from: u64, len: usize| -> std::io::Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        file.seek(SeekFrom::Start(from))?;
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    };
    let tail = read(size - 8, 8)?;
    let range = footer_range(size, tail.first_chunk().ok_or("no footer")?)?;
    let footer = read(range.start, (range.end - range.start) as usize)?;
    let mut chunks = vec![];
    scan_footer(&footer, |chunk| {
        let name = String::from_utf8_lossy(chunk.flat_name.unwrap_or_default()).into_owned();
        let data = chunk.data_page_offset.unwrap_or(0);
        let dictionary = chunk.dictionary_page_offset.filter(|&at| at > 0);
        let start = data.min(dictionary.unwrap_or(data));
        let snappy = chunk.codec == Some(1);
        if snappy && columns.contains(&name.as_str()) {
            chunks.push((
                name,
                start as u64,
                chunk.compressed_size.unwrap_or(0) as usize,
            ));
        }
        Ok(())
    })?;
    let mut found = BTreeMap::<String, Vec<Page>>::new();
    for (name, start, len) in chunks {
        let pages = found.entry(name).or_default();
        if pages.iter().map(|(_, size)| size).sum::<usize>() > 4_000_000 {
            continue;
        }
        let bytes = read(start, len)?;
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let (header, len) = page_header(rest)?;
            let stored = header.compressed_size.ok_or("a page of no size")? as usize;
            let size = header.uncompressed_size.ok_or("a page of no size")? as usize;
            let (block, after) = rest[len..].split_at(stored);
            // Dictionary pages and data pages V1 are one block each.
            if matches!(header.page_type, Some(0 | 2)) {
                pages.push((block.to_vec(), size));
            }
            rest = after;
        }
    }
    Ok(found)
}

/// Each of `work`'s median seconds over `inputs`, in turns for `time`. An input comes with how much
/// of the buffer it is given.
fn race(
    work: &mut [&mut Work],
    inputs: &[(&[u8], usize)],
    buffer: &mut [u8],
    time: Duration,
) -> Vec<f64> {
    let mut times = vec![vec![]; work.len()];
    let (start, mut round) = (Instant::now(), 0);
    while round < 3 * work.len() || start.elapsed() < time {
        for turn in 0..work.len() {
            let at = (turn + round) % work.len();
            let (start, mut passes) = (ThreadTime::now(), 0);
            // A pass of a few microseconds is too short for the clock.
            while passes == 0 || start.elapsed() < Duration::from_millis(1) {
                for (input, room) in inputs {
                    std::hint::black_box(work[at](input, &mut buffer[..*room]));
                }
                passes += 1;
            }
            times[at].push(start.elapsed().as_secs_f64() / f64::from(passes));
        }
        round += 1;
    }
    let median = |times: &mut Vec<f64>| {
        times.sort_by(f64::total_cmp);
        times[times.len() / 2]
    };
    times.iter_mut().map(median).collect()
}

fn main() -> Fallible<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [seconds, cut, files @ ..] = &args[..] else {
        return Err("snappy-bench SECONDS CUT FILE COLUMN,COLUMN... [FILE COLUMN,...]...".into());
    };
    let time = Duration::from_secs_f64(seconds.parse::<f64>()? / 2.0);
    let cut = match cut.parse()? {
        0 => usize::MAX,
        cut => cut,
    };
    let mut libraries = libraries();
    println!("column,library,blocks,raw_bytes,block_bytes,decompress_gb_s,compress_gb_s");
    for file in files.chunks_exact(2) {
        let columns: Vec<&str> = file[1].split(',').collect();
        let found = pages(&file[0], &columns)?;
        for column in columns {
            let pages = found
                .get(column)
                .ok_or(format!("no Snappy pages of {column}"))?;
            let most = pages.iter().map(|(_, size)| *size).max().unwrap_or(0);
            // As much as C++ snappy asks for, which is the most.
            let mut buffer = vec![0xa5; 32 + most + most / 6];

            // What every library must agree on.
            let mut raw = vec![];
            for (block, size) in pages {
                let mut expected: Option<Vec<u8>> = None;
                for library in &mut libraries {
                    buffer.fill(0xa5);
                    assert_eq!((library.decompress)(block, &mut buffer[..*size]), *size);
                    let got = &buffer[..*size];
                    assert!(
                        got == &**expected.get_or_insert_with(|| got.to_vec()),
                        "{column}"
                    );
                }
                raw.extend(expected);
            }
            let raw: Vec<&[u8]> = raw.iter().flat_map(|page| page.chunks(cut)).collect();
            let total: usize = raw.iter().map(|raw| raw.len()).sum();
            let mut sizes = BTreeMap::new();
            for at in 0..libraries.len() {
                let Some(compress) = &mut libraries[at].compress else {
                    continue;
                };
                let mut blocks = vec![];
                for raw in &raw {
                    let len = compress(raw, &mut buffer);
                    blocks.push(buffer[..len].to_vec());
                }
                sizes.insert(at, blocks.iter().map(Vec::len).sum::<usize>());
                for (block, raw) in blocks.iter().zip(&raw) {
                    for library in &mut libraries {
                        buffer.fill(0xa5);
                        (library.decompress)(block, &mut buffer[..raw.len()]);
                        assert!(&buffer[..raw.len()] == *raw, "{column}");
                    }
                }
            }

            let blocks: Vec<_> = pages
                .iter()
                .map(|(block, size)| (&block[..], *size))
                .collect();
            let mut work: Vec<_> = libraries
                .iter_mut()
                .map(|library| &mut library.decompress)
                .collect();
            let decompress = race(&mut work, &blocks, &mut buffer, time);
            let room = buffer.len();
            let inputs: Vec<_> = raw.iter().map(|raw| (*raw, room)).collect();
            let mut work: Vec<_> = libraries
                .iter_mut()
                .filter_map(|library| library.compress.as_mut())
                .collect();
            let mut compress = race(&mut work, &inputs, &mut buffer, time).into_iter();
            let speed = |seconds: f64| format!("{:.3}", total as f64 / 1e9 / seconds);
            for (at, library) in libraries.iter().enumerate() {
                let size = sizes.get(&at).map(usize::to_string).unwrap_or_default();
                let compress = size
                    .is_empty()
                    .then(String::new)
                    .or_else(|| compress.next().map(speed))
                    .unwrap_or_default();
                println!(
                    "{column},{},{},{total},{size},{},{compress}",
                    library.name,
                    raw.len(),
                    speed(decompress[at])
                );
            }
        }
    }
    Ok(())
}
