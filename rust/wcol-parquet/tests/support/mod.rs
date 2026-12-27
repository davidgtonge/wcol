//! Writing Parquet pages for the tests: page headers, compression, every value encoding the scanner
//! decodes, and whole synthetic column chunks of many pages.
//!
//! The encoders are written from the format's specification, independently of the decoders
//! they test.

pub mod file;

/// The longest a test that scans or reads a column may take, many times what it does in a
/// debug build. A scan that loops forever inside one step cannot be caught by counting steps.
const LIMIT: Duration = Duration::from_secs(120);

/// Aborts the tests if still held `LIMIT` after it is made, so that a hang is a failure.
pub struct Watchdog(#[expect(dead_code, reason = "held only to be dropped")] mpsc::Sender<()>);

pub fn watchdog() -> Watchdog {
    let (held, dropped) = mpsc::channel::<()>();
    let test = thread::current().name().unwrap_or("a test").to_owned();
    thread::spawn(move || {
        if let Err(RecvTimeoutError::Timeout) = dropped.recv_timeout(LIMIT) {
            eprintln!("{test} took longer than {LIMIT:?}: it hangs");
            std::process::abort();
        }
    });
    Watchdog(held)
}

use std::io::Write;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

use compact_parquet_thrift::{SliceSink, Writer};
use wcol_parquet::codec::Codec;
use wcol_parquet::encoding::Physical;
use wcol_parquet::internals::page::ColumnType;

pub struct Rng(pub u64);

impl Rng {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }

    /// True one time in `n`.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

pub fn uleb(mut v: usize) -> Vec<u8> {
    let mut out = Vec::new();
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
    out
}

/// `data` compressed with `codec`. Snappy as literals only, in pieces that use each of its
/// literal length forms; ZSTD with a checksum, which DuckDB's frames lack.
pub fn compress(codec: Codec, data: &[u8]) -> Vec<u8> {
    match codec {
        Codec::Uncompressed => data.to_vec(),
        Codec::Snappy => {
            let mut out = uleb(data.len());
            for piece in data.chunks(1000) {
                let len = piece.len() - 1;
                match len {
                    0..60 => out.push((len as u8) << 2),
                    60..256 => out.extend([60 << 2, len as u8]),
                    _ => out.extend([&[61 << 2][..], &(len as u16).to_le_bytes()].concat()),
                }
                out.extend(piece);
            }
            out
        }
        Codec::Gzip => {
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            gzip.write_all(data).unwrap();
            gzip.finish().unwrap()
        }
        Codec::Zstd => {
            let mut zstd = zstd_safe::CCtx::create();
            let checksum = zstd_safe::CParameter::ChecksumFlag(true);
            zstd.set_parameter(checksum).unwrap();
            let mut frame = Vec::with_capacity(zstd_safe::compress_bound(data.len()));
            zstd.compress2(&mut frame, data).unwrap();
            frame
        }
    }
}

/// A Thrift page header: its type, sizes, and its kind's header as field `id`.
pub fn thrift_header(
    page_type: i32,
    size: i32,
    stored: i32,
    id: i16,
    kind: impl FnOnce(&mut Writer<SliceSink<'_>>) -> compact_parquet_thrift::Result<()>,
) -> Vec<u8> {
    let mut buffer = [0u8; 96];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_i32(1, page_type)?;
        w.field_i32(2, size)?;
        w.field_i32(3, stored)?;
        w.field_struct(id, kind)
    })
    .unwrap();
    w.into_inner().as_written().to_vec()
}

pub fn v1_header(size: i32, stored: i32, rows: i32, encoding: i32) -> Vec<u8> {
    v1_header_with(size, stored, rows, encoding, None)
}

/// [`v1_header`] with statistics: the PLAIN least and greatest value, if `bounds` gives them.
pub fn v1_header_with(
    size: i32,
    stored: i32,
    rows: i32,
    encoding: i32,
    bounds: Option<(&[u8], &[u8])>,
) -> Vec<u8> {
    thrift_header(0, size, stored, 5, |w| {
        w.field_i32(1, rows)?;
        w.field_i32(2, encoding)?;
        w.field_i32(3, 3)?;
        w.field_i32(4, 3)?;
        statistics(w, 5, bounds)
    })
}

/// `fields`: values, NULLs, rows, encoding, and definition and repetition level bytes.
pub fn v2_header(size: i32, stored: i32, fields: [i32; 6], compressed: bool) -> Vec<u8> {
    v2_header_with(size, stored, fields, compressed, None)
}

/// [`v2_header`] with statistics, as [`v1_header_with`].
pub fn v2_header_with(
    size: i32,
    stored: i32,
    fields: [i32; 6],
    compressed: bool,
    bounds: Option<(&[u8], &[u8])>,
) -> Vec<u8> {
    thrift_header(3, size, stored, 8, |w| {
        for (id, value) in (1..).zip(fields) {
            w.field_i32(id, value)?;
        }
        w.field_bool(7, compressed)?;
        statistics(w, 8, bounds)
    })
}

/// A data page header's statistics, as field `id`: `min_value` and `max_value`, with a null
/// count between them, as writers put more there.
fn statistics(
    w: &mut Writer<SliceSink<'_>>,
    id: i16,
    bounds: Option<(&[u8], &[u8])>,
) -> compact_parquet_thrift::Result<()> {
    let Some((min, max)) = bounds else {
        return Ok(());
    };
    w.field_struct(id, |w| {
        w.field_i64(3, 0)?;
        w.field_binary(5, max)?;
        w.field_binary(6, min)
    })
}

pub fn dictionary_header(size: i32, stored: i32, entries: i32, encoding: i32) -> Vec<u8> {
    thrift_header(2, size, stored, 7, |w| {
        w.field_i32(1, entries)?;
        w.field_i32(2, encoding)
    })
}

/// `values` packed `width` bits each, least significant bit first.
pub fn pack(values: impl IntoIterator<Item = u64>, width: usize) -> Vec<u8> {
    let (mut out, mut bits) = (Vec::new(), 0usize);
    for v in values {
        for b in 0..width {
            if bits.is_multiple_of(8) {
                out.push(0);
            }
            *out.last_mut().unwrap() |= (((v >> b) & 1) as u8) << (bits % 8);
            bits += 1;
        }
    }
    out
}

/// Bits needed for values up to `max`.
pub fn width(max: u64) -> usize {
    64 - max.leading_zeros() as usize
}

/// `values` in the RLE/bit-packed hybrid at `width` bits: runs of 8 or more equal values as
/// repeated runs, the rest bit-packed in groups of 8, the last group padded with zeros.
pub fn hybrid(values: &[u32], width: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < values.len() {
        let run = values[i..].iter().take_while(|&&v| v == values[i]).count();
        if run >= 8 {
            out.extend(uleb(run << 1));
            out.extend(&values[i].to_le_bytes()[..width.div_ceil(8)]);
            i += run;
        } else {
            let group = (0..8).map(|k| values.get(i + k).map_or(0, |&v| u64::from(v)));
            out.extend(uleb(1 << 1 | 1));
            out.extend(pack(group, width));
            i += 8;
        }
    }
    out
}

fn zigzag(v: i64) -> usize {
    ((v << 1) ^ (v >> 63)) as u64 as usize
}

/// `values` as DELTA_BINARY_PACKED of `bits`-bit integers (32 or 64), in whose width deltas
/// wrap, in blocks of 128 values, 4 miniblocks of 32 a block: the last miniblock with values
/// padded, later ones left out but their widths written.
pub fn delta_binary_packed(values: &[i64], bits: u32) -> Vec<u8> {
    let (block, miniblocks) = (128, 4);
    let mut out = [uleb(block), uleb(miniblocks), uleb(values.len())].concat();
    out.extend(uleb(zigzag(values.first().copied().unwrap_or(0))));
    // Wrapped to `bits`, sign-extended.
    let wrap = |v: i64| (v << (64 - bits)) >> (64 - bits);
    let unsigned = |v: i64| (v as u64) & (u64::MAX >> (64 - bits));
    let deltas: Vec<i64> = values
        .windows(2)
        .map(|w| wrap(w[1].wrapping_sub(w[0])))
        .collect();
    let per = block / miniblocks;
    for chunk in deltas.chunks(block) {
        let min = *chunk.iter().min().unwrap();
        out.extend(uleb(zigzag(min)));
        let minis: Vec<&[i64]> = chunk.chunks(per).collect();
        let widths: Vec<usize> = (0..miniblocks)
            .map(|m| {
                minis.get(m).map_or(0, |d| {
                    let max = d.iter().map(|&x| unsigned(x.wrapping_sub(min))).max();
                    width(max.unwrap_or(0))
                })
            })
            .collect();
        out.extend(widths.iter().map(|&w| w as u8));
        for (mini, &w) in minis.iter().zip(&widths) {
            let padded =
                (0..per).map(|k| mini.get(k).map_or(0, |&x| unsigned(x.wrapping_sub(min))));
            out.extend(pack(padded, w));
        }
    }
    out
}

/// Byte arrays as DELTA_LENGTH_BYTE_ARRAY: their lengths, then their bytes.
pub fn delta_length_byte_array(values: &[&[u8]]) -> Vec<u8> {
    let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
    [delta_binary_packed(&lengths, 32), values.concat()].concat()
}

/// Byte arrays as DELTA_BYTE_ARRAY: each one's prefix shared with the one before, then the
/// rest as DELTA_LENGTH_BYTE_ARRAY.
pub fn delta_byte_array(values: &[&[u8]]) -> Vec<u8> {
    let mut previous: &[u8] = &[];
    let (mut prefixes, mut suffixes) = (Vec::new(), Vec::new());
    for &value in values {
        let shared = value
            .iter()
            .zip(previous)
            .take_while(|(a, b)| a == b)
            .count();
        prefixes.push(shared as i64);
        suffixes.push(&value[shared..]);
        previous = value;
    }
    [
        delta_binary_packed(&prefixes, 32),
        delta_length_byte_array(&suffixes),
    ]
    .concat()
}

/// A value of any physical type the scanner decodes.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
}

impl Value {
    /// Its PLAIN encoding, except booleans, which pack: one byte, 0 or 1.
    fn plain(&self) -> Vec<u8> {
        match self {
            Value::Bool(b) => vec![u8::from(*b)],
            Value::Int32(v) => v.to_le_bytes().to_vec(),
            Value::Int64(v) => v.to_le_bytes().to_vec(),
            Value::Float(v) => v.to_le_bytes().to_vec(),
            Value::Double(v) => v.to_le_bytes().to_vec(),
            Value::Bytes(v) => v.clone(),
        }
    }
}

/// Values in PLAIN encoding, as `physical` type.
pub fn plain(physical: Physical, values: &[&Value]) -> Vec<u8> {
    match physical {
        Physical::Boolean => pack(values.iter().map(|v| u64::from(v.plain()[0])), 1),
        Physical::ByteArray => values
            .iter()
            .flat_map(|v| {
                let bytes = v.plain();
                [(bytes.len() as u32).to_le_bytes().to_vec(), bytes].concat()
            })
            .collect(),
        _ => values.iter().flat_map(|v| v.plain()).collect(),
    }
}

/// A random value of `physical` type, from a pool of about `distinct` values.
pub fn value(rng: &mut Rng, physical: Physical, distinct: u64) -> Value {
    let k = rng.below(distinct);
    // Mixed into the pool's seed, so that values are spread over the type's range.
    let wide = k.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (k << 7);
    match physical {
        Physical::Boolean => Value::Bool(k % 2 == 1),
        Physical::Int32 => Value::Int32(wide as i32),
        Physical::Int64 => Value::Int64(wide as i64),
        Physical::Float => Value::Float((wide % 100_000) as f32 / 8.0 - 3000.0),
        Physical::Double => Value::Double(wide as i64 as f64 / 1024.0),
        Physical::FixedLenByteArray(n) => Value::Bytes(
            (0..n)
                .map(|i| (wide >> (i % 8 * 8)) as u8 ^ i as u8)
                .collect(),
        ),
        // A shared prefix of 0 to 30 bytes, then a suffix of 0 to 30 bytes; one in 50 long.
        _ => {
            let prefix = format!(
                "{:.*}",
                (k % 31) as usize,
                "https://example.com/a/b/c/d/e/f/g"
            );
            let len = if k % 50 == 7 {
                300
            } else {
                (wide % 31) as usize
            };
            let suffix = (0..len).map(|i| b'a' + ((wide >> (i % 60)) % 26) as u8);
            Value::Bytes(prefix.bytes().chain(suffix).collect())
        }
    }
}

/// A synthetic column chunk, and what decoding it needs.
pub struct Chunk {
    pub bytes: Vec<u8>,
    /// Its pages' bytes decompressed, headers included.
    pub uncompressed: usize,
    pub dictionary: bool,
    /// The arena room its largest page takes: twice the page for DELTA_BYTE_ARRAY.
    pub largest: usize,
    /// Its dictionary page's decompressed size, if it has one.
    pub dictionary_size: usize,
    /// What its dictionary takes of the dictionary budget: the larger of its page and 4 bytes
    /// an entry.
    pub dictionary_room: usize,
    /// Pages of each kind: dictionary, PLAIN, dictionary ids, RLE, and the delta encodings.
    pub pages: [usize; 7],
    /// Each page's type and encoding, by their Thrift codes, in order.
    pub encodings: Vec<(i32, i32)>,
    /// Each page's decompressed size, in the same order.
    pub sizes: Vec<usize>,
    /// Each page's least and greatest value, if its header gives them, in the same order.
    pub bounds: Vec<Option<(i64, i64)>>,
    /// Bytes of byte-array values on pages of values rather than dictionary ids.
    pub value_bytes: usize,
}

pub const DATA_PAGE: i32 = 0;
pub const DICTIONARY_PAGE: i32 = 2;
pub const DATA_PAGE_V2: i32 = 3;

pub const PLAIN: i32 = 0;
const RLE: i32 = 3;
const DELTA_BINARY_PACKED: i32 = 5;
pub const DELTA_LENGTH_BYTE_ARRAY: i32 = 6;
pub const DELTA_BYTE_ARRAY: i32 = 7;

/// How a chunk's data pages are cut and encoded.
#[derive(Clone, Copy)]
pub enum Pages<'a> {
    /// Random sizes, a dictionary two times in three, and every encoding the type allows.
    Random,
    /// No dictionary, and these pages in order: each its rows and its encoding's Thrift code.
    /// They must cover the rows.
    Fixed(&'a [(usize, i32)]),
}

/// `rows` as a column chunk of `column` type, in pages of random sizes, V1 and V2, in every
/// encoding the type allows. With a dictionary, pages are dictionary-encoded until a random
/// row, then fall back to other encodings, now and then going back to the dictionary.
pub fn chunk(rng: &mut Rng, column: ColumnType, rows: &[Option<Value>]) -> Chunk {
    chunk_with(rng, column, rows, Pages::Random)
}

/// `rows` as a column chunk of `column` type, its pages as `pages` says. Fixed pages are still
/// V1 or V2 at random, which neither lending nor packing depends on.
pub fn chunk_with(
    rng: &mut Rng,
    column: ColumnType,
    rows: &[Option<Value>],
    pages: Pages,
) -> Chunk {
    let physical = column.physical;
    let use_dictionary = matches!(pages, Pages::Random) && !rng.one_in(3);
    let mut entries: Vec<Vec<u8>> = Vec::new();
    if use_dictionary {
        for value in rows.iter().flatten() {
            if !entries.contains(&value.plain()) {
                entries.push(value.plain());
            }
        }
    }
    let fallback = match rng.one_in(2) {
        true => rng.below(rows.len() as u64 + 1) as usize,
        false => rows.len(),
    };
    let mut out = Chunk {
        bytes: Vec::new(),
        uncompressed: 0,
        dictionary: use_dictionary,
        largest: 0,
        dictionary_size: 0,
        dictionary_room: 0,
        pages: [0; 7],
        encodings: Vec::new(),
        sizes: Vec::new(),
        bounds: Vec::new(),
        value_bytes: 0,
    };
    let add = |out: &mut Chunk, (header, body): (Vec<u8>, Vec<u8>), size, room, bounds| {
        out.uncompressed += header.len() + size;
        out.sizes.push(size);
        out.bounds.push(bounds);
        out.largest = out.largest.max(room);
        out.bytes.extend(header);
        out.bytes.extend(body);
    };
    if use_dictionary {
        let values: Vec<Value> = entries.iter().map(|e| from_plain(physical, e)).collect();
        let page = plain(physical, &values.iter().collect::<Vec<_>>());
        let stored = compress(column.codec, &page);
        let encoding = if rng.one_in(2) { 0 } else { 2 };
        let header = dictionary_header(
            page.len() as i32,
            stored.len() as i32,
            entries.len() as i32,
            encoding,
        );
        out.dictionary_size = page.len();
        out.dictionary_room = page.len().max(4 * entries.len());
        out.pages[0] += 1;
        out.encodings.push((DICTIONARY_PAGE, encoding));
        add(&mut out, (header, stored), page.len(), page.len(), None);
    }
    let most = 1 + rng.below(200) as usize;
    let mut fixed = match pages {
        Pages::Random => [].iter(),
        Pages::Fixed(pages) => pages.iter(),
    };
    let mut at = 0;
    while at < rows.len() {
        let (n, chosen) = match pages {
            Pages::Random => (
                (1 + rng.below(most as u64) as usize).min(rows.len() - at),
                None,
            ),
            Pages::Fixed(_) => {
                let &(n, encoding) = fixed.next().expect("fixed pages cover the rows");
                (n, Some(encoding))
            }
        };
        let page_rows = &rows[at..at + n];
        let ids = use_dictionary && (at < fallback || rng.one_in(8));
        at += n;
        let present: Vec<&Value> = page_rows.iter().flatten().collect();
        let value_bytes = match ids {
            true => 0,
            false => present
                .iter()
                .map(|v| match v {
                    Value::Bytes(b) => b.len(),
                    _ => 0,
                })
                .sum::<usize>(),
        };
        out.value_bytes += value_bytes;
        let encoding = match (chosen, ids) {
            (Some(encoding), _) => encoding,
            (None, true) => [2, 8][rng.below(2) as usize],
            (None, false) => {
                let choices: &[i32] = match physical {
                    Physical::Boolean => &[PLAIN, RLE],
                    Physical::Int32 | Physical::Int64 => &[PLAIN, DELTA_BINARY_PACKED],
                    Physical::ByteArray => &[PLAIN, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY],
                    _ => &[PLAIN],
                };
                choices[rng.below(choices.len() as u64) as usize]
            }
        };
        let values = match encoding {
            2 | 8 => {
                let ids: Vec<u32> = present
                    .iter()
                    .map(|v| entries.iter().position(|e| *e == v.plain()).unwrap() as u32)
                    .collect();
                let bits = width(entries.len().saturating_sub(1) as u64);
                [vec![bits as u8], hybrid(&ids, bits)].concat()
            }
            RLE => {
                let bits: Vec<u32> = present.iter().map(|v| u32::from(v.plain()[0])).collect();
                let runs = hybrid(&bits, 1);
                [(runs.len() as u32).to_le_bytes().to_vec(), runs].concat()
            }
            DELTA_BINARY_PACKED => {
                let ints: Vec<i64> = present
                    .iter()
                    .map(|v| match v {
                        Value::Int32(x) => i64::from(*x),
                        Value::Int64(x) => *x,
                        _ => unreachable!(),
                    })
                    .collect();
                let bits = if physical == Physical::Int32 { 32 } else { 64 };
                delta_binary_packed(&ints, bits)
            }
            DELTA_LENGTH_BYTE_ARRAY | DELTA_BYTE_ARRAY => {
                let bytes: Vec<Vec<u8>> = present.iter().map(|v| v.plain()).collect();
                let slices: Vec<&[u8]> = bytes.iter().map(Vec::as_slice).collect();
                match encoding {
                    DELTA_LENGTH_BYTE_ARRAY => delta_length_byte_array(&slices),
                    _ => delta_byte_array(&slices),
                }
            }
            _ => plain(physical, &present),
        };
        out.pages[match encoding {
            2 | 8 => 2,
            PLAIN => 1,
            RLE => 3,
            code => code as usize - 1,
        }] += 1;
        let levels: Vec<u32> = page_rows.iter().map(|r| u32::from(r.is_some())).collect();
        let nulls = (n - present.len()) as i32;
        // Integer pages of an odd number of rows carry statistics, as writers' pages mostly do.
        let ints = present.iter().filter_map(|v| match v {
            Value::Int32(x) => Some(i64::from(*x)),
            Value::Int64(x) => Some(*x),
            _ => None,
        });
        let bounds = match n % 2 {
            1 => ints.clone().min().zip(ints.max()),
            _ => None,
        };
        let plain_bound = |v: i64| match physical {
            Physical::Int32 => (v as i32).to_le_bytes().to_vec(),
            _ => v.to_le_bytes().to_vec(),
        };
        let stats = bounds.map(|(min, max)| (plain_bound(min), plain_bound(max)));
        let stats = stats
            .as_ref()
            .map(|(min, max)| (min.as_slice(), max.as_slice()));
        let v1 = rng.one_in(2);
        out.encodings
            .push((if v1 { DATA_PAGE } else { DATA_PAGE_V2 }, encoding));
        let (header, body, size) = if v1 {
            // V1: levels, with their length, then values; compressed together.
            let levels = match column.optional {
                true => {
                    let runs = hybrid(&levels, 1);
                    [(runs.len() as u32).to_le_bytes().to_vec(), runs].concat()
                }
                false => Vec::new(),
            };
            let page = [levels, values].concat();
            let stored = compress(column.codec, &page);
            let (size, rows) = (page.len() as i32, n as i32);
            let header = v1_header_with(size, stored.len() as i32, rows, encoding, stats);
            (header, stored, page.len())
        } else {
            // V2: levels raw, then values, compressed or not.
            let levels = match column.optional {
                true => hybrid(&levels, 1),
                false => Vec::new(),
            };
            let compressed = rng.one_in(2);
            let stored = match compressed {
                true => compress(column.codec, &values),
                false => values.clone(),
            };
            let size = (levels.len() + values.len()) as i32;
            let fields = [n as i32, nulls, n as i32, encoding, levels.len() as i32, 0];
            let body = [levels, stored].concat();
            (
                v2_header_with(size, body.len() as i32, fields, compressed, stats),
                body,
                size as usize,
            )
        };
        let room = if encoding == DELTA_BYTE_ARRAY {
            2 * size
        } else {
            size
        };
        add(&mut out, (header, body), size, room, bounds);
    }
    out
}

/// The value a PLAIN-encoded entry holds, as `physical` type: booleans as one byte.
fn from_plain(physical: Physical, bytes: &[u8]) -> Value {
    let array = |n: usize| -> [u8; 8] {
        let mut a = [0; 8];
        a[..n].copy_from_slice(bytes);
        a
    };
    match physical {
        Physical::Boolean => Value::Bool(bytes[0] != 0),
        Physical::Int32 => Value::Int32(i32::from_le_bytes(array(4)[..4].try_into().unwrap())),
        Physical::Int64 => Value::Int64(i64::from_le_bytes(array(8))),
        Physical::Float => Value::Float(f32::from_le_bytes(array(4)[..4].try_into().unwrap())),
        Physical::Double => Value::Double(f64::from_le_bytes(array(8))),
        _ => Value::Bytes(bytes.to_vec()),
    }
}
