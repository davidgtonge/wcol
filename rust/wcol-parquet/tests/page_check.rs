//! Every column of every test file, decoded page by page with `page.rs` in reads of random
//! sizes, matches its goldens: DuckDB's answers and the digest of every row recorded when the
//! scanner matched the old engine's row by row. Byte arrays are read into small buffers, so that
//! reads stop early and resume.
//!
//! The test files lack some forms of page that v2 decodes: compressed V2 pages and RLE
//! booleans. So the fixtures are also decoded with their pages rewritten into those forms,
//! holding the same rows, and must still match the originals' goldens.

#[expect(dead_code, reason = "only a part of it is used here")]
mod oracle;
#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::borrow::Cow;
use std::path::{Path, PathBuf};

use compact_parquet_thrift::parquet::page_header;
use oracle::{planned, Column, Values};
use support::{compress, uleb, v1_header, v1_header_with, v2_header, v2_header_with, Rng};
use wcol_parquet::codec::{Codec, Decompressor};
use wcol_parquet::encoding::{Encoding, Physical};
use wcol_parquet::internals::levels::Hybrid;
use wcol_parquet::internals::page;
use wcol_parquet::internals::page::{ColumnType, DataPage, Kind, Out};

/// A column's decoded values, in the oracle's form: integers widened to `i64`, floats to
/// `f64`, byte arrays as offsets and bytes. A NULL row is zero, or empty.
fn empty(physical: Physical) -> Values {
    match physical {
        Physical::Float | Physical::Double => Values::Float(Vec::new()),
        Physical::ByteArray | Physical::FixedLenByteArray(_) => Values::Bytes {
            offsets: vec![0],
            bytes: Vec::new(),
        },
        _ => Values::Int(Vec::new()),
    }
}

/// Append one value: dictionary entry `id` of `dictionary`.
fn push_entry(values: &mut Values, dictionary: &Values, id: usize) {
    match (values, dictionary) {
        (Values::Int(v), Values::Int(d)) => v.push(d[id]),
        (Values::Float(v), Values::Float(d)) => v.push(d[id]),
        (
            Values::Bytes { offsets, bytes },
            Values::Bytes {
                offsets: o,
                bytes: d,
            },
        ) => {
            bytes.extend_from_slice(&d[o[id] as usize..o[id + 1] as usize]);
            offsets.push(bytes.len() as u32);
        }
        _ => unreachable!(),
    }
}

fn push_null(values: &mut Values) {
    match values {
        Values::Int(v) => v.push(0),
        Values::Float(v) => v.push(0.0),
        Values::Bytes { offsets, bytes } => offsets.push(bytes.len() as u32),
    }
}

/// Up to `rows` values from `page` (a data page, or with `dictionary` set, a dictionary page)
/// of `physical` type, appended to `values`; `present` gets their flags. Returns the rows
/// read. Byte arrays go through a `cap`-byte buffer.
#[expect(clippy::too_many_arguments, reason = "each is one thing a test varies")]
fn read(
    reader: Option<&mut DataPage>,
    page: &[u8],
    physical: Physical,
    rows: usize,
    cap: usize,
    previous: &mut [u8],
    values: &mut Values,
    present: &mut Vec<u8>,
) -> usize {
    let mut flags = vec![9; rows];
    let run = |out: Out<'_>| match reader {
        Some(reader) => reader.read(page, &mut flags, out).unwrap(),
        None => {
            page::dictionary(page, physical, rows as u32, out).unwrap();
            rows
        }
    };
    // Numbers decode at their physical width, widened here to the oracle's form.
    let read = match (physical, values) {
        (Physical::Boolean, Values::Int(v)) => {
            let mut out = vec![9u8; rows];
            let read = run(Out::Bools(&mut out));
            v.extend(out[..read].iter().map(|&b| i64::from(b)));
            read
        }
        (Physical::Int32, Values::Int(v)) => {
            let mut out = vec![9i32; rows];
            let read = run(Out::Int32(&mut out));
            v.extend(out[..read].iter().map(|&n| i64::from(n)));
            read
        }
        (Physical::Int64, Values::Int(v)) => {
            let mut out = vec![9; rows];
            let read = run(Out::Int64(&mut out));
            v.extend(&out[..read]);
            read
        }
        (Physical::Float, Values::Float(v)) => {
            let mut out = vec![9.0f32; rows];
            let read = run(Out::Float(&mut out));
            v.extend(out[..read].iter().map(|&f| f64::from(f)));
            read
        }
        (Physical::Double, Values::Float(v)) => {
            let mut out = vec![9.0; rows];
            let read = run(Out::Double(&mut out));
            v.extend(&out[..read]);
            read
        }
        (_, Values::Bytes { offsets, bytes }) => {
            let (mut ends, mut data, mut used) = (vec![9; rows], vec![0; cap], 0);
            let read = run(Out::Bytes {
                ends: &mut ends,
                data: &mut data,
                used: &mut used,
                previous,
            });
            let mut start = 0;
            for &end in &ends[..read] {
                bytes.extend_from_slice(&data[start..end as usize]);
                offsets.push(bytes.len() as u32);
                start = end as usize;
            }
            read
        }
        (physical, values) => panic!("{physical:?} into {values:?}"),
    };
    present.extend(&flags[..read]);
    read
}

/// Up to `rows` rows of data page `reader`, appended as [`read`] appends them; with `ids`, the
/// dictionary its ids index, resolved.
#[expect(clippy::too_many_arguments, reason = "each is one thing a test varies")]
fn read_rows(
    reader: &mut DataPage,
    page: &[u8],
    ids: Option<&Values>,
    physical: Physical,
    rows: usize,
    cap: usize,
    previous: &mut [u8],
    (values, present): (&mut Values, &mut Vec<u8>),
) -> usize {
    let Some(dictionary) = ids else {
        return read(
            Some(reader),
            page,
            physical,
            rows,
            cap,
            previous,
            values,
            present,
        );
    };
    let (mut ids, mut flags) = (vec![9; rows], vec![9; rows]);
    let read = reader.read(page, &mut flags, Out::Ids(&mut ids)).unwrap();
    for (&id, &p) in ids[..read].iter().zip(&flags) {
        match p {
            1 => push_entry(values, dictionary, id as usize),
            _ => push_null(values),
        }
    }
    present.extend(&flags[..read]);
    read
}

/// Leaf `leaf` of `file`, every row group, as `page.rs` decodes it; with `rewritten`, after
/// rewriting its pages (see [`rewrite`]).
fn decode(
    file: &planned::File,
    leaf: usize,
    rng: &mut Rng,
    rewritten: Option<&mut Rewritten>,
) -> Column {
    let spec = &file.plan.leaves[leaf];
    let physical = file.column_type(file.chunks(leaf).next().unwrap()).physical;
    let mut values = empty(physical);
    let mut present = Vec::new();
    let codecs = file.chunks(leaf).map(|chunk| file.column_type(chunk).codec);
    let mut decompressor = Decompressor::new(codecs).unwrap();
    let err = |row_group| format!("{} row group {row_group}", spec.name);
    let mut rewritten = rewritten;
    for chunk in file.chunks(leaf) {
        let column = file.column_type(chunk);
        let bytes = match rewritten.as_deref_mut() {
            Some(counts) => Cow::Owned(rewrite(column, file.chunk_bytes(chunk), counts)),
            None => Cow::Borrowed(file.chunk_bytes(chunk)),
        };
        let mut dictionary = None;
        let mut at = 0;
        while at < bytes.len() {
            let (header, len) = page::header(&bytes[at..], column)
                .unwrap_or_else(|e| panic!("{}: {e:?}", err(chunk.row_group)))
                .unwrap();
            let body = &bytes[at + len..at + len + header.stored];
            at += len + header.stored;
            // The stored bytes in pieces of random sizes, as reads would bring them.
            let mut page = vec![0; header.size];
            header.start(&mut decompressor);
            let mut fed = 0;
            while fed < body.len() {
                let most = [16, 1000, 1 << 16][rng.below(3) as usize];
                let n = (1 + rng.below(most) as usize).min(body.len() - fed);
                header
                    .feed(&body[fed..fed + n], fed, &mut page, &mut decompressor)
                    .unwrap();
                fed += n;
            }
            header.finish(fed, &page, &mut decompressor).unwrap();
            // A DELTA_BYTE_ARRAY page's longest value fits its size (see `Out::Bytes`).
            let mut previous = vec![0; header.size];
            match header.kind {
                Kind::Dictionary { entries } => {
                    let (mut d, mut flags) = (empty(physical), Vec::new());
                    let n = entries as usize;
                    let read = read(
                        None,
                        &page,
                        physical,
                        n,
                        page.len(),
                        &mut [],
                        &mut d,
                        &mut flags,
                    );
                    assert_eq!(read, n, "{}: dictionary", err(chunk.row_group));
                    dictionary = Some(d);
                }
                Kind::Data(data) => {
                    let entries = |d: &Values| match d {
                        Values::Int(v) => v.len(),
                        Values::Float(v) => v.len(),
                        Values::Bytes { offsets, .. } => offsets.len() - 1,
                    } as u32;
                    let ids = match data.encoding {
                        Encoding::Dictionary => dictionary.as_ref(),
                        _ => None,
                    };
                    let new = || DataPage::new(&page, data, dictionary.as_ref().map(entries));
                    let mut reader = new().unwrap();
                    let (first, mut cap) = (
                        present.len(),
                        [16, 4096, 1 << 16, page.len() + 1][rng.below(4) as usize],
                    );
                    while reader.rows_left() > 0 {
                        let most = [7, 300, 40_000][rng.below(3) as usize];
                        let rows = 1 + rng.below(most) as usize;
                        let into = (&mut values, &mut present);
                        let read = read_rows(
                            &mut reader,
                            &page,
                            ids,
                            physical,
                            rows,
                            cap,
                            &mut previous,
                            into,
                        );
                        // A value larger than the buffer: give it more room.
                        if read == 0 {
                            cap *= 2;
                        }
                    }
                    // Its header's statistics, if any, bound the values it holds.
                    if let (Some((min, max)), Values::Int(v)) = (data.bounds, &values) {
                        let held = (first..present.len()).filter(|&r| present[r] != 0);
                        let outside = held.map(|r| v[r]).find(|v| !(min..=max).contains(v));
                        assert_eq!(outside, None, "{}: {min}..={max}", err(chunk.row_group));
                    }
                    // The page again, passing over rows at random between reads: each row read
                    // after rows passed over is the row read straight through.
                    let (mut reader, mut row) = (new().unwrap(), first);
                    while reader.rows_left() > 0 {
                        let most = [3, 300][rng.below(2) as usize];
                        let rows = 1 + rng.below(most) as usize;
                        if rng.one_in(2) {
                            row += reader.skip(&page, rows, &mut previous).unwrap();
                            continue;
                        }
                        let (mut got, mut flags) = (empty(physical), Vec::new());
                        let into = (&mut got, &mut flags);
                        let read = read_rows(
                            &mut reader,
                            &page,
                            ids,
                            physical,
                            rows,
                            page.len() + 1,
                            &mut previous,
                            into,
                        );
                        for k in 0..read {
                            let ours = (flags[k], oracle::value(&got, k));
                            let want = (present[row + k], oracle::value(&values, row + k));
                            assert_eq!(ours, want, "{}: row {}", err(chunk.row_group), row + k);
                        }
                        row += read;
                    }
                    assert_eq!(
                        row,
                        present.len(),
                        "{}: rows passed over",
                        err(chunk.row_group)
                    );
                }
            }
        }
    }
    Column {
        name: spec.name.clone(),
        values,
        present: present.iter().map(|&p| p == 1).collect(),
    }
}

fn check_file(path: &Path, rng: &mut Rng, mut rewritten: Option<&mut Rewritten>) {
    let file = planned::open(path).unwrap();
    let mut goldens = oracle::Goldens::of(path);
    for leaf in 0..file.plan.leaves.len() {
        let ours = decode(&file, leaf, rng, rewritten.as_deref_mut());
        assert_eq!(ours.present.len() as u64, file.plan.rows, "{}", ours.name);
        goldens.check(leaf, &ours);
    }
    goldens.finish();
}

/// The shared fixtures and this crate's own.
fn fixtures() -> Vec<PathBuf> {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let dirs = [
        here.join("../../tests/fixtures"),
        here.join("tests/fixtures"),
    ];
    let files: Vec<PathBuf> = dirs
        .iter()
        .flat_map(|dir| std::fs::read_dir(dir).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
        .collect();
    assert_eq!(files.len(), 8);
    files
}

#[test]
fn every_fixture_column_matches_its_goldens() {
    let mut rng = Rng(3);
    for path in fixtures() {
        check_file(&path, &mut rng, None);
    }
}

#[test]
fn rewritten_fixture_pages_match_their_goldens() {
    let (mut rng, mut rewritten) = (Rng(4), Rewritten::default());
    for path in fixtures() {
        check_file(&path, &mut rng, Some(&mut rewritten));
    }
    let Rewritten {
        v2, raw_v2, rle, ..
    } = rewritten;
    assert!(
        v2[1] >= 20 && v2[2] >= 15 && v2[3] >= 15 && raw_v2 >= 30 && rle >= 20,
        "{rewritten:?}"
    );
}

#[test]
fn every_hits_column_matches_its_goldens() {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    check_file(
        &here.join("../../data/hits_subset_500k.parquet"),
        &mut Rng(9),
        None,
    );
}

/// Pages rewritten, by kind.
#[derive(Debug, Default)]
struct Rewritten {
    /// V2 pages with compressed values, by codec: uncompressed, Snappy, gzip, ZSTD.
    v2: [usize; 4],
    /// V2 pages that say their values are not compressed, in a compressed chunk.
    raw_v2: usize,
    /// PLAIN boolean pages made RLE.
    rle: usize,
    /// V1 data pages seen, across chunks: which form a page takes alternates with it.
    seen: usize,
}

/// `bytes`, a column chunk, with its V1 data pages rewritten as forms the test files lack,
/// holding the same rows. PLAIN booleans become RLE: their bits are packed as the hybrid's
/// groups are, so they need only its framing. Every other page becomes V2: its levels stored
/// raw, its values compressed again with the chunk's codec or, every fourth page, left
/// uncompressed.
fn rewrite(column: ColumnType, bytes: &[u8], counts: &mut Rewritten) -> Vec<u8> {
    let mut decompressor = Decompressor::new([column.codec]).unwrap();
    let (mut out, mut at) = (Vec::new(), 0);
    while at < bytes.len() {
        let (h, len) = page_header(&bytes[at..]).unwrap();
        let stored = h.compressed_size.unwrap() as usize;
        let (header, body) = (&bytes[at..at + len], &bytes[at + len..at + len + stored]);
        at += len + stored;
        let booleans = column.physical == Physical::Boolean && h.data_v1_encoding == Some(0);
        counts.seen += usize::from(h.page_type == Some(0));
        let k = counts.seen;
        if h.page_type != Some(0) || (k % 2 == 1 && !booleans) {
            out.extend([header, body].concat());
            continue;
        }
        let mut page = vec![0; h.uncompressed_size.unwrap() as usize];
        decompressor
            .decompress(column.codec, body, &mut page)
            .unwrap();
        // A V1 page's levels: a 4-byte length, then the levels; none for a required column.
        let levels_end = match column.optional {
            true => 4 + u32::from_le_bytes(page[..4].try_into().unwrap()) as usize,
            false => 0,
        };
        let (mut encoding, mut values) = (h.data_v1_encoding.unwrap(), page[levels_end..].to_vec());
        if booleans {
            let run = uleb(values.len() << 1 | 1);
            let len = (run.len() + values.len()) as u32;
            values = [&len.to_le_bytes()[..], &run, &values].concat();
            encoding = 3;
            counts.rle += 1;
        }
        let rows = h.data_v1_num_values.unwrap();
        let (header, body) = if k % 2 == 1 {
            let body = compress(column.codec, &[&page[..levels_end], &values].concat());
            let size = (levels_end + values.len()) as i32;
            (v1_header(size, body.len() as i32, rows, encoding), body)
        } else {
            let levels = &page[4.min(levels_end)..levels_end];
            let mut present = vec![0; rows as usize];
            let mut hybrid = Hybrid::new(0, levels.len(), 1).unwrap();
            match column.optional {
                true => hybrid.decode_bytes(levels, &mut present).unwrap(),
                false => present.fill(1),
            }
            let nulls = present.iter().filter(|&&p| p == 0).count() as i32;
            let compressed = !k.is_multiple_of(4);
            let size = (levels.len() + values.len()) as i32;
            let values = match compressed {
                true => compress(column.codec, &values),
                false => values.clone(),
            };
            match (compressed, column.codec) {
                (true, codec) => counts.v2[codec as usize] += 1,
                (false, Codec::Uncompressed) => {}
                (false, _) => counts.raw_v2 += 1,
            }
            let body = [levels, &values].concat();
            let fields = [rows, nulls, rows, encoding, levels.len() as i32, 0];
            (v2_header(size, body.len() as i32, fields, compressed), body)
        };
        out.extend([header, body].concat());
    }
    out
}

/// A data page's header bounds its values only for an integer column, and only with a least and
/// a greatest of the column's width, the least not above the greatest; in V1 and V2 headers.
#[test]
fn page_statistics_bound_only_integers_of_the_column_width() {
    let bounds = |physical, header: Vec<u8>| {
        let column = ColumnType {
            physical,
            optional: true,
            codec: Codec::Uncompressed,
        };
        match page::header(&header, column).unwrap().unwrap().0.kind {
            Kind::Data(data) => data.bounds,
            kind => panic!("{kind:?}"),
        }
    };
    let v1 = |min: &[u8], max: &[u8]| v1_header_with(8, 8, 2, 0, Some((min, max)));
    let v2 =
        |min: &[u8], max: &[u8]| v2_header_with(8, 8, [2, 0, 2, 0, 1, 0], true, Some((min, max)));
    let (lo32, hi32) = ((-5i32).to_le_bytes(), 9i32.to_le_bytes());
    let (lo64, hi64) = ((-5i64).to_le_bytes(), 9i64.to_le_bytes());
    for header in [v1, v2] {
        assert_eq!(bounds(Physical::Int32, header(&lo32, &hi32)), Some((-5, 9)));
        assert_eq!(bounds(Physical::Int64, header(&lo64, &hi64)), Some((-5, 9)));
        // Not of the column's width, ordered the other way, or not an integer column.
        assert_eq!(bounds(Physical::Int32, header(&lo64, &hi64)), None);
        assert_eq!(bounds(Physical::Int64, header(&lo32, &hi32)), None);
        assert_eq!(bounds(Physical::Int32, header(&hi32, &lo32)), None);
        assert_eq!(bounds(Physical::Double, header(&lo64, &hi64)), None);
    }
    // An unsigned order's least and greatest of different signs, as read here, say nothing.
    let (small, large) = (1i64.to_le_bytes(), (-1i64).to_le_bytes());
    assert_eq!(bounds(Physical::Int64, v1(&small, &large)), None);
    assert_eq!(bounds(Physical::Int64, v1_header(8, 8, 2, 0)), None);
}
