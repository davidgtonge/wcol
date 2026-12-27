//! Synthetic Parquet files: row groups of the same columns, each chunk of many pages written by
//! [`super::chunk`], and a footer the scanner reads as it reads any file's.

use compact_parquet_thrift::{SliceSink, WireType, Writer};
use wcol_parquet::codec::Codec;
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer;
use wcol_parquet::footer::Footer;
use wcol_parquet::internals::page;
use wcol_parquet::internals::page::ColumnType;
use wcol_parquet::internals::string_share;

use super::{Chunk, Pages, Rng, Value};

/// A synthetic file and what it was written from.
pub struct File {
    pub bytes: Vec<u8>,
    pub footer: Footer,
    /// Each column's physical type, and whether it is optional.
    pub layouts: Vec<(Physical, bool)>,
    /// Each row group's chunks, column by column, and the values they were written from.
    pub row_groups: Vec<Group>,
}

pub struct Group {
    pub rows: u64,
    pub types: Vec<ColumnType>,
    pub chunks: Vec<Chunk>,
    /// What each chunk's footer says of its encodings.
    pub listings: Vec<Listing>,
    /// Where each chunk starts in the file.
    pub starts: Vec<u64>,
    pub truths: Vec<Vec<Option<Value>>>,
}

/// What a chunk's footer says of its pages' encodings, as writers differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    /// Nothing: no `encodings` and no `encoding_stats`.
    Nothing,
    /// The data pages' encodings only, as the hits subset's writer lists them.
    DataPages,
    /// Every page's encoding and RLE, for levels, as many writers list them.
    Every,
    /// Every page's, with `encoding_stats` counting each kind of page's.
    Stats,
    /// Dictionary ids only, whatever the pages are: too little, for a chunk that has values.
    Ids,
    /// PLAIN only, whatever the pages are: too little, for a chunk that has dictionary ids.
    Values,
}

impl File {
    /// Room for every column's largest page at once, and no more, so pages move.
    pub fn page_bytes(&self) -> usize {
        let columns = self.footer.leaves().len();
        let largest = |c: usize| {
            let rooms = self.row_groups.iter().map(|g| &g.chunks[c]);
            rooms.map(|k| k.largest.max(k.dictionary_size)).max()
        };
        (0..columns).map(|c| largest(c).unwrap_or(0)).sum()
    }

    /// Room for `columns`' pages of the row group whose pages take the most, as a scan sized from
    /// its footer has: no row group's page beside another's.
    pub fn group_page_bytes(&self, columns: &[usize]) -> usize {
        let room = |g: &Group| {
            let chunks = columns.iter().map(|&c| &g.chunks[c]);
            chunks
                .map(|k| k.largest.max(k.dictionary_size))
                .sum::<usize>()
        };
        self.row_groups.iter().map(room).max().unwrap_or(0)
    }

    /// Room for the dictionaries of the row group whose dictionaries take the most.
    pub fn dictionary_bytes(&self) -> usize {
        let room = |g: &Group| g.chunks.iter().map(|c| c.dictionary_room).sum::<usize>();
        self.row_groups.iter().map(room).max().unwrap_or(0)
    }

    /// A string buffer giving each of `columns` room for its longest value in every row group,
    /// split as the scanner splits it, and `extra` bytes more.
    pub fn string_bytes(&self, columns: &[usize], extra: usize) -> usize {
        let claim = |g, c| string_share(&self.footer, g, c).map(|size| size as usize);
        let mut most = 0;
        for (g, group) in self.row_groups.iter().enumerate() {
            let claims = columns.iter().filter_map(|&c| Some((c, claim(g, c)?)));
            let total: usize = claims.clone().map(|(_, size)| size).sum();
            for (c, size) in claims.filter(|_| group.rows > 0) {
                // A region is at least its share of the buffer less a byte.
                most = most.max(((self.longest(c) + 1) * total).div_ceil(size));
            }
        }
        most + extra
    }

    /// The longest byte array in column `c`.
    pub fn longest(&self, c: usize) -> usize {
        let values = self.row_groups.iter().flat_map(|g| &g.truths[c]);
        let lengths = values.map(|v| match v {
            Some(Value::Bytes(b)) => b.len(),
            _ => 0,
        });
        lengths.max().unwrap_or(0)
    }
}

/// A file of 1 to 4 row groups, some perhaps of no rows, of 1 to 4 columns of random types,
/// each chunk with a codec of its own.
pub fn file(rng: &mut Rng) -> File {
    let codecs = [Codec::Uncompressed, Codec::Snappy, Codec::Gzip, Codec::Zstd];
    let layouts: Vec<(Physical, bool)> = (0..1 + rng.below(4))
        .map(|_| (physical(rng), !rng.one_in(4)))
        .collect();
    let mut bytes = b"PAR1".to_vec();
    let mut row_groups = Vec::new();
    for _ in 0..1 + rng.below(4) {
        let rows = match rng.one_in(8) {
            true => 0,
            false => 1 + rng.below(1500),
        };
        let mut group = Group {
            rows,
            types: Vec::new(),
            chunks: Vec::new(),
            listings: Vec::new(),
            starts: Vec::new(),
            truths: Vec::new(),
        };
        for &(physical, optional) in &layouts {
            let column = ColumnType {
                physical,
                optional,
                codec: codecs[rng.below(4) as usize],
            };
            let nulls = match optional {
                true => [0, 1, 3, 10, 100][rng.below(5) as usize],
                false => 0,
            };
            let distinct = [1, 2, 10, 1000, 1 << 40][rng.below(5) as usize];
            let truth: Vec<Option<Value>> = (0..rows)
                .map(|_| match nulls > 0 && rng.below(10) < nulls.min(10) {
                    true => None,
                    false => Some(super::value(rng, physical, distinct)),
                })
                .collect();
            let chunk = match rows {
                // A footer needs a data page; the scan never reads it.
                0 => empty_chunk(),
                _ => super::chunk(rng, column, &truth),
            };
            group.starts.push(bytes.len() as u64);
            bytes.extend(&chunk.bytes);
            group.types.push(column);
            group.chunks.push(chunk);
            group.listings.push(listing(rng));
            group.truths.push(truth);
        }
        row_groups.push(group);
    }
    finish(bytes, layouts, row_groups)
}

/// What one writer or another says of a chunk's encodings, truly.
pub fn listing(rng: &mut Rng) -> Listing {
    let listings = [
        Listing::Nothing,
        Listing::DataPages,
        Listing::Every,
        Listing::Stats,
    ];
    listings[rng.below(4) as usize]
}

/// A file of one row group, uncompressed, whose columns hold `truths`, all of one length, in
/// pages as `pages` says. Each chunk's footer lists nothing of its encodings.
pub fn file_of(
    rng: &mut Rng,
    layouts: &[(Physical, bool)],
    truths: Vec<Vec<Option<Value>>>,
    pages: Pages,
) -> File {
    groups_of(rng, layouts, vec![truths], pages, Listing::Nothing)
}

/// [`file_of`], of a row group for each of `groups`, each chunk's footer listing its encodings
/// as `listing` says.
pub fn groups_of(
    rng: &mut Rng,
    layouts: &[(Physical, bool)],
    groups: Vec<Vec<Vec<Option<Value>>>>,
    pages: Pages,
    listing: Listing,
) -> File {
    let mut bytes = b"PAR1".to_vec();
    let mut row_groups = Vec::new();
    for truths in groups {
        let mut group = Group {
            rows: truths[0].len() as u64,
            types: Vec::new(),
            chunks: Vec::new(),
            listings: Vec::new(),
            starts: Vec::new(),
            truths: Vec::new(),
        };
        for (&(physical, optional), truth) in layouts.iter().zip(truths) {
            let column = ColumnType {
                physical,
                optional,
                codec: Codec::Uncompressed,
            };
            let chunk = super::chunk_with(rng, column, &truth, pages);
            group.starts.push(bytes.len() as u64);
            bytes.extend(&chunk.bytes);
            group.types.push(column);
            group.chunks.push(chunk);
            group.listings.push(listing);
            group.truths.push(truth);
        }
        row_groups.push(group);
    }
    finish(bytes, layouts.to_vec(), row_groups)
}

/// The file of `bytes`, its chunks, with the footer of `row_groups` after them.
fn finish(mut bytes: Vec<u8>, layouts: Vec<(Physical, bool)>, row_groups: Vec<Group>) -> File {
    let metadata = metadata(&layouts, &row_groups, None);
    let data_end = bytes.len() as u64;
    bytes.extend(&metadata);
    bytes.extend((metadata.len() as u32).to_le_bytes());
    bytes.extend(b"PAR1");
    let footer = footer::read(&metadata, data_end).unwrap();
    File {
        bytes,
        footer,
        layouts,
        row_groups,
    }
}

/// `file`'s footer as its row groups now say, their listings perhaps changed.
pub fn footer(file: &File) -> Footer {
    read_metadata(file, None)
}

/// A code a footer gives in place of the file's, making a column or a chunk one the scanner cannot
/// decode.
#[derive(Clone, Copy, Debug)]
pub enum Unreadable {
    Physical {
        column: usize,
        code: i32,
    },
    Codec {
        row_group: usize,
        column: usize,
        code: i32,
    },
}

/// `file`'s footer, with `unreadable` in it.
pub fn footer_with(file: &File, unreadable: Unreadable) -> Footer {
    read_metadata(file, Some(unreadable))
}

fn read_metadata(file: &File, unreadable: Option<Unreadable>) -> Footer {
    let metadata = metadata(&file.layouts, &file.row_groups, unreadable);
    let tail = file.bytes.len() - 8;
    let len = u32::from_le_bytes(file.bytes[tail..][..4].try_into().unwrap()) as usize;
    footer::read(&metadata, (tail - len) as u64).unwrap()
}

/// A chunk of one PLAIN data page of no rows.
fn empty_chunk() -> Chunk {
    let bytes = super::v1_header(0, 0, 0, 0);
    Chunk {
        uncompressed: bytes.len(),
        bytes,
        dictionary: false,
        largest: 0,
        dictionary_size: 0,
        dictionary_room: 0,
        pages: [0; 7],
        encodings: vec![(super::DATA_PAGE, 0)],
        sizes: vec![0],
        bounds: vec![None],
        value_bytes: 0,
    }
}

pub fn physical(rng: &mut Rng) -> Physical {
    match rng.below(8) {
        0 => Physical::Boolean,
        1 => Physical::Int32,
        2 => Physical::Int64,
        3 => Physical::Float,
        4 => Physical::Double,
        5 => Physical::FixedLenByteArray(1 + rng.below(20) as usize),
        _ => Physical::ByteArray,
    }
}

/// A physical type's Thrift code.
pub fn code(physical: Physical) -> i32 {
    match physical {
        Physical::Boolean => 0,
        Physical::Int32 => 1,
        Physical::Int64 => 2,
        Physical::Float => 4,
        Physical::Double => 5,
        Physical::ByteArray => 6,
        Physical::FixedLenByteArray(_) => 7,
    }
}

/// A chunk's `encodings` as `listing` says, from its pages' types and encodings.
fn write_encodings<S: compact_parquet_thrift::Sink>(
    w: &mut Writer<S>,
    pages: &[(i32, i32)],
    listing: Listing,
) -> compact_parquet_thrift::Result<()> {
    let data = |&&(page, _): &&(i32, i32)| page != super::DICTIONARY_PAGE;
    let mut listed: Vec<i32> = match listing {
        Listing::Nothing => return Ok(()),
        Listing::DataPages => pages.iter().filter(data).map(|p| p.1).collect(),
        Listing::Every | Listing::Stats => pages.iter().map(|p| p.1).chain([3]).collect(),
        Listing::Ids => vec![8],
        Listing::Values => vec![0],
    };
    listed.sort();
    listed.dedup();
    w.field_header(2, WireType::List)?;
    w.list_header(WireType::I32, listed.len() as u32)?;
    listed.into_iter().try_for_each(|code| w.i32(code))
}

/// A chunk's `encoding_stats`, counting its pages of each type and encoding.
fn write_stats<S: compact_parquet_thrift::Sink>(
    w: &mut Writer<S>,
    pages: &[(i32, i32)],
) -> compact_parquet_thrift::Result<()> {
    let mut counted: Vec<((i32, i32), i32)> = Vec::new();
    for &page in pages {
        match counted.iter_mut().find(|(kind, _)| *kind == page) {
            Some((_, count)) => *count += 1,
            None => counted.push((page, 1)),
        }
    }
    w.field_header(13, WireType::List)?;
    w.list_header(WireType::Struct, counted.len() as u32)?;
    for ((page, encoding), count) in counted {
        w.structure(|w| {
            w.field_i32(1, page)?;
            w.field_i32(2, encoding)?;
            w.field_i32(3, count)
        })?;
    }
    Ok(())
}

/// The file's metadata in Thrift, as a writer gives it.
fn metadata(
    layouts: &[(Physical, bool)],
    row_groups: &[Group],
    unreadable: Option<Unreadable>,
) -> Vec<u8> {
    let physical_code = |c: usize, physical| match unreadable {
        Some(Unreadable::Physical { column, code }) if column == c => code,
        _ => code(physical),
    };
    let codec_code = |g: usize, c: usize, codec: Codec| match unreadable {
        Some(Unreadable::Codec {
            row_group,
            column,
            code,
        }) if (row_group, column) == (g, c) => code,
        _ => codec.code(),
    };
    let mut buffer = vec![0u8; 1 << 16];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    let rows: u64 = row_groups.iter().map(|g| g.rows).sum();
    w.structure(|w| {
        w.field_i32(1, 2)?;
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, layouts.len() as u32 + 1)?;
        w.structure(|w| {
            w.field_binary(4, b"schema")?;
            w.field_i32(5, layouts.len() as i32)
        })?;
        for (c, &(physical, optional)) in layouts.iter().enumerate() {
            w.structure(|w| {
                w.field_i32(1, physical_code(c, physical))?;
                if let Physical::FixedLenByteArray(n) = physical {
                    w.field_i32(2, n as i32)?;
                }
                w.field_i32(3, i32::from(optional))?;
                w.field_binary(4, format!("c{c}").as_bytes())
            })?;
        }
        w.field_i64(3, rows as i64)?;
        w.field_header(4, WireType::List)?;
        w.list_header(WireType::Struct, row_groups.len() as u32)?;
        for (g, group) in row_groups.iter().enumerate() {
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, group.chunks.len() as u32)?;
                for (c, chunk) in group.chunks.iter().enumerate() {
                    let (start, column) = (group.starts[c] as i64, group.types[c]);
                    // The data pages follow the dictionary page, if there is one.
                    let data = match chunk.dictionary {
                        true => {
                            let (header, len) =
                                page::header(&chunk.bytes, column).unwrap().unwrap();
                            start + (len + header.stored) as i64
                        }
                        false => start,
                    };
                    let listing = group.listings[c];
                    w.structure(|w| {
                        w.field_i64(2, start)?;
                        w.field_struct(3, |w| {
                            w.field_i32(1, physical_code(c, column.physical))?;
                            write_encodings(w, &chunk.encodings, listing)?;
                            w.field_i32(4, codec_code(g, c, column.codec))?;
                            w.field_i64(5, group.rows as i64)?;
                            w.field_i64(6, chunk.uncompressed as i64)?;
                            w.field_i64(7, chunk.bytes.len() as i64)?;
                            w.field_i64(9, data)?;
                            if chunk.dictionary {
                                w.field_i64(11, start)?;
                            }
                            match listing {
                                Listing::Stats => write_stats(w, &chunk.encodings),
                                _ => Ok(()),
                            }
                        })
                    })?;
                }
                w.field_i64(2, 0)?;
                w.field_i64(3, group.rows as i64)
            })?;
        }
        Ok(())
    })
    .unwrap();
    w.into_inner().as_written().to_vec()
}
