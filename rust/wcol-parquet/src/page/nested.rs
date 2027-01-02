//! A file of nested columns held whole, and its column chunks decoded one at a time to their levels
//! and values. It is for the metadata that table formats keep in Parquet, which is small: a scan
//! reads flat columns only, and never comes here.
//!
//! By themselves, a page's values are those of a flat column without NULLs, and are decoded as
//! such. Only the levels before them are read here. What is decoded is charged to the room that the
//! caller gives before it is made, as a few bytes may stand for billions of values.

use std::ops::Range;

use compact_parquet_thrift::parquet::{page_header, scan_footer_with, PageHeader};
use compact_parquet_thrift::Error as Thrift;
use wcol_data::catalog::PhysicalType;

use super::{check, dictionary, unread, ColumnType, Data, DataPage, Header, Kind, Out};
use crate::codec::{Codec, Decompressor};
use crate::encoding::{Encoding, Physical};
use crate::footer::schema::{group_levels, path_budget};
use crate::footer::{metadata_range, FooterError, Unsupported};
use crate::footer_plan::{plan_footer, Plan};
use crate::levels::Hybrid;
use crate::Malformed;

/// The most values decoded at once.
const BLOCK: usize = 1024;

/// Why a column chunk cannot be decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NestedError {
    Malformed(Malformed),
    Unsupported(Unsupported),
    /// Neither an integer nor a byte array.
    Type(PhysicalType),
    /// It takes more than the room there is.
    Room,
}

impl From<Malformed> for NestedError {
    fn from(why: Malformed) -> Self {
        Self::Malformed(why)
    }
}

/// A file, its footer checked.
pub struct NestedFile<'a> {
    bytes: &'a [u8],
    pub plan: Plan,
    /// For each leaf, the definition level from which each group it is in, outermost first, is
    /// there rather than NULL; for a repeated one, from which it has an entry.
    pub groups: Vec<Vec<u8>>,
}

/// An entry of a leaf, as Parquet stores it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot<'a> {
    /// 0 where a row starts.
    pub repetition: u8,
    /// How many of the groups and the value that may be missing are there.
    pub definition: u8,
    pub value: Option<Value<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    Int(i64),
    Bytes(&'a [u8]),
}

/// A leaf's entries in one row group.
#[derive(Debug, Default)]
pub struct NestedColumn {
    max_definition: u8,
    /// The level of each entry; none of a leaf that no group repeats, where each is 0.
    repetitions: Vec<u8>,
    /// The level of each entry. Those at the greatest have a value.
    definitions: Vec<u8>,
    values: Vec<Held>,
    /// What the byte arrays of `values` hold, and those of its dictionary.
    bytes: Vec<u8>,
}

/// A value, or where its bytes are among its column's.
#[derive(Clone, Copy, Debug)]
enum Held {
    Int(i64),
    Bytes { start: u32, end: u32 },
}

impl NestedColumn {
    pub fn slots(&self) -> impl Iterator<Item = Slot<'_>> {
        let mut values = self.values.iter().map(|held| match *held {
            Held::Int(value) => Value::Int(value),
            Held::Bytes { start, end } => Value::Bytes(&self.bytes[start as usize..end as usize]),
        });
        let repetitions = self.repetitions.iter().copied().chain(std::iter::repeat(0));
        (self.definitions.iter().zip(repetitions)).map(move |(&definition, repetition)| Slot {
            repetition,
            definition,
            value: match definition == self.max_definition {
                true => values.next(),
                false => None,
            },
        })
    }

    fn rows(&self) -> usize {
        match self.repetitions.is_empty() {
            true => self.definitions.len(),
            false => self.repetitions.iter().filter(|&&level| level == 0).count(),
        }
    }
}

impl<'a> NestedFile<'a> {
    pub fn open(bytes: &'a [u8]) -> Result<Self, FooterError> {
        let tail = bytes.last_chunk().ok_or(FooterError::Trailer)?;
        let size = bytes.len() as u64;
        let Range { start, end } = metadata_range(size, tail)?;
        let metadata = &bytes[start as usize..end as usize];
        let plan = plan_footer(metadata, size)?;
        let mut groups = Err(FooterError::Schema);
        let schema = |field: compact_parquet_thrift::Field, value| {
            if field.id == 2 {
                groups = group_levels(field, value, path_budget(metadata.len()));
            }
            Ok(())
        };
        scan_footer_with(metadata, |_| Ok(()), schema)?;
        Ok(Self {
            bytes,
            plan,
            groups: groups?,
        })
    }

    /// Leaf `leaf`'s entries in row group `row_group`, as many rows as its footer says, taking what
    /// they take from `room`. Panics if either index is out of range.
    pub fn column(
        &self,
        row_group: usize,
        leaf: usize,
        room: &mut u32,
    ) -> Result<NestedColumn, NestedError> {
        let of = &self.plan.leaves[leaf];
        let chunk = &self.plan.chunks[row_group * self.plan.leaves.len() + leaf].pages;
        let unsupported = NestedError::Unsupported;
        let codec = Codec::from_code(chunk.codec).ok_or(Unsupported::Codec(chunk.codec));
        let codec = codec.map_err(unsupported)?;
        if !codec.decodes() {
            return Err(unsupported(Unsupported::NotBuilt(codec)));
        }
        let physical = match of.physical {
            PhysicalType::Int32 => Physical::Int32,
            PhysicalType::Int64 => Physical::Int64,
            PhysicalType::ByteArray => Physical::ByteArray,
            other => return Err(NestedError::Type(other)),
        };
        let mut chunk_of = ChunkOf {
            values: ColumnType {
                physical,
                optional: false,
                codec,
            },
            max_repetition: of.max_rep,
            max_definition: of.max_def,
            dictionary: None,
            decompressor: Decompressor::new([codec]).map_err(|_| NestedError::Room)?,
        };
        let mut column = NestedColumn {
            max_definition: of.max_def,
            ..NestedColumn::default()
        };
        // The footer's check put the chunk within the file.
        let mut pages = &self.bytes[chunk.start as usize..][..chunk.len as usize];
        while !pages.is_empty() {
            pages = chunk_of.page(pages, &mut column, room)?;
        }
        let begun = column.repetitions.first().is_none_or(|&level| level == 0);
        match begun && column.rows() as u64 == self.plan.row_groups[row_group] {
            true => Ok(column),
            false => Err(Malformed::Truncated.into()),
        }
    }
}

/// Take `bytes` of the `room` there is.
fn charge(room: &mut u32, bytes: usize) -> Result<(), NestedError> {
    let left = u32::try_from(bytes)
        .ok()
        .and_then(|bytes| room.checked_sub(bytes));
    *room = left.ok_or(NestedError::Room)?;
    Ok(())
}

/// A column chunk part-way through its pages.
struct ChunkOf {
    /// What its values are by themselves, so without NULLs.
    values: ColumnType,
    max_repetition: u8,
    max_definition: u8,
    dictionary: Option<Vec<Held>>,
    decompressor: Decompressor,
}

/// Where a data page's levels are: before its values, the repetition levels first.
#[derive(Clone, Copy)]
enum Levels {
    /// A V1 page's: each kind that the leaf has after its own length.
    V1,
    /// A V2 page's, by how many bytes each kind takes.
    V2 {
        repetition: usize,
        definition: usize,
    },
}

impl ChunkOf {
    /// Decode the page at the start of `pages` into `column`, and give those after it.
    fn page<'p>(
        &mut self,
        pages: &'p [u8],
        column: &mut NestedColumn,
        room: &mut u32,
    ) -> Result<&'p [u8], NestedError> {
        let (header, len) = page_header(pages).map_err(|why| match why {
            Thrift::EndOfInput => Malformed::Truncated,
            _ => Malformed::Header,
        })?;
        let (header, levels) = self.check(header)?;
        let (stored, rest) =
            (pages[len..].split_at_checked(header.stored)).ok_or(Malformed::Truncated)?;
        let mut beside = *room;
        // For the page, a block of its values and the last of them.
        charge(&mut beside, header.size.saturating_mul(3))?;
        let mut page = vec![0; header.size];
        header.decompress(stored, &mut page, &mut self.decompressor)?;
        let before = beside;
        match header.kind {
            Kind::Dictionary { entries } => {
                self.dictionary(&page, entries as usize, column, &mut beside)?;
            }
            Kind::Data(data) => self.data(&page, data, levels, column, &mut beside)?,
        }
        *room -= before - beside;
        Ok(rest)
    }

    /// `header` checked as a page's of a flat column of its values, one a row, and where its levels
    /// are.
    fn check(&self, mut header: PageHeader) -> Result<(Header, Levels), Malformed> {
        let levels = match (header.page_type, &mut header.data_v2) {
            (Some(3), Some(v2)) => {
                let bytes = |count: Option<i32>| {
                    let count = count.and_then(|count| usize::try_from(count).ok());
                    count.ok_or(Malformed::Header)
                };
                let repetition = bytes(v2.repetition_levels_bytes)?;
                let definition = bytes(v2.definition_levels_bytes)?;
                let both = i32::try_from(repetition + definition);
                v2.repetition_levels_bytes = Some(both.map_err(|_| Malformed::Header)?);
                v2.definition_levels_bytes = Some(0);
                v2.num_rows = v2.num_values;
                v2.num_nulls = Some(0);
                Levels::V2 {
                    repetition,
                    definition,
                }
            }
            (Some(0), _) => {
                for (max, code) in [
                    (self.max_repetition, header.data_v1_repetition_encoding),
                    (self.max_definition, header.data_v1_definition_encoding),
                ] {
                    // Only RLE levels, as in a flat column.
                    if max > 0 && code != Some(3) {
                        return Err(unread(code.ok_or(Malformed::Header)?));
                    }
                }
                Levels::V1
            }
            _ => Levels::V1,
        };
        Ok((check(header, self.values)?, levels))
    }

    fn dictionary(
        &mut self,
        page: &[u8],
        entries: usize,
        column: &mut NestedColumn,
        room: &mut u32,
    ) -> Result<(), NestedError> {
        if self.dictionary.is_some() || !column.definitions.is_empty() {
            return Err(Malformed::Header.into());
        }
        // Each takes 4 bytes or more.
        if entries > page.len() / 4 {
            return Err(Malformed::Truncated.into());
        }
        charge(room, entries * size_of::<Held>() + page.len())?;
        let (physical, mut held) = (self.values.physical, Vec::with_capacity(entries));
        let read = |out: Out<'_>| dictionary(page, physical, entries as u32, out).map(|()| entries);
        decode(
            physical,
            entries,
            page.len(),
            &mut [],
            &mut column.bytes,
            &mut held,
            read,
        )?;
        self.dictionary = Some(held);
        Ok(())
    }

    fn data(
        &mut self,
        page: &[u8],
        data: Data,
        levels: Levels,
        column: &mut NestedColumn,
        room: &mut u32,
    ) -> Result<(), NestedError> {
        if data.rows == 0 {
            return Ok(());
        }
        let (start, present) = self.levels(page, data.rows as usize, levels, column, room)?;
        if present == 0 {
            return Ok(());
        }
        charge(room, present * size_of::<Held>())?;
        column.values.reserve_exact(present);
        let values = Data {
            rows: present as u32,
            repetition: start,
            ..data
        };
        let dictionary = self.dictionary.as_deref();
        let mut values = DataPage::new(page, values, dictionary.map(|held| held.len() as u32))?;
        let mut flags = [0; BLOCK];
        if let (Encoding::Dictionary, Some(dictionary)) = (data.encoding, dictionary) {
            let mut ids = [0; BLOCK];
            while values.rows_left() > 0 {
                let read = values.read(page, &mut flags, Out::Ids(&mut ids))?;
                // Each was checked against the dictionary's size.
                let of_ids = ids[..read].iter().map(|&id| dictionary[id as usize]);
                column.values.extend(of_ids);
            }
            return Ok(());
        }
        let (physical, mut previous) = (self.values.physical, vec![0; page.len()]);
        let NestedColumn {
            values: held,
            bytes,
            ..
        } = column;
        while values.rows_left() > 0 {
            let before = bytes.len();
            let read = |out: Out<'_>| values.read(page, &mut flags, out);
            if decode(
                physical,
                BLOCK,
                page.len(),
                &mut previous,
                bytes,
                held,
                read,
            )? == 0
            {
                return Err(Malformed::ValueTooLong.into());
            }
            charge(room, bytes.len() - before)?;
        }
        Ok(())
    }

    /// Read the levels of a page of `entries` entries into `column`: where its values start, and
    /// how many there are.
    fn levels(
        &self,
        page: &[u8],
        entries: usize,
        levels: Levels,
        column: &mut NestedColumn,
        room: &mut u32,
    ) -> Result<(usize, usize), NestedError> {
        let before = column.definitions.len();
        let mut more = |levels: &mut Vec<u8>| {
            charge(room, entries)?;
            levels.reserve_exact(entries);
            levels.resize(before + entries, 0);
            Ok::<_, NestedError>(())
        };
        more(&mut column.definitions)?;
        if self.max_repetition > 0 {
            more(&mut column.repetitions)?;
        }
        let mut start = 0;
        let mut read = |max: u8, bytes: Option<usize>, levels: &mut [u8]| {
            let width = (u8::BITS - max.leading_zeros()) as u8;
            let (mut runs, end) = match bytes {
                Some(bytes) => (Hybrid::new(start, start + bytes, width)?, start + bytes),
                None if max == 0 => return Ok(()),
                None => Hybrid::length_prefixed(page, start, page.len(), width)?,
            };
            start = end;
            if max > 0 {
                runs.decode_bytes(page, levels)?;
            }
            match levels.iter().all(|&level| level <= max) {
                true => Ok(()),
                false => Err(Malformed::LevelOverflow),
            }
        };
        let (repetition, definition) = match levels {
            Levels::V1 => (None, None),
            Levels::V2 {
                repetition,
                definition,
            } => (Some(repetition), Some(definition)),
        };
        let repeated = column.repetitions.get_mut(before..).unwrap_or_default();
        read(self.max_repetition, repetition, repeated)?;
        let defined = &mut column.definitions[before..];
        read(self.max_definition, definition, defined)?;
        let present = defined
            .iter()
            .filter(|&&level| level == self.max_definition);
        Ok((start, present.count()))
    }
}

/// Have `read` decode at most `n` values of `physical` type, of a page of `page` bytes, and put
/// those it read after `held`, and a byte array's bytes after `bytes`. Returns how many.
fn decode(
    physical: Physical,
    n: usize,
    page: usize,
    previous: &mut [u8],
    bytes: &mut Vec<u8>,
    held: &mut Vec<Held>,
    read: impl FnOnce(Out<'_>) -> Result<usize, Malformed>,
) -> Result<usize, Malformed> {
    match physical {
        Physical::Int32 => {
            let mut values = vec![0; n];
            let read = read(Out::Int32(&mut values))?;
            held.extend(values[..read].iter().map(|&value| Held::Int(value.into())));
            Ok(read)
        }
        Physical::Int64 => {
            let mut values = vec![0; n];
            let read = read(Out::Int64(&mut values))?;
            held.extend(values[..read].iter().map(|&value| Held::Int(value)));
            Ok(read)
        }
        _ => {
            let (mut ends, mut used) = (vec![0; n], bytes.len());
            let mut start = used as u32;
            bytes.resize(used + page, 0);
            let read = read(Out::Bytes {
                ends: &mut ends,
                data: bytes,
                used: &mut used,
                previous,
            })?;
            bytes.truncate(used);
            held.extend(ends[..read].iter().map(|&end| {
                let value = Held::Bytes { start, end };
                start = end;
                value
            }));
            Ok(read)
        }
    }
}
