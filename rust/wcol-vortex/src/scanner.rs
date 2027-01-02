//! The sans-I/O scan of some of a file's columns.
//!
//! Columns cut their rows into chunks each in its own way, so a batch ends at the nearest end of
//! a planned column's chunk: a column has one segment of data resident, and no value is copied
//! to make up a batch.
//!
//! [`Config::memory_bytes`] bounds the segments held, the dictionaries decoded and the batch.
//! Not counted: the numbers a decoder holds on its way (codes, run ends, offsets), which are
//! eight bytes a row of the batch for each level of an array; the arrays' trees; and what a
//! vector holds past its length.

use std::mem;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatValues, IntValues, WcolColumn};

use crate::encoding::{numbers, text, Cache, Decoder, Out, Shape, Text, Value};
use crate::footer::Footer;
use crate::layout::{Chunk, Column, Dictionary};
use crate::segment::{self, Segment};
use crate::types::{PType, Type};
use crate::{damaged, refused};

pub struct Config {
    /// The columns to decode, as indices into [`Footer::columns`].
    pub columns: Vec<usize>,
    /// The most rows a batch holds.
    pub batch_rows: usize,
    pub memory_bytes: usize,
}

pub enum Event {
    Poll,
    /// The read `op`'s buffer is filled.
    Done(u64),
}

pub enum Action<'a> {
    /// Fill [`Scanner::read_buffer`] with the `len` bytes of the file from `offset`, and then
    /// say [`Event::Done`], at any time.
    Read {
        op: u64,
        offset: u64,
        len: usize,
    },
    /// Nothing can be done until a read completes.
    Wait,
    /// The next rows, lent until the next step.
    Batch(Batch<'a>),
    Done,
}

pub struct Batch<'a> {
    pub rows: usize,
    columns: &'a [Planned],
}

impl<'a> Batch<'a> {
    /// The `i`th planned column. Its number is its index in the file.
    pub fn column(&self, i: usize) -> WcolColumn<'a> {
        let planned = &self.columns[i];
        let column = planned.index as u32;
        match &planned.data {
            Data::Bool(typed) => WcolColumn::I64 {
                column,
                values: IntValues::Bools(&typed.out.values),
                present: &typed.out.present,
            },
            Data::I32(typed) => WcolColumn::I64 {
                column,
                values: IntValues::I32(&typed.out.values),
                present: &typed.out.present,
            },
            Data::I64(typed) => WcolColumn::I64 {
                column,
                values: IntValues::I64(&typed.out.values),
                present: &typed.out.present,
            },
            Data::F32(typed) => WcolColumn::F64 {
                column,
                values: FloatValues::F32(&typed.out.values),
                present: &typed.out.present,
            },
            Data::F64(typed) => WcolColumn::F64 {
                column,
                values: FloatValues::F64(&typed.out.values),
                present: &typed.out.present,
            },
            Data::Text(typed) => WcolColumn::Utf8 {
                column,
                offsets: &typed.out.offsets,
                lengths: None,
                bytes: &typed.out.bytes,
                present: &typed.out.present,
            },
        }
    }
}

/// A segment a column needs, on its way from the file to its array.
#[derive(Default)]
enum Slot {
    /// Of no use yet.
    #[default]
    Empty,
    Reading {
        op: u64,
        buffer: Vec<u8>,
    },
    Read(Vec<u8>),
    Parsed(Segment),
}

/// What a column of numbers holds decoded: the batch, and dictionaries.
struct Numbers<T> {
    /// The file's representation of the column, which is no wider than `T`.
    ptype: PType,
    out: Out<T>,
    /// Of the dictionary arrays of the data segment.
    cache: Cache<Out<T>>,
    /// Of the dictionary layout being read.
    dictionary: Out<T>,
}

impl<T: Value> Numbers<T> {
    fn held_bytes(&self) -> usize {
        let dictionaries = std::iter::once(&self.dictionary).chain(self.cache.values());
        let entries: usize = dictionaries.map(|out| out.values.len()).sum();
        entries * (size_of::<T>() + 1)
    }

    fn new(ptype: PType) -> Self {
        Self {
            ptype,
            out: Out::default(),
            cache: Cache::new(),
            dictionary: Out::default(),
        }
    }
}

struct Strings {
    out: Text,
    cache: Cache<Text>,
    dictionary: Text,
}

enum Data {
    Bool(Numbers<u8>),
    I32(Numbers<i32>),
    I64(Numbers<i64>),
    F32(Numbers<f32>),
    F64(Numbers<f64>),
    Text(Strings),
}

impl Data {
    fn new(ty: Type) -> WcolResult<Self> {
        use PType::*;
        Ok(match ty {
            Type::Bool => Self::Bool(Numbers::new(U8)),
            Type::Number(ptype @ (I8 | I16 | I32 | U8 | U16)) => Self::I32(Numbers::new(ptype)),
            Type::Number(ptype @ (I64 | U32)) => Self::I64(Numbers::new(ptype)),
            Type::Number(F32) => Self::F32(Numbers::new(F32)),
            Type::Number(F64) => Self::F64(Numbers::new(F64)),
            Type::Number(U64 | F16) => return Err(refused("this number type")),
            Type::Utf8 | Type::Binary => Self::Text(Strings {
                out: Text::new(0),
                cache: Cache::new(),
                dictionary: Text::new(0),
            }),
        })
    }

    /// A batch's bytes for a row, without text.
    fn row_bytes(&self) -> usize {
        1 + match self {
            Self::Bool(_) => 1,
            Self::I32(_) | Self::F32(_) | Self::Text(_) => 4,
            Self::I64(_) | Self::F64(_) => 8,
        }
    }

    /// The bytes of the dictionaries held, and of the batch's text: what the room for a row's
    /// bytes does not cover.
    fn held_bytes(&self) -> usize {
        match self {
            Self::Bool(typed) => typed.held_bytes(),
            Self::I32(typed) => typed.held_bytes(),
            Self::I64(typed) => typed.held_bytes(),
            Self::F32(typed) => typed.held_bytes(),
            Self::F64(typed) => typed.held_bytes(),
            Self::Text(strings) => {
                let dictionaries = std::iter::once(&strings.dictionary)
                    .chain(strings.cache.values())
                    .map(|text| text.bytes.len() + 5 * text.present.len());
                strings.out.bytes.len() + dictionaries.sum::<usize>()
            }
        }
    }

    /// Drops the dictionaries of the data segment left behind.
    fn left_segment(&mut self) {
        match self {
            Self::Bool(typed) => typed.cache.clear(),
            Self::I32(typed) => typed.cache.clear(),
            Self::I64(typed) => typed.cache.clear(),
            Self::F32(typed) => typed.cache.clear(),
            Self::F64(typed) => typed.cache.clear(),
            Self::Text(strings) => strings.cache.clear(),
        }
    }
}

struct Planned {
    index: usize,
    /// Its chunk being read, and the rows of it given.
    chunk: usize,
    row: usize,
    /// The segment of [`Planned::slot`], and of [`Planned::dictionary_slot`].
    segment: Option<usize>,
    slot: Slot,
    dictionary_segment: Option<usize>,
    dictionary_slot: Slot,
    /// The dictionary decoded.
    decoded: Option<usize>,
    data: Data,
}

pub struct Scanner {
    footer: Footer,
    planned: Vec<Planned>,
    batch_rows: usize,
    rows_left: u64,
    /// What the budget leaves for dictionaries and text once the segments have their room.
    spare: usize,
    next_op: u64,
    failed: Option<WcolError>,
}

impl Scanner {
    pub fn new(footer: Footer, config: Config) -> WcolResult<Self> {
        let usage = |why: &'static str| WcolError::new(ErrorClass::Bug, why);
        if config.batch_rows == 0 {
            return Err(usage("a scan of batches of no rows"));
        }
        let mut planned = Vec::with_capacity(config.columns.len());
        let mut needed = 0usize;
        let mut largest = (0, "");
        for &index in &config.columns {
            let column = footer
                .columns
                .get(index)
                .ok_or_else(|| usage("a scan of a column the file lacks"))?;
            let data = Data::new(column.ty)?;
            let len = |segment: usize| footer.segments[segment].len as usize;
            let segments = column.chunks.iter().map(|c| len(c.segment)).max();
            let dictionaries = column.dictionaries.iter().map(|d| len(d.segment)).max();
            let held = segments
                .unwrap_or(0)
                .saturating_add(dictionaries.unwrap_or(0))
                .saturating_add(data.row_bytes().saturating_mul(config.batch_rows));
            needed = needed.saturating_add(held);
            if held > largest.0 {
                largest = (held, &column.name);
            }
            planned.push(Planned {
                index,
                chunk: 0,
                row: 0,
                segment: None,
                slot: Slot::Empty,
                dictionary_segment: None,
                dictionary_slot: Slot::Empty,
                decoded: None,
                data,
            });
        }
        let spare = config.memory_bytes.checked_sub(needed).ok_or_else(|| {
            let (bytes, name) = largest;
            let why = format!(
                "Vortex: the scan needs {needed} bytes and has {}; column {name} takes {bytes}",
                config.memory_bytes
            );
            WcolError::new(ErrorClass::Refused, why)
        })?;
        Ok(Self {
            rows_left: footer.rows,
            footer,
            planned,
            batch_rows: config.batch_rows,
            spare,
            next_op: 0,
            failed: None,
        })
    }

    pub fn footer(&self) -> &Footer {
        &self.footer
    }

    /// The buffer of the read `op`, while it is in flight.
    pub fn read_buffer(&mut self, op: u64) -> Option<&mut [u8]> {
        self.planned
            .iter_mut()
            .flat_map(|planned| [&mut planned.slot, &mut planned.dictionary_slot])
            .find_map(|slot| match slot {
                Slot::Reading { op: of, buffer } if *of == op => Some(&mut buffer[..]),
                _ => None,
            })
    }

    /// Moves the scan on. A failed scan fails the same way from then on.
    pub fn step(&mut self, event: Event) -> WcolResult<Action<'_>> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if let Event::Done(op) = event {
            self.complete(op);
        }
        if self.rows_left == 0 {
            return Ok(Action::Done);
        }
        if let Some((op, offset, len)) = self.next_read() {
            return Ok(Action::Read { op, offset, len });
        }
        let reading = |slot: &Slot| matches!(slot, Slot::Reading { .. });
        if self
            .planned
            .iter()
            .any(|p| reading(&p.slot) || reading(&p.dictionary_slot))
        {
            return Ok(Action::Wait);
        }
        match self.decode() {
            Ok(rows) => Ok(Action::Batch(Batch {
                rows,
                columns: &self.planned,
            })),
            Err(error) => {
                self.failed = Some(error.clone());
                Err(error)
            }
        }
    }

    /// A read that is not in flight, or was, changes nothing.
    fn complete(&mut self, op: u64) {
        for planned in &mut self.planned {
            for slot in [&mut planned.slot, &mut planned.dictionary_slot] {
                if let Slot::Reading { op: of, buffer } = slot {
                    if *of == op {
                        *slot = Slot::Read(mem::take(buffer));
                        return;
                    }
                }
            }
        }
    }

    /// The next segment the coming batch needs and has not asked for.
    fn next_read(&mut self) -> Option<(u64, u64, usize)> {
        for planned in &mut self.planned {
            let column = &self.footer.columns[planned.index];
            // A column of no chunk has no rows, and this file has rows left.
            let chunk = column.chunks.get(planned.chunk)?;
            if planned.segment != Some(chunk.segment) {
                planned.segment = Some(chunk.segment);
                planned.slot = Slot::Empty;
                planned.data.left_segment();
            }
            let dictionary = chunk
                .dictionary
                .filter(|&of| planned.decoded != Some(of))
                .map(|of| column.dictionaries[of].segment);
            if dictionary.is_some() && planned.dictionary_segment != dictionary {
                planned.dictionary_segment = dictionary;
                planned.dictionary_slot = Slot::Empty;
            }
            let wanted = [
                (Some(chunk.segment), &mut planned.slot),
                (dictionary, &mut planned.dictionary_slot),
            ];
            for (segment, slot) in wanted {
                let (Some(segment), Slot::Empty) = (segment, &*slot) else {
                    continue;
                };
                let segment = self.footer.segments[segment];
                let op = self.next_op;
                self.next_op += 1;
                let len = segment.len as usize;
                *slot = Slot::Reading {
                    op,
                    buffer: vec![0; len],
                };
                return Some((op, segment.offset, len));
            }
        }
        None
    }

    /// Decodes the next batch. Returns its rows.
    fn decode(&mut self) -> WcolResult<usize> {
        let mut rows = self
            .batch_rows
            .min(usize::try_from(self.rows_left).unwrap_or(usize::MAX));
        for planned in &self.planned {
            let chunk = self.footer.columns[planned.index]
                .chunks
                .get(planned.chunk)
                .ok_or_else(|| damaged("a column ends before the file"))?;
            let left = chunk.rows - planned.row as u64;
            rows = rows.min(usize::try_from(left).unwrap_or(usize::MAX));
        }
        for at in 0..self.planned.len() {
            let held: usize = self.planned.iter().map(|p| p.data.held_bytes()).sum();
            let planned = &mut self.planned[at];
            let column = &self.footer.columns[planned.index];
            let chunk = column.chunks[planned.chunk];
            // Its last batch's text goes as this one's comes.
            let held = match &planned.data {
                Data::Text(strings) => held - strings.out.bytes.len(),
                _ => held,
            };
            decode_column(
                planned,
                column,
                chunk,
                rows,
                self.spare.saturating_sub(held),
                &self.footer.array_ids,
            )
            .map_err(|e| e.context(format_args!("column {}", column.name)))?;
            planned.row += rows;
            if planned.row as u64 == chunk.rows {
                planned.chunk += 1;
                planned.row = 0;
                // The next chunk is another array, even of a segment seen before.
                planned.segment = None;
            }
        }
        self.rows_left -= rows as u64;
        Ok(rows)
    }
}

/// The parsed segment of a slot that has been read.
fn parsed<'a>(slot: &'a mut Slot, ids: &[String]) -> WcolResult<&'a Segment> {
    if let Slot::Read(bytes) = slot {
        *slot = Slot::Parsed(segment::parse(mem::take(bytes), ids)?);
    }
    match slot {
        Slot::Parsed(segment) => Ok(segment),
        _ => Err(WcolError::new(
            ErrorClass::Bug,
            "a segment decoded before it was read",
        )),
    }
}

/// Decodes the `rows` rows of `chunk` from `planned`'s place into its batch.
fn decode_column(
    planned: &mut Planned,
    column: &Column,
    chunk: Chunk,
    rows: usize,
    limit: usize,
    ids: &[String],
) -> WcolResult<()> {
    let range = planned.row..planned.row + rows;
    let len = usize::try_from(chunk.rows).map_err(|_| refused("a chunk of so many rows"))?;
    let nullable = column.nullable;
    let shape = Shape { len, nullable };

    if let Some(of) = chunk.dictionary {
        if planned.decoded != Some(of) {
            let dictionary = column.dictionaries[of];
            let segment = parsed(&mut planned.dictionary_slot, ids)?;
            let decoder = Decoder::new(segment, limit);
            decode_dictionary(decoder, dictionary, nullable, &mut planned.data)?;
            // What is held from here on is the values.
            planned.dictionary_slot = Slot::Empty;
            planned.dictionary_segment = None;
            planned.decoded = Some(of);
        }
    }
    let segment = parsed(&mut planned.slot, ids)?;
    let decoder = Decoder::new(segment, limit);

    let Some(of) = chunk.dictionary else {
        return match &mut planned.data {
            Data::Bool(typed) => typed.decode(decoder, shape, range),
            Data::I32(typed) => typed.decode(decoder, shape, range),
            Data::I64(typed) => typed.decode(decoder, shape, range),
            Data::F32(typed) => typed.decode(decoder, shape, range),
            Data::F64(typed) => typed.decode(decoder, shape, range),
            Data::Text(strings) => {
                strings.out.clear();
                strings.out.limit = limit;
                text(
                    decoder,
                    0,
                    shape,
                    range,
                    &mut strings.out,
                    &mut strings.cache,
                )
            }
        };
    };
    let mut codes = Out::<u64>::default();
    let ptype = column.dictionaries[of].codes;
    numbers(
        decoder,
        0,
        ptype,
        shape,
        range,
        &mut codes,
        &mut Cache::new(),
    )?;
    match &mut planned.data {
        Data::Bool(typed) => typed.gather(&codes),
        Data::I32(typed) => typed.gather(&codes),
        Data::I64(typed) => typed.gather(&codes),
        Data::F32(typed) => typed.gather(&codes),
        Data::F64(typed) => typed.gather(&codes),
        Data::Text(strings) => {
            strings.out.clear();
            strings.out.limit = limit;
            strings
                .out
                .gather(&strings.dictionary, &codes.values, Some(&codes.present))
        }
    }
}

impl<T: Value> Numbers<T> {
    fn decode(
        &mut self,
        decoder: Decoder<'_>,
        shape: Shape,
        range: std::ops::Range<usize>,
    ) -> WcolResult<()> {
        self.out.clear();
        numbers(
            decoder,
            0,
            self.ptype,
            shape,
            range,
            &mut self.out,
            &mut self.cache,
        )
    }

    fn gather(&mut self, codes: &Out<u64>) -> WcolResult<()> {
        self.out.clear();
        self.out
            .gather(&self.dictionary, &codes.values, Some(&codes.present))
    }
}

fn decode_dictionary(
    decoder: Decoder<'_>,
    dictionary: Dictionary,
    nullable: bool,
    data: &mut Data,
) -> WcolResult<()> {
    // A value or an offset, and a presence, before any text.
    let len = usize::try_from(dictionary.len)
        .ok()
        .filter(|len| {
            len.checked_mul(9)
                .is_some_and(|fixed| fixed <= decoder.limit)
        })
        .ok_or_else(|| refused("a dictionary larger than the budget"))?;
    let shape = Shape { len, nullable };
    fn values<T: Value>(
        decoder: Decoder<'_>,
        typed: &mut Numbers<T>,
        shape: Shape,
    ) -> WcolResult<()> {
        typed.dictionary.clear();
        numbers(
            decoder,
            0,
            typed.ptype,
            shape,
            0..shape.len,
            &mut typed.dictionary,
            &mut Cache::new(),
        )
    }
    match data {
        Data::Bool(typed) => values(decoder, typed, shape),
        Data::I32(typed) => values(decoder, typed, shape),
        Data::I64(typed) => values(decoder, typed, shape),
        Data::F32(typed) => values(decoder, typed, shape),
        Data::F64(typed) => values(decoder, typed, shape),
        Data::Text(strings) => {
            strings.dictionary.clear();
            strings.dictionary.limit = decoder.limit - 9 * len;
            text(
                decoder,
                0,
                shape,
                0..len,
                &mut strings.dictionary,
                &mut Cache::new(),
            )
        }
    }
}
