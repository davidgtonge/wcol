//! The sans-I/O scan of some of a file's columns.
//!
//! Columns cut their rows into chunks each in its own way, so a batch ends at the nearest end of
//! a planned column's chunk: a column has one segment of data resident, and no value is copied
//! to make up a batch.
//!
//! [`Config::memory_bytes`] bounds the segments held, the dictionaries decoded, the batch and
//! the text on the way to it. Not counted: the numbers a decoder holds on its way (run ends,
//! offsets, patches), which are eight bytes for each row of the batch, or entry of a dictionary,
//! and each level of an array; and what a vector holds past its length.

use std::mem;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatValues, IntValues, WcolColumn};

use crate::encoding::{numbers, text, Cache, Decoder, Out, Room, Shape, Text, Value};
use crate::footer::Footer;
use crate::layout::{Chunk, Column};
use crate::segment::{self, ArrayId, Node, Segment};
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
                out: Text::default(),
                cache: Cache::new(),
                dictionary: Text::default(),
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

    /// Drops the text of the batch lent last, capacity and all: it counts no more.
    fn release_batch(&mut self) {
        if let Self::Text(strings) = self {
            strings.out = Text::default();
        }
    }

    /// Drops the dictionary of the layout read before.
    fn release_dictionary(&mut self) {
        match self {
            Self::Bool(typed) => typed.dictionary = Out::default(),
            Self::I32(typed) => typed.dictionary = Out::default(),
            Self::I64(typed) => typed.dictionary = Out::default(),
            Self::F32(typed) => typed.dictionary = Out::default(),
            Self::F64(typed) => typed.dictionary = Out::default(),
            Self::Text(strings) => strings.dictionary = Text::default(),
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
        for planned in &mut self.planned {
            planned.data.release_batch();
        }
        for at in 0..self.planned.len() {
            let column = &self.footer.columns[self.planned[at].index];
            let chunk = column.chunks[self.planned[at].chunk];
            let ids = &self.footer.array_ids;
            let named = |e: WcolError| e.context(format_args!("column {}", column.name));
            if let Some(of) = chunk.dictionary {
                if self.planned[at].decoded != Some(of) {
                    self.planned[at].data.release_dictionary();
                    let room = room(self.spare, &self.planned);
                    decode_dictionary(&mut self.planned[at], column, of, ids, &room)
                        .map_err(named)?;
                }
            }
            let room = room(self.spare, &self.planned);
            let planned = &mut self.planned[at];
            decode_column(planned, column, chunk, rows, ids, &room).map_err(named)?;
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

/// What is left for dictionaries and text, given what the columns hold.
fn room(spare: usize, planned: &[Planned]) -> Room {
    let held: usize = planned.iter().map(|p| p.data.held_bytes()).sum();
    Room::new(spare.saturating_sub(held))
}

/// The parsed segment of a slot that has been read.
fn parsed(slot: &mut Slot) -> WcolResult<&Segment> {
    if let Slot::Read(bytes) = slot {
        *slot = Slot::Parsed(segment::parse(mem::take(bytes))?);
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
    ids: &[ArrayId],
    room: &Room,
) -> WcolResult<()> {
    let range = planned.row..planned.row + rows;
    let len = usize::try_from(chunk.rows).map_err(|_| refused("a chunk of so many rows"))?;
    let shape = Shape {
        len,
        nullable: column.nullable,
    };
    let decoder = Decoder::new(parsed(&mut planned.slot)?, ids, room);
    let root = decoder.root()?;

    let Some(of) = chunk.dictionary else {
        return match &mut planned.data {
            Data::Bool(typed) => typed.decode(decoder, root, shape, range),
            Data::I32(typed) => typed.decode(decoder, root, shape, range),
            Data::I64(typed) => typed.decode(decoder, root, shape, range),
            Data::F32(typed) => typed.decode(decoder, root, shape, range),
            Data::F64(typed) => typed.decode(decoder, root, shape, range),
            Data::Text(strings) => {
                strings.out.clear();
                text(
                    decoder,
                    root,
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
        root,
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
            let valid = Some(&codes.present[..]);
            strings
                .out
                .gather(&strings.dictionary, &codes.values, valid, room)
        }
    }
}

impl<T: Value> Numbers<T> {
    fn decode<'a>(
        &mut self,
        decoder: Decoder<'a>,
        node: Node<'a>,
        shape: Shape,
        range: std::ops::Range<usize>,
    ) -> WcolResult<()> {
        self.out.clear();
        numbers(
            decoder,
            node,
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

/// Decodes the dictionary `of` a column's layout, whose segment has been read.
fn decode_dictionary(
    planned: &mut Planned,
    column: &Column,
    of: usize,
    ids: &[ArrayId],
    room: &Room,
) -> WcolResult<()> {
    let dictionary = column.dictionaries[of];
    // A value or an offset, and a presence, before any text.
    let len = usize::try_from(dictionary.len).unwrap_or(usize::MAX);
    let fixed = len.saturating_mul(planned.data.row_bytes());
    room.take(fixed, "a dictionary larger than the budget")?;
    let shape = Shape {
        len,
        nullable: column.nullable,
    };
    let decoder = Decoder::new(parsed(&mut planned.dictionary_slot)?, ids, room);
    let root = decoder.root()?;
    fn values<'a, T: Value>(
        decoder: Decoder<'a>,
        root: Node<'a>,
        typed: &mut Numbers<T>,
        shape: Shape,
    ) -> WcolResult<()> {
        numbers(
            decoder,
            root,
            typed.ptype,
            shape,
            0..shape.len,
            &mut typed.dictionary,
            &mut Cache::new(),
        )
    }
    match &mut planned.data {
        Data::Bool(typed) => values(decoder, root, typed, shape),
        Data::I32(typed) => values(decoder, root, typed, shape),
        Data::I64(typed) => values(decoder, root, typed, shape),
        Data::F32(typed) => values(decoder, root, typed, shape),
        Data::F64(typed) => values(decoder, root, typed, shape),
        Data::Text(strings) => text(
            decoder,
            root,
            shape,
            0..len,
            &mut strings.dictionary,
            &mut Cache::new(),
        ),
    }?;
    // What is held from here on is the values.
    planned.dictionary_slot = Slot::Empty;
    planned.dictionary_segment = None;
    planned.decoded = Some(of);
    Ok(())
}
