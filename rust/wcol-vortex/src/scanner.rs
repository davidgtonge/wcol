//! The sans-I/O scan of some of a file's columns.
//!
//! Columns cut their rows into chunks each in its own way, so a batch ends at the nearest end of
//! a planned column's chunk: a column has one segment of data resident, and no value is copied
//! to make up a batch.
//!
//! A batch's columns are decoded one after another where a filter tests them, each for the rows
//! that the tests before it left, and the others last, for the rows that passed them all. Where
//! none is left, the columns not reached are neither decoded nor read.
//!
//! [`Config::memory_bytes`] bounds the segments held, the dictionaries decoded, the batch and
//! the text on the way to it. Not counted: the numbers a decoder holds on its way (run ends,
//! offsets, patches, the parts of a time), which are eight bytes for each row of the batch, or entry of a dictionary,
//! and each level of an array; and what a vector holds past its length.

use std::mem;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::{count, full_mask};
use wcol_data::{DictRef, Entries, FloatValues, IntValues, WcolBatch, WcolColumn};
use wcol_predicate::{compile, Conjunction, Predicate};

use crate::encoding::{numbers, text, Cache, Coded, Decoder, Keep, Out, Room, Shape, Text, Value};
use crate::footer::Footer;
use crate::layout::{Chunk, Column, Dictionary, Span};
use crate::segment::{self, array_id, ArrayId, Encoding, Node, Segment};
use crate::types::{PType, Type};
use crate::zones::{self, ZoneMap};
use crate::{damaged, refused};

pub struct Config {
    /// The most rows a batch holds. One whose text does not fit holds fewer.
    pub batch_rows: usize,
    pub memory_bytes: usize,
    /// The most text a batch holds in one column.
    pub text_bytes: usize,
    /// The most bytes of entries, and of their ends, of a dictionary that a batch of text is lent
    /// as places in. The values of a larger one are lent themselves.
    pub dictionary_bytes: usize,
}

/// The rows a scan keeps, and the columns it lends of them: by default, all.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    /// What all must hold of a row, each of one column, by its place among the footer's. One
    /// that [`compile`] does not take is an error.
    pub predicates: Vec<Predicate>,
    /// Whether each column is read for its predicates alone, and not lent: none, if empty.
    pub tested_only: Vec<bool>,
}

/// Work done, as the scans of Parquet count it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Rows decoded, summed over the columns: those a filter dropped before are not.
    pub rows_decoded: u64,
    pub batches: u64,
    /// The rows of those batches, those dropped included.
    pub batch_rows: u64,
}

pub enum Event {
    Poll,
    /// The read `op`'s buffer is filled.
    Done(u64),
}

pub enum Action<'a> {
    /// Fill [`Scanner::read_buffer`] with the `len` bytes of the file from `offset`, and then
    /// say [`Event::Done`], at any time.
    Read { op: u64, offset: u64, len: usize },
    /// Nothing can be done until a read completes.
    Wait,
    /// The next rows, lent until the next step.
    Batch(Batch<'a>),
    /// The next rows all failed the filter, and are passed over.
    Passed,
    /// The rows asked for are read: [`Scanner::start`] asks for more.
    Done,
}

pub struct Batch<'a> {
    pub rows: usize,
    /// The rows the filter left, as a mask's bits, or `None` for all. What the columns have for the
    /// others means nothing.
    pub selection: Option<&'a [u32]>,
    /// The scope of its columns' dictionaries: that of the batch before if they all are the same.
    pub scope: u32,
    columns: &'a [Planned],
}

impl<'a> Batch<'a> {
    /// Every column lent, in the footer's order.
    pub fn columns(&self) -> impl Iterator<Item = WcolColumn<'a>> + use<'a> {
        let lent = self.columns.iter().filter(|planned| planned.lent);
        lent.map(Planned::view)
    }

    /// The `i`th of the footer's columns, one that is lent.
    pub fn column(&self, i: usize) -> WcolColumn<'a> {
        self.columns[i].view()
    }
}

impl Planned {
    /// Its batch. The column's number is its place in the file.
    fn view(&self) -> WcolColumn<'_> {
        let column = self.id;
        match &self.data {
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
            Data::Text(Strings {
                ids: Some(Ids { rows, of }),
                dictionary,
                cache,
                ..
            }) => {
                let entries = of.entries(dictionary, cache);
                WcolColumn::DictId {
                    column,
                    ids: &rows.values,
                    present: &rows.present,
                    dictionary: DictRef::Lent(Entries::Bytes(
                        &entries.offsets[1..],
                        &entries.bytes,
                    )),
                }
            }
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
    /// The batch's values, unless they are [`Strings::ids`].
    out: Text,
    ids: Option<Ids>,
    cache: Cache<Text>,
    dictionary: Text,
    /// The dictionary that a batch had places in last, until it is dropped, and its number: no
    /// other of the scan's has it.
    indexed: Option<Indexed>,
    serial: u32,
    /// The entries of the largest dictionary yet, each of which every test of the column has a byte
    /// for, and those tests.
    most_entries: usize,
    tests: usize,
}

/// Rows as places in a dictionary.
struct Ids {
    rows: Out<u32>,
    of: Indexed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Indexed {
    /// That of the column's layout.
    Layout,
    /// That of the segment's array of this key.
    Array(usize),
}

impl Indexed {
    fn entries<'a>(self, dictionary: &'a Text, cache: &'a Cache<Text>) -> &'a Text {
        match self {
            Self::Layout => dictionary,
            Self::Array(key) => &cache[&key],
        }
    }
}

impl Strings {
    fn entries(&self, of: Indexed) -> &Text {
        of.entries(&self.dictionary, &self.cache)
    }

    /// Makes `rows` the batch, as places in the dictionary `of`: each of an entry it has, and NULL
    /// where the entry is.
    fn index(
        &mut self,
        mut rows: Out<u32>,
        of: Indexed,
        serials: &mut u32,
        room: &Room,
    ) -> WcolResult<()> {
        let entries = &self.entries(of).present;
        for (&id, present) in rows.values.iter().zip(&mut rows.present) {
            if *present != 0 {
                *present = *(entries.get(id as usize))
                    .ok_or_else(|| damaged("a code past its dictionary"))?;
            }
        }
        let most = self.most_entries.max(entries.len());
        let more = (most - self.most_entries).saturating_mul(self.tests);
        room.take(more, "what a filter finds of a dictionary")?;
        self.most_entries = most;
        if self.indexed != Some(of) {
            self.indexed = Some(of);
            *serials = serials.wrapping_add(1);
            self.serial = *serials;
        }
        self.ids = Some(Ids { rows, of });
        Ok(())
    }

    /// Makes the batch the values of the rows kept, if it is places in a dictionary of more than
    /// `most` bytes.
    fn settle(&mut self, most: usize, keep: Keep<'_>, room: &Room) -> WcolResult<()> {
        let Some(Ids { rows, of }) = self.ids.take() else {
            return Ok(());
        };
        let entries = of.entries(&self.dictionary, &self.cache);
        let bytes = entries.bytes.len() + size_of::<u32>() * entries.present.len();
        if bytes <= most {
            self.ids = Some(Ids { rows, of });
            return Ok(());
        }
        (self.out).gather(entries, &rows.values, Some(&rows.present), keep, room)
    }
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
                ids: None,
                cache: Cache::new(),
                dictionary: Text::default(),
                indexed: None,
                serial: 0,
                most_entries: 0,
                // A bound's.
                tests: 1,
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
                strings.out.bytes.len()
                    + dictionaries.sum::<usize>()
                    + strings.most_entries.saturating_mul(strings.tests)
            }
        }
    }

    /// The bytes of the batch's text.
    fn text_bytes(&self) -> usize {
        match self {
            Self::Text(strings) => strings.out.bytes.len(),
            _ => 0,
        }
    }

    /// Drops the text of the batch lent last, capacity and all: it counts no more.
    fn release_batch(&mut self) {
        if let Self::Text(strings) = self {
            strings.out = Text::default();
            strings.ids = None;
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
            Self::Text(strings) => {
                strings.dictionary = Text::default();
                strings.indexed = None;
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
            Self::Text(strings) => {
                strings.cache.clear();
                // A layout's dictionary may be that of the next segment too.
                strings.indexed = strings.indexed.filter(|&of| of == Indexed::Layout);
            }
        }
    }
}

struct Planned {
    /// The column's place in the file.
    id: u32,
    /// Whether its values are lent, and not only tested.
    lent: bool,
    /// Its chunk being read, and the rows of it given.
    chunk: usize,
    row: u64,
    /// The segment of [`Planned::slot`], and of [`Planned::dictionary_slot`].
    segment: Option<Span>,
    slot: Slot,
    dictionary_segment: Option<Span>,
    dictionary_slot: Slot,
    /// The dictionary decoded.
    decoded: Option<u32>,
    data: Data,
}

/// What is tested of one column.
struct Test {
    /// Its place among the planned.
    at: usize,
    filter: Option<Kernels>,
    /// The bound given last ([`Scanner::bound`]).
    bound: Option<Kernels>,
    /// What passes over its rows unread, if the column has one and there is room.
    zones: Option<(ZoneMap, Slot)>,
}

/// Predicates as zones are tested by them, and as rows are.
struct Kernels {
    predicates: Vec<Predicate>,
    rows: Conjunction,
}

/// The batch being made.
#[derive(Clone, Copy)]
struct Coming {
    rows: usize,
    /// The columns tested of it.
    tested: usize,
}

pub struct Scanner {
    footer: Arc<Footer>,
    ids: Vec<ArrayId>,
    /// One for each of the footer's columns.
    planned: Vec<Planned>,
    config: Config,
    /// The most rows the next batch holds: fewer than the config's after one that did not fit.
    batch_rows: usize,
    rows_left: u64,
    /// The file's row that the next batch begins with.
    row: u64,
    /// In the order they are made.
    tests: Vec<Test>,
    /// A bound that the next batch begins with.
    bound: Option<Predicate>,
    coming: Option<Coming>,
    /// The rows of the coming batch, or of that lent, that its tests left: of no use without one.
    mask: Vec<u32>,
    /// The rows of the batch lent, if one is.
    lent: Option<usize>,
    counters: Counters,
    /// What the budget leaves for dictionaries and text once the segments have their room.
    spare: usize,
    next_op: u64,
    /// The dictionaries that batches have had places in.
    serials: u32,
    failed: Option<WcolError>,
}

impl Scanner {
    /// A scan of all of `footer`'s columns for the rows that pass `filter`, which reads nothing
    /// until [`Self::start`] says which rows.
    pub fn new(footer: Arc<Footer>, config: Config, filter: &Filter) -> WcolResult<Self> {
        if config.batch_rows == 0 {
            return Err(usage("a scan of batches of no rows"));
        }
        let Needs { held, largest, .. } = needs(&footer, config.batch_rows)?;
        let spare = config.memory_bytes.checked_sub(held);
        let mut spare = spare.ok_or_else(|| short_of(held, config.memory_bytes, largest))?;
        let planned = |(at, column): (usize, &Column)| {
            Ok(Planned {
                id: column.id,
                lent: filter.tested_only.get(at) != Some(&true),
                chunk: 0,
                row: 0,
                segment: None,
                slot: Slot::Empty,
                dictionary_segment: None,
                dictionary_slot: Slot::Empty,
                decoded: None,
                data: Data::new(column.ty)?,
            })
        };
        let mut planned: Vec<_> = (footer.columns.iter().enumerate())
            .map(planned)
            .collect::<WcolResult<_>>()?;
        for at in filter.predicates.iter().filter_map(Predicate::column) {
            let planned = planned.get_mut(at as usize);
            if let Some(Data::Text(strings)) = planned.map(|planned| &mut planned.data) {
                strings.tests += 1;
            }
        }
        Ok(Self {
            ids: footer.arrays.iter().map(|id| array_id(id)).collect(),
            tests: tests(&footer, &filter.predicates, &mut spare)?,
            planned,
            footer,
            batch_rows: config.batch_rows,
            config,
            rows_left: 0,
            row: 0,
            bound: None,
            coming: None,
            mask: Vec::new(),
            lent: None,
            counters: Counters::default(),
            spare,
            next_op: 0,
            serials: 0,
            failed: None,
        })
    }

    /// Reads the file's `rows` next, now that those asked for before are done. What is held of a
    /// segment or a dictionary that they begin in is not read again.
    pub fn start(&mut self, rows: Range<u64>) -> WcolResult<()> {
        if self.rows_left > 0 {
            return Err(usage("a scan started on rows before its last were done"));
        }
        if rows.start > rows.end || rows.end > self.footer.rows {
            return Err(usage("a scan of rows the file lacks"));
        }
        for (planned, column) in self.planned.iter_mut().zip(&self.footer.columns) {
            (planned.chunk, planned.row) = place(&column.chunks, rows.start)?;
        }
        self.row = rows.start;
        self.rows_left = rows.end - rows.start;
        self.batch_rows = self.config.batch_rows;
        Ok(())
    }

    /// Drops the rows that fail `bound` too, a predicate of a column by its place among the
    /// footer's, from the next batch begun on. It takes the place of the one given before.
    pub fn bound(&mut self, bound: Predicate) {
        self.bound = Some(bound);
    }

    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// The buffer of the read `op`, while it is in flight. Whoever takes it to fill it elsewhere
    /// puts it back before it says [`Event::Done`].
    pub fn read_buffer(&mut self, op: u64) -> Option<&mut Vec<u8>> {
        self.slots().find_map(|slot| match slot {
            Slot::Reading { op: of, buffer } if *of == op => Some(buffer),
            _ => None,
        })
    }

    /// The batch lent last, until the next step.
    pub fn batch(&self) -> Option<Batch<'_>> {
        self.lent.map(|rows| Batch {
            rows,
            scope: self.serials,
            selection: (!self.tests.is_empty()).then_some(&self.mask),
            columns: &self.planned,
        })
    }

    /// Moves the scan on. A failed scan fails the same way from then on.
    pub fn step(&mut self, event: Event) -> WcolResult<Action<'_>> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        self.lent = None;
        if let Event::Done(op) = event {
            self.complete(op);
        }
        if self.rows_left == 0 {
            return Ok(Action::Done);
        }
        match self.advance() {
            Ok(Advance::Read { op, offset, len }) => Ok(Action::Read { op, offset, len }),
            Ok(Advance::Wait) => Ok(Action::Wait),
            Ok(Advance::Passed) => Ok(Action::Passed),
            Ok(Advance::Lent(rows)) => {
                self.lent = Some(rows);
                let batch = self.batch();
                batch.map(Action::Batch).ok_or_else(|| usage("no batch"))
            }
            Err(error) => {
                self.failed = Some(error.clone());
                Err(error)
            }
        }
    }

    /// A read that is not in flight, or was, changes nothing.
    fn complete(&mut self, op: u64) {
        for slot in self.slots() {
            if let Slot::Reading { op: of, buffer } = slot {
                if *of == op {
                    *slot = Slot::Read(mem::take(buffer));
                    return;
                }
            }
        }
    }

    fn slots(&mut self) -> impl Iterator<Item = &mut Slot> {
        let columns = (self.planned.iter_mut())
            .flat_map(|planned| [&mut planned.slot, &mut planned.dictionary_slot]);
        let zones = self.tests.iter_mut().filter_map(|test| test.zones.as_mut());
        columns.chain(zones.map(|(_, slot)| slot))
    }

    /// Brings the coming batch to its next read, or to its end: tests its columns in turn, while
    /// rows are left, and then decodes the others.
    fn advance(&mut self) -> WcolResult<Advance> {
        loop {
            let Some(Coming { rows, tested }) = self.coming else {
                match self.begin()? {
                    Some(first) => return Ok(first),
                    None => continue,
                }
            };
            // The column to test, or all that none tests.
            let (columns, test) = match self.tests.get(tested) {
                Some(test) => (test.at..test.at + 1, true),
                None => (0..self.planned.len(), false),
            };
            let (mut wait, tests) = (false, &self.tests);
            for at in columns.clone().filter(|&at| test || !is_tested(tests, at)) {
                let planned = &mut self.planned[at];
                if let Some(read) =
                    planned.next_read(&self.footer.columns[at], &mut self.next_op)?
                {
                    return Ok(read);
                }
                wait |= planned.reading();
            }
            if wait {
                return Ok(Advance::Wait);
            }
            let mut lacked = false;
            let mut decoded = Ok(());
            for at in columns {
                if decoded.is_ok() && (test || !is_tested(&self.tests, at)) {
                    decoded = self.decode(at, rows, &mut lacked);
                }
            }
            if !test && decoded.is_ok() {
                decoded = self.settle(rows, &mut lacked);
            }
            if let Err(error) = decoded {
                if lacked && rows > 1 {
                    // Fewer rows may fit: from the first test again.
                    self.batch_rows = rows / 2;
                    self.coming = None;
                    continue;
                }
                return Err(error);
            }
            if !test {
                self.pass(rows as u64);
                self.counters.batches += 1;
                self.counters.batch_rows += rows as u64;
                return Ok(Advance::Lent(rows));
            }
            self.test(tested, rows)?;
            if count(&self.mask) == 0 {
                self.pass(rows as u64);
                return Ok(Advance::Passed);
            }
            self.coming = Some(Coming {
                rows,
                tested: tested + 1,
            });
        }
    }

    /// Begins a batch, of every row ahead, unless a zone map is to be read first, or says that none
    /// of its zone's rows passes.
    fn begin(&mut self) -> WcolResult<Option<Advance>> {
        if let Some(bound) = self.bound.take() {
            self.take_bound(bound)?;
        }
        let mut wait = false;
        for (zones, slot) in self.tests.iter_mut().filter_map(|test| test.zones.as_mut()) {
            if let Slot::Empty = slot {
                return Ok(Some(ask(zones.segment(), slot, &mut self.next_op)));
            }
            wait |= matches!(slot, Slot::Reading { .. });
        }
        if wait {
            return Ok(Some(Advance::Wait));
        }
        let passed = self.zone_passed()?;
        if passed > 0 {
            self.pass(passed.min(self.rows_left));
            return Ok(Some(Advance::Passed));
        }
        for planned in &mut self.planned {
            planned.data.release_batch();
        }
        let rows = self.rows_ahead()?;
        if !self.tests.is_empty() {
            self.mask = full_mask(rows);
        }
        self.coming = Some(Coming { rows, tested: 0 });
        Ok(None)
    }

    /// The most rows ahead that a test's zone map says none passes of.
    fn zone_passed(&mut self) -> WcolResult<u64> {
        let mut passed = 0;
        for test in &mut self.tests {
            let Some((zones, slot)) = &mut test.zones else {
                continue;
            };
            let predicates = [&test.filter, &test.bound].into_iter().flatten();
            let predicates = predicates.flat_map(|kernels| &kernels.predicates);
            let excludes = parsed(slot)
                .and_then(|segment| zones.excludes(segment, &self.ids, self.row, predicates));
            match excludes {
                Ok(true) => passed = passed.max(zones.rows_ahead(self.row)),
                Ok(false) => {}
                Err(why) if zones::unread(&why) => test.zones = None,
                Err(why) => {
                    let name = &self.footer.columns[test.at].name;
                    return Err(why.context(format_args!("column {name}")));
                }
            }
        }
        Ok(passed)
    }

    /// Tests `bound` with its column's filter, if it has one. Else before text is decoded.
    fn take_bound(&mut self, bound: Predicate) -> WcolResult<()> {
        let mut tested = false;
        for test in &mut self.tests {
            let same = bound.column() == Some(test.at as u32);
            let bound = same.then_some(&bound).map(std::slice::from_ref);
            test.bound = kernels(&self.footer, test.at, bound.unwrap_or_default())?;
            tested |= same;
        }
        if tested {
            return Ok(());
        }
        for mut test in tests(&self.footer, &[bound], &mut self.spare)? {
            test.bound = test.filter.take();
            let text = |test: &Test| matches!(self.planned[test.at].data, Data::Text(_));
            let place = self.tests.iter().position(text);
            self.tests.insert(place.unwrap_or(self.tests.len()), test);
        }
        Ok(())
    }

    /// Makes the test `tested` of its column, decoded, on the rows that those before it left.
    fn test(&mut self, tested: usize, rows: usize) -> WcolResult<()> {
        let Test {
            at, filter, bound, ..
        } = &mut self.tests[tested];
        let planned = &mut self.planned[*at];
        let column = [planned.view()];
        let scope = match &planned.data {
            Data::Text(strings) => strings.serial,
            _ => 0,
        };
        let batch = WcolBatch::new(rows, scope, &column)?;
        for test in [bound, filter].into_iter().flatten() {
            test.rows.retain(&batch, &mut self.mask)?;
        }
        if !planned.lent {
            planned.data.release_batch();
        }
        Ok(())
    }

    /// Moves on past the next `rows` rows, of a batch made or of a zone, which may end chunks. Those
    /// passed over whole are never read.
    fn pass(&mut self, rows: u64) {
        self.coming = None;
        for (planned, column) in self.planned.iter_mut().zip(&self.footer.columns) {
            planned.row += rows;
            while let Some(chunk) = column.chunks.get(planned.chunk) {
                if planned.row < chunk.rows {
                    break;
                }
                planned.row -= chunk.rows;
                planned.chunk += 1;
                // The next chunk is another array, even of a segment seen before.
                planned.segment = None;
            }
        }
        self.row += rows;
        self.rows_left -= rows;
    }

    /// The rows to the nearest of: the most a batch holds, the last asked for, and the end of a
    /// column's chunk or of a zone tested, as the next may have no row that passes.
    fn rows_ahead(&self) -> WcolResult<usize> {
        let mut rows = self.rows_left.min(self.batch_rows as u64);
        for (zones, _) in self.tests.iter().filter_map(|test| test.zones.as_ref()) {
            rows = rows.min(zones.rows_ahead(self.row));
        }
        for (planned, column) in self.planned.iter().zip(&self.footer.columns) {
            let chunk = (column.chunks.get(planned.chunk))
                .ok_or_else(|| damaged("a column ends before the file"))?;
            rows = rows.min(chunk.rows - planned.row);
        }
        // No more than `batch_rows`.
        Ok(rows as usize)
    }

    /// Decodes the rows left of column `at`'s next `rows` into its batch. `lacked` says that it
    /// failed for want of room.
    fn decode(&mut self, at: usize, rows: usize, lacked: &mut bool) -> WcolResult<()> {
        let column = &self.footer.columns[at];
        let chunk = column.chunks[self.planned[at].chunk];
        let ids = &self.ids;
        let named = |e: WcolError| e.context(format_args!("column {}", column.name));
        if let Some(of) = chunk.dictionary {
            if self.planned[at].decoded != Some(of) {
                self.planned[at].data.release_dictionary();
                self.planned[at].decoded = None;
                let room = room(self.spare, &self.planned);
                let decoded = decode_dictionary(&mut self.planned[at], column, of, ids, &room);
                *lacked = room.lacked();
                decoded.map_err(named)?;
            }
        }
        let all = self.tests.is_empty() || count(&self.mask) == rows as u64;
        let keep = Keep((!all).then_some(&self.mask));
        let room = room(self.spare, &self.planned);
        let planned = &mut self.planned[at];
        let decoded = decode_column(planned, column, rows, keep, ids, &room, &mut self.serials);
        *lacked = room.lacked();
        self.counters.rows_decoded += decoded.map_err(named)?;
        self.fits(at, lacked)
    }

    /// Makes the rows that are places in a dictionary too large to lend the values themselves.
    fn settle(&mut self, rows: usize, lacked: &mut bool) -> WcolResult<()> {
        for at in 0..self.planned.len() {
            let all = self.tests.is_empty() || count(&self.mask) == rows as u64;
            let keep = Keep((!all).then_some(&self.mask));
            let room = room(self.spare, &self.planned);
            let planned = &mut self.planned[at];
            if let (true, Data::Text(strings)) = (planned.lent, &mut planned.data) {
                let settled = strings.settle(self.config.dictionary_bytes, keep, &room);
                *lacked = room.lacked();
                let name = &self.footer.columns[at].name;
                settled.map_err(|e| e.context(format_args!("column {name}")))?;
                self.fits(at, lacked)?;
            }
        }
        Ok(())
    }

    /// Refuses a batch of more text than one holds, which fewer rows may not be.
    fn fits(&self, at: usize, lacked: &mut bool) -> WcolResult<()> {
        let most = self.config.text_bytes;
        if self.planned[at].data.text_bytes() <= most {
            return Ok(());
        }
        *lacked = true;
        let why = refused(format_args!("a text of more than {most} bytes"));
        let name = &self.footer.columns[at].name;
        Err(why.context(format_args!("column {name}")))
    }
}

/// What the scan comes to next.
enum Advance {
    Read { op: u64, offset: u64, len: usize },
    Wait,
    Passed,
    Lent(usize),
}

fn is_tested(tests: &[Test], at: usize) -> bool {
    tests.iter().any(|test| test.at == at)
}

/// The tests that `predicates` ask of `footer`'s columns, those that cost least first. A zone map
/// takes its room of `spare`, and one that would take over half of it is not read.
fn tests(footer: &Footer, predicates: &[Predicate], spare: &mut usize) -> WcolResult<Vec<Test>> {
    let types: Vec<_> = (footer.columns.iter())
        .map(|column| column.ty.physical())
        .collect();
    let filters = compile(predicates, &types).ok_or_else(untested)?;
    let mut tests: Vec<Test> = Vec::new();
    for at in filters.iter().map(|filter| filter.column as usize) {
        if is_tested(&tests, at) {
            continue;
        }
        let of_column = predicates.iter().filter(|p| p.column() == Some(at as u32));
        let of_column: Vec<_> = of_column.cloned().collect();
        let column = &footer.columns[at];
        let zones = ZoneMap::of(column, footer.rows).and_then(|zones| {
            let held = zones.held_bytes();
            (held <= *spare / 2).then(|| {
                *spare -= held;
                (zones, Slot::Empty)
            })
        });
        tests.push(Test {
            at,
            filter: kernels(footer, at, &of_column)?,
            bound: None,
            zones,
        });
    }
    Ok(tests)
}

/// `predicates`, all of column `at`, as they are tested, or `None` if there is none.
fn kernels(footer: &Footer, at: usize, predicates: &[Predicate]) -> WcolResult<Option<Kernels>> {
    if predicates.is_empty() {
        return Ok(None);
    }
    let column = &footer.columns[at];
    let types = vec![column.ty.physical(); at + 1];
    let mut filters = compile(predicates, &types).ok_or_else(untested)?;
    filters
        .iter_mut()
        .for_each(|filter| filter.column = column.id);
    Ok(Some(Kernels {
        predicates: predicates.to_vec(),
        rows: Conjunction::new(filters),
    }))
}

fn untested() -> WcolError {
    usage("a predicate that a scan of Vortex does not test")
}

impl Planned {
    fn reading(&self) -> bool {
        let reading = |slot: &Slot| matches!(slot, Slot::Reading { .. });
        reading(&self.slot) || reading(&self.dictionary_slot)
    }

    /// The next segment its rows need and it has not asked for.
    fn next_read(&mut self, column: &Column, next_op: &mut u64) -> WcolResult<Option<Advance>> {
        let chunk = (column.chunks.get(self.chunk))
            .ok_or_else(|| damaged("a column ends before the file"))?;
        if self.segment != Some(chunk.segment) {
            self.segment = Some(chunk.segment);
            self.slot = Slot::Empty;
            self.data.left_segment();
        }
        let dictionary = chunk
            .dictionary
            .filter(|&of| self.decoded != Some(of))
            .and_then(|of| column.dictionaries.get(of as usize))
            .map(|dictionary| dictionary.segment);
        if dictionary.is_some() && self.dictionary_segment != dictionary {
            self.dictionary_segment = dictionary;
            self.dictionary_slot = Slot::Empty;
        }
        let wanted = [
            (Some(chunk.segment), &mut self.slot),
            (dictionary, &mut self.dictionary_slot),
        ];
        for (segment, slot) in wanted {
            let (Some(segment), Slot::Empty) = (segment, &*slot) else {
                continue;
            };
            return Ok(Some(ask(segment, slot, next_op)));
        }
        Ok(None)
    }
}

/// The read of `segment` into `slot`.
fn ask(segment: Span, slot: &mut Slot, next_op: &mut u64) -> Advance {
    let op = *next_op;
    *next_op += 1;
    let len = segment.len as usize;
    *slot = Slot::Reading {
        op,
        buffer: vec![0; len],
    };
    Advance::Read {
        op,
        offset: segment.offset,
        len,
    }
}

/// What a scan of a footer's columns holds whatever its dictionaries' and its batches' text.
struct Needs<'a> {
    /// The segments, and the batch without its text.
    held: usize,
    /// The dictionaries' entries without their text.
    entries: usize,
    /// The column that takes the most, and its largest segment.
    largest: (usize, &'a str, usize),
}

fn needs(footer: &Footer, batch_rows: usize) -> WcolResult<Needs<'_>> {
    let mut needs = Needs {
        held: 0,
        entries: 0,
        largest: (0, "", 0),
    };
    for column in &footer.columns {
        let row_bytes = Data::new(column.ty)?.row_bytes();
        let chunks = column.chunks.iter().map(|chunk| chunk.segment.len);
        let dictionaries = column.dictionaries.iter().map(|of| of.segment.len);
        let (chunk, dictionary) = (
            chunks.max().unwrap_or(0) as usize,
            dictionaries.max().unwrap_or(0) as usize,
        );
        let held = chunk
            .saturating_add(dictionary)
            .saturating_add(row_bytes.saturating_mul(batch_rows));
        needs.held = needs.held.saturating_add(held);
        let entries = column.dictionaries.iter().map(|of| of.len).max();
        let entries = usize::try_from(entries.unwrap_or(0)).unwrap_or(usize::MAX);
        let entries = entries.saturating_mul(row_bytes);
        needs.entries = needs.entries.saturating_add(entries);
        if held > needs.largest.0 {
            needs.largest = (held, &column.name, chunk.max(dictionary));
        }
    }
    Ok(needs)
}

impl Footer {
    /// The least memory that a scan of its columns in batches of `batch_rows` rows runs in, if it
    /// has no text: each column's largest segment and dictionary, and a batch. Or, if that is
    /// more than `most`, an error that says what takes it.
    pub fn least_bytes(&self, batch_rows: usize, most: usize) -> WcolResult<usize> {
        let needs = needs(self, batch_rows)?;
        let least = needs.held.saturating_add(needs.entries);
        if least > most {
            return Err(short_of(least, most, needs.largest));
        }
        Ok(least)
    }
}

fn short_of(needed: usize, has: usize, (bytes, name, segment): (usize, &str, usize)) -> WcolError {
    let why = format!(
        "Vortex: reading the file needs {needed} bytes, and the scan has {has} for it. Column {name} takes {bytes}, and its \
         largest segment, which is held whole, is {segment} of them"
    );
    WcolError::new(ErrorClass::Refused, why)
}

fn usage(why: &'static str) -> WcolError {
    WcolError::new(ErrorClass::Bug, why)
}

/// The chunk that holds row `row` of a column, and the rows of it before that one. Past the last
/// row, the place after the last chunk.
fn place(chunks: &[Chunk], row: u64) -> WcolResult<(usize, u64)> {
    let mut left = row;
    for (at, chunk) in chunks.iter().enumerate() {
        if left < chunk.rows {
            return Ok((at, left));
        }
        left -= chunk.rows;
    }
    match left {
        0 => Ok((chunks.len(), 0)),
        _ => Err(damaged("a column ends before the file")),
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

/// Dropped rows between two runs of kept ones that numbers are not decoded for: fewer are in a block
/// of 1,024 that is unpacked whole for its others.
const ROWS_GAP: usize = 1024;

/// Decodes the rows that `keep` keeps of the `rows` rows of `chunk` from `planned`'s place into its
/// batch. Returns how many it decoded.
fn decode_column(
    planned: &mut Planned,
    column: &Column,
    rows: usize,
    keep: Keep<'_>,
    ids: &[ArrayId],
    room: &Room,
    serials: &mut u32,
) -> WcolResult<u64> {
    let chunk = column.chunks[planned.chunk];
    let rows_of = |rows| usize::try_from(rows).map_err(|_| refused("a chunk of so many rows"));
    let (first, len) = (rows_of(planned.row)?, rows_of(chunk.rows)?);
    let shape = Shape {
        len,
        nullable: column.nullable,
    };
    let decoder = Decoder::new(parsed(&mut planned.slot)?, ids, room).of(column.logical);
    let root = decoder.root()?;
    let array = Array {
        decoder,
        root,
        shape,
        first,
        rows,
        keep,
    };

    let Some(of) = chunk.dictionary else {
        return match &mut planned.data {
            Data::Bool(typed) => typed.decode(array),
            Data::I32(typed) => typed.decode(array),
            Data::I64(typed) => typed.decode(array),
            Data::F32(typed) => typed.decode(array),
            Data::F64(typed) => typed.decode(array),
            Data::Text(strings) => {
                strings.ids = None;
                strings.out.clear();
                if !matches!(root.encoding, Encoding::Dict) {
                    let Strings { out, cache, .. } = strings;
                    text(decoder, root, shape, first..first + rows, keep, out, cache)?;
                    return Ok(keep.0.map_or(rows as u64, count));
                }
                let coded = Coded::of(decoder, root, shape)?;
                coded.entries(decoder, root, shape, &mut strings.cache)?;
                let codes = Array {
                    root: coded.codes,
                    shape: coded.shape,
                    ..array
                };
                let mut ids = Out::default();
                let decoded = codes.numbers(coded.ptype, &mut ids, &mut Cache::new())?;
                strings.index(ids, Indexed::Array(root.key()), serials, room)?;
                Ok(decoded)
            }
        };
    };
    if let Data::Text(strings) = &mut planned.data {
        let mut ids = Out::default();
        let ptype = dictionary_of(column, of)?.codes;
        let decoded = array.numbers(ptype, &mut ids, &mut Cache::new())?;
        strings.out.clear();
        strings.index(ids, Indexed::Layout, serials, room)?;
        return Ok(decoded);
    }
    let mut codes = Out::<u64>::default();
    let ptype = dictionary_of(column, of)?.codes;
    let decoded = array.numbers(ptype, &mut codes, &mut Cache::new())?;
    match &mut planned.data {
        Data::Bool(typed) => typed.gather(&codes),
        Data::I32(typed) => typed.gather(&codes),
        Data::I64(typed) => typed.gather(&codes),
        Data::F32(typed) => typed.gather(&codes),
        Data::F64(typed) => typed.gather(&codes),
        Data::Text(_) => Ok(()),
    }?;
    Ok(decoded)
}

/// The rows of a batch in the array of their chunk.
#[derive(Clone, Copy)]
struct Array<'a> {
    decoder: Decoder<'a>,
    root: Node<'a>,
    shape: Shape,
    first: usize,
    rows: usize,
    keep: Keep<'a>,
}

impl Array<'_> {
    /// Decodes the rows kept as `ptype`, and NULL for the runs dropped. Returns how many it decoded.
    fn numbers<T: Value>(
        self,
        ptype: PType,
        out: &mut Out<T>,
        cache: &mut Cache<Out<T>>,
    ) -> WcolResult<u64> {
        let mut decoded = 0;
        for run in self.keep.runs(self.rows, ROWS_GAP) {
            out.fill(None, run.start - out.values.len());
            decoded += run.len() as u64;
            let run = self.first + run.start..self.first + run.end;
            numbers(self.decoder, self.root, ptype, self.shape, run, out, cache)?;
        }
        out.fill(None, self.rows - out.values.len());
        Ok(decoded)
    }
}

impl<T: Value> Numbers<T> {
    fn decode(&mut self, array: Array<'_>) -> WcolResult<u64> {
        self.out.clear();
        array.numbers(self.ptype, &mut self.out, &mut self.cache)
    }

    fn gather(&mut self, codes: &Out<u64>) -> WcolResult<()> {
        self.out.clear();
        self.out
            .gather(&self.dictionary, &codes.values, &codes.present)
    }
}

fn dictionary_of(column: &Column, of: u32) -> WcolResult<Dictionary> {
    let dictionary = column.dictionaries.get(of as usize).copied();
    dictionary.ok_or_else(|| damaged("codes of an unlisted dictionary"))
}

/// Decodes the dictionary `of` a column's layout, whose segment has been read.
fn decode_dictionary(
    planned: &mut Planned,
    column: &Column,
    of: u32,
    ids: &[ArrayId],
    room: &Room,
) -> WcolResult<()> {
    let dictionary = dictionary_of(column, of)?;
    // A value or an offset, and a presence, before any text.
    let len = usize::try_from(dictionary.len).unwrap_or(usize::MAX);
    let fixed = len.saturating_mul(planned.data.row_bytes());
    room.take(fixed, "a dictionary")?;
    let shape = Shape {
        len,
        nullable: column.nullable,
    };
    let decoder = Decoder::new(parsed(&mut planned.dictionary_slot)?, ids, room).of(column.logical);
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
            Keep::ALL,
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
