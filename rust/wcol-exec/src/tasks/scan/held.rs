//! A table in memory as the scan task's source ([`HeldTable`]), such as one of Arrow's. Scans
//! claim its parts as they claim row groups. 64-bit numbers, 32-bit signed ones and text are lent
//! where they lie; what WCOL holds otherwise is made a batch at a time, in room kept for the next:
//! a byte a row for NULLs and booleans, integers of other widths, where each text of a dictionary
//! is, and the text of views, which lies in as many places as its maker liked.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatValues, IntValues, WcolBatch, WcolColumn};

use super::claims::{more, Claims, More};
use super::program::held::{HeldInput, Part};
use super::program::ScanProgram;
use super::source::{Lent, Next};

/// A table whose columns lie in memory, in chunks of rows, which any number of scans read at once.
pub trait HeldTable: Send + Sync + std::fmt::Debug {
    /// All of `chunk`'s rows of `column`.
    fn column(&self, chunk: u32, column: u32) -> HeldColumn<'_>;
}

/// A chunk's values of a column. What lies under a NULL may be anything, but within its bounds.
#[derive(Clone, Debug)]
pub struct HeldColumn<'a> {
    pub values: HeldValues<'a>,
    /// Which rows have a value: `None` if all do.
    pub valid: Option<Bits<'a>>,
}

#[derive(Clone, Debug)]
pub enum HeldValues<'a> {
    Bools(Bits<'a>),
    Ints(Ints<'a>),
    /// A DECIMAL's units, each a little-endian 128-bit integer.
    I128(&'a [[u8; 16]]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    Texts(Texts<'a>),
    /// Row `r` is the entry its key names, which `valid` says the value of: NULL if it has none.
    Keyed {
        keys: Ints<'a>,
        entries: Texts<'a>,
        valid: Option<Bits<'a>>,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum Ints<'a> {
    I8(&'a [i8]),
    U8(&'a [u8]),
    I16(&'a [i16]),
    U16(&'a [u16]),
    I32(&'a [i32]),
    U32(&'a [u32]),
    I64(&'a [i64]),
    U64(&'a [u64]),
}

/// Texts, or values of bytes.
#[derive(Clone, Copy, Debug)]
pub enum Texts<'a> {
    /// Text `at` is `bytes[offsets[at]..offsets[at + 1]]`; the offsets never fall.
    Short {
        offsets: &'a [u32],
        bytes: &'a [u8],
    },
    Long {
        offsets: &'a [u64],
        bytes: &'a [u8],
    },
    /// Each text is in its view if it is short, and in one of `buffers` if not.
    Views {
        views: &'a [[u8; 16]],
        buffers: &'a dyn TextBuffers,
    },
    /// `width` bytes each.
    Fixed {
        width: usize,
        bytes: &'a [u8],
    },
}

/// A bit a row, the first at `offset`, the lowest bit of a byte before the others.
#[derive(Clone, Copy, Debug)]
pub struct Bits<'a> {
    pub bytes: &'a [u8],
    pub offset: usize,
}

impl Bits<'_> {
    pub fn get(self, row: usize) -> bool {
        let at = self.offset + row;
        self.bytes[at / 8] >> (at % 8) & 1 == 1
    }
}

/// The buffers that views name, by their places. There may be very many, so none is listed.
pub trait TextBuffers: std::fmt::Debug {
    fn buffer(&self, at: usize) -> Option<&[u8]>;
}

/// The text of `view`, one of Arrow's: its length; then, of at most 12 bytes, the text, and of more
/// its first 4 bytes, the buffer it is in and where there. `None` if that is past `buffers`.
#[inline]
fn viewed<'a>(view: &'a [u8; 16], buffers: &'a dyn TextBuffers) -> Option<&'a [u8]> {
    let len = view_field(view, 0)?;
    if len <= 12 {
        return Some(&view[4..4 + len]);
    }
    let start = view_field(view, 12)?;
    let buffer = buffers.buffer(view_field(view, 8)?)?;
    buffer.get(start..start.checked_add(len)?)
}

/// The number at byte `at` of `view`: `None` if it is below 0.
#[inline]
fn view_field(view: &[u8; 16], at: usize) -> Option<usize> {
    let bytes = view[at..at + 4].try_into().ok()?;
    usize::try_from(i32::from_le_bytes(bytes)).ok()
}

impl<'a> HeldColumn<'a> {
    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        self.valid.is_none_or(|valid| valid.get(row))
    }

    /// Which of [`Self::texts`] row `row` is: `None` if it is NULL.
    #[inline]
    pub fn text_of(&self, row: usize) -> Option<usize> {
        if !self.is_valid(row) {
            return None;
        }
        let HeldValues::Keyed { keys, valid, .. } = &self.values else {
            return Some(row);
        };
        let has_value = |entry: &usize| valid.is_none_or(|valid| valid.get(*entry));
        keys.key(row).filter(has_value)
    }

    /// The texts its rows, or its dictionary's entries, are.
    pub fn texts(&self) -> Option<Texts<'a>> {
        match self.values {
            HeldValues::Texts(texts) | HeldValues::Keyed { entries: texts, .. } => Some(texts),
            HeldValues::Bools(_)
            | HeldValues::Ints(_)
            | HeldValues::I128(_)
            | HeldValues::F32(_)
            | HeldValues::F64(_) => None,
        }
    }

    /// Whether scans copy its text, as it does not lie in one place.
    pub fn is_copied(&self) -> bool {
        self.texts().is_some_and(|texts| texts.bytes().is_none())
    }
}

impl Ints<'_> {
    /// The integer of row `row` as a dictionary's key: `None` of one below 0.
    #[inline]
    pub fn key(self, row: usize) -> Option<usize> {
        match self {
            Self::I8(keys) => keys[row].try_into().ok(),
            Self::U8(keys) => Some(keys[row].into()),
            Self::I16(keys) => keys[row].try_into().ok(),
            Self::U16(keys) => Some(keys[row].into()),
            Self::I32(keys) => keys[row].try_into().ok(),
            Self::U32(keys) => keys[row].try_into().ok(),
            Self::I64(keys) => keys[row].try_into().ok(),
            Self::U64(keys) => keys[row].try_into().ok(),
        }
    }
}

impl<'a> Texts<'a> {
    /// How many there are.
    pub fn count(self) -> usize {
        match self {
            Self::Short { offsets, .. } => offsets.len() - 1,
            Self::Long { offsets, .. } => offsets.len() - 1,
            Self::Views { views, .. } => views.len(),
            Self::Fixed { width, bytes } => bytes.len() / width,
        }
    }

    /// Text `at`: `None` if its view is past the buffers.
    #[inline]
    pub fn text(self, at: usize) -> Option<&'a [u8]> {
        match self {
            Self::Views { views, buffers } => viewed(&views[at], buffers),
            Self::Short { bytes, .. } | Self::Long { bytes, .. } | Self::Fixed { bytes, .. } => {
                bytes.get(self.place(at)?)
            }
        }
    }

    /// How long text `at` is, without reading it.
    #[inline]
    pub fn len_of(self, at: usize) -> usize {
        match self {
            Self::Views { views, .. } => view_field(&views[at], 0).unwrap_or(0),
            Self::Short { .. } | Self::Long { .. } | Self::Fixed { .. } => {
                self.place(at).map_or(0, |place| place.len())
            }
        }
    }

    /// The bytes that hold every text: `None` of views, whose texts lie in many places.
    fn bytes(self) -> Option<&'a [u8]> {
        match self {
            Self::Short { bytes, .. } | Self::Long { bytes, .. } | Self::Fixed { bytes, .. } => {
                Some(bytes)
            }
            Self::Views { .. } => None,
        }
    }

    /// Where text `at` is in [`Self::bytes`].
    #[inline]
    fn place(self, at: usize) -> Option<Range<usize>> {
        match self {
            Self::Short { offsets, .. } => Some(offsets[at] as usize..offsets[at + 1] as usize),
            Self::Long { offsets, .. } => Some(offsets[at] as usize..offsets[at + 1] as usize),
            Self::Fixed { width, .. } => Some(at * width..(at + 1) * width),
            Self::Views { .. } => None,
        }
    }
}

pub struct HeldScan {
    table: Arc<dyn HeldTable>,
    input: HeldInput,
    /// The columns' names, for what an error says.
    names: Vec<String>,
    claims: Option<Claims>,
    /// Parts at hand and not yet lent: all, or those of units claimed.
    ready: VecDeque<usize>,
    batch_rows: usize,
    /// The part being lent, and its rows lent last.
    lent: Option<(usize, Range<usize>)>,
    room: Vec<Room>,
    /// The NULL bytes of a column that has no NULL: every one a 1.
    all_valid: Vec<u8>,
}

/// What is made of the rows of a column lent last, if its values are not lent as they lie.
#[derive(Default)]
struct Room {
    valid: Vec<u8>,
    narrow: Vec<i32>,
    wide: Vec<i64>,
    bools: Vec<u8>,
    /// Each text's place, from `base`.
    starts: Vec<u32>,
    lengths: Vec<u32>,
    base: usize,
    /// The texts themselves, of a column whose text is copied.
    text: Vec<u8>,
}

impl HeldScan {
    pub fn open(
        program: &ScanProgram,
        input: &HeldInput,
        table: Arc<dyn HeldTable>,
    ) -> WcolResult<Self> {
        if program.row_id().is_some() {
            let why = "a table in memory has no row ids";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let name = |&id: &u32| {
            let column = program.catalog.get(id as usize);
            Ok(column
                .ok_or("a table in memory has no such column")?
                .name
                .clone())
        };
        let all: Vec<u32> = (0..input.parts.len() as u32).collect();
        let (ready, claims) = match program.source.claim_units.as_slice() {
            [] => ((0..all.len()).collect(), None),
            units => (VecDeque::new(), Some(Claims::new(units, &all)?)),
        };
        let batch_rows = program.batch_rows as usize;
        Ok(Self {
            table,
            names: input.columns.iter().map(name).collect::<WcolResult<_>>()?,
            claims,
            ready,
            batch_rows,
            lent: None,
            room: input.columns.iter().map(|_| Room::default()).collect(),
            all_valid: vec![1; batch_rows],
            input: input.clone(),
        })
    }

    /// What a scan of `input` in batches of `batch_rows` rows holds, besides the table.
    pub fn bytes_for(input: &HeldInput, batch_rows: usize) -> usize {
        /// A NULL's byte, and a value of 64 bits or a text's place.
        const VALUE_BYTES: usize = 1 + size_of::<i64>();
        /// A part, its place among those at hand, and its entry in the claims' map.
        const PART_BYTES: usize = 128;
        batch_rows
            .saturating_mul(input.columns.len() * VALUE_BYTES + 1)
            .saturating_add(input.parts.len() * PART_BYTES)
            .saturating_add((input.copied as usize).saturating_mul(input.text_bytes as usize))
    }

    /// Lend the next rows, or claim a part.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        let left = self.lent.take().and_then(|(at, rows)| {
            let end = self.input.parts[at].rows as usize;
            (rows.end < end).then_some((at, rows.end))
        });
        let Some((at, start)) = left.or_else(|| Some((self.ready.pop_front()?, 0))) else {
            return Ok(match (more(self.claims.as_ref()), self.claims.as_mut()) {
                (More::Claimable, Some(claims)) => claims.ask(),
                (More::Claiming, _) => Next::Claiming,
                (More::Claimable, None) => return Err("units to claim, and no claims".into()),
                (More::Nothing, _) => Next::Done,
            });
        };
        let part = self.input.parts[at];
        let rows = self.fill(part, start)?;
        self.lent = Some((at, start..start + rows));
        Ok(match self.lent(views)? {
            Some((batch, _)) => Next::Rows(batch, None),
            None => Next::Stepped,
        })
    }

    /// Make room's columns of the next rows of `part`, from its row `start`: how many they are.
    fn fill(&mut self, part: Part, start: usize) -> WcolResult<usize> {
        let first = part.start as usize + start;
        let mut rows = self.batch_rows.min(part.rows as usize - start);
        let columns = || (self.input.columns.iter()).map(|&id| self.table.column(part.chunk, id));
        for column in columns() {
            rows = fitting(&column, first, rows, self.input.text_bytes as usize);
        }
        for ((column, room), name) in columns().zip(&mut self.room).zip(&self.names) {
            room.fill(&column, first..first + rows, self.input.text_bytes as usize)
                .map_err(|why| why.context(format!("column {name}")))?;
        }
        Ok(rows)
    }

    /// The rows last lent, again, until the next call to [`Self::next`].
    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        let Some((at, rows)) = self.lent.clone().filter(|(_, rows)| !rows.is_empty()) else {
            return Ok(None);
        };
        let part = self.input.parts[at];
        let first = part.start as usize;
        views.reserve_exact(self.room.len());
        for (&id, room) in self.input.columns.iter().zip(&self.room) {
            let column = self.table.column(part.chunk, id);
            let rows = first + rows.start..first + rows.end;
            views.push(room.view(id, column, rows, &self.all_valid));
        }
        let batch = WcolBatch {
            row_count: rows.len(),
            dict_scope: at as u32,
            columns: views,
        };
        Ok(Some((batch, None)))
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        let claims = (self.claims.as_mut()).ok_or("a claim answer without claims")?;
        self.ready.extend(claims.answer(ticket, bytes)?);
        Ok(())
    }

    pub fn room(&mut self, ticket: u32) -> WcolResult<&mut [u8]> {
        Err(unread(ticket))
    }

    pub fn landed(&mut self, ticket: u32, _: usize) -> WcolResult<()> {
        Err(unread(ticket))
    }

    pub fn lend(&mut self, ticket: u32) -> WcolResult<Box<[u8]>> {
        Err(unread(ticket))
    }

    pub fn give_back(&mut self, ticket: u32, _: Box<[u8]>, _: usize) -> WcolResult<()> {
        Err(unread(ticket))
    }
}

fn unread(ticket: u32) -> WcolError {
    format!("read {ticket} of a table in memory, which asks for none").into()
}

/// How many of `rows` rows of `column` from `first` have at most `most` bytes of text, or 1.
fn fitting(column: &HeldColumn<'_>, first: usize, rows: usize, most: usize) -> usize {
    let Some(texts) = column.texts() else {
        return rows;
    };
    // Texts that follow one another have no more bytes than lie between the ends of them all.
    if let HeldValues::Texts(texts) = column.values {
        let ends = texts.place(first).zip(texts.place(first + rows - 1));
        if ends.is_some_and(|(first, last)| last.end - first.start <= most) {
            return rows;
        }
    }
    let mut total = 0;
    let fits = (first..first + rows).take_while(|&row| {
        total += column.text_of(row).map_or(0, |at| texts.len_of(at));
        total <= most
    });
    fits.count().max(1)
}

impl Room {
    /// Make what is not lent as it lies of `rows` of `column`, which have at most `most` bytes of
    /// text ([`fitting`]).
    fn fill(&mut self, column: &HeldColumn<'_>, rows: Range<usize>, most: usize) -> WcolResult<()> {
        self.valid.clear();
        if let HeldValues::Keyed { .. } = column.values {
            let valid = |row| u8::from(column.text_of(row).is_some());
            refill(&mut self.valid, rows.clone().map(valid));
        } else if let Some(valid) = column.valid {
            refill(
                &mut self.valid,
                rows.clone().map(|row| u8::from(valid.get(row))),
            );
        }
        match column.values {
            HeldValues::Bools(bits) => {
                refill(&mut self.bools, rows.map(|row| u8::from(bits.get(row))));
            }
            HeldValues::Ints(ints) => match ints {
                Ints::I8(values) => widen(&mut self.narrow, &values[rows]),
                Ints::U8(values) => widen(&mut self.narrow, &values[rows]),
                Ints::I16(values) => widen(&mut self.narrow, &values[rows]),
                Ints::U16(values) => widen(&mut self.narrow, &values[rows]),
                Ints::U32(values) => widen(&mut self.wide, &values[rows]),
                Ints::U64(values) => self.checked(&values[rows], |value| value.try_into().ok())?,
                // Lent as they lie, as are those below.
                Ints::I32(_) | Ints::I64(_) => {}
            },
            HeldValues::I128(values) => self.checked(&values[rows], |value| {
                i128::from_le_bytes(value).try_into().ok()
            })?,
            HeldValues::F32(_) | HeldValues::F64(_) | HeldValues::Texts(Texts::Short { .. }) => {}
            HeldValues::Texts(texts) | HeldValues::Keyed { entries: texts, .. } => {
                match texts.bytes() {
                    Some(_) => self.places(column, texts, rows)?,
                    None => self.copy(column, texts, rows, most),
                }
            }
        }
        Ok(())
    }

    /// `values` as 64-bit integers by `narrowed`, a NULL one as 0.
    fn checked<T: Copy>(
        &mut self,
        values: &[T],
        narrowed: impl Fn(T) -> Option<i64>,
    ) -> WcolResult<()> {
        self.wide.clear();
        self.wide.reserve_exact(values.len());
        for (row, &value) in values.iter().enumerate() {
            let valid = self.valid.get(row).is_none_or(|&valid| valid != 0);
            let value = if valid { narrowed(value) } else { Some(0) };
            self.wide.push(value.ok_or_else(|| {
                WcolError::new(ErrorClass::Refused, "it holds a number past 64 signed bits")
            })?);
        }
        Ok(())
    }

    /// The texts of `rows`, of at most `most` bytes, one after another.
    fn copy(&mut self, column: &HeldColumn<'_>, texts: Texts<'_>, rows: Range<usize>, most: usize) {
        self.starts.clear();
        self.starts.reserve_exact(rows.len());
        self.lengths.clear();
        self.lengths.reserve_exact(rows.len());
        self.text.clear();
        self.text.reserve_exact(most);
        for row in rows {
            let text = column.text_of(row).and_then(|at| texts.text(at));
            let text = text.unwrap_or(&[]);
            self.starts.push(self.text.len() as u32);
            self.lengths.push(text.len() as u32);
            self.text.extend_from_slice(text);
        }
    }

    /// Where each text of `rows` is, from the first byte that one of them is at.
    fn places(
        &mut self,
        column: &HeldColumn<'_>,
        texts: Texts<'_>,
        rows: Range<usize>,
    ) -> WcolResult<()> {
        let place = |row| column.text_of(row).and_then(|at| texts.place(at));
        let places = || rows.clone().map(|row| place(row).unwrap_or(0..0));
        let (first, last) = places().fold((usize::MAX, 0), |(first, last), text| {
            match text.is_empty() {
                true => (first, last),
                false => (first.min(text.start), last.max(text.end)),
            }
        });
        self.base = first.min(last);
        if u32::try_from(last - self.base).is_err() {
            let why = "a batch's text lies more than 4 GiB apart";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        self.starts.clear();
        self.starts.reserve_exact(rows.len());
        self.lengths.clear();
        self.lengths.reserve_exact(rows.len());
        for text in places() {
            self.starts
                .push(text.start.saturating_sub(self.base) as u32);
            self.lengths.push(text.len() as u32);
        }
        Ok(())
    }

    /// `rows` of `column`, which this was filled of, as column `id`.
    fn view<'a>(
        &'a self,
        id: u32,
        column: HeldColumn<'a>,
        rows: Range<usize>,
        all_valid: &'a [u8],
    ) -> WcolColumn<'a> {
        let nulls = match self.valid.is_empty() {
            true => &all_valid[..rows.len()],
            false => &self.valid,
        };
        let ints = |values| WcolColumn::I64 {
            column: id,
            values,
            nulls,
        };
        let floats = |values| WcolColumn::F64 {
            column: id,
            values,
            nulls,
        };
        match column.values {
            HeldValues::Bools(_) => ints(IntValues::Bools(&self.bools)),
            HeldValues::Ints(values) => ints(match values {
                Ints::I8(_) | Ints::U8(_) | Ints::I16(_) | Ints::U16(_) => {
                    IntValues::I32(&self.narrow)
                }
                Ints::U32(_) | Ints::U64(_) => IntValues::I64(&self.wide),
                Ints::I32(values) => IntValues::I32(&values[rows]),
                Ints::I64(values) => IntValues::I64(&values[rows]),
            }),
            HeldValues::I128(_) => ints(IntValues::I64(&self.wide)),
            HeldValues::F32(values) => floats(FloatValues::F32(&values[rows])),
            HeldValues::F64(values) => floats(FloatValues::F64(&values[rows])),
            HeldValues::Texts(Texts::Short { offsets, bytes }) => WcolColumn::Utf8 {
                column: id,
                offsets: &offsets[rows.start..rows.end + 1],
                lengths: None,
                bytes,
                nulls,
            },
            HeldValues::Texts(texts) | HeldValues::Keyed { entries: texts, .. } => {
                self.placed(id, texts.bytes().unwrap_or(&self.text), nulls)
            }
        }
    }

    fn placed<'a>(&'a self, column: u32, bytes: &'a [u8], nulls: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::Utf8 {
            column,
            offsets: &self.starts,
            lengths: Some(&self.lengths),
            bytes: &bytes[self.base..],
            nulls,
        }
    }
}

fn widen<T: Copy + Into<W>, W>(to: &mut Vec<W>, values: &[T]) {
    refill(to, values.iter().map(|&value| value.into()));
}

/// `values` in the room `to` keeps, which is never more than the most of them asked for.
fn refill<T>(to: &mut Vec<T>, values: impl ExactSizeIterator<Item = T>) {
    to.clear();
    to.reserve_exact(values.len());
    to.extend(values);
}
