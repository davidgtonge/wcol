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
    I8(&'a [i8]),
    U8(&'a [u8]),
    I16(&'a [i16]),
    U16(&'a [u16]),
    I32(&'a [i32]),
    U32(&'a [u32]),
    I64(&'a [i64]),
    U64(&'a [u64]),
    /// A DECIMAL's units, each a little-endian 128-bit integer.
    I128(&'a [[u8; 16]]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    /// Row `r` is `bytes[offsets[r]..offsets[r + 1]]`; the offsets never fall.
    Text {
        offsets: &'a [u32],
        bytes: &'a [u8],
    },
    LongText {
        offsets: &'a [u64],
        bytes: &'a [u8],
    },
    /// Each row's text is in its view if it is short, and in one of `buffers` if not ([`viewed`]).
    Views {
        views: &'a [[u8; 16]],
        buffers: &'a dyn TextBuffers,
    },
    /// `width` bytes a row.
    Fixed {
        width: usize,
        bytes: &'a [u8],
    },
    /// Row `r` is the entry its key, an integer, names: text, or NULL if the entry is.
    Keyed {
        keys: Box<HeldValues<'a>>,
        entries: Box<HeldColumn<'a>>,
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
pub fn viewed<'a>(view: &'a [u8; 16], buffers: &'a dyn TextBuffers) -> Option<&'a [u8]> {
    let field = |at: usize| {
        let bytes = view[at..at + 4].try_into().ok()?;
        usize::try_from(i32::from_le_bytes(bytes)).ok()
    };
    let len = field(0)?;
    if len <= 12 {
        return Some(&view[4..4 + len]);
    }
    let start = field(12)?;
    (buffers.buffer(field(8)?)?).get(start..start.checked_add(len)?)
}

impl<'a> HeldColumn<'a> {
    pub fn is_valid(&self, row: usize) -> bool {
        self.valid.is_none_or(|valid| valid.get(row))
    }

    /// Row `row`'s text: none if it is NULL, or not text.
    pub fn text(&self, row: usize) -> &'a [u8] {
        match &self.values {
            HeldValues::Text { bytes, .. }
            | HeldValues::LongText { bytes, .. }
            | HeldValues::Fixed { bytes, .. } => &bytes[self.place(row)],
            HeldValues::Views { views, buffers } if self.is_valid(row) => {
                viewed(&views[row], *buffers).unwrap_or(&[])
            }
            HeldValues::Keyed { keys, entries } if self.is_valid(row) => {
                keys.key(row).map_or(&[], |key| entries.text(key))
            }
            HeldValues::Bools(_)
            | HeldValues::I8(_)
            | HeldValues::U8(_)
            | HeldValues::I16(_)
            | HeldValues::U16(_)
            | HeldValues::I32(_)
            | HeldValues::U32(_)
            | HeldValues::I64(_)
            | HeldValues::U64(_)
            | HeldValues::I128(_)
            | HeldValues::F32(_)
            | HeldValues::F64(_)
            | HeldValues::Views { .. }
            | HeldValues::Keyed { .. } => &[],
        }
    }

    /// Where row `row`'s text is in the bytes its column has: nowhere if it is NULL, or its column
    /// has no such bytes.
    fn place(&self, row: usize) -> Range<usize> {
        let valid = self.is_valid(row);
        let place = valid.then(|| match &self.values {
            HeldValues::Text { offsets, .. } => offsets[row] as usize..offsets[row + 1] as usize,
            HeldValues::LongText { offsets, .. } => {
                offsets[row] as usize..offsets[row + 1] as usize
            }
            HeldValues::Fixed { width, .. } => row * width..(row + 1) * width,
            HeldValues::Keyed { keys, entries } => {
                keys.key(row).map_or(0..0, |key| entries.place(key))
            }
            HeldValues::Bools(_)
            | HeldValues::I8(_)
            | HeldValues::U8(_)
            | HeldValues::I16(_)
            | HeldValues::U16(_)
            | HeldValues::I32(_)
            | HeldValues::U32(_)
            | HeldValues::I64(_)
            | HeldValues::U64(_)
            | HeldValues::I128(_)
            | HeldValues::F32(_)
            | HeldValues::F64(_)
            | HeldValues::Views { .. } => 0..0,
        });
        place.unwrap_or(0..0)
    }

    fn has_text(&self) -> bool {
        use HeldValues::{Fixed, Keyed, LongText, Text, Views};
        matches!(
            self.values,
            Text { .. } | LongText { .. } | Views { .. } | Fixed { .. } | Keyed { .. }
        )
    }

    /// Whether scans copy its text, as it does not lie in one place.
    pub fn is_copied(&self) -> bool {
        match &self.values {
            HeldValues::Views { .. } => true,
            HeldValues::Keyed { entries, .. } => entries.is_copied(),
            _ => false,
        }
    }
}

impl HeldValues<'_> {
    /// The integer of row `row` as a dictionary's key: `None` of one below 0, or of no integer.
    pub fn key(&self, row: usize) -> Option<usize> {
        match self {
            Self::I8(keys) => keys[row].try_into().ok(),
            Self::U8(keys) => Some(keys[row].into()),
            Self::I16(keys) => keys[row].try_into().ok(),
            Self::U16(keys) => Some(keys[row].into()),
            Self::I32(keys) => keys[row].try_into().ok(),
            Self::U32(keys) => keys[row].try_into().ok(),
            Self::I64(keys) => keys[row].try_into().ok(),
            Self::U64(keys) => keys[row].try_into().ok(),
            Self::Bools(_)
            | Self::I128(_)
            | Self::F32(_)
            | Self::F64(_)
            | Self::Text { .. }
            | Self::LongText { .. }
            | Self::Fixed { .. }
            | Self::Views { .. }
            | Self::Keyed { .. } => None,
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
        for column in columns().filter(HeldColumn::has_text) {
            rows = fitting(&column, first, rows, self.input.text_bytes as usize);
        }
        for ((column, room), name) in columns().zip(&mut self.room).zip(&self.names) {
            room.fill(&column, first..first + rows)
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
            views.push(room.view(id, column, rows, &self.all_valid)?);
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
    let mut total = 0;
    let fits = (first..first + rows).take_while(|&row| {
        total += column.text(row).len();
        total <= most
    });
    fits.count().max(1)
}

impl Room {
    fn fill(&mut self, column: &HeldColumn<'_>, rows: Range<usize>) -> WcolResult<()> {
        self.valid.clear();
        if let HeldValues::Keyed { keys, entries } = &column.values {
            let valid = |row| {
                let entry = column.is_valid(row).then(|| keys.key(row)).flatten();
                u8::from(entry.is_some_and(|entry| entries.is_valid(entry)))
            };
            refill(&mut self.valid, rows.clone().map(valid));
        } else if let Some(valid) = column.valid {
            refill(
                &mut self.valid,
                rows.clone().map(|row| u8::from(valid.get(row))),
            );
        }
        match &column.values {
            HeldValues::Bools(bits) => {
                refill(&mut self.bools, rows.map(|row| u8::from(bits.get(row))));
            }
            HeldValues::I8(values) => widen(&mut self.narrow, &values[rows]),
            HeldValues::U8(values) => widen(&mut self.narrow, &values[rows]),
            HeldValues::I16(values) => widen(&mut self.narrow, &values[rows]),
            HeldValues::U16(values) => widen(&mut self.narrow, &values[rows]),
            HeldValues::U32(values) => widen(&mut self.wide, &values[rows]),
            HeldValues::U64(values) => {
                self.checked(&values[rows], |value| value.try_into().ok())?
            }
            HeldValues::I128(values) => self.checked(&values[rows], |value| {
                i128::from_le_bytes(value).try_into().ok()
            })?,
            _ if column.is_copied() => self.copy(column, rows),
            HeldValues::LongText { .. } | HeldValues::Fixed { .. } | HeldValues::Keyed { .. } => {
                self.places(column, rows)?;
            }
            HeldValues::I32(_)
            | HeldValues::I64(_)
            | HeldValues::F32(_)
            | HeldValues::F64(_)
            | HeldValues::Text { .. }
            | HeldValues::Views { .. } => {}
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

    /// The texts of `rows`, one after another.
    fn copy(&mut self, column: &HeldColumn<'_>, rows: Range<usize>) {
        let texts = || rows.clone().map(|row| column.text(row));
        refill(&mut self.lengths, texts().map(|text| text.len() as u32));
        let mut end = 0;
        let starts = self.lengths.iter().map(|len| {
            let start = end;
            end += len;
            start
        });
        refill(&mut self.starts, starts);
        self.text.clear();
        self.text.reserve_exact(end as usize);
        texts().for_each(|text| self.text.extend_from_slice(text));
    }

    /// Where each text of `rows` is, from the first byte that one of them is at.
    fn places(&mut self, column: &HeldColumn<'_>, rows: Range<usize>) -> WcolResult<()> {
        let texts = || rows.clone().map(|row| column.place(row));
        let filled = texts().filter(|text| !text.is_empty());
        self.base = filled.map(|text| text.start).min().unwrap_or(0);
        let last = texts().map(|text| text.end).max().unwrap_or(0);
        if u32::try_from(last.saturating_sub(self.base)).is_err() {
            let why = "a batch's text lies more than 4 GiB apart";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let base = self.base;
        refill(
            &mut self.starts,
            texts().map(|text| text.start.saturating_sub(base) as u32),
        );
        refill(&mut self.lengths, texts().map(|text| text.len() as u32));
        Ok(())
    }

    /// `rows` of `column`, which this was filled of, as column `id`.
    fn view<'a>(
        &'a self,
        id: u32,
        column: HeldColumn<'a>,
        rows: Range<usize>,
        all_valid: &'a [u8],
    ) -> WcolResult<WcolColumn<'a>> {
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
        Ok(match column.values {
            HeldValues::Bools(_) => ints(IntValues::Bools(&self.bools)),
            HeldValues::I8(_) | HeldValues::U8(_) | HeldValues::I16(_) | HeldValues::U16(_) => {
                ints(IntValues::I32(&self.narrow))
            }
            HeldValues::U32(_) | HeldValues::U64(_) | HeldValues::I128(_) => {
                ints(IntValues::I64(&self.wide))
            }
            HeldValues::I32(values) => ints(IntValues::I32(&values[rows])),
            HeldValues::I64(values) => ints(IntValues::I64(&values[rows])),
            HeldValues::F32(values) => floats(FloatValues::F32(&values[rows])),
            HeldValues::F64(values) => floats(FloatValues::F64(&values[rows])),
            HeldValues::Text { offsets, bytes } => WcolColumn::Utf8 {
                column: id,
                offsets: &offsets[rows.start..rows.end + 1],
                lengths: None,
                bytes,
                nulls,
            },
            HeldValues::LongText { bytes, .. } | HeldValues::Fixed { bytes, .. } => {
                self.placed(id, bytes, nulls)
            }
            HeldValues::Views { .. } => self.placed(id, &self.text, nulls),
            HeldValues::Keyed { entries, .. } => match entries.values {
                HeldValues::Views { .. } => self.placed(id, &self.text, nulls),
                HeldValues::Text { bytes, .. }
                | HeldValues::LongText { bytes, .. }
                | HeldValues::Fixed { bytes, .. } => self.placed(id, bytes, nulls),
                HeldValues::Bools(_)
                | HeldValues::I8(_)
                | HeldValues::U8(_)
                | HeldValues::I16(_)
                | HeldValues::U16(_)
                | HeldValues::I32(_)
                | HeldValues::U32(_)
                | HeldValues::I64(_)
                | HeldValues::U64(_)
                | HeldValues::I128(_)
                | HeldValues::F32(_)
                | HeldValues::F64(_)
                | HeldValues::Keyed { .. } => return Err("a dictionary of no text".into()),
            },
        })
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
