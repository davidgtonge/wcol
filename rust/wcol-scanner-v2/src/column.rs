//! One column chunk, decoded across its pages into a column of the batch being built.
//!
//! A [`ChunkReader`] is where decoding is in its chunk: how far its bytes have been taken, the rows
//! its pages have covered, its dictionary, and where it is in its pages ([`Phase`]). Loading a
//! page and reading rows are separate:
//!
//! - [`ChunkReader::load`] takes whatever of the next page the bytes at hand hold, decompressing
//!   its body as it arrives, and says which byte it needs next until the page is loaded. A
//!   page header cut between reads is gathered in the scan's header buffer.
//! - [`ChunkReader::fill`] reads rows from the loaded page into an [`Output`] until it holds the
//!   rows asked for, and says when the page has run out.
//!
//! Pages go in the scan's page [`Arena`], dictionaries in the scan's [`Dictionaries`]. See
//! `docs/columns.md` and `docs/scanner.md`.
//!
//! A batch's rows are dictionary ids or values, as the page it starts on gives them. Byte-array
//! batches stop short in two cases, which the scanner's batch rule handles: a value that does
//! not fit the column's string region, and a page whose kind (dictionary ids or values) differs
//! from the page the batch started on. Every other read fills all the rows asked for: a batch
//! of numbers begun in ids that reaches a values page goes on in values, the ids read so far
//! resolved in place, and ids pages in a batch of values are resolved as they are read.

use std::collections::TryReserveError;

use crate::arena::{Arena, TooLarge};
use crate::codec::Decompressor;
use crate::encoding::{plain_bools, Encoding, Physical};
use crate::footer;
use crate::page::{self, ColumnType, DataPage, Kind, Out};
use crate::{filled, Malformed};

/// Why a column chunk cannot be decoded, and where.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnError {
    pub column: usize,
    pub row_group: usize,
    pub problem: Problem,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Problem {
    Malformed(Malformed),
    /// A page that does not fit the page arena beside the other columns' pages.
    PageTooLarge(TooLarge),
    /// A dictionary that `needs` more than the dictionary budget's `free` bytes left in this
    /// row group: the larger of its decompressed page and 4 bytes an entry.
    DictionaryTooLarge {
        needs: usize,
        free: usize,
    },
    /// A page header longer than the header buffer.
    HeaderTooLarge,
    /// A single value larger than the column's whole string region: its share of the scan's
    /// string buffer, which is none when the footer says its pages hold only dictionary ids.
    ValueTooLong,
    /// Dictionary ids in a column whose footer says its pages hold none, so that its output has
    /// no room for them.
    UndeclaredIds,
    /// Pages holding more rows than their row group, or a chunk ending before its rows do.
    Rows,
    /// Bytes in the chunk after its last row.
    Bytes,
    /// A dictionary page other than the chunk's first.
    DictionaryOrder,
}

impl From<Malformed> for Problem {
    fn from(malformed: Malformed) -> Self {
        Self::Malformed(malformed)
    }
}

/// What [`ChunkReader::load`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Load {
    /// The column can be filled: its page is loaded, or its chunk has no more.
    Ready,
    /// The column needs its chunk's bytes from file offset `at` to go on.
    Need { at: u64 },
}

/// What [`ChunkReader::fill`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fill {
    /// The output holds the rows asked for; fewer only when byte arrays stopped short, or when
    /// the chunk has no more rows.
    Reached,
    /// The page ran out before the rows asked for: the next must be loaded.
    NeedPage,
}

/// The scan's dictionaries, filled during a row group and emptied at its end. Each takes the
/// larger of its page's decompressed size and 4 bytes an entry, from `bytes`: room for its
/// values, and, at that offset over 4 in `ends`, for a byte array's ends, which therefore never
/// run out before the bytes do. Numbers are kept as their PLAIN page, which is their values
/// little-endian; booleans one byte each; byte arrays back to back, with each one's end.
pub struct Dictionaries {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    used: usize,
}

/// Where a chunk's dictionary is in [`Dictionaries`]: from `bytes[at..]`, and its ends, for
/// byte arrays, from `ends[at / 4..]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Dictionary {
    entries: u32,
    at: usize,
}

impl Dictionaries {
    /// Room for `bytes` bytes of dictionaries, allocated here, once.
    pub fn new(bytes: usize) -> Result<Self, TryReserveError> {
        Ok(Self {
            bytes: filled(bytes, 0)?,
            ends: filled(bytes / 4, 0)?,
            used: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(bytes: usize) -> usize {
        bytes.saturating_add(bytes / 4 * size_of::<u32>())
    }

    /// Empty them, at the end of a row group. Its columns' dictionaries go with them, so its
    /// columns must not be filled again.
    pub fn clear(&mut self) {
        self.used = 0;
    }

    /// Decode a dictionary page of `entries` values into the free room.
    fn add(
        &mut self,
        page: &[u8],
        physical: Physical,
        entries: u32,
    ) -> Result<Dictionary, Problem> {
        let n = entries as usize;
        let (at, free) = (self.used, self.bytes.len() - self.used);
        let needs = n.saturating_mul(4).max(page.len());
        if needs > free {
            return Err(Problem::DictionaryTooLarge { needs, free });
        }
        let room = &mut self.bytes[at..at + needs];
        let copy = |room: &mut [u8], width: usize| {
            // `4 * n` fits `free`, so `width * n` cannot overflow.
            let values = page.get(..n * width).ok_or(Malformed::Truncated)?;
            room[..values.len()].copy_from_slice(values);
            Ok::<_, Malformed>(())
        };
        match physical {
            Physical::Boolean => plain_bools(page, &mut 0, page.len(), &mut room[..n])?,
            Physical::Int32 | Physical::Float => copy(room, 4)?,
            Physical::Int64 | Physical::Double => copy(room, 8)?,
            Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                // `room` holds the page, so the values fit it.
                let out = Out::Bytes {
                    ends: &mut self.ends[at / 4..][..n],
                    data: room,
                    used: &mut 0,
                    previous: &mut [],
                };
                page::dictionary(page, physical, entries, out)?;
            }
        }
        self.used += needs;
        Ok(Dictionary { entries, at })
    }

    /// A dictionary's entries, for a column of `physical` type.
    fn entries(&self, dictionary: Dictionary, physical: Physical) -> Entries<'_> {
        let fixed = |width| self.fixed(dictionary, width);
        match physical {
            Physical::Boolean => Entries::Bools(fixed(1)),
            Physical::Int32 => Entries::Int32(fixed(4)),
            Physical::Int64 => Entries::Int64(fixed(8)),
            Physical::Float => Entries::Float(fixed(4)),
            Physical::Double => Entries::Double(fixed(8)),
            Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                let ends = &self.ends[dictionary.at / 4..][..dictionary.entries as usize];
                let len = ends.last().map_or(0, |&end| end as usize);
                Entries::Bytes(ends, &self.bytes[dictionary.at..][..len])
            }
        }
    }

    /// A numeric or boolean dictionary's entries, `width` bytes each, little-endian.
    fn fixed(&self, dictionary: Dictionary, width: usize) -> &[u8] {
        &self.bytes[dictionary.at..][..dictionary.entries as usize * width]
    }
}

/// A dictionary's entries, which dictionary ids index. Numbers are little-endian at their
/// type's width, as their PLAIN page holds them, and booleans a byte each (0 or 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entries<'a> {
    Bools(&'a [u8]),
    Int32(&'a [u8]),
    Int64(&'a [u8]),
    Float(&'a [u8]),
    Double(&'a [u8]),
    /// Byte arrays: each entry's end, and the entries back to back.
    Bytes(&'a [u32], &'a [u8]),
}

/// What a column loads and fills, besides its output: the scan's shared memory. One page loads
/// at a time: a column that has begun loading a page holds the decompressor and the header
/// buffer until [`ChunkReader::load`] says it is [`Load::Ready`].
pub struct Context<'a> {
    pub arena: &'a mut Arena,
    pub dictionaries: &'a mut Dictionaries,
    pub decompressor: &'a mut Decompressor,
    /// Where a page header cut between reads is gathered. A header longer than this is an
    /// error even when it arrives whole, so errors do not depend on where reads are cut.
    pub header: &'a mut [u8],
    /// The string region of the column being filled: where its byte-array values go, from the
    /// front. Loading does not use it.
    pub strings: &'a mut [u8],
}

/// One column's rows in the batch being built, from the front: its values or its dictionary
/// ids, as its mode says.
pub struct Output {
    present: Vec<u8>,
    mode: Mode,
    values: Values,
    /// Each row's dictionary id, in ids mode; 0 for a NULL row. Empty without [`IdRoom::Rows`].
    ids: Vec<u32>,
    rows: usize,
}

/// Whether a batch's rows are read as their values or as dictionary ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Values,
    Ids,
}

/// An output's room for dictionary ids: as many as its rows when the footer says its column's
/// pages may hold them, else none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdRoom {
    None,
    Rows,
}

/// A batch column's values, in values mode, in the engine's shapes: numbers widened, and byte
/// arrays as offsets. NULL rows hold zero, or an empty byte array.
enum Values {
    /// Booleans, INT32 and INT64.
    Int64(Vec<i64>),
    /// FLOAT and DOUBLE.
    Double(Vec<f64>),
    Bytes {
        /// Row `r`'s value is at `offsets[r]..offsets[r + 1]` in the column's string region:
        /// one more than the rows, the first always 0.
        offsets: Vec<u32>,
        /// Bytes of the region in use.
        used: usize,
    },
}

impl Output {
    /// Room for `rows` rows of a column of `physical` type, and for their dictionary ids as
    /// `ids` says. Byte arrays' values go in the column's string region, which is not the
    /// output's.
    pub fn new(physical: Physical, rows: usize, ids: IdRoom) -> Result<Self, TryReserveError> {
        let values = match physical {
            Physical::Boolean | Physical::Int32 | Physical::Int64 => {
                Values::Int64(filled(rows, 0)?)
            }
            Physical::Float | Physical::Double => Values::Double(filled(rows, 0.0)?),
            Physical::ByteArray | Physical::FixedLenByteArray(_) => Values::Bytes {
                offsets: filled(rows.saturating_add(1), 0)?,
                used: 0,
            },
        };
        Ok(Self {
            present: filled(rows, 0)?,
            mode: Mode::Values,
            values,
            ids: filled(id_rows(rows, ids), 0)?,
            rows: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(physical: Physical, rows: usize, ids: IdRoom) -> usize {
        let values = match physical {
            // An `i64` or `f64` a row.
            Physical::Boolean
            | Physical::Int32
            | Physical::Int64
            | Physical::Float
            | Physical::Double => rows.saturating_mul(8),
            // An offset a row, and the leading 0.
            Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                rows.saturating_add(1).saturating_mul(size_of::<u32>())
            }
        };
        let ids = id_rows(rows, ids).saturating_mul(size_of::<u32>());
        rows.saturating_add(values).saturating_add(ids)
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether each row is present (1) or NULL (0).
    pub fn present(&self) -> &[u8] {
        &self.present[..self.rows]
    }

    /// Its first `rows` rows: their values, given `strings`, the column's string region, or
    /// their dictionary ids, given `dictionary`, the column's.
    ///
    /// Panics if `rows` is more than [`Self::rows`], whose buffers past them hold an earlier
    /// batch's rows, or if the rows are ids and there is no dictionary.
    pub fn view<'a>(
        &'a self,
        rows: usize,
        strings: &'a [u8],
        dictionary: Option<Entries<'a>>,
    ) -> crate::Column<'a> {
        assert!(rows <= self.rows, "{rows} rows of {}", self.rows);
        let present = &self.present[..rows];
        match (self.mode, &self.values) {
            (Mode::Ids, _) => crate::Column::Ids {
                ids: &self.ids[..rows],
                present,
                dictionary: dictionary.expect("ids index a dictionary"),
            },
            (Mode::Values, Values::Int64(v)) => crate::Column::Int64 {
                values: &v[..rows],
                present,
            },
            (Mode::Values, Values::Double(v)) => crate::Column::Double {
                values: &v[..rows],
                present,
            },
            (Mode::Values, Values::Bytes { offsets, .. }) => crate::Column::Bytes {
                offsets: &offsets[..=rows],
                bytes: &strings[..offsets[rows] as usize],
                present,
            },
        }
    }

    /// Start the next batch with the rows from `row` on, moved to the front: the rows a column
    /// read past the end of a batch that byte arrays cut short, their values moved to the
    /// front of `strings`, the column's string region. `row` is at most [`Self::rows`]; at it,
    /// the output is emptied.
    pub fn keep_from(&mut self, row: usize, strings: &mut [u8]) {
        let (rows, kept) = (self.rows, self.rows - row);
        self.present.copy_within(row..rows, 0);
        match (self.mode, &mut self.values) {
            (Mode::Ids, _) => self.ids.copy_within(row..rows, 0),
            (Mode::Values, Values::Int64(v)) => v.copy_within(row..rows, 0),
            (Mode::Values, Values::Double(v)) => v.copy_within(row..rows, 0),
            (Mode::Values, Values::Bytes { offsets, used }) => {
                let base = offsets[row];
                for offset in &mut offsets[row..=rows] {
                    *offset -= base;
                }
                offsets.copy_within(row..=rows, 0);
                strings.copy_within(base as usize..*used, 0);
                *used -= base as usize;
            }
        }
        self.rows = kept;
    }
}

fn id_rows(rows: usize, ids: IdRoom) -> usize {
    match ids {
        IdRoom::None => 0,
        IdRoom::Rows => rows,
    }
}

/// A column chunk being decoded.
pub struct ChunkReader {
    /// The column's index in the file and the row group's, for errors.
    index: usize,
    row_group: usize,
    /// Its place in the page arena.
    slot: usize,
    column: ColumnType,
    chunk: footer::Chunk,
    /// How far into the chunk its bytes have been taken.
    next: u64,
    /// The row group's rows, and those its pages so far hold.
    rows: u64,
    paged: u64,
    dictionary: Option<Dictionary>,
    phase: Phase,
}

/// Where a column is in its chunk's pages.
// A reader is large, but boxing it would allocate per page; a column's phase stays in place.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug)]
enum Phase {
    /// The next page has not begun.
    Between,
    /// The next page's header was cut: its first `held` bytes are in the header buffer.
    Header { held: usize },
    /// The page is loading into the column's arena slot, `fed` of its stored bytes taken.
    Body { header: page::Header, fed: usize },
    /// A data page is loaded, and its rows are being read.
    Reading(Page),
    /// The chunk's rows are all read.
    Done,
}

/// The data page being read, in the column's arena slot: its decompressed bytes, then, for
/// DELTA_BYTE_ARRAY, room for the value before the next, which is at most the page's size.
#[derive(Clone, Copy, Debug)]
struct Page {
    reader: DataPage,
    size: usize,
    /// Ids when dictionary-encoded.
    mode: Mode,
}

impl ChunkReader {
    /// Begin decoding `chunk`, of `column` type, of row group `row_group` with `rows` rows.
    /// `index` is the column's in the file, and `slot` its place in the page arena. A row
    /// group of no rows is not read, so its chunk's bytes are never looked at.
    pub fn new(
        index: usize,
        row_group: usize,
        slot: usize,
        column: ColumnType,
        chunk: footer::Chunk,
        rows: u64,
    ) -> Self {
        Self {
            index,
            row_group,
            slot,
            column,
            chunk,
            next: 0,
            rows,
            paged: 0,
            dictionary: None,
            phase: match rows {
                0 => Phase::Done,
                _ => Phase::Between,
            },
        }
    }

    /// How far into the file its chunk's bytes are taken.
    pub fn at(&self) -> u64 {
        self.chunk.start + self.next
    }

    /// Rows not yet read into an output.
    pub fn rows_left(&self) -> u64 {
        let in_page = match self.phase {
            Phase::Reading(page) => u64::from(page.reader.rows_left()),
            _ => 0,
        };
        self.rows - self.paged + in_page
    }

    /// Its dictionary's entries, which the ids of an output filled in ids mode index.
    pub fn dictionary<'d>(&self, dictionaries: &'d Dictionaries) -> Option<Entries<'d>> {
        let physical = self.column.physical;
        self.dictionary.map(|d| dictionaries.entries(d, physical))
    }

    fn error(&self, problem: Problem) -> ColumnError {
        ColumnError {
            column: self.index,
            row_group: self.row_group,
            problem,
        }
    }

    /// Load the column's next page, taking what of it `input`, the file's bytes from offset
    /// `input_at`, holds. Any bytes may be given at any time, the same bytes again or none;
    /// each of the chunk's bytes is taken once, in order, and [`Load::Need`] asks for the next.
    pub fn load(
        &mut self,
        input: &[u8],
        input_at: u64,
        cx: &mut Context<'_>,
    ) -> Result<Load, ColumnError> {
        loop {
            let at = self.chunk.start + self.next;
            // The chunk's bytes left: within its length, which the footer checked against the
            // file.
            let left = usize::try_from(self.chunk.len - self.next).unwrap_or(usize::MAX);
            let from = at
                .checked_sub(input_at)
                .and_then(|n| usize::try_from(n).ok());
            let bytes = from.and_then(|from| input.get(from..)).unwrap_or(&[]);
            let bytes = &bytes[..bytes.len().min(left)];
            match self.phase {
                Phase::Reading(_) | Phase::Done => return Ok(Load::Ready),
                Phase::Between | Phase::Header { .. } if bytes.is_empty() && left > 0 => {
                    return Ok(Load::Need { at })
                }
                Phase::Body { header, fed } if bytes.is_empty() && fed < header.stored => {
                    return Ok(Load::Need { at })
                }
                Phase::Between => self.header(0, bytes, left, cx),
                Phase::Header { held } => self.header(held, bytes, left, cx),
                Phase::Body { header, fed } => self.body(header, fed, bytes, cx),
            }
            .map_err(|problem| self.error(problem))?;
        }
    }

    /// Parse the next page's header from `bytes`, after the `held` bytes of it already
    /// gathered, and begin the page; or gather them too, if it is cut. `left` is the chunk's
    /// bytes from `bytes` on. The header is looked for in the header buffer only, so a header
    /// longer than it is an error however the bytes arrive.
    fn header(
        &mut self,
        held: usize,
        bytes: &[u8],
        left: usize,
        cx: &mut Context<'_>,
    ) -> Result<(), Problem> {
        let room = &mut cx.header[held..];
        let n = bytes.len().min(room.len());
        room[..n].copy_from_slice(&bytes[..n]);
        let gathered = held + n;
        match page::header(&cx.header[..gathered], self.column)? {
            Some((header, len)) => {
                let start = self.next - held as u64;
                self.next = start + len as u64;
                self.begin(header, start, cx)
            }
            None if n == left => Err(match gathered {
                0 => Problem::Rows,
                _ => Malformed::Truncated.into(),
            }),
            None if gathered == cx.header.len() => Err(Problem::HeaderTooLarge),
            None => {
                self.next += n as u64;
                self.phase = Phase::Header { held: gathered };
                Ok(())
            }
        }
    }

    /// Begin loading the page `header` describes, whose header starts at `start` in the chunk.
    fn begin(
        &mut self,
        header: page::Header,
        start: u64,
        cx: &mut Context<'_>,
    ) -> Result<(), Problem> {
        if header.stored as u64 > self.chunk.len - self.next {
            return Err(Malformed::Truncated.into());
        }
        let room = match header.kind {
            Kind::Dictionary { .. } if start != 0 => return Err(Problem::DictionaryOrder),
            Kind::Dictionary { .. } => header.size,
            Kind::Data(data) if u64::from(data.rows) > self.rows - self.paged => {
                return Err(Problem::Rows)
            }
            // A DELTA_BYTE_ARRAY page keeps its previous value beside it.
            Kind::Data(data) => match data.encoding {
                Encoding::DeltaByteArray => header.size.saturating_mul(2),
                _ => header.size,
            },
        };
        cx.arena
            .place(self.slot, room)
            .map_err(Problem::PageTooLarge)?;
        header.start(cx.decompressor);
        self.phase = Phase::Body { header, fed: 0 };
        Ok(())
    }

    /// Feed the page the stored bytes of it that `bytes` holds, the `fed` before them already
    /// fed, and when it is whole, keep its dictionary or begin reading it.
    fn body(
        &mut self,
        header: page::Header,
        fed: usize,
        bytes: &[u8],
        cx: &mut Context<'_>,
    ) -> Result<(), Problem> {
        let piece = &bytes[..bytes.len().min(header.stored - fed)];
        let room = cx
            .arena
            .page_mut(self.slot)
            .expect("a loading page is in its slot");
        let page = &mut room[..header.size];
        header.feed(piece, fed, page, cx.decompressor)?;
        self.next += piece.len() as u64;
        let fed = fed + piece.len();
        if fed < header.stored {
            self.phase = Phase::Body { header, fed };
            return Ok(());
        }
        header.finish(fed, page, cx.decompressor)?;
        match header.kind {
            Kind::Dictionary { entries } => {
                let added = cx.dictionaries.add(page, self.column.physical, entries);
                cx.arena.free(self.slot);
                self.dictionary = Some(added?);
                self.phase = Phase::Between;
            }
            Kind::Data(data) => {
                let entries = self.dictionary.map(|d| d.entries);
                self.phase = Phase::Reading(Page {
                    reader: DataPage::new(page, data, entries)?,
                    size: header.size,
                    mode: match data.encoding {
                        Encoding::Dictionary => Mode::Ids,
                        _ => Mode::Values,
                    },
                });
                self.paged += u64::from(data.rows);
            }
        }
        Ok(())
    }

    /// Read rows from the loaded page into `out` until it holds `rows`, or say the page has
    /// run out.
    pub fn fill(
        &mut self,
        rows: usize,
        out: &mut Output,
        cx: &mut Context<'_>,
    ) -> Result<Fill, ColumnError> {
        loop {
            if let Phase::Reading(page) = self.phase {
                if page.reader.rows_left() == 0 {
                    self.end_page(cx.arena)
                        .map_err(|problem| self.error(problem))?;
                }
            }
            if out.rows >= rows {
                return Ok(Fill::Reached);
            }
            match self.phase {
                Phase::Reading(page) => {
                    let read = self.read(page, rows - out.rows, out, cx);
                    match read.map_err(|problem| self.error(problem))? {
                        0 => return Ok(Fill::Reached),
                        read => out.rows += read,
                    }
                }
                Phase::Done => return Ok(Fill::Reached),
                Phase::Between | Phase::Header { .. } | Phase::Body { .. } => {
                    return Ok(Fill::NeedPage)
                }
            }
        }
    }

    /// A page gives its room back as soon as it is read; the last must end the chunk.
    fn end_page(&mut self, arena: &mut Arena) -> Result<(), Problem> {
        arena.free(self.slot);
        self.phase = match self.paged == self.rows {
            true if self.next != self.chunk.len => return Err(Problem::Bytes),
            true => Phase::Done,
            false => Phase::Between,
        };
        Ok(())
    }

    /// Read up to `rows` rows of the current page to the end of `out`, returning how many: 0
    /// when byte arrays stop before the first.
    fn read(
        &mut self,
        mut page: Page,
        rows: usize,
        out: &mut Output,
        cx: &mut Context<'_>,
    ) -> Result<usize, Problem> {
        let Output {
            present,
            mode,
            values,
            ids,
            rows: filled,
        } = out;
        let filled = *filled;
        if page.mode == Mode::Ids && ids.is_empty() {
            return Err(Problem::UndeclaredIds);
        }
        let entries = || {
            self.dictionary(cx.dictionaries)
                .expect("`DataPage::new` refuses a dictionary-encoded page without one")
        };
        if filled == 0 {
            *mode = page.mode;
        }
        match (*mode, page.mode, &mut *values) {
            (now, next, _) if now == next => {}
            // A batch's byte arrays are all ids or all values, as its first page gives.
            (_, _, Values::Bytes { .. }) => return Ok(0),
            // Numbers go on in values: the ids read so far become values.
            (Mode::Ids, _, values) => {
                let read = (&ids[..filled], &present[..filled]);
                resolve(read, entries(), values, 0);
                *mode = Mode::Values;
            }
            // A page of ids in a batch of values is resolved as it is read.
            (Mode::Values, ..) => {}
        }
        let room = cx
            .arena
            .page_mut(self.slot)
            .expect("a column's page is in its slot");
        let (bytes, previous) = room.split_at_mut(page.size);
        let present = &mut present[filled..filled + rows];
        let read = match (*mode, values) {
            (Mode::Ids, _) => page
                .reader
                .read(bytes, present, Out::Ids(&mut ids[filled..])),
            (Mode::Values, values) if page.mode == Mode::Ids => {
                let ids = &mut ids[filled..filled + rows];
                page.reader
                    .read(bytes, present, Out::Ids(ids))
                    .inspect(|&read| {
                        let read = (&ids[..read], &present[..read]);
                        resolve(read, entries(), values, filled);
                    })
            }
            // Ends are written from `offsets[1]`, after the leading 0.
            (Mode::Values, Values::Bytes { offsets, used }) => {
                let out = Out::Bytes {
                    ends: &mut offsets[filled + 1..],
                    data: &mut *cx.strings,
                    used,
                    previous,
                };
                page.reader.read(bytes, present, out)
            }
            (Mode::Values, Values::Int64(v)) => {
                page.reader
                    .read(bytes, present, Out::Int64(&mut v[filled..]))
            }
            (Mode::Values, Values::Double(v)) => {
                page.reader
                    .read(bytes, present, Out::Double(&mut v[filled..]))
            }
        };
        self.phase = Phase::Reading(page);
        match read? {
            // Only byte arrays stop before a row: one that does not fit an empty region never
            // will.
            0 if filled == 0 => Err(Problem::ValueTooLong),
            read => Ok(read),
        }
    }
}

/// Write the values of the rows' dictionary ids, given whether each is present, to `values`
/// from row `at`, widened as values are read. A NULL row gets zero, as when values are read.
fn resolve((ids, present): (&[u32], &[u8]), entries: Entries<'_>, values: &mut Values, at: usize) {
    match (entries, values) {
        (Entries::Bools(e), Values::Int64(v)) => {
            gather(ids, present, e, &mut v[at..], |[b]| i64::from(b))
        }
        (Entries::Int32(e), Values::Int64(v)) => gather(ids, present, e, &mut v[at..], |b| {
            i64::from(i32::from_le_bytes(b))
        }),
        (Entries::Int64(e), Values::Int64(v)) => {
            gather(ids, present, e, &mut v[at..], i64::from_le_bytes)
        }
        (Entries::Float(e), Values::Double(v)) => gather(ids, present, e, &mut v[at..], |b| {
            f64::from(f32::from_le_bytes(b))
        }),
        (Entries::Double(e), Values::Double(v)) => {
            gather(ids, present, e, &mut v[at..], f64::from_le_bytes)
        }
        _ => unreachable!("byte-array ids are kept as ids, and numbers' entries are their type's"),
    }
}

/// A present row's id is in the dictionary: the id decoder checks.
fn gather<T: Copy + Default, const N: usize>(
    ids: &[u32],
    present: &[u8],
    dictionary: &[u8],
    out: &mut [T],
    from_le: fn([u8; N]) -> T,
) {
    let (entries, _) = dictionary.as_chunks::<N>();
    for ((o, &id), &p) in out.iter_mut().zip(ids).zip(present) {
        *o = match p {
            0 => T::default(),
            _ => from_le(entries[id as usize]),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An output holding `present` rows, as a batch cut short leaves it.
    fn holding(physical: Physical, ids: IdRoom, present: &[u8]) -> Output {
        let mut out = Output::new(physical, 8, ids).unwrap();
        out.present[..present.len()].copy_from_slice(present);
        out.rows = present.len();
        out
    }

    #[test]
    fn keep_from_moves_numbers_from_a_middle_row() {
        let mut out = holding(Physical::Int64, IdRoom::None, &[1, 0, 1, 1, 0]);
        let Values::Int64(v) = &mut out.values else {
            unreachable!()
        };
        v[..5].copy_from_slice(&[10, 0, 30, 40, 0]);
        out.keep_from(2, &mut []);
        assert_eq!(
            out.view(out.rows(), &[], None),
            crate::Column::Int64 {
                values: &[30, 40, 0],
                present: &[1, 1, 0]
            }
        );

        let mut out = holding(Physical::Double, IdRoom::None, &[1, 1, 0]);
        let Values::Double(v) = &mut out.values else {
            unreachable!()
        };
        v[..3].copy_from_slice(&[1.5, 2.5, 0.0]);
        out.keep_from(1, &mut []);
        assert_eq!(
            out.view(out.rows(), &[], None),
            crate::Column::Double {
                values: &[2.5, 0.0],
                present: &[1, 0]
            }
        );
    }

    #[test]
    fn keep_from_moves_ids_from_a_middle_row() {
        let mut out = holding(Physical::Int32, IdRoom::Rows, &[1, 1, 0, 1]);
        out.mode = Mode::Ids;
        out.ids[..4].copy_from_slice(&[1, 2, 0, 3]);
        out.keep_from(1, &mut []);
        let dictionary = Entries::Int32(&[]);
        assert_eq!(
            out.view(out.rows(), &[], Some(dictionary)),
            crate::Column::Ids {
                ids: &[2, 0, 3],
                present: &[1, 0, 1],
                dictionary
            }
        );
    }

    #[test]
    fn keep_from_moves_byte_arrays_and_rebases_their_offsets() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1, 1]);
        let mut strings = *b"abcdefghij";
        let Values::Bytes { offsets, used } = &mut out.values else {
            unreachable!()
        };
        // "ab", NULL, "cdef", "ghi"; the last byte is not the column's.
        offsets[..5].copy_from_slice(&[0, 2, 2, 6, 9]);
        *used = 9;
        out.keep_from(1, &mut strings);
        assert_eq!(
            out.view(out.rows(), &strings, None),
            crate::Column::Bytes {
                offsets: &[0, 0, 4, 7],
                bytes: b"cdefghi",
                present: &[0, 1, 1]
            }
        );
        let Values::Bytes { used, .. } = out.values else {
            unreachable!()
        };
        assert_eq!(used, 7);
    }

    #[test]
    fn keep_from_the_last_row_empties_the_output() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 1]);
        let mut strings = *b"abc";
        let Values::Bytes { offsets, used } = &mut out.values else {
            unreachable!()
        };
        offsets[..3].copy_from_slice(&[0, 1, 3]);
        *used = 3;
        out.keep_from(2, &mut strings);
        assert_eq!(out.rows(), 0);
        assert_eq!(
            out.view(0, &strings, None),
            crate::Column::Bytes {
                offsets: &[0],
                bytes: b"",
                present: &[]
            }
        );
    }

    #[test]
    #[should_panic(expected = "3 rows of 2")]
    fn view_refuses_rows_past_the_output() {
        let out = holding(Physical::Int64, IdRoom::None, &[1, 1]);
        let _ = out.view(3, &[], None);
    }
}
