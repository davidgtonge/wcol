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

use std::ops::Range;

use crate::arena::{Arena, TooLarge};
use crate::codec::Decompressor;
use crate::dispatch::{consume_dict, consume_plain_bytes, consume_plain_ints};
use crate::encoding::{plain_bools, Encoding, Physical};
use crate::footer;
use crate::page::{self, ColumnType, DataPage, Kind, Out};
use crate::predicate::{and_preds_bytes, and_preds_floats, and_preds_ints, ByteValues};
use crate::selection::Selection;
use crate::state::{ColumnPlan, PageKernel};
use crate::{zeroed, Error, Malformed};
use wcol_data::{DictRef, Entries, FloatVec, IntVec, WcolColumn};
use wcol_predicate::integer::in_range;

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
    /// string buffer, which is none when the footer says its pages hold only dictionary ids
    /// or PLAIN byte arrays, which are lent from the page.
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
    /// One byte per dictionary entry, filled once when a fused dictionary is loaded. A
    /// dictionary of `n` entries takes at least `4 * n` of `bytes`, so a quarter of them holds
    /// every entry's byte.
    accept: Vec<u8>,
    accept_used: usize,
}

/// Where a chunk's dictionary is in [`Dictionaries`]: from `bytes[at..]`, and its ends, for
/// byte arrays, from `ends[at / 4..]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Dictionary {
    entries: u32,
    at: usize,
    accept_at: usize,
    /// Whether every row of its ids pages fails the column's predicates: they are filtered by
    /// its acceptance ([`PageKernel::DictFilter`]), which accepts no entry.
    /// Worked out once, as it loads.
    fails_ids: bool,
}

impl Dictionaries {
    /// Room for `bytes` bytes of dictionaries, allocated here, once.
    pub fn new(bytes: usize) -> Result<Self, Error> {
        Ok(Self {
            bytes: zeroed(bytes)?,
            ends: zeroed(bytes / 4)?,
            used: 0,
            accept: zeroed(bytes / 4)?,
            accept_used: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(bytes: usize) -> usize {
        bytes
            .saturating_add(bytes / 4 * size_of::<u32>())
            .saturating_add(bytes / 4)
    }

    /// Room for `bytes` bytes of dictionaries in all, keeping those the row group holds where
    /// they are in it: a scan's host may grant more than its planner gave
    /// ([`crate::Scanner::grow`]).
    pub fn grow(&mut self, bytes: usize) -> Result<(), Error> {
        grow_to(&mut self.bytes, bytes)?;
        grow_to(&mut self.ends, bytes / 4)?;
        grow_to(&mut self.accept, bytes / 4)
    }

    /// Bytes of the room the row group's dictionaries take.
    pub fn used(&self) -> usize {
        self.used
    }

    /// Empty them, at the end of a row group. Its columns' dictionaries go with them, so its
    /// columns must not be filled again.
    pub fn clear(&mut self) {
        self.used = 0;
        self.accept_used = 0;
    }

    /// Decode a dictionary page of `entries` values into the free room.
    fn add(
        &mut self,
        page: &[u8],
        physical: Physical,
        entries: u32,
    ) -> Result<Dictionary, Problem> {
        let n = entries as usize;
        let at = self.used;
        let needs = self.room_for(entries, page.len())?;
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
        // `n <= needs / 4`, so the acceptance bytes stay within a quarter of `used`.
        let accept_at = self.accept_used;
        self.accept_used = accept_at + n;
        self.used += needs;
        Ok(Dictionary {
            entries,
            at,
            accept_at,
            fails_ids: false,
        })
    }

    /// The room a dictionary page of `entries` entries decompressing to `size` bytes takes, if
    /// the free room holds it.
    fn room_for(&self, entries: u32, size: usize) -> Result<usize, Problem> {
        let free = self.bytes.len() - self.used;
        let needs = (entries as usize).saturating_mul(4).max(size);
        match needs > free {
            true => Err(Problem::DictionaryTooLarge { needs, free }),
            false => Ok(needs),
        }
    }

    /// Acceptance bytes for `dictionary`, one per entry.
    fn accept(&self, dictionary: Dictionary) -> &[u8] {
        &self.accept[dictionary.accept_at..][..dictionary.entries as usize]
    }

    /// A dictionary's entries, for a column of `physical` type.
    fn entries(&self, dictionary: Dictionary, physical: Physical) -> Entries<'_> {
        entries_in(&self.bytes, &self.ends, dictionary, physical)
    }

    /// Whether each of `dictionary`'s entries passes every one of `preds`, and whether any does.
    fn accept_entries(
        &mut self,
        dictionary: Dictionary,
        physical: Physical,
        preds: &[wcol_predicate::CompiledPredicate],
    ) -> bool {
        let entries = entries_in(&self.bytes, &self.ends, dictionary, physical);
        let accept = &mut self.accept[dictionary.accept_at..][..dictionary.entries as usize];
        fill_acceptance(accept, entries, preds);
        accept.contains(&1)
    }
}

/// `v` lengthened to `len` with zeros, if it is shorter.
fn grow_to<T: Clone + Default>(v: &mut Vec<T>, len: usize) -> Result<(), Error> {
    let more = len.saturating_sub(v.len());
    v.try_reserve_exact(more)?;
    v.resize(v.len() + more, T::default());
    Ok(())
}

/// `dictionary`'s entries in `bytes` (and, for byte arrays, their ends in `ends`).
fn entries_in<'a>(
    bytes: &'a [u8],
    ends: &'a [u32],
    dictionary: Dictionary,
    physical: Physical,
) -> Entries<'a> {
    let n = dictionary.entries as usize;
    let fixed = |width: usize| &bytes[dictionary.at..][..n * width];
    match physical {
        Physical::Boolean => Entries::Bools(fixed(1)),
        Physical::Int32 => Entries::Int32(fixed(4)),
        Physical::Int64 => Entries::Int64(fixed(8)),
        Physical::Float => Entries::Float(fixed(4)),
        Physical::Double => Entries::Double(fixed(8)),
        Physical::ByteArray | Physical::FixedLenByteArray(_) => {
            let ends = &ends[dictionary.at / 4..][..n];
            let len = ends.last().map_or(0, |&end| end as usize);
            Entries::Bytes(ends, &bytes[dictionary.at..][..len])
        }
    }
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
    /// Batch selection, when a fused filter is running.
    pub selection: Option<&'a mut crate::selection::Selection>,
    /// What the scan does with the column: the predicates its pages evaluate, and whether its
    /// values are kept. Borrowed from the scan, which plans each column once.
    pub plan: &'a ColumnPlan,
    /// Kernel coverage; `None` while only loading a page.
    pub counters: Option<&'a mut crate::Counters>,
    /// Page load versus value decode; `None` in tests that only check bytes.
    pub source_ns: Option<&'a mut crate::SourceNs>,
}

/// One column's rows in the batch being built, from the front: its values or its dictionary
/// ids, as its mode says.
pub struct Output {
    present: Vec<u8>,
    mode: Mode,
    values: Values,
    /// Each row's dictionary id, in ids mode; a NULL row's is not read. Empty without
    /// [`IdRoom::Rows`].
    ids: Vec<u32>,
    rows: usize,
    /// How many of its first rows were passed over ([`Self::pass`]) rather than read: NULL in
    /// every mode, as only `present` says so, and the first read after them still chooses the
    /// batch's mode.
    passed: usize,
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

/// A batch column's values, in values mode: numbers at their physical width, and byte arrays
/// as offsets. A NULL row's value is not read: rows read hold zero or an empty byte array
/// there, rows passed over ([`Output::pass`]) whatever was left.
enum Values {
    /// Booleans, INT32 and INT64.
    Ints(IntVec),
    /// FLOAT and DOUBLE.
    Floats(FloatVec),
    Bytes {
        /// Packed: row `r` is `strings[offsets[r]..offsets[r + 1]]`.
        /// Lent: `offsets[r]` is the start in the pinned page and `lengths[r]` is the size.
        offsets: Vec<u32>,
        /// Bytes of the packed region in use. Unused when `lent`.
        used: usize,
        lengths: Vec<u32>,
        /// Values are slices of the current page, not the packed string buffer.
        lent: bool,
    },
}

impl Output {
    /// Room for `rows` rows of a column of `physical` type, and for their dictionary ids as
    /// `ids` says. Byte arrays' values go in the column's string region, which is not the
    /// output's.
    pub fn new(physical: Physical, rows: usize, ids: IdRoom) -> Result<Self, Error> {
        let values = match physical {
            Physical::Boolean => Values::Ints(IntVec::Bools(zeroed(rows)?)),
            Physical::Int32 => Values::Ints(IntVec::I32(zeroed(rows)?)),
            Physical::Int64 => Values::Ints(IntVec::I64(zeroed(rows)?)),
            Physical::Float => Values::Floats(FloatVec::F32(zeroed(rows)?)),
            Physical::Double => Values::Floats(FloatVec::F64(zeroed(rows)?)),
            Physical::ByteArray | Physical::FixedLenByteArray(_) => Values::Bytes {
                offsets: zeroed(rows.saturating_add(1))?,
                used: 0,
                lengths: zeroed(rows)?,
                lent: false,
            },
        };
        Ok(Self {
            present: zeroed(rows)?,
            mode: Mode::Values,
            values,
            ids: zeroed(id_rows(rows, ids))?,
            rows: 0,
            passed: 0,
        })
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(physical: Physical, rows: usize, ids: IdRoom) -> usize {
        let values = match physical {
            // A value a row, at its physical width; a boolean a byte.
            Physical::Boolean => rows,
            Physical::Int32 | Physical::Float => rows.saturating_mul(4),
            Physical::Int64 | Physical::Double => rows.saturating_mul(8),
            // An offset a row, and the leading 0.
            Physical::ByteArray | Physical::FixedLenByteArray(_) => rows
                .saturating_add(1)
                .saturating_add(rows)
                .saturating_mul(size_of::<u32>()),
        };
        let ids = id_rows(rows, ids).saturating_mul(size_of::<u32>());
        rows.saturating_add(values).saturating_add(ids)
    }

    /// Bytes of this column's string region its packed values take.
    pub fn packed_bytes(&self) -> usize {
        match self.values {
            Values::Bytes {
                used, lent: false, ..
            } => used,
            _ => 0,
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether each row is present (1) or NULL (0).
    pub fn present(&self) -> &[u8] {
        &self.present[..self.rows]
    }

    /// Its first `rows` rows, as catalog column `column`: their values, given `strings`, the
    /// column's string region, or their dictionary ids, given `dictionary`, the column's.
    ///
    /// Panics if `rows` is more than [`Self::rows`], whose buffers past them hold an earlier
    /// batch's rows, or if the rows are ids and there is no dictionary.
    pub fn view<'a>(
        &'a self,
        column: u32,
        rows: usize,
        strings: &'a [u8],
        page: Option<&'a [u8]>,
        dictionary: Option<DictRef<'a>>,
    ) -> WcolColumn<'a> {
        assert!(rows <= self.rows, "{rows} rows of {}", self.rows);
        let nulls = &self.present[..rows];
        match (self.mode, &self.values) {
            (Mode::Ids, _) => WcolColumn::DictId {
                column,
                ids: &self.ids[..rows],
                nulls,
                dictionary: dictionary.expect("ids index a dictionary"),
            },
            (Mode::Values, Values::Ints(v)) => WcolColumn::I64 {
                column,
                values: v.view().slice(0..rows),
                nulls,
            },
            (Mode::Values, Values::Floats(v)) => WcolColumn::F64 {
                column,
                values: v.view().slice(0..rows),
                nulls,
            },
            (
                Mode::Values,
                Values::Bytes {
                    offsets,
                    lengths,
                    lent,
                    ..
                },
            ) => {
                if *lent {
                    WcolColumn::Utf8 {
                        column,
                        offsets: &offsets[..rows],
                        lengths: Some(&lengths[..rows]),
                        bytes: page.unwrap_or(&[]),
                        nulls,
                    }
                } else {
                    WcolColumn::Utf8 {
                        column,
                        offsets: &offsets[..=rows],
                        lengths: None,
                        bytes: &strings[..offsets[rows] as usize],
                        nulls,
                    }
                }
            }
        }
    }

    /// Whether no row of its batch has been read: rows read fix the batch's mode; rows only
    /// passed over do not.
    fn unread(&self) -> bool {
        self.rows == self.passed
    }

    fn is_lent_bytes(&self) -> bool {
        matches!(
            (&self.mode, &self.values),
            (Mode::Values, Values::Bytes { lent: true, .. })
        )
    }

    /// Whether its rows are byte arrays, which a batch may stop short of the rows asked for.
    pub fn holds_bytes(&self) -> bool {
        matches!(self.values, Values::Bytes { .. })
    }

    /// Add `n` rows that its batch's selection dropped, unread: NULL, which only `present`
    /// says. Their ids, numbers and byte arrays' lengths and lent starts keep whatever they
    /// held, as no reader takes a dropped row's value; a packed byte array's end at `used`, as
    /// the view, the next row read and `keep_from` take their offsets. A column whose pages
    /// have given no row yet has no dictionary, so passed rows begin in values.
    fn pass(&mut self, n: usize) {
        let (from, to) = (self.rows, self.rows + n);
        if self.passed == from {
            self.passed = to;
            if from == 0 {
                self.mode = Mode::Values;
            }
        }
        self.present[from..to].fill(0);
        if let Values::Bytes {
            offsets,
            used,
            lent: false,
            ..
        } = &mut self.values
        {
            offsets[from..=to].fill(*used as u32);
        }
        #[cfg(debug_assertions)]
        self.scribble(from..to);
        self.rows = to;
    }

    /// Debug builds: garbage over what [`Self::pass`] leaves, so that a test fails if a reader
    /// relies on a dropped row's value. Ids lie past any dictionary, numbers at their
    /// extremes, booleans are neither 0 nor 1, floats NaN or the largest, and byte arrays'
    /// lengths and lent starts past any page.
    #[cfg(debug_assertions)]
    fn scribble(&mut self, rows: Range<usize>) {
        fn alternate<T: Copy>(slots: &mut [T], rows: Range<usize>, even: T, odd: T) {
            for (r, slot) in rows.clone().zip(&mut slots[rows]) {
                *slot = if r % 2 == 0 { even } else { odd };
            }
        }
        if let Some(ids) = self.ids.get_mut(rows.clone()) {
            for (r, id) in rows.clone().zip(ids) {
                *id = u32::MAX - r as u32 % 1024;
            }
        }
        match &mut self.values {
            Values::Ints(IntVec::I64(v)) => alternate(v, rows, i64::MAX, i64::MIN),
            Values::Ints(IntVec::I32(v)) => alternate(v, rows, i32::MAX, i32::MIN),
            Values::Ints(IntVec::Bools(v)) => v[rows].fill(0xA5),
            Values::Floats(FloatVec::F64(v)) => alternate(v, rows, f64::NAN, f64::MAX),
            Values::Floats(FloatVec::F32(v)) => alternate(v, rows, f32::NAN, f32::MAX),
            Values::Bytes {
                offsets,
                lengths,
                lent,
                ..
            } => {
                lengths[rows.clone()].fill(u32::MAX);
                if *lent {
                    offsets[rows].fill(u32::MAX);
                }
            }
        }
    }

    /// Start the next batch with the rows from `row` on, moved to the front: the rows a column
    /// read past the end of a batch that byte arrays cut short, their values moved to the
    /// front of `strings`, the column's string region. `row` is at most [`Self::rows`]; at it,
    /// the output is emptied.
    pub fn keep_from(&mut self, row: usize, strings: &mut [u8]) {
        let (rows, kept) = (self.rows, self.rows - row);
        // A batch ends short only after a row its cutting column read, at or after the first
        // row every column filled before it read: no column's leading rows passed over reach
        // the rows kept. Rows passed over between runs may: their bits are 0, so none is read.
        debug_assert!(
            self.passed <= row,
            "{} rows passed over, kept from {row}",
            self.passed
        );
        self.passed = 0;
        self.present.copy_within(row..rows, 0);
        match (self.mode, &mut self.values) {
            (Mode::Ids, _) => self.ids.copy_within(row..rows, 0),
            (Mode::Values, Values::Ints(v)) => v.copy_within(row..rows, 0),
            (Mode::Values, Values::Floats(v)) => v.copy_within(row..rows, 0),
            (
                Mode::Values,
                Values::Bytes {
                    offsets,
                    used,
                    lengths,
                    lent,
                },
            ) => {
                if *lent {
                    // Every lent row is on the current page, which stays pinned until the
                    // output is empty: rows past the batch keep their starts in that page.
                    offsets.copy_within(row..rows, 0);
                    lengths.copy_within(row..rows, 0);
                    *lent = kept > 0;
                    *used = 0;
                    if !*lent {
                        // Packed offsets start at 0; a lent start would be read as one.
                        offsets[0] = 0;
                    }
                } else {
                    let base = offsets[row];
                    for offset in &mut offsets[row..=rows] {
                        *offset -= base;
                    }
                    offsets.copy_within(row..=rows, 0);
                    lengths.copy_within(row..rows, 0);
                    strings.copy_within(base as usize..*used, 0);
                    *used -= base as usize;
                }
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
    unread: Unread,
    dictionary: Option<Dictionary>,
    phase: Phase,
}

/// Rows that a column's outputs and its pages have not both reached: one or the other is ahead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unread {
    /// Rows its outputs passed over that its pages have yet to: skipped in the page being read,
    /// and pages wholly within them are never decompressed.
    Skip(u64),
    /// Rows of pages taken unread, every one failing the column's predicates
    /// ([`ChunkReader::fails_every_row`]), that its outputs have yet to reach: they drop them,
    /// as they pass over rows, before reading the next page's.
    Drop(u64),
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
    kernel: PageKernel,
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
            unread: Unread::Skip(0),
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

    /// Rows not yet read into an output, or passed over.
    pub fn rows_left(&self) -> u64 {
        let in_page = match self.phase {
            Phase::Reading(page) => u64::from(page.reader.rows_left()),
            _ => 0,
        };
        let rows = self.rows - self.paged + in_page;
        match self.unread {
            Unread::Skip(n) => rows - n,
            Unread::Drop(n) => rows + n,
        }
    }

    /// Its dictionary's entries, which the ids of an output filled in ids mode index.
    pub fn dictionary<'d>(&self, dictionaries: &'d Dictionaries) -> Option<Entries<'d>> {
        let physical = self.column.physical;
        self.dictionary.map(|d| dictionaries.entries(d, physical))
    }

    /// The column's current decompressed page, if its slot still holds one.
    pub fn page<'a>(&self, arena: &'a crate::arena::Arena) -> Option<&'a [u8]> {
        arena.page(self.slot)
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
                if let (Kind::Dictionary { entries }, 0) = (header.kind, start) {
                    cx.dictionaries.room_for(entries, header.size)?;
                }
                let refused = self.next;
                self.next = start + len as u64;
                // A page refused is not taken, so that a scan given room for it goes on from here.
                self.begin(header, start, cx)
                    .inspect_err(|_| self.next = refused)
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
        let room = match (header.kind, self.unread) {
            (Kind::Dictionary { .. }, _) if start != 0 => return Err(Problem::DictionaryOrder),
            (Kind::Dictionary { .. }, _) => header.size,
            (Kind::Data(data), _) if u64::from(data.rows) > self.rows - self.paged => {
                return Err(Problem::Rows)
            }
            // A page wholly within rows passed over is not decompressed: its bytes are taken
            // unread.
            (Kind::Data(data), Unread::Skip(n)) if u64::from(data.rows) <= n => {
                let left = Unread::Skip(n - u64::from(data.rows));
                return self.take_unread(header, data, left, cx.arena);
            }
            // So is a page whose every row fails: its rows past those passed over are dropped as
            // they are filled.
            (Kind::Data(data), Unread::Skip(n)) if self.fails_every_row(data, cx.plan) => {
                let drop = Unread::Drop(u64::from(data.rows) - n);
                return self.take_unread(header, data, drop, cx.arena);
            }
            (Kind::Data(data), Unread::Drop(n)) if self.fails_every_row(data, cx.plan) => {
                let drop = Unread::Drop(n + u64::from(data.rows));
                return self.take_unread(header, data, drop, cx.arena);
            }
            // A DELTA_BYTE_ARRAY page keeps its previous value beside it.
            (Kind::Data(data), _) => match data.encoding {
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

    /// Whether the column's ids pages are filtered by their dictionary's acceptance, as its
    /// type and predicates decide.
    fn filters_ids(&self, plan: &ColumnPlan) -> bool {
        let kernel = PageKernel::select(self.column.physical, Encoding::Dictionary, plan);
        kernel == PageKernel::DictFilter
    }

    /// Whether every row of a data page of `data` fails the column's predicates `plan`, a NULL
    /// failing too: it holds ids of a dictionary that fails them all ([`Dictionary::fails_ids`]),
    /// or its header bounds its values where one of them passes none
    /// ([`wcol_predicate::IntPred::excludes`]).
    fn fails_every_row(&self, data: page::Data, plan: &ColumnPlan) -> bool {
        let ids =
            data.encoding == Encoding::Dictionary && self.dictionary.is_some_and(|d| d.fails_ids);
        ids || data.bounds.is_some_and(|(min, max)| {
            plan.preds.iter().any(|pred| match pred {
                wcol_predicate::CompiledPredicate::Int {
                    pred,
                    negated: false,
                } => pred.excludes(min, max),
                _ => false,
            })
        })
    }

    /// Take a data page's stored bytes unread, its rows then `unread`. Nothing in them is
    /// checked: damage inside such a page, such as an id past its dictionary or a bad checksum,
    /// goes unreported, as it does in a page wholly within rows passed over.
    fn take_unread(
        &mut self,
        header: page::Header,
        data: page::Data,
        unread: Unread,
        arena: &mut Arena,
    ) -> Result<(), Problem> {
        self.next += header.stored as u64;
        self.paged += u64::from(data.rows);
        self.unread = unread;
        self.end_page(arena)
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
        let started = crate::clock::tick();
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
            if let Some(ns) = cx.source_ns.as_mut() {
                ns.decompress += crate::clock::since(started);
            }
            self.phase = Phase::Body { header, fed };
            return Ok(());
        }
        header.finish(fed, page, cx.decompressor)?;
        if let Some(ns) = cx.source_ns.as_mut() {
            ns.decompress += crate::clock::since(started);
        }
        if let Some(c) = cx.counters.as_mut() {
            c.decompressed_bytes += header.size as u64;
        }
        match header.kind {
            Kind::Dictionary { entries } => {
                let added = cx.dictionaries.add(page, self.column.physical, entries);
                cx.arena.free(self.slot);
                let mut added = added?;
                if !cx.plan.preds.is_empty() {
                    let (physical, preds) = (self.column.physical, &cx.plan.preds);
                    let any = cx.dictionaries.accept_entries(added, physical, preds);
                    added.fails_ids = !any && self.filters_ids(cx.plan);
                }
                self.dictionary = Some(added);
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
                    kernel: PageKernel::select(self.column.physical, data.encoding, cx.plan),
                });
                self.paged += u64::from(data.rows);
            }
        }
        Ok(())
    }

    /// Read rows from the loaded page into `out` until it holds `rows`, or say the page has
    /// run out. Rows the batch's selection has already dropped are passed over, not read: a
    /// column filled after its batch's filters reads only the runs of rows they keep
    /// ([`Selection::run`]), and needs no page for rows past those. Rows of pages taken unread
    /// because every one fails the column's predicates ([`Unread::Drop`]) are dropped from the
    /// selection and passed over as they are reached.
    pub fn fill(
        &mut self,
        rows: usize,
        out: &mut Output,
        cx: &mut Context<'_>,
    ) -> Result<Fill, ColumnError> {
        loop {
            let to = match selected(cx.selection.as_deref(), out.rows, rows) {
                Some(run) if run.start == out.rows => run.end,
                Some(run) => {
                    self.pass(out, run.start - out.rows);
                    continue;
                }
                None if out.rows < rows => {
                    self.pass(out, rows - out.rows);
                    continue;
                }
                None => rows,
            };
            if let Phase::Reading(page) = self.phase {
                if page.reader.rows_left() == 0 {
                    if out.rows > 0 && out.is_lent_bytes() {
                        // Pin the exhausted page until the lent batch is consumed.
                        return Ok(Fill::Reached);
                    }
                    self.end_page(cx.arena)
                        .map_err(|problem| self.error(problem))?;
                }
            }
            if out.rows >= rows {
                return Ok(Fill::Reached);
            }
            match (self.phase, self.unread) {
                (_, Unread::Drop(d)) => {
                    let n = (to - out.rows).min(usize::try_from(d).unwrap_or(usize::MAX));
                    if let Some(selection) = cx.selection.as_deref_mut() {
                        crate::predicate::and_dict_run(selection, out.rows, n as u32, false);
                    }
                    self.pass(out, n);
                }
                (Phase::Reading(page), Unread::Skip(n)) if n > 0 => {
                    let started = crate::clock::tick();
                    let skipped = self.skip_rows(page, n, cx);
                    if let Some(ns) = cx.source_ns.as_mut() {
                        ns.decode += crate::clock::since(started);
                    }
                    skipped.map_err(|problem| self.error(problem))?;
                }
                (Phase::Reading(page), _) => {
                    let started = crate::clock::tick();
                    let read = self.read(page, to - out.rows, out, cx);
                    if let Some(ns) = cx.source_ns.as_mut() {
                        ns.decode += crate::clock::since(started);
                    }
                    match read.map_err(|problem| self.error(problem))? {
                        0 => return Ok(Fill::Reached),
                        read => {
                            out.rows += read;
                            if let Some(c) = cx.counters.as_mut() {
                                c.rows_decoded += read as u64;
                            }
                        }
                    }
                }
                (Phase::Done, _) => return Ok(Fill::Reached),
                (Phase::Between | Phase::Header { .. } | Phase::Body { .. }, _) => {
                    return Ok(Fill::NeedPage)
                }
            }
        }
    }

    /// End the row group: a page read to its end, still pinned for the batch that lent its
    /// rows, ends as `fill` would end it, so a chunk with pages past the row group's rows is an
    /// error. A column that passed over the last rows may hold its page unread; that stays.
    pub fn end_row_group(&mut self, arena: &mut Arena) -> Result<(), ColumnError> {
        match self.phase {
            Phase::Reading(page) if page.reader.rows_left() == 0 => {
                self.end_page(arena).map_err(|problem| self.error(problem))
            }
            _ => Ok(()),
        }
    }

    /// Add `n` rows to `out` unread: first those of pages taken unread, then rows for its pages
    /// to skip.
    fn pass(&mut self, out: &mut Output, n: usize) {
        out.pass(n);
        let n = n as u64;
        self.unread = match self.unread {
            Unread::Drop(d) if d > n => Unread::Drop(d - n),
            Unread::Drop(d) => Unread::Skip(n - d),
            Unread::Skip(s) => Unread::Skip(s + n),
        };
    }

    /// Skip what it can of the `n` rows passed over in the page being read.
    fn skip_rows(&mut self, mut page: Page, n: u64, cx: &mut Context<'_>) -> Result<(), Problem> {
        let room = cx
            .arena
            .page_mut(self.slot)
            .expect("a column's page is in its slot");
        let (bytes, previous) = room.split_at_mut(page.size);
        let rows = usize::try_from(n).unwrap_or(usize::MAX);
        let skipped = page.reader.skip(bytes, rows, previous)?;
        self.unread = Unread::Skip(n - skipped as u64);
        self.phase = Phase::Reading(page);
        Ok(())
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
        if page.mode == Mode::Ids && out.ids.is_empty() {
            return Err(Problem::UndeclaredIds);
        }
        if !self.join(page.mode, out, cx) {
            return Ok(0);
        }
        if page.kernel != PageKernel::Materialize {
            let read = self.filter(&mut page, rows, out, cx)?;
            self.phase = Phase::Reading(page);
            return match read {
                0 if out.rows == 0 => Err(Problem::ValueTooLong),
                read => Ok(read),
            };
        }
        // The materializing read stays here, not in a method beside `filter`: as one, it was
        // inlined into `fill` whole, and the fused kernels' loops there lost registers to it
        // (3 instructions a row of a PLAIN byte-array filter).
        let fresh = out.unread();
        let Output {
            present,
            mode,
            values,
            ids,
            rows: filled,
            ..
        } = out;
        let (filled, mode) = (*filled, *mode);
        let room = cx
            .arena
            .page_mut(self.slot)
            .expect("a column's page is in its slot");
        let (bytes, previous) = room.split_at_mut(page.size);
        let present = &mut present[filled..filled + rows];
        let read = match (mode, &mut *values) {
            (Mode::Ids, _) => page
                .reader
                .read(bytes, present, Out::Ids(&mut ids[filled..])),
            (Mode::Values, values) if page.mode == Mode::Ids => {
                let ids = &mut ids[filled..filled + rows];
                page.reader
                    .read(bytes, present, Out::Ids(ids))
                    .inspect(|&read| {
                        let read = (&ids[..read], &present[..read]);
                        resolve(read, self.entries(cx.dictionaries), values, filled);
                    })
            }
            // Ends are written from `offsets[1]`, after the leading 0. PLAIN pages lend
            // slices of the pinned page instead of packing a string buffer.
            (
                Mode::Values,
                Values::Bytes {
                    offsets,
                    used,
                    lengths,
                    lent,
                },
            ) => {
                if page.reader.lends_bytes() && (*lent || fresh) {
                    *lent = true;
                    let page_ptr = bytes.as_ptr() as usize;
                    page.reader
                        .consume_plain_bytes(bytes, present, |row, slice| match slice {
                            Some(value) => {
                                offsets[filled + row] = (value.as_ptr() as usize - page_ptr) as u32;
                                lengths[filled + row] = value.len() as u32;
                            }
                            None => {
                                offsets[filled + row] = 0;
                                lengths[filled + row] = 0;
                            }
                        })
                } else {
                    *lent = false;
                    let before = *used;
                    let read = page.reader.read(
                        bytes,
                        present,
                        Out::Bytes {
                            ends: &mut offsets[filled + 1..],
                            data: &mut *cx.strings,
                            used,
                            previous,
                        },
                    );
                    if read.is_ok() {
                        if let Some(c) = cx.counters.as_mut() {
                            c.materialized_bytes += (*used - before) as u64;
                        }
                    }
                    read
                }
            }
            (Mode::Values, Values::Ints(v)) => {
                let out = match v {
                    IntVec::I64(v) => Out::Int64(&mut v[filled..]),
                    IntVec::I32(v) => Out::Int32(&mut v[filled..]),
                    IntVec::Bools(v) => Out::Bools(&mut v[filled..]),
                };
                page.reader.read(bytes, present, out)
            }
            (Mode::Values, Values::Floats(v)) => {
                let out = match v {
                    FloatVec::F64(v) => Out::Double(&mut v[filled..]),
                    FloatVec::F32(v) => Out::Float(&mut v[filled..]),
                };
                page.reader.read(bytes, present, out)
            }
        };
        self.phase = Phase::Reading(page);
        let read = match read? {
            // Only byte arrays stop before a row: one that does not fit an empty region never
            // will.
            0 if filled == 0 => return Err(Problem::ValueTooLong),
            read => read,
        };
        if let Some(c) = cx.counters.as_mut().filter(|_| mode == Mode::Values) {
            c.value_bytes += number_bytes(values, read);
        }
        if !cx.plan.preds.is_empty() {
            self.test_values(read, out, cx);
        }
        Ok(read)
    }

    /// Its dictionary's entries, for a page of ids.
    fn entries<'d>(&self, dictionaries: &'d Dictionaries) -> Entries<'d> {
        self.dictionary(dictionaries)
            .expect("`DataPage::new` refuses a dictionary-encoded page without one")
    }

    /// Settle the mode `out`'s batch goes on in, on reaching a page of `page`'s, and say whether
    /// the batch can take the page's rows.
    fn join(&self, page: Mode, out: &mut Output, cx: &mut Context<'_>) -> bool {
        if out.unread() {
            out.mode = page;
        }
        let Output {
            present,
            mode,
            values,
            ids,
            rows: filled,
            ..
        } = out;
        let filled = *filled;
        match (*mode, page, &mut *values) {
            (now, next, _) if now == next => {}
            // A batch's byte arrays are all ids or all values, as its first page gives.
            (_, _, Values::Bytes { .. }) => return false,
            // Numbers go on in values: the ids read so far become values. A column only
            // filtered keeps none, and its filter kernel writes no ids to resolve.
            (Mode::Ids, _, values) => {
                if cx.plan.materialize {
                    let read = (&ids[..filled], &present[..filled]);
                    resolve(read, self.entries(cx.dictionaries), values, 0);
                    if let Some(c) = cx.counters.as_mut() {
                        c.value_bytes += number_bytes(values, filled);
                    }
                }
                *mode = Mode::Values;
            }
            // A page of ids in a batch of values is resolved as it is read.
            (Mode::Values, ..) => {}
        }
        true
    }

    /// Read up to `rows` rows through the page's fused kernel, which marks the selection as it
    /// reads and keeps no value but a dictionary id.
    fn filter(
        &self,
        page: &mut Page,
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
            ..
        } = out;
        let filled = *filled;
        let room = cx
            .arena
            .page_mut(self.slot)
            .expect("a column's page is in its slot");
        let (bytes, _) = room.split_at_mut(page.size);
        let present = &mut present[filled..filled + rows];
        let (reader, selection) = (&mut page.reader, cx.selection.as_deref_mut());
        let counters = cx.counters.as_deref_mut();
        let read = match page.kernel {
            PageKernel::PlainInt32 { lo, hi } => {
                let pass = |v| in_range(lo, hi, i32::from_le_bytes(v));
                consume_plain_ints(reader, bytes, present, filled, selection, pass, counters)?
            }
            PageKernel::PlainInt64 { lo, hi } => {
                let pass = |v| in_range(lo, hi, i64::from_le_bytes(v));
                consume_plain_ints(reader, bytes, present, filled, selection, pass, counters)?
            }
            PageKernel::DictFilter => consume_dict(
                reader,
                bytes,
                present,
                filled,
                selection,
                // Only a page of ids has room for them: `UndeclaredIds`, before any read.
                cx.plan.materialize.then(|| &mut ids[filled..]),
                self.dictionary
                    .map(|d| cx.dictionaries.accept(d))
                    .expect("dictionary kernel without a dictionary"),
                counters,
            )?,
            PageKernel::PlainBytes => {
                let preds = &cx.plan.preds;
                let read = consume_plain_bytes(
                    reader, bytes, present, filled, selection, preds, counters,
                )?;
                // The rows' values are not kept, but they are rows of a packed output: they
                // get empty values, so that every row has its offsets for packing, filtering
                // and keeping to go on from.
                if let Values::Bytes {
                    offsets,
                    used,
                    lent,
                    ..
                } = values
                {
                    debug_assert!(!*lent, "a column only filtered is never lent");
                    offsets[filled + 1..=filled + read].fill(*used as u32);
                }
                read
            }
            PageKernel::Materialize => unreachable!("not a fused kernel"),
        };
        // A page of ids in a batch of numbers' values: the ids kept become values, as the
        // read path resolves them.
        if page.kernel == PageKernel::DictFilter && cx.plan.materialize && *mode == Mode::Values {
            let read_ids = (&ids[filled..filled + read], &present[..read]);
            resolve(read_ids, self.entries(cx.dictionaries), values, filled);
            if let Some(c) = cx.counters.as_mut() {
                c.value_bytes += number_bytes(values, read);
            }
        }
        Ok(read)
    }

    /// Drop from the selection the rows whose values fail the column's predicates, of the
    /// `read` rows just read to the end of `out`: a page that no fused kernel filters is tested
    /// in the values read from it.
    fn test_values(&self, read: usize, out: &Output, cx: &mut Context<'_>) {
        let (filled, preds) = (out.rows, cx.plan.preds.as_slice());
        if let Some(mask) = cx.selection.as_mut() {
            let present = &out.present[filled..filled + read];
            match &out.values {
                Values::Ints(v) => {
                    let values = v.view().slice(filled..filled + read);
                    and_preds_ints(mask, filled, values, present, preds)
                }
                Values::Floats(v) => {
                    let values = v.view().slice(filled..filled + read);
                    and_preds_floats(mask, filled, values, present, preds)
                }
                Values::Bytes {
                    offsets,
                    lengths,
                    lent,
                    ..
                } => {
                    // Lent values are where the page holds them; packed ones in the column's
                    // string region.
                    let values = match *lent {
                        true => ByteValues {
                            offsets,
                            lengths: Some(lengths),
                            bytes: self.page(cx.arena).expect("a column's page is in its slot"),
                        },
                        false => ByteValues {
                            offsets,
                            lengths: None,
                            bytes: cx.strings,
                        },
                    };
                    and_preds_bytes(mask, filled, values, present, preds)
                }
            }
        }
        if !cx.plan.materialize {
            if let Some(c) = cx.counters.as_mut() {
                c.filter_only_materialized_bytes += value_bytes(&out.values, filled, read);
            }
        }
    }
}

/// The run of rows of `from..to` to read next ([`Selection::run`]); all of them without a
/// selection.
fn selected(selection: Option<&Selection>, from: usize, to: usize) -> Option<Range<usize>> {
    match selection {
        Some(selection) => selection.run(from, to),
        None => (from < to).then_some(from..to),
    }
}

/// Bytes `rows` rows of `values` take if they are numbers, at their width; none for byte arrays.
fn number_bytes(values: &Values, rows: usize) -> u64 {
    let width = match values {
        Values::Ints(IntVec::I64(_)) | Values::Floats(FloatVec::F64(_)) => 8,
        Values::Ints(IntVec::I32(_)) | Values::Floats(FloatVec::F32(_)) => 4,
        Values::Ints(IntVec::Bools(_)) => 1,
        Values::Bytes { .. } => 0,
    };
    width * rows as u64
}

fn value_bytes(values: &Values, filled: usize, read: usize) -> u64 {
    match values {
        Values::Ints(_) | Values::Floats(_) => number_bytes(values, read),
        Values::Bytes {
            offsets,
            lengths,
            lent,
            ..
        } => {
            if *lent {
                lengths
                    .get(filled..filled + read)
                    .map(|w| w.iter().map(|&n| u64::from(n)).sum())
                    .unwrap_or(0)
            } else {
                let start = u64::from(offsets.get(filled).copied().unwrap_or(0));
                let end = u64::from(offsets.get(filled + read).copied().unwrap_or(0)).max(start);
                end - start
            }
        }
    }
}

/// Each entry's acceptance, 1 when it passes every one of `preds`: one typed pass over the
/// entries per predicate. A predicate of another type than the entries rejects them all.
fn fill_acceptance(
    accept: &mut [u8],
    entries: Entries<'_>,
    preds: &[wcol_predicate::CompiledPredicate],
) {
    use wcol_predicate::CompiledPredicate::{Float, Int, Text};
    accept.fill(1);
    for pred in preds {
        match (pred, entries) {
            (Int { pred, negated }, Entries::Bools(e)) => {
                and_ints(accept, e.iter().map(|&b| i64::from(b)), pred, *negated)
            }
            (Int { pred, negated }, Entries::Int32(e)) => {
                let values = e.as_chunks::<4>().0.iter();
                let values = values.map(|&b| i64::from(i32::from_le_bytes(b)));
                and_ints(accept, values, pred, *negated)
            }
            (Int { pred, negated }, Entries::Int64(e)) => {
                let values = e.as_chunks::<8>().0.iter().map(|&b| i64::from_le_bytes(b));
                and_ints(accept, values, pred, *negated)
            }
            (Float { pred, negated }, Entries::Float(e)) => {
                let values = e.as_chunks::<4>().0.iter();
                let values = values.map(|&b| f64::from(f32::from_le_bytes(b)));
                and_each(accept, values, |v| pred.test(v) != *negated)
            }
            (Float { pred, negated }, Entries::Double(e)) => {
                let values = e.as_chunks::<8>().0.iter().map(|&b| f64::from_le_bytes(b));
                and_each(accept, values, |v| pred.test(v) != *negated)
            }
            (Text(pred), Entries::Bytes(ends, data)) => {
                let starts = std::iter::once(0).chain(ends.iter().copied());
                let values = starts
                    .zip(ends)
                    .map(|(start, &end)| &data[start as usize..end as usize]);
                and_each(accept, values, |v| {
                    wcol_predicate::text::test_bytes(pred, v)
                })
            }
            _ => accept.fill(0),
        }
    }
}

/// AND each entry's acceptance with whether its integer value passes `pred`, `negated`
/// inverting it. A range, as `=`, `<` and BETWEEN compile to, is matched once for all the
/// entries, so its test has no branch and they are tested in vector lanes: a dictionary of
/// millions, a filter's on an id, costs a few instructions an entry, not a call each.
fn and_ints(
    accept: &mut [u8],
    values: impl Iterator<Item = i64>,
    pred: &wcol_predicate::IntPred,
    negated: bool,
) {
    match *pred {
        wcol_predicate::IntPred::Range { lo, hi } => {
            and_each(accept, values, |v| in_range(lo, hi, v) != negated)
        }
        _ => and_each(accept, values, |v| pred.test(v) != negated),
    }
}

/// AND each entry's acceptance with whether its value passes.
fn and_each<T>(accept: &mut [u8], values: impl Iterator<Item = T>, pass: impl Fn(T) -> bool) {
    for (slot, value) in accept.iter_mut().zip(values) {
        *slot &= u8::from(pass(value));
    }
}

/// Write the values of the rows' dictionary ids, given whether each is present, to `values`
/// from row `at`, at their width. A NULL row gets zero, as when values are read.
fn resolve((ids, present): (&[u32], &[u8]), entries: Entries<'_>, values: &mut Values, at: usize) {
    match (entries, values) {
        (Entries::Bools(e), Values::Ints(IntVec::Bools(v))) => {
            gather(ids, present, e, &mut v[at..], |[b]| b)
        }
        (Entries::Int32(e), Values::Ints(IntVec::I32(v))) => {
            gather(ids, present, e, &mut v[at..], i32::from_le_bytes)
        }
        (Entries::Int64(e), Values::Ints(IntVec::I64(v))) => {
            gather(ids, present, e, &mut v[at..], i64::from_le_bytes)
        }
        (Entries::Float(e), Values::Floats(FloatVec::F32(v))) => {
            gather(ids, present, e, &mut v[at..], f32::from_le_bytes)
        }
        (Entries::Double(e), Values::Floats(FloatVec::F64(v))) => {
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
    use wcol_data::{FloatValues, IntValues};

    /// An output holding `present` rows, as a batch cut short leaves it.
    fn holding(physical: Physical, ids: IdRoom, present: &[u8]) -> Output {
        let mut out = Output::new(physical, 8, ids).unwrap();
        out.present[..present.len()].copy_from_slice(present);
        out.rows = present.len();
        out
    }

    /// Numbers are held at their physical width, a boolean a byte, and their room is what
    /// that width takes: nothing is widened before the rows leave the scan.
    #[test]
    fn numbers_are_held_at_their_physical_width() {
        let width = |view: &WcolColumn<'_>| match *view {
            WcolColumn::I64 {
                values: IntValues::Bools(_),
                ..
            } => 1,
            WcolColumn::I64 {
                values: IntValues::I32(_),
                ..
            }
            | WcolColumn::F64 {
                values: FloatValues::F32(_),
                ..
            } => 4,
            WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => 8,
            other => panic!("{other:?}"),
        };
        for physical in [
            Physical::Boolean,
            Physical::Int32,
            Physical::Int64,
            Physical::Float,
            Physical::Double,
        ] {
            let out = holding(physical, IdRoom::None, &[1, 0, 1]);
            let held = width(&out.view(0, out.rows(), &[], None, None));
            let room = Output::bytes_for(physical, 8, IdRoom::None);
            assert_eq!(room, 8 + 8 * held, "{physical:?}");
        }
    }

    #[test]
    fn keep_from_moves_numbers_from_a_middle_row() {
        let mut out = holding(Physical::Int64, IdRoom::None, &[1, 0, 1, 1, 0]);
        let Values::Ints(IntVec::I64(v)) = &mut out.values else {
            unreachable!()
        };
        v[..5].copy_from_slice(&[10, 0, 30, 40, 0]);
        out.keep_from(2, &mut []);
        assert_eq!(
            out.view(0, out.rows(), &[], None, None),
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&[30, 40, 0]),
                nulls: &[1, 1, 0]
            }
        );

        let mut out = holding(Physical::Double, IdRoom::None, &[1, 1, 0]);
        let Values::Floats(FloatVec::F64(v)) = &mut out.values else {
            unreachable!()
        };
        v[..3].copy_from_slice(&[1.5, 2.5, 0.0]);
        out.keep_from(1, &mut []);
        assert_eq!(
            out.view(0, out.rows(), &[], None, None),
            WcolColumn::F64 {
                column: 0,
                values: FloatValues::F64(&[2.5, 0.0]),
                nulls: &[1, 0]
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
            out.view(
                0,
                out.rows(),
                &[],
                None,
                Some(DictRef::Lent {
                    scope: 0,
                    column: 0,
                    entries: dictionary,
                })
            ),
            WcolColumn::DictId {
                column: 0,
                ids: &[2, 0, 3],
                nulls: &[1, 0, 1],
                dictionary: DictRef::Lent {
                    scope: 0,
                    column: 0,
                    entries: dictionary,
                },
            }
        );
    }

    #[test]
    fn keep_from_moves_byte_arrays_and_rebases_their_offsets() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1, 1]);
        let mut strings = *b"abcdefghij";
        let Values::Bytes { offsets, used, .. } = &mut out.values else {
            unreachable!()
        };
        // "ab", NULL, "cdef", "ghi"; the last byte is not the column's.
        offsets[..5].copy_from_slice(&[0, 2, 2, 6, 9]);
        *used = 9;
        out.keep_from(1, &mut strings);
        assert_eq!(
            out.view(0, out.rows(), &strings, None, None),
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[0, 0, 4, 7],
                lengths: None,
                bytes: b"cdefghi",
                nulls: &[0, 1, 1]
            }
        );
        let Values::Bytes { used, .. } = out.values else {
            unreachable!()
        };
        assert_eq!(used, 7);
    }

    #[test]
    fn a_lent_view_is_starts_and_lengths_into_the_page() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1]);
        let Values::Bytes {
            offsets,
            lengths,
            lent,
            ..
        } = &mut out.values
        else {
            unreachable!()
        };
        *lent = true;
        offsets[..3].copy_from_slice(&[4, 0, 7]);
        lengths[..3].copy_from_slice(&[2, 0, 3]);
        let page = b"xxxxabxxxdef";
        assert_eq!(
            out.view(0, out.rows(), &[], Some(page), None),
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[4, 0, 7],
                lengths: Some(&[2, 0, 3]),
                bytes: page,
                nulls: &[1, 0, 1]
            }
        );
    }

    #[test]
    fn keep_from_keeps_leftover_lent_rows_in_their_page() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 0, 1]);
        let Values::Bytes {
            offsets,
            lengths,
            lent,
            ..
        } = &mut out.values
        else {
            unreachable!()
        };
        *lent = true;
        offsets[..3].copy_from_slice(&[4, 0, 7]);
        lengths[..3].copy_from_slice(&[2, 0, 3]);
        out.keep_from(1, &mut []);
        let page = b"xxxxabxxxdef";
        assert_eq!(
            out.view(0, out.rows(), &[], Some(page), None),
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[0, 7],
                lengths: Some(&[0, 3]),
                bytes: page,
                nulls: &[0, 1]
            }
        );
        // Taking the rest gives the page back to packing, from offset 0.
        out.keep_from(2, &mut []);
        assert!(!out.is_lent_bytes());
        assert_eq!(
            out.view(0, 0, &[], None, None),
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[0],
                lengths: None,
                bytes: b"",
                nulls: &[]
            }
        );
    }

    #[test]
    fn keep_from_the_last_row_empties_the_output() {
        let mut out = holding(Physical::ByteArray, IdRoom::None, &[1, 1]);
        let mut strings = *b"abc";
        let Values::Bytes { offsets, used, .. } = &mut out.values else {
            unreachable!()
        };
        offsets[..3].copy_from_slice(&[0, 1, 3]);
        *used = 3;
        out.keep_from(2, &mut strings);
        assert_eq!(out.rows(), 0);
        assert_eq!(
            out.view(0, 0, &strings, None, None),
            WcolColumn::Utf8 {
                column: 0,
                offsets: &[0],
                lengths: None,
                bytes: b"",
                nulls: &[]
            }
        );
    }

    #[test]
    #[should_panic(expected = "3 rows of 2")]
    fn view_refuses_rows_past_the_output() {
        let out = holding(Physical::Int64, IdRoom::None, &[1, 1]);
        let _ = out.view(0, 3, &[], None, None);
    }

    /// Narrow entries (a byte, a bit, nothing) are still charged 4 bytes each, so dictionaries
    /// that fill the room exactly also fill the acceptance quarter exactly, and no further.
    #[test]
    fn narrow_and_empty_entries_fill_the_room_and_its_acceptance_quarter_together() {
        let n = 16;
        let bools = [0b1010_1010u8, 0xff];
        let empty = [0u8; 64]; // 16 zero lengths
        let one_byte: Vec<u8> = (0..16).collect();
        let cases = [
            (&bools[..], Physical::Boolean),
            (&empty[..], Physical::ByteArray),
            (&one_byte[..], Physical::FixedLenByteArray(1)),
        ];
        let mut dictionaries = Dictionaries::new(cases.len() * 4 * n).unwrap();
        let added: Vec<Dictionary> = cases
            .iter()
            .map(|&(page, physical)| dictionaries.add(page, physical, n as u32).unwrap())
            .collect();
        assert_eq!(dictionaries.used, dictionaries.bytes.len());
        assert_eq!(dictionaries.accept_used, dictionaries.accept.len());
        assert!(added.iter().all(|&d| dictionaries.accept(d).len() == n));
        let bits: Vec<u8> = (0..n as u8)
            .map(|i| u8::from(i % 2 == 1 || i >= 8))
            .collect();
        assert_eq!(
            dictionaries.entries(added[0], Physical::Boolean),
            Entries::Bools(&bits)
        );
        assert_eq!(
            dictionaries.entries(added[1], Physical::ByteArray),
            Entries::Bytes(&[0; 16], &[])
        );
        let ends: Vec<u32> = (1..=16).collect();
        assert_eq!(
            dictionaries.entries(added[2], Physical::FixedLenByteArray(1)),
            Entries::Bytes(&ends, &one_byte)
        );
        assert!(matches!(
            dictionaries.add(&[1], Physical::Boolean, 1),
            Err(Problem::DictionaryTooLarge { needs: 4, free: 0 })
        ));
    }
}
