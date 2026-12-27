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

mod dictionaries;
mod load;
mod output;

use std::ops::Range;

pub use self::dictionaries::Dictionaries;
use self::dictionaries::Dictionary;
use self::output::{number_bytes, resolve, value_bytes, Layout, Mode, Values};
pub use self::output::{IdRoom, Output};

use crate::arena::{Arena, TooLarge};
use crate::codec::Decompressor;
use crate::dispatch::{consume_dict, consume_plain_bytes, consume_plain_ints, Mask};
use crate::footer;
use crate::page::{self, ColumnType, DataPage, Out};
use crate::predicate::{and_int_tests, and_text_preds, ByteValues};
use crate::selection::Selection;
use crate::state::{ColumnPlan, ColumnPreds, PageKernel};
use crate::Malformed;
use wcol_data::{Entries, FloatVec, IntVec};
use wcol_predicate::integer::in_range;

/// Why a column chunk cannot be decoded, and where.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnError {
    pub column: usize,
    pub row_group: usize,
    /// Where the page the problem is in starts in the file, or would start past the chunk's last.
    pub page: u64,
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

/// What is wrong with the column at the page, "it", for whoever has the file.
impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Malformed(malformed) => return malformed.fmt(f),
            Self::PageTooLarge(TooLarge { page, held, arena }) => {
                return write!(
                    f,
                    "it needs {page} bytes, and the scan has {arena} for pages, {held} of \
                     them in use"
                )
            }
            Self::DictionaryTooLarge { needs, free } => {
                return write!(
                    f,
                    "the dictionary needs {needs} bytes, and the scan has {free} left for \
                     dictionaries"
                )
            }
            Self::HeaderTooLarge => "its header is longer than the scan has room for",
            Self::ValueTooLong => "a single value is longer than the scan has room for",
            Self::UndeclaredIds => {
                "it uses a dictionary, and the file's footer says that none does"
            }
            Self::Rows => "the column's pages hold more or fewer rows than the row group",
            Self::Bytes => "there is more data after the column's last row",
            Self::DictionaryOrder => "it is a dictionary page after other pages, not the first",
        })
    }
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
    /// Kernel coverage.
    pub counters: &'a mut crate::Counters,
    /// Page load versus value decode.
    pub source_ns: &'a mut crate::SourceNs,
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
    /// Where in the chunk the page being loaded or read starts, for errors.
    page: u64,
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
#[expect(
    clippy::large_enum_variant,
    reason = "a reader is large, but boxing it would allocate per page; a column's phase stays in place"
)]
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

/// Which chunk a [`ChunkReader`] decodes, and where its pages go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    /// The column's index in the file.
    pub index: usize,
    pub row_group: usize,
    /// The column's slot in the page arena.
    pub slot: usize,
}

impl ChunkReader {
    /// Begin decoding `chunk`, of `column` type, at `place`, whose row group has `rows` rows. A
    /// row group of no rows is not read, so its chunk's bytes are never looked at.
    pub fn new(place: Place, column: ColumnType, chunk: footer::Chunk, rows: u64) -> Self {
        let Place {
            index,
            row_group,
            slot,
        } = place;
        Self {
            index,
            row_group,
            slot,
            column,
            chunk,
            next: 0,
            page: 0,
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

    pub(crate) fn error(&self, problem: Problem) -> ColumnError {
        ColumnError {
            column: self.index,
            row_group: self.row_group,
            page: self.chunk.start + self.page,
            problem,
        }
    }

    /// Read rows from the loaded page into `out` until it holds `rows`, or say the page has
    /// run out. Rows the batch's selection has already dropped are passed over, not read: a
    /// column filled after its batch's filters reads only the runs of rows they keep
    /// ([`Selection::run`]), and needs no page for rows past those. Rows of pages taken unread
    /// because every one fails the column's predicates ([`Unread::Drop`]) are dropped from the
    /// selection and passed over as they are reached.
    // Never part of the scanner's step, which calls it once a column and batch: the loops over
    // rows inlined here took more instructions there (Q2, 0.1%).
    #[inline(never)]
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
                    cx.source_ns.decode += crate::clock::since(started);
                    skipped.map_err(|problem| self.error(problem))?;
                }
                (Phase::Reading(page), _) => {
                    let started = crate::clock::tick();
                    let read = self.read(page, to - out.rows, out, cx);
                    cx.source_ns.decode += crate::clock::since(started);
                    match read.map_err(|problem| self.error(problem))? {
                        0 => return Ok(Fill::Reached),
                        read => {
                            out.rows += read;
                            cx.counters.rows_decoded += read as u64;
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
        let read = match page.kernel {
            PageKernel::Materialize => self.materialize(&mut page, rows, out, cx),
            _ => self.filter(&mut page, rows, out, cx),
        };
        self.phase = Phase::Reading(page);
        match read? {
            // Only byte arrays stop before a row: one that does not fit an empty region never
            // will.
            0 if out.rows == 0 => Err(Problem::ValueTooLong),
            read => Ok(read),
        }
    }

    /// Read up to `rows` rows as the batch's mode gives them, ids or values, and test the values
    /// by the column's predicates.
    // Inlined into `fill`, it cost the fused kernels' loops there 3 instructions a row (Q20).
    #[inline(never)]
    fn materialize(
        &self,
        page: &mut Page,
        rows: usize,
        out: &mut Output,
        cx: &mut Context<'_>,
    ) -> Result<usize, Problem> {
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
                    lengths,
                    layout,
                },
            ) => {
                // A page that lends gives a batch its first rows, or more rows lent; any
                // other packs. Lent rows hold none of the string region, so packing after
                // them begins at its start.
                *layout = match *layout {
                    _ if page.reader.lends_bytes() && (*layout == Layout::Lent || fresh) => {
                        Layout::Lent
                    }
                    Layout::Lent => Layout::Packed { used: 0 },
                    packed @ Layout::Packed { .. } => packed,
                };
                match layout {
                    Layout::Lent => {
                        let page_ptr = bytes.as_ptr() as usize;
                        page.reader
                            .consume_plain_bytes(bytes, present, |row, slice| match slice {
                                Some(value) => {
                                    offsets[filled + row] =
                                        (value.as_ptr() as usize - page_ptr) as u32;
                                    lengths[filled + row] = value.len() as u32;
                                }
                                None => {
                                    offsets[filled + row] = 0;
                                    lengths[filled + row] = 0;
                                }
                            })
                    }
                    Layout::Packed { used } => {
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
                            cx.counters.materialized_bytes += (*used - before) as u64;
                        }
                        read
                    }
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
        }?;
        if mode == Mode::Values {
            cx.counters.value_bytes += number_bytes(values, read);
        }
        if !cx.plan.preds.is_none() {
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
                    cx.counters.value_bytes += number_bytes(values, filled);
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
        let room = self.page(cx.arena).expect("a column's page is in its slot");
        let (bytes, present) = (&room[..page.size], &mut present[filled..filled + rows]);
        let reader = &mut page.reader;
        let mask = Mask {
            selection: cx.selection.as_deref_mut(),
            row_base: filled,
        };
        let counters = &mut *cx.counters;
        let read = match page.kernel {
            PageKernel::PlainInt32 { lo, hi } => {
                let pass = |v| in_range(lo, hi, i32::from_le_bytes(v));
                consume_plain_ints(reader, bytes, present, mask, pass, counters)?
            }
            PageKernel::PlainInt64 { lo, hi } => {
                let pass = |v| in_range(lo, hi, i64::from_le_bytes(v));
                consume_plain_ints(reader, bytes, present, mask, pass, counters)?
            }
            PageKernel::DictFilter => consume_dict(
                reader,
                bytes,
                present,
                mask,
                // Only a page of ids has room for them: `UndeclaredIds`, before any read.
                cx.plan.materialize.then(|| &mut ids[filled..]),
                self.dictionary
                    .map(|d| cx.dictionaries.accept(d))
                    .expect("dictionary kernel without a dictionary"),
                counters,
            )?,
            PageKernel::PlainBytes => {
                let ColumnPreds::Texts(preds) = &cx.plan.preds else {
                    unreachable!("a kernel of text predicates without them")
                };
                let read = consume_plain_bytes(reader, bytes, present, mask, preds, counters)?;
                // The rows' values are not kept, but they are rows of a packed output: they
                // get empty values, so that every row has its offsets for packing, filtering
                // and keeping to go on from.
                if let Values::Bytes {
                    offsets, layout, ..
                } = values
                {
                    debug_assert!(
                        *layout != Layout::Lent,
                        "a column only filtered is never lent"
                    );
                    if let Layout::Packed { used } = *layout {
                        offsets[filled + 1..=filled + read].fill(used as u32);
                    }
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
            cx.counters.value_bytes += number_bytes(values, read);
        }
        Ok(read)
    }

    /// Drop from the selection the rows whose values fail the column's predicates, of the
    /// `read` rows just read to the end of `out`: a page that no fused kernel filters is tested
    /// in the values read from it.
    fn test_values(&self, read: usize, out: &Output, cx: &mut Context<'_>) {
        let filled = out.rows;
        if let Some(mask) = cx.selection.as_mut() {
            let present = &out.present[filled..filled + read];
            match (&cx.plan.preds, &out.values) {
                (ColumnPreds::None, _) => {}
                (ColumnPreds::Ints(tests), Values::Ints(v)) => {
                    let values = v.view().slice(filled..filled + read);
                    and_int_tests(mask, filled, values, present, tests)
                }
                (
                    ColumnPreds::Texts(preds),
                    Values::Bytes {
                        offsets,
                        lengths,
                        layout,
                    },
                ) => {
                    // Lent values are where the page holds them; packed ones in the column's
                    // string region.
                    let values = match layout {
                        Layout::Lent => ByteValues {
                            offsets,
                            lengths: Some(lengths),
                            bytes: self.page(cx.arena).expect("a column's page is in its slot"),
                        },
                        Layout::Packed { .. } => ByteValues {
                            offsets,
                            lengths: None,
                            bytes: cx.strings,
                        },
                    };
                    and_text_preds(mask, filled, values, present, preds)
                }
                (ColumnPreds::Ints(_) | ColumnPreds::Texts(_), _) => {
                    unreachable!("a column's predicates are compiled for its type")
                }
            }
        }
        if !cx.plan.materialize {
            cx.counters.filter_only_materialized_bytes += value_bytes(&out.values, filled, read);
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
