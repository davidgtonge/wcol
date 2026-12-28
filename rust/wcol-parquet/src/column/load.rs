//! Loading a column's next page: its header, its dictionary, and its body as reads bring it.

use super::output::Mode;
use super::{
    ChunkReader, ColumnError, Dictionaries, Load, Output, Page, Phase, Problem, Shortage, Unread,
};
use crate::arena::Arena;
use crate::codec::Decompressor;
use crate::encoding::Encoding;
use crate::footer::PageRanges;
use crate::fusion::{ColumnPlan, ColumnPreds, PageKernel};
use crate::page::{self, DataPage, Kind};
use crate::Malformed;

/// What a column's pages are loaded with. One page loads at a time: a column that has begun
/// loading a page holds the decompressor and the header buffer until [`ChunkReader::load`] says
/// it is [`Load::Ready`].
pub struct Loading<'a> {
    pub arena: &'a mut Arena,
    pub dictionaries: &'a mut Dictionaries,
    pub decompressor: &'a mut Decompressor,
    /// Where a page header cut between reads is gathered. A header longer than this is an
    /// error even when it arrives whole, so errors do not depend on where reads are cut.
    pub header: &'a mut [u8],
    /// The predicates its pages and its dictionary are tested by, as the scan plans the column.
    pub plan: &'a ColumnPlan,
    /// What its pages are read into, which has room for a dictionary's ids or not.
    pub output: &'a Output,
    /// Kernel coverage.
    pub counters: &'a mut crate::Counters,
    /// Page load versus value decode.
    pub source_ns: &'a mut crate::SourceNs,
}

impl ChunkReader {
    /// Load the column's next page, taking what of it `input`, the file's bytes from offset
    /// `input_at`, holds. Any bytes may be given at any time, the same bytes again or none;
    /// each of the chunk's bytes is taken once, in order, and [`Load::Need`] asks for the next.
    pub fn load(
        &mut self,
        input: &[u8],
        input_at: u64,
        cx: &mut Loading<'_>,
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
        cx: &mut Loading<'_>,
    ) -> Result<(), Problem> {
        let start = self.next - held as u64;
        self.page = start;
        let room = &mut cx.header[held..];
        let n = bytes.len().min(room.len());
        room[..n].copy_from_slice(&bytes[..n]);
        let gathered = held + n;
        match page::header(&cx.header[..gathered], self.column)? {
            Some((header, len)) => {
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
        cx: &mut Loading<'_>,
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
                Encoding::Dictionary if !cx.output.holds_ids() => {
                    let needs = cx.output.id_bytes();
                    return Err(Problem::Room(Shortage::Ids { needs }));
                }
                _ => header.size,
            },
        };
        cx.arena
            .place(self.slot, room)
            .map_err(|large| Problem::Room(Shortage::Page(large)))?;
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
    /// ([`wcol_predicate::IntPred::excludes`]), if its chunk's pages are believed of them.
    fn fails_every_row(&self, data: page::Data, plan: &ColumnPlan) -> bool {
        let ids =
            data.encoding == Encoding::Dictionary && self.dictionary.is_some_and(|d| d.fails_ids);
        let excludes = |min, max| match &plan.preds {
            ColumnPreds::Ints(preds) => preds.iter().any(|pred| pred.excludes(min, max)),
            ColumnPreds::None | ColumnPreds::Texts(_) => false,
        };
        let believed = self.chunk.page_ranges == PageRanges::Believed;
        ids || believed && data.bounds.is_some_and(|(min, max)| excludes(min, max))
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
        cx: &mut Loading<'_>,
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
            cx.source_ns.decompress += crate::clock::since(started);
            self.phase = Phase::Body { header, fed };
            return Ok(());
        }
        header.finish(fed, page, cx.decompressor)?;
        cx.source_ns.decompress += crate::clock::since(started);
        cx.counters.decompressed_bytes += header.size as u64;
        match header.kind {
            Kind::Dictionary { entries } => {
                let added = cx.dictionaries.add(page, self.column.physical, entries);
                cx.arena.free(self.slot);
                let mut added = added?;
                if !cx.plan.preds.is_none() {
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
}
