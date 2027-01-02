//! A task's output stage (`ScanOutput`): what it makes of the rows it keeps, batch by batch,
//! with their selection words. A combine of partial aggregates partitioned over its ports, or
//! the program's columns of the rows, or a top-k of them, sent through a [`RowSink`]. The scan
//! task and the join task both end in it: each lends it a batch, which it may stop in, for room
//! or a full port, and go on in when lent the same batch again.

use std::mem;

use crate::kernels::compute::Computing;
use crate::kernels::filter::{mark_selected, mask_bytes, mask_room, BatchFilter};
use crate::kernels::project::ProjectOp;
use crate::kernels::sort::RowSortKey;
use crate::kernels::window::first_rows;
use crate::program::types::Window;
use crate::tasks::reduce::Unsupported;
use crate::tasks::row_sink::RowSink;
use crate::tasks::scan::program::{Combine, Keep, Rows, ScanOutput};
use crate::tasks::scan::timings::Timings;
use crate::transport::spill::{Grant, GrowPlan, Room};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{emptied_views, mask, SelectionMask, WcolBatch, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};

use combine::CombineOutput;
pub(crate) use memory::{output_bytes, rows_bytes, views_bytes};
use seen::Seen;
use topk::{Offered, TopKOp};

pub(crate) mod combine;
mod memory;
mod seen;
mod topk;

/// What a task's write put in a port's slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Written {
    /// Bytes that go with the slot: none when what waits for the port might not fit what is
    /// left of it, which then goes as it is.
    Bytes(usize),
    /// Rows joined a frame left open in the slot: the slot goes nowhere, and is lent to the
    /// port again, until the frame closes ([`wcol_aggregate::combine::Wrote::Held`]).
    Held,
}

/// Each output is boxed: they differ in size by more than clippy's `large_enum_variant` allows,
/// whichever is larger.
pub(crate) enum Output {
    Rows(Box<RowOutput>),
    Combine(Box<Combines>),
}

/// Sequential computations on one lent batch. Decode and filter run once; each computation
/// consumes the same columns and selection. Backpressure keeps the batch and resumes the
/// active computation without repeating work the others have already done.
pub(crate) struct Combines {
    items: Vec<CombineOutput>,
    /// Computation currently consuming the lent batch.
    active: usize,
    /// The planned column the smallest groups' bound filters in the scanner: their first key
    /// part's, when one computation wants only its smallest groups.
    bounded: Option<u32>,
}

/// Which rows a rows output keeps, and how far it is with them ([`Keep`]).
pub(crate) enum Kept {
    All,
    /// It still takes this many.
    Any(u64),
    Top(TopKOp),
    /// Those of each batch within this rank's limit, until a batch has few past it.
    First(Window),
    /// None: the integers they hold, until its end.
    Bits(Seen),
}

/// A batch pays for ranking the next where its rank's limit drops at least one row in this many.
const RANKED_PER_DROPPED: u64 = 4;

impl Kept {
    /// Those a rank's limit keeps of the rows `selected` selects of `view`, if it has one. Where
    /// it drops few of them, the batches after go on whole.
    fn first_rows(
        &mut self,
        view: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<Option<SelectionMask>> {
        let Kept::First(window) = self else {
            return Ok(None);
        };
        let kept = first_rows(view, selected, window)?;
        let ranked = selected.map_or(view.row_count as u64, mask::count);
        if ranked - kept.selected_count() < ranked / RANKED_PER_DROPPED {
            *self = Kept::All;
        }
        Ok(Some(kept))
    }
}

/// `Rows`: the program's columns of each batch's selected rows, or of those it keeps, sent
/// where the program says.
pub(crate) struct RowOutput {
    columns: ProjectOp,
    pub(crate) kept: Kept,
    /// What the rows it holds may take past their floor, which grows as its host grants it: a
    /// top-k's kept rows, or else the text of the batch it copies.
    pub(crate) room: Room,
    /// The row of the lent batch it stopped at for room, which it goes on from there: a top-k
    /// offers it next, and a copy, which takes the batch whole, starts it again.
    stopped: Option<usize>,
    /// The planned column the top-k's bound filters in the scanner.
    bounded: Option<u32>,
    pub(crate) sink: RowSink,
    /// Room for the program's columns of each batch, as its task's for the batch's.
    pub(crate) views: Vec<WcolColumn<'static>>,
}

/// The room a top-k of `n` rows of `columns` columns starts with, in its task's floor: the
/// rows with no strings, each a batch of its own, kept and copied once at the end. A top-k
/// whose rows need more asks its host as it keeps them ([`Offered::Needs`]).
pub(crate) fn top_k_room(n: usize, columns: usize) -> Option<usize> {
    rows_bytes(n, n, columns)?.checked_mul(2)
}

/// A filter a task runs on its batches, and the rows of the last one it kept (mask words): an
/// output that stopped in the batch goes on in it by them, and the filter does not run again.
pub(crate) struct TaskFilter {
    filter: BatchFilter,
    kept: Vec<u32>,
}

impl TaskFilter {
    pub(crate) fn new(filter: BatchFilter, batch_rows: usize) -> Self {
        let kept = mask_room(batch_rows);
        Self { filter, kept }
    }

    /// What one of `predicates` holds ([`BatchFilter::bytes_for`]), with its mask.
    pub(crate) fn bytes_for(predicates: &[Predicate], batch_rows: usize, entries: usize) -> usize {
        let own = size_of::<Self>() - size_of::<BatchFilter>() + mask_bytes(batch_rows);
        BatchFilter::bytes_for(predicates, batch_rows, entries).saturating_add(own)
    }

    /// The rows of `batch` that `selected` keeps (mask words; all without) and the filter does.
    pub(crate) fn select(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<&[u32]> {
        mark_selected(&mut self.kept, selected, batch.row_count);
        self.filter.retain(batch, &mut self.kept)?;
        Ok(&self.kept)
    }

    /// The rows of the last batch it kept.
    pub(crate) fn kept(&self) -> &[u32] {
        &self.kept
    }
}

/// Fill `stage` of `computing` for the rows of `batch` that `selected` keeps (mask words; all
/// without), and give those of them that `filter`, which that stage is for, keeps.
pub(crate) fn compute_and_filter<'s>(
    batch: &WcolBatch<'_>,
    computing: &mut Option<Box<Computing>>,
    stage: usize,
    filter: Option<&'s mut TaskFilter>,
    selected: Option<&'s [u32]>,
) -> WcolResult<Option<&'s [u32]>> {
    let filled = match computing {
        Some(computing) => Some(computing.fill_stage(stage, batch, selected)?),
        None => None,
    };
    match (filter, filled) {
        (None, _) => Ok(selected),
        (Some(filter), None) => filter.select(batch, selected).map(Some),
        (Some(filter), Some(filled)) => {
            filled.with(|batch| filter.select(batch, selected).map(Some))
        }
    }
}

/// `f` of `batch` with every column `computing` computes, the last stage's filled now for the
/// rows `selected` keeps: of `batch` itself when the task computes none, so it pays one check a
/// batch.
pub(crate) fn with_computed<T>(
    batch: &WcolBatch<'_>,
    computing: &mut Option<Box<Computing>>,
    selected: Option<&[u32]>,
    f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
) -> WcolResult<T> {
    match computing {
        None => f(batch),
        Some(computing) => computing.fill_last(batch, selected)?.with(f),
    }
}

/// [`with_computed`] of a batch an output still holds, whose columns are filled.
pub(crate) fn with_computed_again<T>(
    batch: &WcolBatch<'_>,
    computing: &mut Option<Box<Computing>>,
    f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
) -> WcolResult<T> {
    match computing {
        None => f(batch),
        Some(computing) => computing.again(batch)?.with(f),
    }
}

/// The sizes an [`Output`] opens with.
#[derive(Clone, Copy)]
pub(crate) struct Sizes {
    /// The most a frame of its holds.
    pub slot_bytes: usize,
    /// The most rows a batch of its has.
    pub batch_rows: usize,
    /// The room a rows output's text has before it asks for more.
    pub string_bytes: usize,
}

impl Output {
    /// Open `output` over `catalog`'s columns, of `sizes`. `bounded`: the planned column a
    /// bound on its first key filters in a scanner.
    pub(crate) fn open(
        output: &ScanOutput,
        catalog: &[CatalogColumn],
        sizes: Sizes,
        bounded: Option<u32>,
    ) -> Result<Self, OpenError> {
        let Sizes {
            slot_bytes,
            batch_rows,
            string_bytes,
        } = sizes;
        Ok(match output {
            ScanOutput::Rows(rows) => Self::Rows(Box::new(
                RowOutput::open(rows, catalog, slot_bytes, string_bytes, bounded)
                    .map_err(OpenError::Rows)?,
            )),
            ScanOutput::Combine(combines) => {
                let mut open = Combines::open(combines, catalog, slot_bytes, batch_rows)
                    .map_err(OpenError::Combine)?;
                open.bounded = bounded;
                Self::Combine(Box::new(open))
            }
        })
    }

    pub(crate) fn pending_port(&self) -> Option<u32> {
        match self {
            Output::Rows(rows) => rows.sink.pending_port(),
            Output::Combine(combines) => combines.pending_port(),
        }
    }

    /// The growth it waits on its host for: room for the rows a rows output holds.
    pub(crate) fn growing(&self) -> Option<GrowPlan> {
        match self {
            Output::Rows(rows) => rows.growing(),
            Output::Combine(_) => None,
        }
    }

    /// The host granted the growth it asked for, or refused it, which fails its task.
    pub(crate) fn grown(&mut self, grant: Grant) -> WcolResult<()> {
        match self {
            Output::Rows(rows) => rows.room.answer(grant),
            Output::Combine(_) => Err("a growth answered with none asked for".into()),
        }
    }

    /// Whether it stopped in the lent batch, and goes on in it ([`Self::resume`]).
    pub(crate) fn holding(&self) -> bool {
        match self {
            Output::Rows(rows) => rows.holding(),
            Output::Combine(combines) => combines.holding(),
        }
    }

    /// Take `batch`'s rows that `selected` keeps (mask words; all without).
    pub(crate) fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        match self {
            Output::Rows(rows) => rows.take(batch, selected),
            Output::Combine(combines) => combines.begin(batch, selected),
        }
    }

    /// Go on in `batch`, the one it stopped in, by the same `selected` as it took it.
    pub(crate) fn resume(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        match self {
            Output::Rows(rows) => rows.offer(batch, selected),
            Output::Combine(combines) => combines.feed(batch, selected),
        }
    }

    /// Whether it wants no more rows, whatever its input still holds.
    pub(crate) fn full(&self) -> bool {
        match self {
            Output::Rows(rows) => match &rows.kept {
                Kept::Any(left) => *left == 0,
                Kept::Bits(seen) => seen.is_past_use(),
                Kept::All | Kept::Top(_) | Kept::First(_) => false,
            },
            Output::Combine(_) => false,
        }
    }

    /// Whether writing `port` reads the lent batch's rows where they lie: a combine's
    /// forwarded rows.
    pub(crate) fn needs_rows(&mut self, port: u32) -> bool {
        match self {
            Output::Rows(_) => false,
            Output::Combine(combines) => combines.needs_rows(port),
        }
    }

    /// Write what waits for `port` into `out`; `batch` is the lent batch, where
    /// [`Self::needs_rows`].
    pub(crate) fn write(
        &mut self,
        port: u32,
        out: &mut [u8],
        batch: Option<&WcolBatch<'_>>,
    ) -> WcolResult<Written> {
        match self {
            Output::Rows(rows) => rows.sink.write(port, out).map(Written::Bytes),
            Output::Combine(combines) => combines.write(port, out, batch),
        }
    }

    pub(crate) fn end(&mut self) -> WcolResult<()> {
        match self {
            Output::Rows(rows) => rows.end(),
            Output::Combine(combines) => combines.end(),
        }
    }

    /// Close the frames a combine left open for more forwarded rows.
    pub(crate) fn close(&mut self) {
        match self {
            Output::Rows(_) => {}
            Output::Combine(combines) => combines.close(),
        }
    }

    pub(crate) fn bound(&self) -> Option<Predicate> {
        match self {
            Output::Rows(rows) => rows.bound(),
            Output::Combine(combines) => combines.bound(),
        }
    }

    /// The output ports it writes: one, one per range or partition; none for a resident
    /// k-means.
    pub(crate) fn ports(&self) -> u32 {
        match self {
            Output::Rows(rows) => rows.sink.ports(),
            Output::Combine(combines) => combines.ports(),
        }
    }

    /// Combiner traffic: empty when it sends rows rather than frames.
    pub(crate) fn combine_stats(&self) -> wcol_aggregate::CombineStats {
        match self {
            Output::Rows(_) => wcol_aggregate::CombineStats::default(),
            Output::Combine(combines) => combines.stats(),
        }
    }

    /// Its combines' keying: empty when it sends rows rather than frames.
    pub(crate) fn keying_stats(&self) -> crate::tasks::output::combine::KeyingStats {
        match self {
            Output::Rows(_) => crate::tasks::output::combine::KeyingStats::default(),
            Output::Combine(combines) => combines.keying_stats(),
        }
    }

    /// Its combines' timings; `None` when it sends rows, which its task times as its build.
    pub(crate) fn combine_timings(&self) -> Option<Timings> {
        match self {
            Output::Rows(_) => None,
            Output::Combine(combines) => Some(combines.timings()),
        }
    }
}

/// Why an output cannot open: its combine, or its rows' top-k or sink.
#[derive(Debug)]
pub(crate) enum OpenError {
    Combine(Unsupported),
    Rows(WcolError),
    /// What it would hold is past what memory counts, rows or combines.
    Floor(WcolError),
}

#[cfg(feature = "kmeans")]
impl Output {
    /// The k-means its rows load into (`RowSend::Resident`).
    pub(crate) fn resident(&self) -> Option<&crate::tasks::iterative::ResidentExec> {
        match self {
            Output::Rows(rows) => rows.sink.resident(),
            Output::Combine(_) => None,
        }
    }

    pub(crate) fn resident_mut(&mut self) -> Option<&mut crate::tasks::iterative::ResidentExec> {
        match self {
            Output::Rows(rows) => rows.sink.resident_mut(),
            Output::Combine(_) => None,
        }
    }
}

impl Combines {
    pub(crate) fn open(
        combines: &[Combine],
        catalog: &[CatalogColumn],
        slot_bytes: usize,
        batch_rows: usize,
    ) -> Result<Self, Unsupported> {
        if combines.is_empty() {
            return Err(Unsupported::Invalid(
                "a scan combine has no computations".into(),
            ));
        }
        let mut items = Vec::with_capacity(combines.len());
        let mut base = 0u32;
        for combine in combines {
            let mut item = CombineOutput::open(combine, catalog, slot_bytes, batch_rows)?;
            item.set_port_base(base);
            base += combine.partitions;
            items.push(item);
        }
        Ok(Self {
            items,
            active: 0,
            bounded: None,
        })
    }

    /// The smallest groups' bound on their first key part, for the scanner to drop the rows
    /// past it ([`combine::Least`]).
    fn bound(&self) -> Option<Predicate> {
        let value = self.items.first()?.least()?.bound()?;
        Some(Predicate::Compare {
            column: self.bounded?,
            op: CmpOp::LtEq,
            value: Literal::Int(value),
        })
    }

    /// Whether the current batch is still lent: `items[active]` stopped in it, and it and the
    /// computations after it have rows of it left. [`Self::feed`] leaves the first that stops
    /// active.
    pub(crate) fn holding(&self) -> bool {
        self.items
            .get(self.active)
            .is_some_and(CombineOutput::resuming)
    }

    pub(crate) fn pending_port(&self) -> Option<u32> {
        self.items.iter().find_map(CombineOutput::pending_port)
    }

    pub(crate) fn ports(&self) -> u32 {
        self.items.iter().map(CombineOutput::ports).sum()
    }

    fn item(&mut self, port: u32) -> WcolResult<&mut CombineOutput> {
        self.items
            .iter_mut()
            .find(|item| (item.port_base()..item.port_base() + item.ports()).contains(&port))
            .ok_or_else(|| format!("no computation writes port {port}").into())
    }

    fn needs_rows(&mut self, port: u32) -> bool {
        self.item(port).is_ok_and(|item| item.needs_rows())
    }

    pub(crate) fn write(
        &mut self,
        port: u32,
        out: &mut [u8],
        batch: Option<&WcolBatch<'_>>,
    ) -> WcolResult<Written> {
        self.item(port)?.write(port, out, batch)
    }

    pub(crate) fn end(&mut self) -> WcolResult<()> {
        self.items.iter_mut().try_for_each(CombineOutput::end)
    }

    fn close(&mut self) {
        for item in &mut self.items {
            item.close();
        }
    }

    fn stats(&self) -> wcol_aggregate::CombineStats {
        let mut stats = wcol_aggregate::CombineStats::default();
        for item in &self.items {
            stats.absorb(item.stats());
        }
        stats
    }

    fn keying_stats(&self) -> crate::tasks::output::combine::KeyingStats {
        let mut stats = crate::tasks::output::combine::KeyingStats::default();
        for item in &self.items {
            stats.absorb(item.keying_stats());
        }
        stats
    }

    fn timings(&self) -> Timings {
        let mut timings = Timings::default();
        for item in &self.items {
            timings.absorb(item.timings());
        }
        timings
    }

    /// Feed `batch`'s rows that `words` selects (mask words; all without) to every computation.
    pub(crate) fn begin(&mut self, batch: &WcolBatch<'_>, words: Option<&[u32]>) -> WcolResult<()> {
        self.active = 0;
        self.feed(batch, words)
    }

    /// Feed `batch`, by the same `words` as it began with, to `items[active]` and those after.
    pub(crate) fn feed(&mut self, batch: &WcolBatch<'_>, words: Option<&[u32]>) -> WcolResult<()> {
        let passed = match words {
            None => batch.row_count as u64,
            Some(w) => w.iter().map(|word| u64::from(word.count_ones())).sum(),
        };
        loop {
            let item = &mut self.items[self.active];
            if item.resuming() {
                item.resume(batch)?;
            } else {
                item.take_words(batch, words, passed)?;
            }
            if item.resuming() {
                return Ok(());
            }
            if self.active + 1 >= self.items.len() {
                self.active = 0;
                return Ok(());
            }
            self.active += 1;
        }
    }
}

impl RowOutput {
    /// Open `rows`, its frames at most `slot_bytes`; a batch's text has `string_bytes` of room
    /// before it asks for more, as its floor counts.
    pub(crate) fn open(
        rows: &Rows,
        catalog: &[CatalogColumn],
        slot_bytes: usize,
        string_bytes: usize,
        bounded: Option<u32>,
    ) -> WcolResult<Self> {
        let columns = ProjectOp::from_columns(rows.columns.clone())?;
        let (kept, room) = match &rows.keep {
            Keep::All => (Kept::All, string_bytes),
            Keep::Any(n) => (Kept::Any(*n), string_bytes),
            Keep::First(window) => (Kept::First(window.clone()), string_bytes),
            Keep::Bits(of) => (Kept::Bits(Seen::new(*of, &rows.columns)?), string_bytes),
            Keep::Top(top) => {
                let keys = top
                    .keys
                    .iter()
                    .map(RowSortKey::of)
                    .collect::<Result<Vec<_>, _>>()?;
                let n = usize::try_from(top.n)
                    .map_err(|_| WcolError::from(format!("top-k {} does not fit", top.n)))?;
                let room = top_k_room(n, rows.columns.len())
                    .ok_or_else(|| WcolError::from(format!("top-k {n} does not fit")))?;
                (Kept::Top(TopKOp::new(keys, n)), room)
            }
        };
        let sink = RowSink::open(&rows.send, &rows.columns, catalog, slot_bytes)?;
        Ok(Self {
            columns,
            kept,
            room: Room::new(room),
            stopped: None,
            bounded,
            sink,
            views: Vec::new(),
        })
    }

    /// The growth it waits for.
    pub(crate) fn growing(&self) -> Option<GrowPlan> {
        self.room.asking()
    }

    /// Whether it stopped in the lent batch for room, and goes on in it.
    pub(crate) fn holding(&self) -> bool {
        self.stopped.is_some()
    }

    /// The top-k's bound on its planned column, for the scanner to drop the rows that fail it.
    fn bound(&self) -> Option<Predicate> {
        let column = self.bounded?;
        let Kept::Top(top_k) = &self.kept else {
            return None;
        };
        let mut bound = top_k.bound()?;
        bound.map_columns(&|_| column);
        Some(bound)
    }

    /// The program's columns of `batch`'s rows that `selected` keeps (mask words; all
    /// without): to the top-k, which copies those it keeps, or copied once and queued as
    /// frames.
    pub(crate) fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        self.offer_from(batch, selected, 0)
    }

    /// Go on in `batch`, where it stopped in it for room, by the same `selected` as it took the
    /// batch.
    pub(crate) fn offer(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        let from = self.stopped.take().ok_or("no batch to go on in")?;
        self.offer_from(batch, selected, from)
    }

    /// Take `batch`'s rows that `selected` keeps from row `from`, or stop there, asking its
    /// host for room: a top-k where a row it keeps needs more than it has, and a copy before
    /// it copies text its room cannot hold ([`WcolBatch::text_bytes`], as many times
    /// over as its sink holds it, [`RowSink::text_copies`], or twice as its keys are gathered to
    /// rank it).
    fn offer_from(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        from: usize,
    ) -> WcolResult<()> {
        let room = self.room.bytes();
        let copies = match self.kept {
            Kept::First(_) => self.sink.text_copies().max(2),
            Kept::All | Kept::Any(_) | Kept::Top(_) | Kept::Bits(_) => self.sink.text_copies(),
        };
        let first = match self.kept {
            Kept::Any(left) => mask::first(selected, batch.row_count, left),
            Kept::All | Kept::Top(_) | Kept::First(_) | Kept::Bits(_) => None,
        };
        let selected = first.as_deref().or(selected);
        let mut columns = emptied_views(mem::take(&mut self.views));
        let sink = &mut self.sink;
        let offered =
            self.columns
                .select(batch, &mut columns)
                .and_then(|view| match &mut self.kept {
                    Kept::Top(op) => op.push_batch(&view, selected, room, from),
                    Kept::Bits(seen) => seen.add(&view, selected).map(|()| Offered::All),
                    kept => match view.text_bytes(selected).saturating_mul(copies) {
                        bytes if bytes > room => Ok(Offered::Needs { bytes, row: 0 }),
                        _ => {
                            let first = kept.first_rows(&view, selected)?;
                            let first = first.as_ref().and_then(SelectionMask::words);
                            let sent = sink.push_selected(&view, first.or(selected))?;
                            if let Kept::Any(left) = kept {
                                *left -= sent as u64;
                            }
                            Ok(Offered::All)
                        }
                    },
                });
        self.views = emptied_views(columns);
        if let Offered::Needs { bytes, row } = offered? {
            self.room.ask(bytes);
            self.stopped = Some(row);
        }
        Ok(())
    }

    /// The rows it kept until now, if any, then the end of every stream.
    fn end(&mut self) -> WcolResult<()> {
        match &mut self.kept {
            Kept::Top(top_k) => {
                if let Some(batch) = top_k.finish()?.filter(|batch| batch.row_count() > 0) {
                    self.sink.push(batch)?;
                }
            }
            Kept::Bits(seen) => {
                let sink = &mut self.sink;
                seen.each_batch(|rows| sink.push_selected(rows, None).map(drop))?;
            }
            Kept::All | Kept::Any(_) | Kept::First(_) => {}
        }
        self.sink.end()
    }
}
