//! The state machine: [`Scanner::step`] takes what the host reports and says what to do next,
//! driving the read schedule, the columns' page loads and the batch rule over buffers it owns.

use std::ops::Range;

use crate::alloc::{filled, read_buffers, room, zeroed};
use crate::arena::Arena;
use crate::budget::{
    check, check_decodes, codecs, id_room, physical, split, string_share, Budgets,
};
use crate::codec::Decompressor;
use crate::column::{
    ChunkReader, ColumnError, Context, Dictionaries, Fill, Load, Output, Place, Problem,
};
use crate::encoding::Physical;
use crate::footer::Footer;
use crate::schedule::{self, Buffer, Chunk, Limits, Next, Op, Read};
use crate::state::ColumnPlan;
use crate::{
    clock, selection, state, Action, Batch, Config, Counters, Error, Event, Setting, SourceNs,
};
use wcol_predicate::{CompiledPredicate, Predicate};

/// Whether row groups can be asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    Open,
    Asked,
    Ended,
}

/// Where the batch being built is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    /// No row group is being decoded.
    Idle,
    /// The batch rule is at column `order[at]`, with the batch at most `rows` rows.
    Filling { at: usize, rows: usize },
    /// A batch of `rows` rows is lent; the next step keeps the rows past it.
    Lent { rows: usize },
}

/// The last [`Scanner::bound`]: compiled into the plans, or to be when the next row group
/// begins.
enum Bound {
    Compiled(Predicate),
    Pending(Predicate),
}

/// What a step decided, before anything is lent.
enum Step {
    Read(Read),
    Batch { rows: usize },
    NeedRowGroups { room: usize },
    Wait,
    Done,
}

/// A scan of one file, driven by [`Scanner::step`].
pub struct Scanner {
    footer: Footer,
    config: Config,
    supply: Supply,
    /// Row groups given, in order; the first is being decoded.
    row_groups: Vec<usize>,
    /// Their planned columns' chunks, row group by row group, each in planned order. A row
    /// group of no rows has empty chunks: none of its bytes are read.
    chunks: Vec<Chunk>,
    /// The first row group's columns, and its rows given in batches.
    columns: Vec<ChunkReader>,
    done: u64,
    /// The order the batch rule fills columns in ([`fill_rank`]).
    order: Vec<usize>,
    outputs: Vec<Output>,
    /// `string_bytes`, and each planned column's region of it in the row group being decoded.
    strings: Vec<u8>,
    regions: Vec<Range<usize>>,
    progress: Progress,
    /// Columns waiting for a page, the head loading.
    queue: Vec<usize>,
    arena: Arena,
    dictionaries: Dictionaries,
    decompressor: Decompressor,
    header: Vec<u8>,
    buffers: Vec<Buffer>,
    /// Each buffer's `read_bytes`, owned apart, so that a host can lend one to a read on
    /// another thread ([`Scanner::lend`]). A lent buffer's place is empty until it comes back.
    data: Vec<Box<[u8]>>,
    next_op: u64,
    drops: u64,
    failed: Option<Error>,
    /// Each planned column's plan, as its filters compiled.
    plans: Vec<state::ColumnPlan>,
    /// The fused predicates [`Scanner::set_fusion`] gave, and the last [`Scanner::bound`].
    specs: Vec<Predicate>,
    bound: Option<Bound>,
    rows: state::Listed,
    selection: selection::Selection,
    counters: Counters,
    source_ns: clock::SourceNs,
}

impl Scanner {
    /// A scan of the file `footer` describes, allocating [`bytes_for`] `config`: every buffer the
    /// scan uses. Row groups are given as the scan asks for them. A chunk this build does not
    /// decompress ([`Codec::decodes`](codec::Codec::decodes)) is refused here, though the footer
    /// and the sizing functions accept it.
    pub fn new(footer: Footer, config: Config) -> Result<Self, Error> {
        check(&footer, &config)?;
        check_decodes(&footer, &config.columns)?;
        let n = config.columns.len();
        let physical = |k: usize| physical(&footer, config.columns[k]);
        let id_room = |k: usize| id_room(&footer, config.columns[k]);
        let mut outputs = room(n)?;
        for k in 0..n {
            outputs.push(Output::new(physical(k), config.batch_rows, id_room(k))?);
        }
        let mut scanner = Self {
            supply: Supply::Open,
            row_groups: room(config.queued_row_groups)?,
            chunks: room(n.saturating_mul(config.queued_row_groups))?,
            columns: room(n)?,
            done: 0,
            order: room(n)?,
            outputs,
            strings: zeroed(config.string_bytes)?,
            regions: room(n)?,
            progress: Progress::Idle,
            queue: room(n)?,
            arena: Arena::new(config.page_bytes, n)?,
            dictionaries: Dictionaries::new(config.dictionary_bytes)?,
            decompressor: Decompressor::new(codecs(&footer, &config.columns))?,
            header: zeroed(config.header_bytes)?,
            buffers: filled(config.window, Buffer::Free)?,
            data: read_buffers(config.window, config.read_bytes)?,
            next_op: 0,
            drops: 0,
            failed: None,
            plans: vec![state::ColumnPlan::keep(); n],
            specs: Vec::new(),
            bound: None,
            rows: state::Listed::All,
            selection: selection::Selection::all(config.batch_rows),
            counters: Counters::default(),
            source_ns: clock::SourceNs::default(),
            footer,
            config,
        };
        scanner.order_columns();
        Ok(scanner)
    }

    /// Compile fused filters into each column's plan. `specs` use planned column indexes; one the
    /// scanner cannot evaluate ([`plan_fusion`]) is an error. Empty roles materialize every column.
    pub fn set_fusion(&mut self, fusion: state::Fusion) -> Result<(), Error> {
        let preds = self.column_preds(&fusion.specs)?;
        if !fusion.rows.fits(&self.footer.row_groups) {
            return Err(Error::Config(Setting::Fusion));
        }
        self.rows = fusion.rows;
        for ((slot, plan), preds) in self.plans.iter_mut().enumerate().zip(preds) {
            plan.materialize = fusion.roles.get(slot).is_none_or(|role| role.materialize());
            plan.preds = preds;
        }
        self.specs = fusion.specs;
        self.bound = None;
        self.order_columns();
        Ok(())
    }

    /// Evaluate `bound`, a predicate on one planned column, with the fused predicates in every
    /// row group begun from now on, in place of the bound before it. A row group begun keeps
    /// its predicates: its pages chose their kernels, and its dictionaries their acceptance,
    /// by them. A bound drops only rows its host drops anyway, such as a top-k's
    /// (`TopKOp::bound` in `wcol-exec`), so it changes what is decoded, never the answer.
    ///
    /// The bound is compiled with the fused predicates when the next row group begins, so a
    /// host may give one after every batch: only the last before a row group compiles. One
    /// the scanner cannot evaluate fails the scan then ([`Setting::Fusion`]).
    pub fn bound(&mut self, bound: Predicate) {
        if let Some(Bound::Compiled(given) | Bound::Pending(given)) = &self.bound {
            if *given == bound {
                return;
            }
        }
        self.bound = Some(Bound::Pending(bound));
    }

    /// Compile a bound given since the plans last took one into them, with the fused
    /// predicates.
    fn compile_bound(&mut self) -> Result<(), Error> {
        let bound = match self.bound.take() {
            Some(Bound::Pending(bound)) => bound,
            compiled => {
                self.bound = compiled;
                return Ok(());
            }
        };
        let mut specs = self.specs.clone();
        specs.push(bound);
        let preds = self.column_preds(&specs)?;
        for (plan, preds) in self.plans.iter_mut().zip(preds) {
            plan.preds = preds;
        }
        self.order_columns();
        self.bound = specs.pop().map(Bound::Compiled);
        Ok(())
    }

    /// `specs`, on planned column indexes, compiled: each planned column's predicates.
    fn column_preds(&self, specs: &[Predicate]) -> Result<Vec<Vec<CompiledPredicate>>, Error> {
        let n = self.config.columns.len();
        let meta: Vec<wcol_predicate::ColumnMeta> = (0..n)
            .map(|k| {
                let physical = physical(&self.footer, self.config.columns[k]);
                wcol_predicate::ColumnMeta {
                    kind: match physical {
                        Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                            wcol_data::catalog::ColumnKind::Text
                        }
                        _ => wcol_data::catalog::ColumnKind::Number,
                    },
                    physical: physical_tag(physical),
                }
            })
            .collect();
        // A predicate left unevaluated would pass every row, or none.
        let evaluates = |spec: &Predicate| state::evaluates(spec, &meta);
        let compiled = (specs.iter().all(evaluates))
            .then(|| wcol_predicate::compile(specs, &meta))
            .flatten()
            .ok_or(Error::Config(Setting::Fusion))?;
        Ok((0..n)
            .map(|slot| {
                compiled
                    .iter()
                    .filter(|filter| filter.column() as usize == slot)
                    .map(|filter| filter.pred.clone())
                    .collect()
            })
            .collect())
    }

    /// Order the batch rule's columns by [`fill_rank`], then as planned.
    fn order_columns(&mut self) {
        let (plans, outputs) = (&self.plans, &self.outputs);
        let rank = |k: usize| fill_rank(&plans[k], &outputs[k]);
        self.order.clear();
        for r in 0..4 {
            self.order
                .extend((0..plans.len()).filter(|&k| rank(k) == r));
        }
    }

    /// Whether any column is filtered, or only some rows are kept, so that batches carry a
    /// selection.
    fn filters(&self) -> bool {
        !matches!(self.rows, state::Listed::All)
            || self.plans.iter().any(|plan| !plan.preds.is_empty())
    }

    /// Give the scan's pages and its row group's dictionaries the room `budgets` gives them, each
    /// at least what it has. A scan that failed for a page or a dictionary too large for its room
    /// ([`Problem::PageTooLarge`], [`Problem::DictionaryTooLarge`]) goes on: the column took
    /// nothing of the page, and loads it again.
    pub fn grow(&mut self, budgets: Budgets) -> Result<(), Error> {
        let config = &mut self.config;
        if budgets.page_bytes > config.page_bytes {
            self.arena.grow(budgets.page_bytes)?;
            config.page_bytes = budgets.page_bytes;
        }
        if budgets.dictionary_bytes > config.dictionary_bytes {
            self.dictionaries.grow(budgets.dictionary_bytes)?;
            config.dictionary_bytes = budgets.dictionary_bytes;
        }
        if let Some(Error::Column(ColumnError {
            problem: Problem::PageTooLarge(_) | Problem::DictionaryTooLarge { .. },
            ..
        })) = self.failed
        {
            self.failed = None;
        }
        Ok(())
    }

    /// Encoding-level kernel coverage for this scan so far.
    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// Exclusive nanoseconds of page load versus value decode. Native only; 0 in Wasm.
    pub fn source_ns(&self) -> SourceNs {
        self.source_ns
    }

    /// Packed selection of the current batch, after its columns' filters.
    pub fn selection(&self) -> Option<&[u32]> {
        self.filters().then_some(&self.selection.words[..])
    }

    /// The buffer read `op` fills, from when [`Action::Read`] asks for it until the host says
    /// it is done: the host fills it whenever the bytes arrive. A buffer is reused only once its
    /// read is done, so `None` means `op` is done or was never asked for.
    pub fn read_buffer(&mut self, op: Op) -> Option<&mut [u8]> {
        let (b, len) = self.reading(op)?;
        self.data[b].get_mut(..len)
    }

    /// Lend read `op`'s whole buffer to the host, which reads into its start on any thread and
    /// gives it back with [`Self::give_back`] before saying the read is done. Until then the
    /// scan holds no buffer for `op`; it never reads one that is `Reading`. `None` if `op` is
    /// not being read, or its buffer is lent already.
    pub fn lend(&mut self, op: Op) -> Option<Box<[u8]>> {
        let (b, _) = self.reading(op)?;
        Some(std::mem::take(&mut self.data[b])).filter(|buf| !buf.is_empty())
    }

    /// Take back the buffer [`Self::lend`] lent for `op`: `buf` again if `op` lent none, or it
    /// is not the buffer's size.
    pub fn give_back(&mut self, op: Op, buf: Box<[u8]>) -> Result<(), Box<[u8]>> {
        match self.reading(op) {
            Some((b, _)) if self.data[b].is_empty() && buf.len() == self.config.read_bytes => {
                self.data[b] = buf;
                Ok(())
            }
            _ => Err(buf),
        }
    }

    /// The buffer reading `op`, and the read's length.
    fn reading(&self, op: Op) -> Option<(usize, usize)> {
        self.buffers
            .iter()
            .enumerate()
            .find_map(|(b, buffer)| match buffer {
                Buffer::Reading(read) if read.op == op => Some((b, read.len)),
                _ => None,
            })
    }

    /// Buffers dropped so far because the queue's head would otherwise have waited forever.
    pub fn drops(&self) -> u64 {
        self.drops
    }

    /// Take the host's `event`, and say what the scan needs next. Allocates nothing.
    pub fn step(&mut self, event: Event<'_>) -> Action<'_> {
        if let Some(error) = self.failed {
            return Action::Failed(error);
        }
        let step = match self.run(event) {
            Ok(step) => step,
            Err(error) => {
                self.failed = Some(error);
                return Action::Failed(error);
            }
        };
        match step {
            Step::Read(read) => Action::Read {
                op: read.op,
                offset: read.at,
                len: read.len,
            },
            Step::Batch { rows } => Action::Batch(self.batch(rows)),
            Step::NeedRowGroups { room } => Action::NeedRowGroups { room },
            Step::Wait => Action::Wait,
            Step::Done => Action::Done,
        }
    }

    /// The batch the last step lent, again, until the next step: a host that cannot take a
    /// batch whole in one step takes the rest of it here, with no copy. `None` when the last
    /// step lent no batch.
    pub fn lent(&self) -> Option<Batch<'_>> {
        match (self.failed, self.progress) {
            (None, Progress::Lent { rows }) => Some(self.batch(rows)),
            _ => None,
        }
    }

    fn batch(&self, rows: usize) -> Batch<'_> {
        Batch {
            row_group: self.row_groups[0],
            rows,
            outputs: &self.outputs,
            columns: &self.columns,
            dictionaries: &self.dictionaries,
            strings: &self.strings,
            regions: &self.regions,
            arena: &self.arena,
            selection: self.filters().then_some(&self.selection.words[..]),
        }
    }

    /// In order: keep the window full, ask for row groups, load what has arrived, decode.
    fn run(&mut self, event: Event<'_>) -> Result<Step, Error> {
        self.take(event)?;
        if let Progress::Lent { rows } = self.progress {
            self.keep(rows)?;
        }
        loop {
            if let Some(step) = self.read() {
                return Ok(step);
            }
            // Before decoding, so that reads go on while it decodes.
            let room = self.config.queued_row_groups - self.row_groups.len();
            let read_all = self.chunks.iter().all(|c| c.cursor == c.end);
            if self.supply == Supply::Open && room > 0 && read_all {
                self.supply = Supply::Asked;
                return Ok(Step::NeedRowGroups { room });
            }
            if self.load()? {
                continue;
            }
            match self.decode()? {
                Decode::Batch(rows) => return Ok(Step::Batch { rows }),
                Decode::Queued => continue,
                Decode::Waiting => {}
            }
            // Reads of rows passed over may still be in flight: the scan ends with none.
            let reading = self.buffers.iter().any(|b| matches!(b, Buffer::Reading(_)));
            let ended = self.supply == Supply::Ended && self.row_groups.is_empty() && !reading;
            return Ok(if ended { Step::Done } else { Step::Wait });
        }
    }

    fn take(&mut self, event: Event<'_>) -> Result<(), Error> {
        match event {
            Event::Poll => {}
            Event::Done(op) => {
                schedule::complete(&mut self.buffers, op);
            }
            Event::Failed(op) => {
                let in_flight = |b: &Buffer| matches!(b, Buffer::Reading(read) if read.op == op);
                if self.buffers.iter().any(in_flight) {
                    return Err(Error::Read(op));
                }
            }
            Event::RowGroups(given) => self.admit(given)?,
            Event::NoMoreRowGroups => self.supply = Supply::Ended,
        }
        Ok(())
    }

    /// Queue the row groups given, and begin the first if none is being decoded.
    fn admit(&mut self, given: &[usize]) -> Result<(), Error> {
        let room = self.config.queued_row_groups - self.row_groups.len();
        let known = given.iter().all(|&g| g < self.footer.row_groups.len());
        let counted = (1..=room).contains(&given.len());
        if self.supply == Supply::Ended || !counted || !known {
            return Err(Error::RowGroups);
        }
        self.supply = Supply::Open;
        let idle = self.row_groups.is_empty();
        for &g in given {
            self.row_groups.push(g);
            let rows = self.footer.row_groups[g];
            for &column in &self.config.columns {
                let chunk = self.footer.chunk(g, column);
                let end = chunk.start + if rows == 0 { 0 } else { chunk.len };
                self.chunks.push(Chunk::new(chunk.start, end));
            }
        }
        if idle {
            self.begin()?;
        }
        Ok(())
    }

    /// Begin decoding the first row group given, passing over those of no rows, and split the
    /// string buffer for it. The outputs are empty, since batches end with row groups.
    fn begin(&mut self) -> Result<(), Error> {
        let n = self.config.columns.len();
        self.progress = Progress::Idle;
        while let Some(&g) = self.row_groups.first() {
            let rows = self.footer.row_groups[g];
            if rows == 0 {
                self.row_groups.remove(0);
                self.chunks.drain(..n);
                continue;
            }
            self.compile_bound()?;
            self.columns.clear();
            for (slot, &index) in self.config.columns.iter().enumerate() {
                let column = self.footer.column_type(g, index).expect("checked");
                let chunk = self.footer.chunk(g, index);
                let place = Place {
                    index,
                    row_group: g,
                    slot,
                };
                self.columns
                    .push(ChunkReader::new(place, column, chunk, rows));
            }
            debug_assert!(self.outputs.iter().all(|o| o.rows() == 0), "rows kept");
            let shares = self
                .config
                .columns
                .iter()
                .map(|&c| string_share(&self.footer, g, c));
            split(self.config.string_bytes, shares, &mut self.regions);
            // Each column asks for its first page when the batch rule reaches it, after the
            // filters: one whose rows they drop is never decompressed.
            self.done = 0;
            self.fill(rows);
            return Ok(());
        }
        Ok(())
    }

    /// Begin the next batch of a row group of `rows` rows, every row selected but those the
    /// rows to keep leave out. Only here: a batch's first column may stop at a page and go on
    /// when it arrives, and its rows read before then are already filtered.
    fn fill(&mut self, rows: u64) {
        let left = rows - self.done;
        let rows = left.min(self.config.batch_rows as u64) as usize;
        self.selection.reset(rows);
        let group = self.row_groups[0];
        match &self.rows {
            state::Listed::All => {}
            state::Listed::Only(kept) => self.selection.keep_only(&kept[group], self.done),
            state::Listed::AllBut(dropped) => self.selection.drop_all(&dropped[group], self.done),
        }
        self.progress = Progress::Filling { at: 0, rows };
    }

    /// Keep the rows read past the lent batch of `rows` rows, and end the row group if the
    /// batch was its last.
    fn keep(&mut self, rows: usize) -> Result<(), Error> {
        for (output, region) in self.outputs.iter_mut().zip(&self.regions) {
            output.keep_from(rows, &mut self.strings[region.clone()]);
        }
        self.done += rows as u64;
        let total = self.footer.row_groups[self.row_groups[0]];
        if self.done < total {
            self.fill(total);
            return Ok(());
        }
        // Every column has read or passed over each of its rows, and dropped each it took unread.
        debug_assert!(
            self.columns.iter().all(|c| c.rows_left() == 0),
            "rows left in a finished row group"
        );
        for column in &mut self.columns {
            column.end_row_group(&mut self.arena)?;
        }
        self.dictionaries.clear();
        // A column that passed over the row group's last rows may still hold its page.
        (0..self.config.columns.len()).for_each(|slot| self.arena.free(slot));
        self.row_groups.remove(0);
        self.chunks.drain(..self.config.columns.len());
        // A column can reach the row group's last rows still queued for a page: one that took
        // pages unread as every row failed, and then only dropped rows and passed over them.
        self.queue.clear();
        self.begin()
    }

    /// Free what buffers it can, and issue the next read, dropping buffers as the schedule
    /// says.
    fn read(&mut self) -> Option<Step> {
        let limits = Limits {
            read_bytes: self.config.read_bytes,
            gap_bytes: self.config.gap_bytes,
            ahead: self.config.ahead,
        };
        loop {
            let taken = taken(&self.columns, &self.footer, &self.row_groups, &self.config);
            schedule::release(&mut self.buffers, &self.chunks, &taken);
            let next = schedule::next(&self.buffers, &self.chunks, &self.queue, &taken, limits);
            match next? {
                Next::Read { buffer, at, len } => {
                    let read = Read {
                        op: Op(self.next_op),
                        at,
                        len,
                    };
                    self.next_op += 1;
                    schedule::issue(&mut self.buffers, &mut self.chunks, buffer, read);
                    let held = self.buffers.iter().map(|b| match b {
                        Buffer::Free => 0,
                        Buffer::Reading(read) | Buffer::Filled(read) => read.len as u64,
                    });
                    let held: u64 = held.sum();
                    self.counters.read_peak = self.counters.read_peak.max(held);
                    return Some(Step::Read(read));
                }
                Next::Drop { buffer } => {
                    schedule::drop_read(&mut self.buffers, &mut self.chunks, buffer, taken);
                    self.drops += 1;
                }
            }
        }
    }

    /// Load the queue's pages from the filled buffers, head first, for as long as the head's
    /// next bytes are in one. Whether any were taken.
    fn load(&mut self) -> Result<bool, Error> {
        let mut took = false;
        while let Some(&k) = self.queue.first() {
            let at = self.columns[k].at();
            let filled = self
                .buffers
                .iter()
                .enumerate()
                .find_map(|(b, buffer)| match buffer {
                    Buffer::Filled(read) if read.holds(at) => Some((b, *read)),
                    _ => None,
                });
            let (input, input_at) = match filled {
                Some((b, read)) => (&self.data[b][..read.len], read.at),
                // A column at its chunk's end that waits for a page has rows its pages do not
                // hold: given nothing, it says so. No read would ever reach it.
                None if at == self.chunks[k].end => (&[][..], at),
                None => break,
            };
            let mut cx = Context {
                arena: &mut self.arena,
                dictionaries: &mut self.dictionaries,
                decompressor: &mut self.decompressor,
                header: &mut self.header,
                strings: &mut [],
                plan: &self.plans[k],
                selection: None,
                counters: Some(&mut self.counters),
                source_ns: Some(&mut self.source_ns),
            };
            took = true;
            let load = self.columns[k].load(input, input_at, &mut cx)?;
            // A page passed over is taken unread, and its bytes need no read.
            let chunk = &mut self.chunks[k];
            chunk.cursor = chunk.cursor.max(self.columns[k].at());
            match load {
                Load::Ready => {
                    self.queue.remove(0);
                }
                // A column takes all it can of the bytes it is given, and given none at its
                // chunk's end, it fails.
                Load::Need { at: next } => {
                    let end = input_at + input.len() as u64;
                    debug_assert!(!input.is_empty() && next >= end, "{next} past {end}");
                }
            }
        }
        Ok(took)
    }

    /// Go on with the batch rule, in the fill order: byte-array columns each to at most the rows
    /// the one before reached, the others to at least them.
    fn decode(&mut self) -> Result<Decode, Error> {
        let Progress::Filling { mut at, mut rows } = self.progress else {
            return Ok(Decode::Waiting);
        };
        while let Some(&k) = self.order.get(at) {
            let mut cx = Context {
                arena: &mut self.arena,
                dictionaries: &mut self.dictionaries,
                decompressor: &mut self.decompressor,
                header: &mut self.header,
                strings: &mut self.strings[self.regions[k].clone()],
                plan: &self.plans[k],
                selection: Some(&mut self.selection),
                counters: Some(&mut self.counters),
                source_ns: Some(&mut self.source_ns),
            };
            let out = &mut self.outputs[k];
            match self.columns[k].fill(rows, out, &mut cx)? {
                Fill::NeedPage => {
                    self.progress = Progress::Filling { at, rows };
                    if self.queue.contains(&k) {
                        return Ok(Decode::Waiting);
                    }
                    self.queue.push(k);
                    return Ok(Decode::Queued);
                }
                Fill::Reached => {
                    let reached = out.rows().min(rows);
                    // Byte arrays reach at least a row: one too long for its buffer is an
                    // error. Other columns reach every row, since their pages hold the row
                    // group's.
                    match out.holds_bytes() {
                        true => rows = reached,
                        false if reached < rows => {
                            return Err(ColumnError {
                                column: self.config.columns[k],
                                row_group: self.row_groups[0],
                                problem: Problem::Rows,
                            }
                            .into())
                        }
                        false => {}
                    }
                    at += 1;
                }
            }
        }
        self.selection.end(rows);
        self.counters.batches += 1;
        self.counters.batch_rows += rows as u64;
        self.counters.page_arena_peak = self.counters.page_arena_peak.max(self.arena.peak() as u64);
        let counters = &mut self.counters;
        counters.dictionary_peak = counters
            .dictionary_peak
            .max(Dictionaries::bytes_for(self.dictionaries.used()) as u64);
        let packed: usize = self.outputs.iter().map(Output::packed_bytes).sum();
        counters.string_peak = counters.string_peak.max(packed as u64);
        self.progress = Progress::Lent { rows };
        Ok(Decode::Batch(rows))
    }
}

/// Where a column comes in the batch rule's fill order. Filters first, so that the columns after
/// them read only the rows they keep: numbers, which reach every row, then byte arrays; then the
/// other byte arrays, which may cut the batch short, before the numbers, which must reach what
/// is left of it. A column that reads past the batch keeps those rows for the next.
fn fill_rank(plan: &ColumnPlan, output: &Output) -> u8 {
    match (!plan.preds.is_empty(), output.holds_bytes()) {
        (true, false) => 0,
        (true, true) => 1,
        (false, true) => 2,
        (false, false) => 3,
    }
}

/// What the batch rule did.
enum Decode {
    Batch(usize),
    /// A column was queued for its next page.
    Queued,
    /// It waits for a page already queued, or no row group is being decoded.
    Waiting,
}

/// How far chunk `i`'s column has taken its bytes: the first row group's columns say; the
/// rest have taken none. From the footer, not `chunks`, which a drop changes while this is
/// held.
fn taken<'a>(
    columns: &'a [ChunkReader],
    footer: &'a Footer,
    row_groups: &'a [usize],
    config: &'a Config,
) -> impl Fn(usize) -> u64 + 'a {
    let n = config.columns.len();
    move |i| match i < n {
        true => columns[i].at(),
        false => footer.chunk(row_groups[i / n], config.columns[i % n]).start,
    }
}

fn physical_tag(physical: Physical) -> i32 {
    match physical {
        Physical::Boolean => 0,
        Physical::Int32 => 1,
        Physical::Int64 => 2,
        Physical::Float => 4,
        Physical::Double => 5,
        Physical::ByteArray => 6,
        Physical::FixedLenByteArray(_) => 7,
    }
}
