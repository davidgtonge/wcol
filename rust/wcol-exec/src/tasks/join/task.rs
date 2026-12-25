//! The join task (`Driver::Join`): one partition of a hash join. It reads its build ports'
//! row frames to their ends, holding the rows plain, builds its table over them, then reads
//! its probe ports, pairing each probe batch's rows with the build rows of an equal key. Each
//! batch of pairs, the probe row's columns then the build row's, is sifted by the residual and
//! the join's kind (`sift`); a LEFT, FULL or ANTI join then sends each probe row no pair matched,
//! paired with the table's NULL row, and a FULL join, once its probe side ends, each build row
//! no pair matched, its probe columns NULL. What it keeps passes the program's filter and goes to
//! the same output stage a scan ends in ([`Output`]). No I/O: [`JoinTask::step`] says what it
//! needs, and its host feeds or drains a port and calls again. While it reads the build side its
//! probe ports' slots stay full, which holds the probe producers back.
//!
//! Build rows its host has no room for spill ([`RowSpill`]) in parts by their key's hash, and once
//! some have, so do the rest and the probe rows. Rows of an equal key are in one part, so the task
//! then joins a part at a time as it does its input: reads the build rows back, builds a table
//! over them, or splits the part again if they still do not fit, and reads the probe rows.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::mask::{is_set, words_for};
use wcol_data::{emptied_views, OwnedWcolBatch, RowBatchWcsIngress, WcolBatch, WcolColumn};
use wcol_predicate::Predicate;

use super::program::{JoinKind, JoinProgram, KeyPair, Renamed};
use super::table::{
    fitting, key_text, no_rows, table_bytes, BuildTable, Keys, JOINED_TEXT_BYTES, KEY_PART_BYTES,
};
use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::kernels::sort::SORT_ROW_BYTES;
use crate::program::compute::Computed;
use crate::tasks::finalise::Scopes;
use crate::tasks::output::{with_computed, OpenError, Output, Sizes};
use crate::tasks::row_spill::{self, Holding, Needs, RowSpill, Step};
use crate::tasks::scan::combine::{self, RowHashes};
use crate::tasks::scan::task::{output_bytes, rows_bytes, ScanTaskError, Written};
use crate::transport::port_budget::Slots;
use crate::transport::spill::{Room, RunParts};

/// What the task needs of its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinAction {
    /// Bytes wait for `port`: take them with [`JoinTask::write`].
    Write { port: u32 },
    /// The task did work and can do more.
    Progress,
    /// The next bytes, or end, of one of [`JoinTask::input_ports`].
    Input,
    /// Nothing can be done until the host answers the growth it asks for ([`JoinTask::growth`]),
    /// or runs the run operation of its spill ([`JoinTask::spilling`]).
    Host,
    /// Every byte the task sends has been taken.
    Finished,
}

pub struct JoinTask {
    kind: JoinKind,
    key: Vec<KeyPair>,
    /// Each side's columns, numbered in the joined rows: build, probe.
    sides: [Vec<Renamed>; 2],
    batch_rows: usize,
    build_ports: usize,
    ports: Vec<Port>,
    /// Probe batches leave in scopes of their own: producers number theirs alike.
    scopes: Scopes,
    stage: Stage,
    /// Its rows its host has no room for, build side then probe side.
    spill: RowSpill,
    /// Each side's columns, no rows, build, probe: its table's rows if no build row arrives,
    /// and what a FULL join's build rows of no match have NULL.
    no_rows: [OwnedWcolBatch; 2],
    /// Probe batches decoded and not yet joined: those of the last slot read.
    probes: VecDeque<OwnedWcolBatch>,
    probe: Option<Probe>,
    /// The batch lent to the output, which it may stop in and go on in.
    joined: Option<Joined>,
    build_hashes: RowHashes,
    probe_hashes: RowHashes,
    computing: Option<Box<Computing>>,
    residual: Option<BatchFilter>,
    filter: Option<BatchFilter>,
    output: Output,
    /// What the rows it holds, its table and its spill may take, which grows as its host grants
    /// it.
    room: Room,
    ended: bool,
    /// Room for a joined batch's column views, kept across batches.
    views: Vec<WcolColumn<'static>>,
}

/// An input port's stream.
enum Port {
    Waiting,
    Reading(RowBatchWcsIngress),
    Ended,
}

/// What it does with the rows coming now, its input's or a part's.
enum Stage {
    /// Holds them, plain: build rows until their table is built or they spill, and probe rows
    /// whose build rows spilled until they do.
    Holding(Held),
    /// Joins them: they are probe rows, and this is their build rows' table.
    Probing(Box<BuildTable>),
}

#[derive(Default)]
struct Held {
    rows: Vec<OwnedWcolBatch>,
    /// What holding them takes, and gathering them for a spill.
    bytes: usize,
    /// They are all the build rows, and the host was asked for their table's room.
    asked: bool,
}

impl Held {
    /// Whether a task with `room` may give them to `spill`: that would part them, and what the
    /// spill holds itself has room.
    fn may_spill(&self, spill: &RowSpill, room: &Room) -> bool {
        !self.rows.is_empty() && spill.splits() && spill.held() <= room.bytes()
    }
}

/// The side whose rows a table holds, which come first.
const BUILD: usize = 0;

/// A probe batch being joined: each row's key and hash, which rows a pair has matched, and
/// where the join of it stands.
struct Probe {
    batch: OwnedWcolBatch,
    keys: Keys,
    /// Each row's hash; `None` for a key that matches nothing.
    hashes: Vec<Option<u64>>,
    matched: Vec<bool>,
    /// The pairs being joined, and how many of them are: a batch of them at a time.
    pairs: Pairs,
    joined: usize,
    /// What comes after them.
    phase: Phase,
}

/// What of a probe batch comes next.
#[derive(Clone, Copy)]
enum Phase {
    /// The pairs of `row`, from chain position `at` on, or from its chain's start.
    Pairs {
        row: usize,
        at: Option<u32>,
    },
    /// Every chain is walked: `row`, if no pair matched it, a LEFT, FULL or ANTI join's.
    Unmatched {
        row: usize,
    },
    Done,
}

/// Rows of the probe side, each with one of the table's.
#[derive(Default)]
struct Pairs {
    probe: Vec<usize>,
    build: Vec<usize>,
    /// Whether they are pairs of equal keys, for `sift`, not rows of no match.
    equal: bool,
}

impl Probe {
    /// At most `most` pairs of equal keys of `kind`'s join, from `row`'s chain position `at` on,
    /// and what comes after them. Where every pair is a match (`exact`, no residual), one is all
    /// a SEMI or ANTI join needs of a row.
    fn pairs(
        &self,
        table: &BuildTable,
        kind: JoinKind,
        exact: bool,
        (mut row, mut at): (usize, Option<u32>),
        most: usize,
    ) -> (Pairs, Phase) {
        let once = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let mut pairs = Pairs {
            equal: true,
            ..Pairs::default()
        };
        while row < self.hashes.len() && pairs.probe.len() < most {
            let hash = self.hashes[row].filter(|_| !(once && self.matched[row]));
            let next = hash.and_then(|hash| {
                let from = at.unwrap_or_else(|| table.start(hash));
                table.next_match(from, hash, self.keys.get(row))
            });
            if let Some((build, _)) = next {
                pairs.probe.push(row);
                pairs.build.push(build as usize);
            }
            match next {
                Some((_, after)) if !(once && exact) => at = Some(after),
                _ => (row, at) = (row + 1, None),
            }
        }
        let phase = match kind {
            _ if row < self.hashes.len() => Phase::Pairs { row, at },
            JoinKind::Left | JoinKind::Full | JoinKind::Anti => Phase::Unmatched { row: 0 },
            JoinKind::Inner | JoinKind::Semi => Phase::Done,
        };
        (pairs, phase)
    }

    /// At most `most` rows from `row` on that no pair matched, each with `null_row`, and what
    /// comes after them.
    fn unmatched(&self, row: usize, null_row: usize, most: usize) -> (Pairs, Phase) {
        let unmatched = (row..self.matched.len()).filter(|&row| !self.matched[row]);
        let probe: Vec<usize> = unmatched.take(most).collect();
        let phase = match probe.last() {
            Some(last) if probe.len() == most => Phase::Unmatched { row: last + 1 },
            _ => Phase::Done,
        };
        let build = vec![null_row; probe.len()];
        let pairs = Pairs {
            probe,
            build,
            equal: false,
        };
        (pairs, phase)
    }
}

/// A batch of joined rows, and which of them the output takes (mask words; all without).
struct Joined {
    rows: OwnedWcolBatch,
    kept: Option<Vec<u32>>,
}

/// What a join gives the columns it computes: its joined batches, of the probe side's
/// dictionaries and the build side's plain text.
const COMPUTED_LIMITS: fn(usize) -> Limits = |batch_rows| Limits {
    batch_rows,
    dictionary_bytes: 1 << 20,
    text_bytes: JOINED_TEXT_BYTES,
};

/// The build rows and table a join holds before it asks its host for more: a floor's.
const BUILD_FLOOR_BYTES: usize = 256 << 10;

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<JoinTask>();
};

impl JoinTask {
    /// Open `program`, its output ports' slots `slot_bytes` each, on a host whose spill runs take
    /// `parts`.
    pub fn open(program: &JoinProgram, slot_bytes: usize, run_parts: RunParts) -> WcolResult<Self> {
        let key = program.keys()?.to_vec();
        let build_key: Vec<u32> = key.iter().map(|pair| pair.build).collect();
        let probe_key: Vec<u32> = key.iter().map(|pair| pair.probe).collect();
        let catalog = &program.catalog;
        let batch_rows = (program.batch_rows as usize).max(1);
        let output = Output::open(
            &program.output,
            catalog,
            Sizes {
                slot_bytes,
                batch_rows,
                string_bytes: JOINED_TEXT_BYTES,
            },
            None,
        )
        .map_err(|why| match why {
            OpenError::Combine(why) => WcolError::new(why.class(), format!("{why:?}")),
            OpenError::Rows(why) => why,
        })?;
        let filter = predicates(&program.filter, catalog, batch_rows)?;
        let residual = predicates(&program.residual, catalog, batch_rows)?;
        let computing = match program.computed.is_empty() {
            true => None,
            false => {
                let read = |id: u32| !computes(&program.computed, id);
                let limits = COMPUTED_LIMITS(batch_rows);
                Some(Box::new(Computing::open(
                    &program.computed,
                    catalog,
                    read,
                    limits,
                )?))
            }
        };
        Ok(Self {
            kind: program.kind,
            build_hashes: RowHashes::new(&build_key, catalog)?,
            probe_hashes: RowHashes::new(&probe_key, catalog)?,
            key,
            sides: program.sides.clone(),
            batch_rows,
            build_ports: program.build_ports as usize,
            ports: (0..program.input_ports()).map(|_| Port::Waiting).collect(),
            scopes: Scopes::default(),
            stage: Stage::Holding(Held::default()),
            spill: RowSpill::new(vec![build_key, probe_key], run_parts),
            no_rows: program.sides.each_ref().map(|side| no_rows(side, catalog)),
            probes: VecDeque::new(),
            probe: None,
            joined: None,
            computing,
            residual,
            filter,
            output,
            room: Room::new(BUILD_FLOOR_BYTES + row_spill::FLOOR_BYTES),
            ended: false,
            views: Vec::new(),
        })
    }

    /// The ports it reads now: its build side's until each has ended, then its probe side's.
    pub fn input_ports(&self) -> Range<usize> {
        match self.spill.side() {
            BUILD => 0..self.build_ports,
            _ => self.build_ports..self.ports.len(),
        }
    }

    /// Make one step: output waiting for a port goes first, then a joined batch the output
    /// stopped in, then the next joined batch.
    pub fn step(&mut self) -> WcolResult<JoinAction> {
        if let Some(port) = self.output.pending_port() {
            return Ok(JoinAction::Write { port });
        }
        if self.growth().is_some() || self.spilling().is_some() {
            return Ok(JoinAction::Host);
        }
        if self.spill.write()? {
            return Ok(JoinAction::Progress);
        }
        if self.output.holding() {
            return self.resume().map(|()| JoinAction::Progress);
        }
        if self.ended {
            return Ok(JoinAction::Finished);
        }
        if self.probe.is_some() {
            return self.join_next().map(|()| JoinAction::Progress);
        }
        if let Some(batch) = self.probes.pop_front() {
            self.probe = self.start_probe(batch)?;
            return Ok(JoinAction::Progress);
        }
        if !ended(&self.ports[self.input_ports()]) {
            return Ok(JoinAction::Input);
        }
        match (self.spill.next_step()?, &mut self.stage) {
            (Step::Wait, _) => {}
            (Step::Take(batches), _) => {
                for rows in batches {
                    self.take_rows(rows)?;
                }
            }
            (Step::SpillRest, Stage::Holding(held)) if !held.rows.is_empty() => {
                self.spill.start(mem::take(held).rows)?;
            }
            (Step::SpillRest, _) => self.next_rows()?,
            (Step::Send, Stage::Holding(_)) => self.build_table()?,
            (Step::Send, Stage::Probing(_)) => self.finish_probe()?,
        }
        Ok(JoinAction::Progress)
    }

    /// The next bytes of input `port`'s stream: its rows, decoded, held for the build or
    /// queued to probe.
    pub fn feed(&mut self, port: usize, bytes: &[u8]) -> WcolResult<()> {
        let state = self
            .ports
            .get_mut(port)
            .ok_or("a join input port it lacks")?;
        if matches!(state, Port::Waiting) {
            *state = Port::Reading(RowBatchWcsIngress::new());
        }
        let Port::Reading(ingress) = state else {
            return Err("a join's row frames after their end".into());
        };
        ingress.feed(bytes)?;
        for rows in ingress.take_batches() {
            self.take_arrived(port, rows)?;
        }
        Ok(())
    }

    /// Input `port`'s stream has ended: after its end frame, or with nothing at all, as a
    /// partition no row reaches sends.
    pub fn end(&mut self, port: usize) -> WcolResult<()> {
        let state = self
            .ports
            .get_mut(port)
            .ok_or("a join input port it lacks")?;
        match mem::replace(state, Port::Ended) {
            Port::Waiting => Ok(()),
            Port::Reading(ingress) => ingress.finish_feed(),
            Port::Ended => Err("a join input ended twice".into()),
        }
    }

    /// Write what waits for `port` into `out`: a combine's forwarded rows are read where they
    /// lie in the joined batch.
    pub fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written> {
        let Self {
            output,
            joined,
            computing,
            views: room,
            ..
        } = self;
        let mut views = emptied_views(mem::take(room));
        let written = match (output.needs_rows(port), joined.as_ref()) {
            (true, Some(joined)) => {
                let view = joined.rows.view_with(&mut views);
                with_computed(&view, computing, |view| output.write(port, out, Some(view)))
            }
            _ => output.write(port, out, None),
        };
        *room = emptied_views(views);
        written
    }

    /// The growth it waits on its host for, encoded: room for the rows it holds or their table,
    /// or for the rows its output holds.
    pub fn growth(&self) -> Option<&[u8]> {
        self.room.asking().or_else(|| self.output.growing())
    }

    /// The host granted the growth asked for, or refused it: then the rows it holds spill, or, if
    /// that would not part them, the task fails.
    fn grown(&mut self, ok: bool) -> WcolResult<()> {
        match self.room.asking() {
            None => self.output.grown(ok),
            Some(_) => match (self.room.answer(ok), &mut self.stage) {
                (Ok(()), Stage::Holding(held)) if !held.asked => {
                    self.ask_to_hold();
                    Ok(())
                }
                (Err(_), Stage::Holding(held)) if held.may_spill(&self.spill, &self.room) => {
                    Ok(self.spill.start(mem::take(held).rows)?)
                }
                (answered, _) => answered,
            },
        }
    }

    /// Its spill, once it waits on its host for a run operation.
    pub(crate) fn spilling(&self) -> Option<&RowSpill> {
        Some(&self.spill).filter(|spill| spill.host().op_code() != 0)
    }

    /// Where the bytes of the run read it waits on go.
    pub(crate) fn read_into(&mut self) -> Option<&mut [u8]> {
        self.spill.read_into()
    }

    /// The host has answered the growth it waited on, or run the run operation.
    pub(crate) fn complete(&mut self, ok: bool) -> WcolResult<()> {
        match self.growth() {
            Some(_) => self.grown(ok),
            None => self.spill.complete(ok),
        }
    }

    /// The output ports it writes, as its output stage's.
    pub fn ports(&self) -> u32 {
        self.output.ports()
    }

    /// Take `rows`, arrived on `port`, by their columns' numbers in the joined rows.
    fn take_arrived(&mut self, port: usize, mut rows: OwnedWcolBatch) -> WcolResult<()> {
        let side = &self.sides[self.spill.side()];
        rows.renumber(|from| side.iter().find(|r| r.from == from).map(|r| r.to))?;
        if let Stage::Probing(_) = self.stage {
            self.scopes.rescope(port, &mut rows)?;
        }
        self.take_rows(rows)
    }

    /// Queue `rows` to probe the table, or hold them plain, so rows of every producer's
    /// dictionaries share one batch, and ask for the room they need.
    fn take_rows(&mut self, mut rows: OwnedWcolBatch) -> WcolResult<()> {
        let mask = rows.effective_selection_mask();
        let selected: Vec<usize> = (0..rows.row_count())
            .filter(|&row| mask.is_selected(row))
            .collect();
        let mut views = Vec::new();
        let mut kept = OwnedWcolBatch::empty();
        match &mut self.stage {
            Stage::Probing(_) => {
                let key: Vec<u32> = self.key.iter().map(|pair| pair.probe).collect();
                rows.expand_dicts(&key)?;
                if selected.len() < rows.row_count() {
                    kept.refill_from(&rows.view_with(&mut views), &selected)?;
                    rows = kept;
                }
                self.probes.push_back(rows);
            }
            Stage::Holding(_) if selected.is_empty() => {}
            Stage::Holding(held) => {
                kept.refill_resolved(&rows.view_with(&mut views), &selected)?;
                // Its place in the list, whose room may be twice its length.
                held.bytes += 2 * size_of::<OwnedWcolBatch>()
                    + kept.gather_bytes(|_| true)
                    + selected.len() * SORT_ROW_BYTES;
                held.rows.push(kept);
                self.ask_to_hold();
            }
        }
        Ok(())
    }

    /// Ask for the room the rows it holds need, if that is more than it has.
    fn ask_to_hold(&mut self) {
        let Stage::Holding(held) = &self.stage else {
            return;
        };
        let besides = self.spill.held();
        let holds = held.bytes.saturating_add(besides);
        let holding = Holding {
            held: holds,
            besides,
            room: self.room.bytes(),
            splits: self.spill.splits(),
        };
        match holding.needs() {
            Needs::Nothing => {}
            Needs::Room(bytes) => self.room.ask(bytes),
            Needs::RoomOrSpill(bytes) => self.room.ask_or_spill(bytes, 0),
        }
    }

    /// The rows it holds are all the build rows: build their table, once there is room for it and,
    /// while it copies them into one batch, for them.
    fn build_table(&mut self) -> WcolResult<()> {
        let Stage::Holding(held) = &mut self.stage else {
            return Err("a second table over a probe's build rows".into());
        };
        let rows = 1 + (held.rows.iter().map(OwnedWcolBatch::row_count)).sum::<usize>();
        let bytes: usize = held.rows.iter().map(OwnedWcolBatch::heap_bytes).sum();
        let text = held.rows.iter().map(|rows| key_text(rows, &self.key)).sum();
        let table = table_bytes(rows, self.key.len(), text)
            .saturating_add(bytes)
            .saturating_add(self.spill.held());
        let copying = table.saturating_add(bytes);
        let room = self.room.bytes();
        if !held.asked && copying > room {
            held.asked = true;
            let copied = copying - table.max(room);
            match held.may_spill(&self.spill, &self.room) {
                true => self.room.ask_or_spill(table, copied),
                false => self.room.ask_to_move(table, copied),
            }
            return Ok(());
        }
        let mut chunks = mem::take(held).rows;
        if chunks.is_empty() {
            chunks.push(self.no_rows[BUILD].clone());
        }
        // The NULL row goes with the last chunk: pushed to them all in one batch, it would
        // double that batch's vectors.
        if let Some(last) = chunks.last_mut() {
            last.push_null_row()?;
        }
        let rows = OwnedWcolBatch::concat(&chunks.iter().collect::<Vec<_>>())?;
        drop(chunks);
        let table = BuildTable::new(rows, &self.key, &mut self.build_hashes)?;
        self.stage = Stage::Probing(Box::new(table));
        self.spill.next_part().map(|_| ())
    }

    /// Every row of a side is joined or spilled: go on to the next rows, a part's after the
    /// input's, or, with none left, end the output. Build rows are held; probe rows are as their
    /// build rows were, held to spill or joined with their table.
    fn next_rows(&mut self) -> WcolResult<()> {
        if !self.spill.next_part()? {
            self.ended = true;
            return self.output.end();
        }
        if self.spill.side() == BUILD {
            self.stage = Stage::Holding(Held::default());
        }
        Ok(())
    }

    /// `batch` to probe: each row's key and its hash, none for a key that matches nothing.
    fn start_probe(&mut self, batch: OwnedWcolBatch) -> WcolResult<Option<Probe>> {
        if batch.row_count() == 0 {
            return Ok(None);
        }
        let (keys, hashes) = {
            let mut views = Vec::new();
            let view = batch.view_with(&mut views);
            let parts = self.key.iter().map(|pair| (pair.probe, pair.null_safe));
            let keys = Keys::new(&view, parts)?;
            let rows: Vec<u32> = (0..view.row_count as u32)
                .filter(|&row| keys.present[row as usize])
                .collect();
            let mut hashes = vec![None; view.row_count];
            for (&row, &hash) in rows.iter().zip(self.probe_hashes.hash(&view, &rows)?) {
                hashes[row as usize] = Some(hash);
            }
            (keys, hashes)
        };
        Ok(Some(Probe {
            matched: vec![false; batch.row_count()],
            batch,
            keys,
            hashes,
            pairs: Pairs::default(),
            joined: 0,
            phase: Phase::Pairs { row: 0, at: None },
        }))
    }

    /// The probe's next batch of at most `batch_rows` rows, and as many as [`fitting`] says,
    /// offered to the output: pairs of equal keys while chains remain to walk, then a LEFT, FULL
    /// or ANTI join's probe rows of no match, each with the NULL row. The probe is done once both
    /// are.
    fn join_next(&mut self) -> WcolResult<()> {
        let (Some(probe), Stage::Probing(table)) = (self.probe.as_mut(), &self.stage) else {
            return Err("a probe with no table".into());
        };
        if probe.joined == probe.pairs.probe.len() {
            let exact = self.residual.is_none();
            let (pairs, phase) = match probe.phase {
                Phase::Pairs { row, at } => {
                    probe.pairs(table, self.kind, exact, (row, at), self.batch_rows)
                }
                Phase::Unmatched { row } => probe.unmatched(row, table.null_row(), self.batch_rows),
                Phase::Done => {
                    self.probe = None;
                    return Ok(());
                }
            };
            (probe.pairs, probe.joined, probe.phase) = (pairs, 0, phase);
            if probe.pairs.equal && self.kind == JoinKind::Anti && exact {
                // Nothing of a pair is sent: that it exists is all.
                for &row in &probe.pairs.probe {
                    probe.matched[row] = true;
                }
                probe.joined = probe.pairs.probe.len();
                return Ok(());
            }
            if probe.pairs.probe.is_empty() {
                return Ok(());
            }
        }
        let (mut probe_views, mut build_views) = (Vec::new(), Vec::new());
        let probe_rows = probe.batch.view_with(&mut probe_views);
        let build_rows = table.rows().view_with(&mut build_views);
        let from = probe.joined;
        let next = [&probe.pairs.probe[from..], &probe.pairs.build[from..]];
        let fits = fitting(&[(&probe_rows, next[0]), (&build_rows, next[1])]);
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_from(&probe_rows, &next[0][..fits])?;
        let mut build = OwnedWcolBatch::empty();
        build.refill_from(&build_rows, &next[1][..fits])?;
        rows.append_columns(build)?;
        probe.joined += fits;
        let to_sift = probe.pairs.equal.then_some(from..from + fits);
        self.offer(rows, to_sift)
    }

    /// Every probe row is joined: a FULL join's next build rows of no match, their probe columns
    /// NULL, then, as any other's, the next rows.
    fn finish_probe(&mut self) -> WcolResult<()> {
        let unmatched = match (self.kind, &mut self.stage) {
            (JoinKind::Full, Stage::Probing(table)) => table.take_unmatched(self.batch_rows),
            _ => Vec::new(),
        };
        let (Stage::Probing(table), false) = (&self.stage, unmatched.is_empty()) else {
            return self.next_rows();
        };
        let mut nulls = self.no_rows[1].clone();
        nulls.push_null_row()?;
        let mut views = Vec::new();
        let mut rows = OwnedWcolBatch::empty();
        rows.refill_from(&nulls.view_with(&mut views), &vec![0; unmatched.len()])?;
        let mut views = Vec::new();
        let mut build = OwnedWcolBatch::empty();
        build.refill_from(&table.rows().view_with(&mut views), &unmatched)?;
        rows.append_columns(build)?;
        self.offer(rows, None)
    }

    /// Joined `rows` to the output: those `sift` keeps of them, the probe's pairs `to_sift`, or
    /// all of them without, then those the filter keeps.
    fn offer(&mut self, rows: OwnedWcolBatch, to_sift: Option<Range<usize>>) -> WcolResult<()> {
        let Self {
            kind,
            joined,
            probe,
            stage,
            computing,
            residual,
            filter,
            output,
            views: room,
            ..
        } = self;
        let Joined { rows, kept } = joined.insert(Joined { rows, kept: None });
        let mut views = emptied_views(mem::take(room));
        let view = rows.view_with(&mut views);
        let filled = match computing.as_mut() {
            Some(computing) => computing.fill(&view, None),
            None => Ok(()),
        };
        let offered = filled.and_then(|()| {
            with_computed(&view, computing, |view| {
                if let (Some(pairs), Some(probe), Stage::Probing(table)) = (to_sift, probe, stage) {
                    let pairs = [&probe.pairs.probe[pairs.clone()], &probe.pairs.build[pairs]];
                    let matched = [&mut probe.matched[..], &mut table.matched[..]];
                    *kept = sift(*kind, pairs, residual.as_mut(), matched, view)?;
                }
                match filter {
                    None => output.take(view, kept.as_deref()),
                    Some(filter) => {
                        let selected = filter.select(view, kept.as_deref())?;
                        output.take(view, Some(selected))
                    }
                }
            })
        });
        *room = emptied_views(views);
        offered
    }

    /// The joined batch the output stopped in to it again, by the same mask.
    fn resume(&mut self) -> WcolResult<()> {
        let Self {
            joined,
            computing,
            filter,
            output,
            views: room,
            ..
        } = self;
        let Joined { rows, kept } = joined.as_ref().ok_or("no joined batch to go on in")?;
        let mut views = emptied_views(mem::take(room));
        let view = rows.view_with(&mut views);
        let mask = match filter {
            Some(filter) => Some(filter.mask()),
            None => kept.as_deref(),
        };
        let resumed = with_computed(&view, computing, |view| output.resume(view, mask));
        *room = emptied_views(views);
        resumed
    }
}

/// Which of `view`'s rows, each the pair of a `probe` and a `build` row, a join of `kind` keeps
/// (mask words; all without): of those the residual passes, every one (INNER, LEFT, FULL), each
/// probe row's first (SEMI) or none (ANTI). Both rows of a pair it passes are `matched`, the
/// probe batch's and the table's.
fn sift(
    kind: JoinKind,
    [probe, build]: [&[usize]; 2],
    residual: Option<&mut BatchFilter>,
    [matched, build_matched]: [&mut [bool]; 2],
    view: &WcolBatch<'_>,
) -> WcolResult<Option<Vec<u32>>> {
    if kind == JoinKind::Inner && residual.is_none() {
        return Ok(None);
    }
    let passed = match residual {
        Some(residual) => Some(residual.select(view, None)?),
        None => None,
    };
    let mut kept = vec![0u32; words_for(probe.len())];
    for (pair, (&row, &build)) in probe.iter().zip(build).enumerate() {
        if passed.is_some_and(|passed| !is_set(passed, pair)) {
            continue;
        }
        let keep = match kind {
            JoinKind::Inner | JoinKind::Left | JoinKind::Full => true,
            JoinKind::Semi => !matched[row],
            JoinKind::Anti => false,
        };
        matched[row] = true;
        build_matched[build] = true;
        if keep {
            kept[pair / 32] |= 1 << (pair % 32);
        }
    }
    Ok(Some(kept))
}

/// The batch kernel's filter of `predicates` over `catalog`'s columns, none for none.
fn predicates(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
    batch_rows: usize,
) -> WcolResult<Option<BatchFilter>> {
    let filter = match predicates.is_empty() {
        true => None,
        false => BatchFilter::from_predicates(predicates, catalog, batch_rows)?,
    };
    if !predicates.is_empty() && filter.is_none() {
        return Err("a join's predicates the batch kernel does not run".into());
    }
    Ok(filter)
}

/// Whether `computed` computes column `id`.
fn computes(computed: &[Computed], id: u32) -> bool {
    computed.iter().any(|column| column.id == id)
}

/// Everything a join task of `program` holds before it asks its host for more, the floor a
/// host reserves, with its pool's `outputs` slots: those and output stage ([`output_bytes`]),
/// its columns computed over a joined batch ([`Computing::bytes_for`]), its filter's, an input
/// slot's rows, however many batches they are, and a joined batch of `batch_rows` rows, its row
/// hashes, the build rows and table it starts with, its spill's blocks, and the program itself.
pub fn task_bytes(
    program: &JoinProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::past_memory("the join's floor is larger than memory");
    let batch_rows = (program.batch_rows as usize).max(1);
    // A joined batch holds what both sides send and what the join computes over it.
    let sent: usize = program.sides.iter().map(Vec::len).sum();
    let columns = sent + program.computed.len();
    let has_text = (program.sides.iter().flatten())
        .filter_map(|column| program.catalog.get(column.to as usize))
        .any(|column| column.kind == ColumnKind::Text);
    let limits = COMPUTED_LIMITS(batch_rows);
    let output = output_bytes(
        &program.output,
        &program.catalog,
        batch_rows,
        limits.text_bytes,
        slots,
    )?;
    let filter = |predicates: &[Predicate]| match predicates.is_empty() {
        true => 0,
        false => BatchFilter::bytes_for(predicates, batch_rows, limits.dictionary_bytes / 4),
    };
    let held = [
        slots.output.checked_mul(outputs),
        Some(output),
        Some(Computing::bytes_for(&program.computed, limits)),
        Some(filter(&program.filter) + filter(&program.residual)),
        // Its kept mask, a probe batch's matched flags and a batch's pairs' probe rows.
        Some(words_for(batch_rows) * size_of::<u32>() + batch_rows * (1 + size_of::<usize>())),
        // A probe batch's keys, a text part's bytes within its rows'.
        Some(batch_rows * (program.keys.len() * KEY_PART_BYTES + size_of::<usize>() + 1)),
        // The rows of the one slot it reads at a time, decoded, and copied once as it takes
        // them; then a joined batch.
        slots.decoded_input().and_then(|rows| rows.checked_mul(2)),
        rows_bytes(1, batch_rows, columns),
        Some(if has_text { JOINED_TEXT_BYTES } else { 0 }),
        Some(2 * batch_rows * combine::ROW_HASH_BYTES),
        Some(BUILD_FLOOR_BYTES + row_spill::FLOOR_BYTES),
        Some(size_of_val(program) + program.catalog.len() * size_of::<CatalogColumn>()),
    ];
    held.into_iter()
        .try_fold(0usize, |sum, bytes| sum.checked_add(bytes?))
        .ok_or_else(too_large)
}

/// Whether each of `ports` has ended.
fn ended(ports: &[Port]) -> bool {
    ports.iter().all(|port| matches!(port, Port::Ended))
}
