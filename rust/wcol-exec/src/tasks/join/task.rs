//! The join task (`Driver::Join`): one partition of a hash join. It reads its build ports'
//! row frames to their ends, holding the rows plain, builds its table over them, then reads
//! its probe ports, pairing each probe batch's rows with the build rows of an equal key. Each
//! batch of pairs, the probe row's columns then the build row's, is sifted by the residual and
//! the join's kind ([`Sift`](sending::Sift)); one that keeps probe rows of no match then
//! sends each, paired with the table's NULL row, and one that keeps build rows of none sends each
//! once its probe side ends, its probe columns NULL, but one whose key matches nothing as it comes:
//! it is never held. What the join keeps passes the program's filter and goes to the same output
//! stage a scan ends in ([`Output`]). No I/O: [`JoinTask::step`] says what it
//! needs, and its host feeds or drains a port and calls again. While it reads the build side its
//! probe ports' slots stay full, which holds the probe producers back.
//!
//! Build rows its host has no room for spill ([`RowSpill`]) in parts by their key's hash, and once
//! some have, so do the rest and the probe rows. Rows of an equal key are in one part, so the task
//! then joins a part at a time as it does its input: reads the build rows back, builds a table
//! over them, or splits the part again if they still do not fit, and reads the probe rows. Of a
//! part it builds the smaller side ([`First`]), whichever the program says, where its kind keeps
//! the same rows so: no split parts the rows of one key, but then only one side's need fit.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;

use wcol_data::catalog::{CatalogColumn, ColumnKind};
use wcol_data::error::WcolResult;
use wcol_data::mask::words_for;
use wcol_data::{OwnedWcolBatch, RowBatchWcsIngress};
use wcol_predicate::Predicate;

use super::program::{JoinKind, JoinProgram, KeyPair, Renamed, Sides};
use super::table::{
    key_text, no_rows, parted_by_match, table_bytes, with_text_ids, BuildTable, JOINED_TEXT_BYTES,
    KEY_PART_BYTES,
};
use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::kernels::sort::SORT_ROW_BYTES;
use crate::program::compute::Computed;
use crate::tasks::finalise::Scopes;
use crate::tasks::output::combine::{self, RowHashes};
use crate::tasks::output::{
    output_bytes, rows_bytes, OpenError, Output, Sizes, TaskFilter, Written,
};
use crate::tasks::row_spill::{self, First, Holding, Needs, RowSpill, Step};
use crate::tasks::scan::task::ScanTaskError;
use crate::transport::port_budget::Slots;
use crate::transport::spill::{Grant, GrowPlan, HostAnswer, Room, RunParts};
use probe::Probe;
use sending::Sending;

mod probe;
mod sending;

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
    /// The side of [`RowSpill`]'s whose rows its table holds: `kind`, `key`, `no_rows` and the
    /// hashes are by it ([`Self::swap_sides`]).
    built: usize,
    kind: JoinKind,
    key: Vec<KeyPair>,
    /// Each side's columns as they arrive, numbered in the joined rows.
    sides: Sides<Vec<Renamed>>,
    batch_rows: usize,
    build_ports: usize,
    ports: Vec<Port>,
    /// Its rows take scopes of their own: producers number theirs alike, and each side's
    /// columns are renumbered its own way.
    scopes: Scopes,
    stage: Stage,
    /// Its rows its host has no room for, build side then probe side.
    spill: RowSpill,
    /// Each side's columns, no rows: its table's rows if no build row arrives, and what
    /// build rows of no match have NULL.
    no_rows: Sides<OwnedWcolBatch>,
    /// The build side's columns that go to the output and nowhere else ([`only_sent`]).
    only_sent: Vec<u32>,
    build_hashes: RowHashes,
    probe_hashes: RowHashes,
    /// Build rows that match nothing and are yet to be sent, from a row on: of the last slot or
    /// block read, whose room they take.
    unmatched: VecDeque<(OwnedWcolBatch, usize)>,
    sending: Sending,
    /// What the rows it holds, its table and its spill may take, which grows as its host grants
    /// it.
    room: Room,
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
    /// Joins them: they are probe rows.
    Probing(Box<Probing>),
    /// Every row is joined or sent: only the output's bytes are left to take.
    Ended,
    /// Its last bytes have gone.
    Finished,
}

struct Probing {
    /// The build rows' table.
    table: BuildTable,
    /// Probe batches decoded and not yet joined: those of the last slot read.
    probes: VecDeque<OwnedWcolBatch>,
    /// The batch being joined.
    probe: Option<Probe>,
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

/// The number of the program's build side to its spill; the probe side's follows.
const BUILD: usize = 0;

/// What a join gives the columns it computes: its joined batches, of the probe side's
/// dictionaries and the build side's plain text, which it keeps so for them ([`only_sent`]).
const COMPUTED_LIMITS: fn(usize) -> Limits = |batch_rows| Limits {
    batch_rows,
    dictionary_bytes: 1 << 20,
    text_bytes: JOINED_TEXT_BYTES,
};

/// The build rows and table a join holds before it asks its host for more: a floor's.
const BUILD_FLOOR_BYTES: usize = 256 << 10;
/// What it needs past its floor for a run of the rows it may spill.
pub const RUN_BYTES: usize = row_spill::RUN_BYTES;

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
            OpenError::Combine(why) => why.into(),
            OpenError::Rows(why) | OpenError::Floor(why) => why,
        })?;
        let filter = predicates(&program.filter, catalog, batch_rows)?;
        let residual = predicates(&program.residual, catalog, batch_rows)?;
        let computing = match program.computed.is_empty() {
            true => None,
            false => {
                let read = |id: u32| !computes(&program.computed, id);
                let limits = COMPUTED_LIMITS(batch_rows);
                Some(Box::new(Computing::staged(
                    &program.computed,
                    &[&program.residual, &program.filter],
                    catalog,
                    read,
                    limits,
                )?))
            }
        };
        let no_rows = Sides {
            build: no_rows(&program.sides.build, catalog)?,
            probe: no_rows(&program.sides.probe, catalog)?,
        };
        let first = match program.kind.sides_swapped() {
            Some(_) => First::Smaller,
            None => First::Given,
        };
        Ok(Self {
            built: BUILD,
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
            spill: RowSpill::new(vec![build_key, probe_key], first, run_parts),
            no_rows,
            only_sent: only_sent(program),
            unmatched: VecDeque::new(),
            sending: Sending::new(output, computing, residual, filter),
            room: Room::new(BUILD_FLOOR_BYTES + row_spill::FLOOR_BYTES),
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
        if let Some(port) = self.sending.output.pending_port() {
            return Ok(JoinAction::Write { port });
        }
        if self.growth().is_some() || self.spilling().is_some() {
            return Ok(JoinAction::Host);
        }
        if self.spill.write()? {
            return Ok(JoinAction::Progress);
        }
        if self.sending.go_on()? || self.send_unmatched()? {
            return Ok(JoinAction::Progress);
        }
        match &mut self.stage {
            Stage::Ended | Stage::Finished => {
                self.stage = Stage::Finished;
                return Ok(JoinAction::Finished);
            }
            Stage::Probing(probing) if probing.probe.is_some() => {
                return self.join_next().map(|()| JoinAction::Progress);
            }
            Stage::Probing(probing) => {
                if let Some(batch) = probing.probes.pop_front() {
                    probing.probe = Probe::start(&self.key, &mut self.probe_hashes, batch)?;
                    return Ok(JoinAction::Progress);
                }
            }
            Stage::Holding(_) => {}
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
            (Step::Send, Stage::Ended | Stage::Finished) => {
                return Err("a join's rows past its end".into())
            }
        }
        Ok(JoinAction::Progress)
    }

    /// Whether its last bytes have gone ([`JoinAction::Finished`]).
    pub(crate) fn finished(&self) -> bool {
        matches!(self.stage, Stage::Finished)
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

    /// Write what waits for `port` into `out`.
    pub fn write(&mut self, port: u32, out: &mut [u8]) -> WcolResult<Written> {
        self.sending.write(port, out)
    }

    /// The growth it waits on its host for: room for the rows it holds or their table,
    /// or for the rows its output holds.
    pub fn growth(&self) -> Option<GrowPlan> {
        self.room.asking().or_else(|| self.sending.output.growing())
    }

    /// The host granted the growth asked for, or refused it: then the rows it holds spill, or, if
    /// that would not part them, the task fails.
    fn grown(&mut self, grant: Grant) -> WcolResult<()> {
        match self.room.asking() {
            None => self.sending.output.grown(grant),
            Some(_) => match (self.room.answer(grant), &mut self.stage) {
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
        Some(&self.spill).filter(|spill| spill.host().waits())
    }

    pub(crate) fn spill_mut(&mut self) -> &mut RowSpill {
        &mut self.spill
    }

    /// The host has answered the growth it waited on, or run the run operation.
    pub(crate) fn complete(&mut self, answer: HostAnswer) -> WcolResult<()> {
        match answer {
            HostAnswer::Growth(grant) => self.grown(grant),
            HostAnswer::Run(ran) => self.spill.complete(ran),
        }
    }

    /// The output ports it writes, as its output stage's.
    pub fn ports(&self) -> u32 {
        self.sending.output.ports()
    }

    /// Take `rows`, arrived on `port`, by their columns' numbers in the joined rows.
    fn take_arrived(&mut self, port: usize, mut rows: OwnedWcolBatch) -> WcolResult<()> {
        let side = match self.spill.side() {
            BUILD => &self.sides.build,
            _ => &self.sides.probe,
        };
        let scope = self.scopes.leaving(port, rows.dict_scope())?;
        rows.renumber(scope, |from| {
            side.iter().find(|r| r.from == from).map(|r| r.to)
        })?;
        self.take_rows(rows)
    }

    /// Queue `rows` to probe the table, or hold them plain, so rows of every producer's
    /// dictionaries share one batch, and ask for the room they need. Build rows that match nothing
    /// are not held: those the join keeps are sent next.
    fn take_rows(&mut self, mut rows: OwnedWcolBatch) -> WcolResult<()> {
        let builds = self.spill.side() == self.built;
        match &mut self.stage {
            Stage::Probing(probing) => {
                let key: Vec<u32> = self.key.iter().map(|pair| pair.probe).collect();
                rows.expand_dicts(&key)?;
                probing.probes.push_back(rows);
            }
            Stage::Ended | Stage::Finished => return Err("a join's rows past its end".into()),
            Stage::Holding(_) if rows.row_count() == 0 => {}
            Stage::Holding(held) => {
                let mut views = Vec::new();
                let view = rows.view_with(&mut views);
                let (matching, unmatched) = match builds && self.kind.keeps_build() {
                    true => parted_by_match(&view, &self.key),
                    false => ((0..view.row_count).collect(), Vec::new()),
                };
                if !unmatched.is_empty() {
                    let mut alone = OwnedWcolBatch::empty();
                    alone.refill_resolved(&view, &unmatched)?;
                    self.unmatched.push_back((alone, 0));
                }
                if matching.is_empty() {
                    return Ok(());
                }
                let mut kept = OwnedWcolBatch::empty();
                kept.refill_resolved(&view, &matching)?;
                // Its place in the list, whose room may be twice its length.
                held.bytes += 2 * size_of::<OwnedWcolBatch>()
                    + kept.gather_bytes(|_| true)
                    + kept.row_count() * SORT_ROW_BYTES;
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
            chunks.push(self.no_rows.build.clone());
        }
        // The NULL row goes with the last chunk: pushed to them all in one batch, it would
        // double that batch's vectors.
        if let Some(last) = chunks.last_mut() {
            last.push_null_row();
        }
        let rows = OwnedWcolBatch::concat(&chunks.iter().collect::<Vec<_>>())?;
        drop(chunks);
        // A second part's table would have dictionaries of its own for the same scopes.
        let rows = match self.spill.any() {
            true => rows,
            false => with_text_ids(rows, &self.only_sent)?,
        };
        let table = BuildTable::new(rows, &self.key, &mut self.build_hashes)?;
        self.stage = Stage::Probing(Box::new(Probing {
            table,
            probes: VecDeque::new(),
            probe: None,
        }));
        self.spill.next_part().map(|_| ())
    }

    /// Every row of a side is joined or spilled: go on to the next rows, a part's after the
    /// input's, or, with none left, end the output. Build rows are held; probe rows are as their
    /// build rows were, held to spill or joined with their table.
    fn next_rows(&mut self) -> WcolResult<()> {
        if !self.spill.next_part()? {
            self.stage = Stage::Ended;
            return self.sending.output.end();
        }
        let first = self.spill.first_side();
        if self.spill.side() == first {
            if first != self.built {
                self.swap_sides()?;
            }
            self.stage = Stage::Holding(Held::default());
        }
        Ok(())
    }

    /// Hold the other side's rows in the table from now on, and probe it with this one's.
    fn swap_sides(&mut self) -> WcolResult<()> {
        let swapped = self.kind.sides_swapped();
        self.kind = swapped.ok_or("a join whose sides cannot be swapped")?;
        self.built = self.spill.first_side();
        for pair in &mut self.key {
            mem::swap(&mut pair.build, &mut pair.probe);
        }
        mem::swap(&mut self.no_rows.build, &mut self.no_rows.probe);
        mem::swap(&mut self.build_hashes, &mut self.probe_hashes);
        Ok(())
    }
}

/// The filter of `predicates` over `catalog`'s columns, none for none.
fn predicates(
    predicates: &[Predicate],
    catalog: &[CatalogColumn],
    batch_rows: usize,
) -> WcolResult<Option<TaskFilter>> {
    let filter = match predicates.is_empty() {
        true => None,
        false => BatchFilter::from_predicates(predicates, catalog, batch_rows)?,
    };
    if !predicates.is_empty() && filter.is_none() {
        return Err("a join's predicates the batch kernel does not run".into());
    }
    Ok(filter.map(|filter| TaskFilter::new(filter, batch_rows)))
}

/// The columns of `program`'s build side that only its output reads. Those a key, a predicate or a
/// computed column reads stay plain: a kernel works out each entry of a dictionary again in each
/// scope, though the scope's rows have few of them.
fn only_sent(program: &JoinProgram) -> Vec<u32> {
    let keys = program.keys.iter().map(|pair| pair.build);
    let tested = (program.residual.iter().chain(&program.filter)).flat_map(Predicate::columns);
    let computed = (program.computed.iter()).flat_map(|column| column.expr.inputs());
    let read: Vec<u32> = keys.chain(tested).chain(computed).collect();
    let build = program.sides.build.iter().map(|column| column.to);
    build.filter(|column| !read.contains(column)).collect()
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
    let Sides { build, probe } = &program.sides;
    let columns = build.len() + probe.len() + program.computed.len();
    let has_text = (build.iter().chain(probe))
        .filter_map(|column| program.catalog.get(column.to as usize))
        .any(|column| column.kind() == ColumnKind::Text);
    let limits = COMPUTED_LIMITS(batch_rows);
    let output = output_bytes(
        &program.output,
        &program.catalog,
        batch_rows,
        limits.text_bytes,
        slots,
    )
    .map_err(ScanTaskError::output)?;
    let filter = |predicates: &[Predicate]| match predicates.is_empty() {
        true => 0,
        false => TaskFilter::bytes_for(predicates, batch_rows, limits.dictionary_bytes / 4),
    };
    let held = [
        slots.output.checked_mul(outputs),
        Some(output),
        Some(Computing::bytes_for(
            &program.computed,
            &program.catalog,
            limits,
        )),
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
