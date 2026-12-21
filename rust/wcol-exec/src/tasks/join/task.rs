//! The join task (`Driver::Join`): one partition of a hash join. It reads its build ports'
//! row frames to their ends, holding the rows plain, builds its table over them, then reads
//! its probe ports, pairing each probe batch's rows with the build rows of an equal key. Each
//! batch of pairs, the probe row's columns then the build row's, is sifted by the residual and
//! the join's kind (`sift`); a LEFT or ANTI join then sends each probe row no pair matched,
//! paired with the table's NULL row. What it keeps passes the program's filter and goes to the
//! same output stage a scan ends in ([`Output`]). No I/O: [`JoinTask::step`] says
//! what it needs, and its host feeds or drains a port and calls again. While it reads the
//! build side its probe ports' slots stay full, which holds the probe producers back.

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;

use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::mask::{is_set, words_for};
use wcol_data::{emptied_views, OwnedWcolBatch, RowBatchWcsIngress, WcolBatch, WcolColumn};
use wcol_predicate::Predicate;

use super::program::{JoinKind, JoinProgram, KeyPair, Renamed};
use super::table::{no_rows, table_bytes, BuildTable, Keys, KEY_PART_BYTES};
use crate::kernels::compute::{Computing, Limits};
use crate::kernels::filter::BatchFilter;
use crate::program::compute::Computed;
use crate::tasks::finalise::Scopes;
use crate::tasks::output::{with_computed, OpenError, Output};
use crate::tasks::scan::combine::{self, RowHashes};
use crate::tasks::scan::task::{output_bytes, rows_bytes, ScanTaskError, Written};
use crate::transport::port_budget::Slots;
use crate::transport::spill::Room;

/// What the task needs of its host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinAction {
    /// Bytes wait for `port`: take them with [`JoinTask::write`].
    Write { port: u32 },
    /// The task did work and can do more.
    Progress,
    /// The next bytes, or end, of one of [`JoinTask::input_ports`].
    Input,
    /// Nothing can be done until the host answers the growth it asks for
    /// ([`JoinTask::growth`]).
    Grow,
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
    build: Build,
    /// The build side's columns, no rows: its table's rows if no build row arrives.
    no_rows: OwnedWcolBatch,
    /// Probe batches decoded and not yet joined: those of the last slot read.
    probes: VecDeque<OwnedWcolBatch>,
    probe: Option<Probe>,
    /// The joined batch lent to the output, which it may stop in and go on in.
    joined: Option<OwnedWcolBatch>,
    /// The probe row of each of `joined`'s rows while they are pairs `sift` has yet to sift;
    /// `None` for rows kept whole: probe rows of no match.
    paired: Option<Vec<usize>>,
    /// The rows of `joined` the output took (mask words; all without), to go on by.
    kept: Option<Vec<u32>>,
    build_hashes: RowHashes,
    probe_hashes: RowHashes,
    computing: Option<Box<Computing>>,
    residual: Option<BatchFilter>,
    filter: Option<BatchFilter>,
    output: Output,
    /// What its build rows and table may take, which grows as its host grants it.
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

/// The build side: its rows as they arrive, then its table.
enum Build {
    Rows(Vec<OwnedWcolBatch>),
    Table(BuildTable),
}

/// A probe batch being joined: each row's key and hash, where its chain walk stopped, and
/// which rows a pair has matched.
struct Probe {
    batch: OwnedWcolBatch,
    keys: Keys,
    /// Each row's hash; `None` for a key that matches nothing.
    hashes: Vec<Option<u64>>,
    row: usize,
    /// The row's chain position to go on from; `None` before its chain starts.
    at: Option<u32>,
    matched: Vec<bool>,
    /// Once every chain is walked, the next row to send if no pair matched it: a LEFT or
    /// ANTI join's.
    unmatched: Option<usize>,
}

impl Probe {
    fn next_row(&mut self) {
        self.row += 1;
        self.at = None;
    }
}

/// What a join gives the columns it computes: its joined batches, of the probe side's
/// dictionaries and the build side's plain text.
const COMPUTED_LIMITS: fn(usize) -> Limits = |batch_rows| Limits {
    batch_rows,
    dictionary_bytes: 1 << 20,
    text_bytes: 1 << 20,
};

/// The build rows and table a join holds before it asks its host for more: a floor's.
const BUILD_FLOOR_BYTES: usize = 256 << 10;

// A worker thread of the native host may run the task next (`docs/native-host.md`).
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<JoinTask>();
};

impl JoinTask {
    /// Open `program`, its output ports' slots `slot_bytes` each.
    pub fn open(program: &JoinProgram, slot_bytes: usize) -> WcolResult<Self> {
        let key = program.keys()?.to_vec();
        let parts = |side: fn(&KeyPair) -> u32| key.iter().map(side).collect::<Vec<_>>();
        let catalog = &program.catalog;
        let batch_rows = (program.batch_rows as usize).max(1);
        let output = Output::open(&program.output, catalog, slot_bytes, batch_rows, 0, None)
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
            build_hashes: RowHashes::new(&parts(|pair| pair.build), catalog)?,
            probe_hashes: RowHashes::new(&parts(|pair| pair.probe), catalog)?,
            key,
            sides: program.sides.clone(),
            batch_rows,
            build_ports: program.build_ports as usize,
            ports: (0..program.input_ports()).map(|_| Port::Waiting).collect(),
            scopes: Scopes::default(),
            build: Build::Rows(Vec::new()),
            no_rows: no_rows(&program.sides[0], catalog),
            probes: VecDeque::new(),
            probe: None,
            joined: None,
            paired: None,
            kept: None,
            computing,
            residual,
            filter,
            output,
            room: Room::new(BUILD_FLOOR_BYTES),
            ended: false,
            views: Vec::new(),
        })
    }

    /// The ports it reads now: its build side's until each has ended, then its probe side's.
    pub fn input_ports(&self) -> Range<usize> {
        match self.build {
            Build::Rows(_) => 0..self.build_ports,
            Build::Table(_) => self.build_ports..self.ports.len(),
        }
    }

    /// Make one step: output waiting for a port goes first, then a joined batch the output
    /// stopped in, then the next joined batch.
    pub fn step(&mut self) -> WcolResult<JoinAction> {
        if let Some(port) = self.output.pending_port() {
            return Ok(JoinAction::Write { port });
        }
        if self.growth().is_some() {
            return Ok(JoinAction::Grow);
        }
        if self.output.holding() {
            self.offer(true)?;
            return Ok(JoinAction::Progress);
        }
        if self.ended {
            return Ok(JoinAction::Finished);
        }
        if let Build::Rows(chunks) = &mut self.build {
            if !ended(&self.ports[..self.build_ports]) {
                return Ok(JoinAction::Input);
            }
            // Room for the rows copied once more and the table over them, before either.
            let held: usize = chunks.iter().map(OwnedWcolBatch::heap_bytes).sum();
            let rows: usize = chunks.iter().map(OwnedWcolBatch::row_count).sum();
            let table = table_bytes(rows, self.key.len(), held);
            let needs = held.saturating_mul(2).saturating_add(table);
            if needs > self.room.bytes() {
                self.room.ask(needs);
                return Ok(JoinAction::Grow);
            }
            let mut chunks = mem::take(chunks);
            if chunks.is_empty() {
                chunks.push(mem::take(&mut self.no_rows));
            }
            let rows = OwnedWcolBatch::concat(&chunks.iter().collect::<Vec<_>>())?;
            drop(chunks);
            let table = BuildTable::new(rows, &self.key, &mut self.build_hashes)?;
            self.build = Build::Table(table);
            return Ok(JoinAction::Progress);
        }
        if self.probe.is_some() {
            return self.join_next().map(|()| JoinAction::Progress);
        }
        if let Some(batch) = self.probes.pop_front() {
            self.probe = self.start_probe(batch)?;
            return Ok(JoinAction::Progress);
        }
        if ended(&self.ports[self.build_ports..]) {
            self.output.end()?;
            self.ended = true;
            return Ok(JoinAction::Progress);
        }
        Ok(JoinAction::Input)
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
            self.take_rows(port, rows)?;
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
                let view = joined.view_with(&mut views);
                with_computed(&view, computing, |view| output.write(port, out, Some(view)))
            }
            _ => output.write(port, out, None),
        };
        *room = emptied_views(views);
        written
    }

    /// The growth it waits on its host for, encoded: room for its build rows and table, or
    /// for the rows its output holds.
    pub fn growth(&self) -> Option<&[u8]> {
        self.room.asking().or_else(|| self.output.growing())
    }

    /// The host granted the growth asked for, or refused it, which fails the task.
    pub fn grown(&mut self, ok: bool) -> WcolResult<()> {
        match self.room.asking() {
            Some(_) => Ok(self.room.answer(ok)?),
            None => self.output.grown(ok),
        }
    }

    /// The output ports it writes, as its output stage's.
    pub fn ports(&self) -> u32 {
        self.output.ports()
    }

    /// Hold build `rows` plain, or queue probe `rows`, arrived on `port`.
    fn take_rows(&mut self, port: usize, mut rows: OwnedWcolBatch) -> WcolResult<()> {
        let side = &self.sides[usize::from(port >= self.build_ports)];
        rows.renumber(|from| side.iter().find(|r| r.from == from).map(|r| r.to))?;
        let mask = rows.effective_selection_mask();
        let selected: Vec<usize> = (0..rows.row_count())
            .filter(|&row| mask.is_selected(row))
            .collect();
        if port >= self.build_ports {
            self.scopes.rescope(port, &mut rows)?;
            let key: Vec<u32> = self.key.iter().map(|pair| pair.probe).collect();
            rows.expand_dicts(&key)?;
            if selected.len() < rows.row_count() {
                let mut views = Vec::new();
                let mut kept = OwnedWcolBatch::empty();
                kept.refill_from(&rows.view_with(&mut views), &selected)?;
                rows = kept;
            }
            self.probes.push_back(rows);
            return Ok(());
        }
        let Build::Rows(chunks) = &mut self.build else {
            return Err("build rows after the build ended".into());
        };
        // Plain, so build rows of every producer's dictionaries share one batch.
        let mut views = Vec::new();
        let mut plain = OwnedWcolBatch::empty();
        plain.refill_resolved(&rows.view_with(&mut views), &selected)?;
        chunks.push(plain);
        let held: usize = chunks.iter().map(OwnedWcolBatch::heap_bytes).sum();
        if held > self.room.bytes() {
            self.room.ask(held);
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
            row: 0,
            at: None,
            unmatched: None,
        }))
    }

    /// The probe's next batch of at most `batch_rows` rows, offered to the output: pairs of
    /// equal keys while chains remain to walk, then a LEFT or ANTI join's probe rows of no
    /// match, each with the NULL row. The probe is done once both are.
    fn join_next(&mut self) -> WcolResult<()> {
        let (Some(probe), Build::Table(table)) = (self.probe.as_mut(), &self.build) else {
            return Err("a probe with no table".into());
        };
        let rows = probe.batch.row_count();
        let once = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
        let (mut probe_rows, mut build_rows) = (Vec::new(), Vec::new());
        let paired = probe.unmatched.is_none();
        match probe.unmatched.as_mut() {
            None => {
                while probe.row < rows && probe_rows.len() < self.batch_rows {
                    let row = probe.row;
                    let hash = match probe.hashes[row] {
                        Some(hash) if !(once && probe.matched[row]) => hash,
                        _ => {
                            probe.next_row();
                            continue;
                        }
                    };
                    let at = probe.at.unwrap_or_else(|| table.start(hash));
                    let Some((build, after)) = table.next_match(at, hash, probe.keys.get(row))
                    else {
                        probe.next_row();
                        continue;
                    };
                    probe_rows.push(row);
                    build_rows.push(build as usize);
                    probe.at = Some(after);
                    // Without a residual every pair matches: one is all SEMI and ANTI need.
                    if once && self.residual.is_none() {
                        probe.next_row();
                    }
                }
                if probe.row >= rows && matches!(self.kind, JoinKind::Left | JoinKind::Anti) {
                    probe.unmatched = Some(0);
                }
            }
            Some(next) => {
                while *next < rows && probe_rows.len() < self.batch_rows {
                    if !probe.matched[*next] {
                        probe_rows.push(*next);
                        build_rows.push(table.null_row());
                    }
                    *next += 1;
                }
            }
        }
        let done = probe
            .unmatched
            .map_or(probe.row >= rows, |next| next >= rows);
        if probe_rows.is_empty() {
        } else if paired && self.kind == JoinKind::Anti && self.residual.is_none() {
            // Nothing of a pair is sent: that it exists is all.
            probe_rows.iter().for_each(|&row| probe.matched[row] = true);
        } else {
            let mut views = Vec::new();
            let mut joined = OwnedWcolBatch::empty();
            joined.refill_from(&probe.batch.view_with(&mut views), &probe_rows)?;
            let mut views = Vec::new();
            let mut build = OwnedWcolBatch::empty();
            build.refill_from(&table.rows().view_with(&mut views), &build_rows)?;
            joined.append_columns(build)?;
            self.joined = Some(joined);
            self.paired = paired.then_some(probe_rows);
            self.offer(false)?;
        }
        if done {
            self.probe = None;
        }
        Ok(())
    }

    /// The joined batch to the output: the rows `sift` keeps of its pairs (all of rows kept
    /// whole), then those the filter keeps, which it marks once (`resume`: again, by the same
    /// mask, where the output stopped in it).
    fn offer(&mut self, resume: bool) -> WcolResult<()> {
        let Self {
            kind,
            joined,
            paired,
            kept,
            probe,
            computing,
            residual,
            filter,
            output,
            views: room,
            ..
        } = self;
        let joined = joined.as_ref().ok_or("no joined batch to offer")?;
        let mut views = emptied_views(mem::take(room));
        let view = joined.view_with(&mut views);
        let filled = match (computing.as_mut(), resume) {
            (Some(computing), false) => computing.fill(&view, None),
            _ => Ok(()),
        };
        let offered = filled.map_err(WcolError::from).and_then(|()| {
            with_computed(&view, computing, |view| {
                if !resume {
                    *kept = match (paired.as_deref(), probe.as_mut()) {
                        (Some(rows), Some(probe)) => {
                            sift(*kind, rows, residual.as_mut(), &mut probe.matched, view)?
                        }
                        _ => None,
                    };
                }
                let kept = kept.as_deref();
                match (filter, resume) {
                    (None, false) => output.take(view, kept),
                    (None, true) => output.resume(view, kept),
                    (Some(filter), false) => match filter.select(view, kept) {
                        Ok(selected) => output.take(view, Some(selected)),
                        Err(why) => Err(why.into()),
                    },
                    (Some(filter), true) => output.resume(view, Some(filter.mask())),
                }
            })
        });
        *room = emptied_views(views);
        offered
    }
}

/// Which of `view`'s pairs, of probe rows `rows`, a join of `kind` keeps (mask words; all
/// without): of those the residual passes, every one (INNER, LEFT), each probe row's first
/// (SEMI) or none (ANTI). A probe row of a pair it passes is matched.
fn sift(
    kind: JoinKind,
    rows: &[usize],
    residual: Option<&mut BatchFilter>,
    matched: &mut [bool],
    view: &WcolBatch<'_>,
) -> WcolResult<Option<Vec<u32>>> {
    if kind == JoinKind::Inner && residual.is_none() {
        return Ok(None);
    }
    let passed = match residual {
        Some(residual) => Some(residual.select(view, None)?),
        None => None,
    };
    let mut kept = vec![0u32; words_for(rows.len())];
    for (pair, &row) in rows.iter().enumerate() {
        if passed.is_some_and(|passed| !is_set(passed, pair)) {
            continue;
        }
        let keep = match kind {
            JoinKind::Inner | JoinKind::Left => true,
            JoinKind::Semi => !matched[row],
            JoinKind::Anti => false,
        };
        matched[row] = true;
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
/// its columns computed over a joined batch ([`Computing::bytes_for`]), its filter's, a probe
/// batch and a joined batch of `batch_rows` rows, its row hashes, the build rows and table it
/// starts with, and the program itself.
pub fn task_bytes(
    program: &JoinProgram,
    slots: Slots,
    outputs: usize,
) -> Result<usize, ScanTaskError> {
    let too_large = || ScanTaskError::open("the join's floor is larger than memory");
    let batch_rows = (program.batch_rows as usize).max(1);
    // A joined batch holds what both sides send and what the join computes over it.
    let sent: usize = program.sides.iter().map(Vec::len).sum();
    let columns = sent + program.computed.len();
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
        rows_bytes(2, 2 * batch_rows, columns),
        Some(2 * batch_rows * combine::ROW_HASH_BYTES),
        Some(BUILD_FLOOR_BYTES),
        Some(size_of_val(program) + program.catalog.len() * size_of::<CatalogColumn>()),
    ];
    held.into_iter()
        .try_fold(0usize, |sum, bytes| sum.checked_add(bytes?))
        .ok_or_else(too_large)
}

/// The longest frame a join task of `program` cannot cut: its combines', as a scan's.
pub fn least_frame_bytes(program: &JoinProgram) -> Result<usize, ScanTaskError> {
    (program.output.combines().iter()).try_fold(0, |most, combine| {
        let least = combine::least_frame_bytes(combine, &program.catalog)
            .map_err(ScanTaskError::Combine)?;
        Ok(most.max(least))
    })
}

/// Whether each of `ports` has ended.
fn ended(ports: &[Port]) -> bool {
    ports.iter().all(|port| matches!(port, Port::Ended))
}
