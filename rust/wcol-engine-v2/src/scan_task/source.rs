//! Scanner v2 as the scan task's source (`docs/scanner-v2-lending.md` §3, `docs/scan-task.md`).
//!
//! The scanner lends each batch until its next step, so the task routes each batch it lends
//! before stepping it again, taking it again with [`ParquetScanV2::lent`] if it needs more
//! than one task step. [`ParquetScanV2::next`] makes at most one scanner step, so that a lent
//! batch is returned out of no loop.

use std::collections::{BTreeMap, VecDeque};
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use wcol_scanner_v2::column::{ColumnError, Entries};
use wcol_scanner_v2::schedule::Op;
use wcol_scanner_v2::{reservation, Action, Batch, Column, Error, Event, Scanner};

use super::scan_memory::ScanMemory;

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::ClaimUnit;
use wcol_engine::for_v2::scan::{
    dictionary_copy_bytes, row_id, scan_config, RowPosition, CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT,
};
use wcol_engine::for_v2::stream::{DictEntries, DictionaryValues, WcolBatch, WcolColumn};

use super::program::ScanSource;

/// The tickets of this scan's reads, apart from claim tickets and the engine scanner's.
const READ_TICKETS: Range<u32> = 0x6000_0000..0x8000_0000;

/// What the scan needs of the graph.
#[derive(Debug)]
pub enum Next<'s> {
    /// A host read: the file's bytes, or a claim from [`CLAIM_SOURCE`].
    Read {
        ticket: u32,
        source: u16,
        offset: u64,
        length: u32,
    },
    /// Rows lent until the next call, with a fused selection the scanner still owns.
    /// The slice is valid until the next [`ParquetScanV2::next`]: a lent batch pins it.
    Rows(WcolBatch<'s>, Option<&'s [u32]>),
    /// The scan moved on, with nothing for the host.
    Stepped,
    /// Reads or a claim are in flight, and nothing else can be done.
    Wait,
    Done,
}

/// A scanner v2 scan of one [`ScanSource`]'s chunks.
pub struct ParquetScanV2 {
    scanner: Scanner,
    /// Each footer column's catalog name, for errors.
    names: Vec<String>,
    /// Row groups at hand and not yet given to the scanner, by footer index: the source's
    /// own, or those of units claimed.
    ready: VecDeque<usize>,
    claims: Option<Claims>,
    /// The room the scanner asked to fill, while unanswered.
    asked: Option<usize>,
    /// The row groups of the last answer, which its event borrows.
    given: Vec<usize>,
    /// Reads in flight with the bytes the host has given each, and those it finished, told to
    /// the scanner one a step.
    reads: Vec<(Op, usize)>,
    finished: VecDeque<Finished>,
    lending: Lending,
    /// What the scan reserved at open; peaks come from its counters.
    reserved: ScanMemory,
}

/// What a lent batch is built from besides the scanner's.
struct Lending {
    /// Each footer column's catalog id, and each footer row group's row group in the file.
    columns: Vec<u32>,
    row_groups: Vec<u32>,
    /// The job source the scan reads, for row ids.
    source: u16,
    /// The engine's copy of the dictionaries of `row_group`, by footer column.
    dictionaries: Vec<Option<DictionaryValues>>,
    /// Backing bytes copied into those `Arc`s this scan has made.
    dict_copied: u64,
    /// Of those, the bytes of `row_group`'s, and the most any row group's took.
    dict_held: u64,
    dict_held_peak: u64,
    row_group: Option<usize>,
    /// Rows of `row_group` lent so far.
    rows_lent: u64,
    row_ids: Option<RowIds>,
    /// Planned-column roles. Empty: every column is lent.
    roles: Vec<wcol_scanner_v2::ColumnRole>,
}

/// The row-id column, allocated for a whole batch at open.
struct RowIds {
    column: u32,
    ids: Vec<i64>,
    present: Vec<u8>,
}

/// The units a claiming scan may be given.
struct Claims {
    /// Each unit's row groups, by footer index.
    units: BTreeMap<u32, Vec<usize>>,
    asking: Option<u32>,
    next_ticket: u32,
    /// The coordinator said no unit is left.
    ended: bool,
}

#[derive(Clone, Copy, Debug)]
enum Finished {
    Done(Op),
    Failed(Op),
}

/// What may come besides the row groups at hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum More {
    Nothing,
    Claimable,
    Claiming,
}

/// The answer to the scanner's ask for up to `room` row groups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// Give this many of the row groups at hand.
    Give(usize),
    NoMore,
    Claim,
    /// Leave the ask open until the claim in flight is answered.
    Hold,
}

/// Row groups at hand go first, so a claim is made only once those claimed are given: a scan
/// holds at most one unit it has not passed on, as ids, not memory. A unit larger than the
/// scanner's room is given across asks.
fn answer(room: usize, ready: usize, more: More) -> Answer {
    if ready > 0 {
        return Answer::Give(ready.min(room));
    }
    match more {
        More::Nothing => Answer::NoMore,
        More::Claimable => Answer::Claim,
        More::Claiming => Answer::Hold,
    }
}

/// Reads in flight number at most the scanner's window, and their ids only increase, so no
/// two in flight share a ticket.
fn read_ticket(op: Op) -> u32 {
    let span = u64::from(READ_TICKETS.end - READ_TICKETS.start);
    READ_TICKETS.start + (op.0 % span) as u32
}

impl ParquetScanV2 {
    /// Open a scan of `source` with the settings its planner sized: its claim units if it has
    /// any, else its row groups in order.
    pub fn open(
        source: &ScanSource,
        catalog: &[CatalogColumn],
        batch_rows: usize,
    ) -> Result<Self, String> {
        let footer = source.footer(catalog).map_err(|err| err.to_string())?;
        let names: Vec<String> = footer
            .columns
            .iter()
            .map(|&id| catalog[id as usize].name.clone())
            .collect();
        let config = scan_config(&source.scan, footer.columns.len(), batch_rows);
        let (ready, claims) = if source.claim_units.is_empty() {
            ((0..footer.row_groups.len()).collect(), None)
        } else {
            let claims = Claims::new(&source.claim_units, &footer.row_groups)?;
            (VecDeque::new(), Some(claims))
        };
        let row_ids = footer.row_id.map(|column| RowIds {
            column,
            ids: vec![0; batch_rows],
            present: vec![1; batch_rows],
        });
        let reserved = ScanMemory {
            reserved: reservation(&footer.footer, &config)
                .map_err(|error| describe(error, &names, &footer.row_groups))?,
            dictionary_copy_reserved: dictionary_copy_bytes(
                &footer.footer,
                config.dictionary_bytes,
            ),
            row_ids_reserved: row_ids.as_ref().map_or(0, |ids| {
                ids.ids.len() * size_of::<i64>() + ids.present.len()
            }),
            ..ScanMemory::default()
        };
        let scanner = Scanner::new(footer.footer, config)
            .map_err(|error| describe(error, &names, &footer.row_groups))?;
        Ok(Self {
            scanner,
            names,
            ready,
            claims,
            asked: None,
            given: Vec::new(),
            reads: Vec::new(),
            finished: VecDeque::new(),
            lending: Lending {
                dictionaries: vec![None; footer.columns.len()],
                dict_copied: 0,
                dict_held: 0,
                dict_held_peak: 0,
                columns: footer.columns,
                row_groups: footer.row_groups,
                source: source.source,
                row_group: None,
                rows_lent: 0,
                row_ids,
                roles: Vec::new(),
            },
            reserved,
        })
    }

    /// Compile fused filters. `specs` use planned column indexes (footer order).
    pub fn set_fusion(&mut self, fusion: wcol_scanner_v2::Fusion) -> Result<(), String> {
        let roles = fusion.roles.clone();
        let fused = !fusion.specs.is_empty();
        self.scanner
            .set_fusion(fusion)
            .map_err(|error| describe(error, &self.names, &self.lending.row_groups))?;
        if fused && self.scanner.selection().is_none() {
            return Err("fused predicates produced no selection".into());
        }
        self.lending.roles = roles;
        Ok(())
    }

    /// Packed selection of the current batch when fusion is enabled.
    pub fn selection(&self) -> Option<&[u32]> {
        self.scanner.selection()
    }

    /// Encoding-level kernel coverage for this scan so far.
    pub fn counters(&self) -> wcol_scanner_v2::Counters {
        let mut counters = self.scanner.counters();
        counters.materialized_bytes += self.lending.dict_copied;
        counters
    }

    /// What this scan reserved, by part, and the most of each it has held.
    pub fn memory(&self) -> ScanMemory {
        let counters = self.scanner.counters();
        ScanMemory {
            page_peak: counters.page_arena_peak,
            dictionary_peak: counters.dictionary_peak,
            string_peak: counters.string_peak,
            read_peak: counters.read_peak,
            dictionary_copy_peak: self.lending.dict_held_peak,
            ..self.reserved
        }
    }

    /// Exclusive nanoseconds of page load versus value decode.
    pub fn source_ns(&self) -> wcol_scanner_v2::SourceNs {
        self.scanner.source_ns()
    }

    /// Footer-order catalog ids, so a program filter column can be mapped to a planned index.
    pub fn planned_columns(&self) -> &[u32] {
        &self.lending.columns
    }

    /// Make at most one scanner step: tell it a finished read or the answer to its ask, and
    /// say what it needs. `views` holds a lent batch's columns.
    pub fn next<'s>(&'s mut self, views: &'s mut Vec<WcolColumn<'s>>) -> Result<Next<'s>, String> {
        let event = match self.finished.pop_front() {
            Some(Finished::Done(op)) => Event::Done(op),
            Some(Finished::Failed(op)) => Event::Failed(op),
            None => match self.answer() {
                Some(Answer::Give(count)) => {
                    self.asked = None;
                    self.given.clear();
                    self.given.extend(self.ready.drain(..count));
                    Event::RowGroups(&self.given)
                }
                Some(Answer::NoMore) => {
                    self.asked = None;
                    Event::NoMoreRowGroups
                }
                Some(Answer::Claim) => return self.claim(),
                Some(Answer::Hold) | None => Event::Poll,
            },
        };
        // Only fields apart from the scanner below: a lent batch borrows it until `'s`.
        match self.scanner.step(event) {
            Action::Read { op, offset, len } => {
                self.reads.push((op, 0));
                let length =
                    u32::try_from(len).map_err(|_| format!("a {len}-byte read does not fit"))?;
                Ok(Next::Read {
                    ticket: read_ticket(op),
                    source: self.lending.source,
                    offset,
                    length,
                })
            }
            Action::Batch(batch) => {
                begin(&batch, &mut self.lending)?;
                if !self.lending.roles.is_empty() && batch.selection().is_none() {
                    return Err("fused predicates produced no selection".into());
                }
                let selection = batch.selection();
                lend(batch, &self.lending, views).map(|rows| Next::Rows(rows, selection))
            }
            Action::NeedRowGroups { room } => {
                self.asked = Some(room);
                Ok(Next::Stepped)
            }
            Action::Wait => {
                let more = more(self.claims.as_ref());
                let answerable = self
                    .asked
                    .is_some_and(|room| answer(room, self.ready.len(), more) != Answer::Hold);
                if !self.finished.is_empty() || answerable {
                    Ok(Next::Stepped)
                } else if !self.reads.is_empty() || more == More::Claiming {
                    Ok(Next::Wait)
                } else {
                    Err("scanner v2 waits with no read or claim in flight".to_string())
                }
            }
            Action::Done => Ok(Next::Done),
            Action::Failed(error) => Err(describe(error, &self.names, &self.lending.row_groups)),
        }
    }

    /// The rows [`Next::Rows`] last lent, again, until the next call to
    /// [`ParquetScanV2::next`]; `None` if that call lent none. The fused selection is the
    /// scanner's, still pinned with the batch.
    pub fn lent<'s>(
        &'s self,
        views: &'s mut Vec<WcolColumn<'s>>,
    ) -> Result<Option<(WcolBatch<'s>, Option<&'s [u32]>)>, String> {
        let Some(batch) = self.scanner.lent() else {
            return Ok(None);
        };
        let selection = batch.selection();
        lend(batch, &self.lending, views).map(|rows| Some((rows, selection)))
    }

    fn answer(&self) -> Option<Answer> {
        let more = more(self.claims.as_ref());
        self.asked.map(|room| answer(room, self.ready.len(), more))
    }

    fn claim(&mut self) -> Result<Next<'static>, String> {
        let claims = self.claims.as_mut().ok_or("a claim without claims")?;
        let ticket = claims.next_ticket;
        claims.next_ticket = if ticket + 1 == CLAIM_TICKETS.end {
            CLAIM_TICKETS.start
        } else {
            ticket + 1
        };
        claims.asking = Some(ticket);
        Ok(Next::Read {
            ticket,
            source: CLAIM_SOURCE,
            offset: 0,
            length: 4,
        })
    }

    /// The host read the next of `ticket`'s bytes: all of them, or a part, as a host whose
    /// input ring is smaller than the read gives them. They are copied into the scanner's
    /// buffer until reads land there directly (integration step 7); the read is done once the
    /// buffer is full.
    pub fn complete_read(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        if CLAIM_TICKETS.contains(&ticket) {
            return self.complete_claim(ticket, bytes);
        }
        let at = self.read_at(ticket)?;
        let (op, filled) = self.reads[at];
        let buffer = self
            .scanner
            .read_buffer(op)
            .ok_or_else(|| format!("scanner v2 has no buffer for read ticket {ticket}"))?;
        let len = buffer.len();
        let part = buffer
            .get_mut(filled..filled + bytes.len())
            .ok_or_else(|| {
                format!(
                    "read ticket {ticket} gave {} bytes past {filled} of a {len}-byte read",
                    bytes.len()
                )
            })?;
        part.copy_from_slice(bytes);
        if filled + bytes.len() == len {
            self.reads.swap_remove(at);
            self.finished.push_back(Finished::Done(op));
        } else {
            self.reads[at].1 += bytes.len();
        }
        Ok(())
    }

    /// The host gave up on `ticket`: a claim is asked again, and a read fails the scan.
    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), String> {
        if CLAIM_TICKETS.contains(&ticket) {
            let claims = self
                .claims
                .as_mut()
                .ok_or("a claim cancel without claims")?;
            if claims.asking != Some(ticket) {
                return Err(format!("unknown claim ticket {ticket}"));
            }
            claims.asking = None;
            return Ok(());
        }
        let at = self.read_at(ticket)?;
        let (op, _) = self.reads.swap_remove(at);
        self.finished.push_back(Finished::Failed(op));
        Ok(())
    }

    fn read_at(&self, ticket: u32) -> Result<usize, String> {
        self.reads
            .iter()
            .position(|&(op, _)| read_ticket(op) == ticket)
            .ok_or_else(|| format!("unknown read ticket {ticket}"))
    }

    fn complete_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        let claims = self
            .claims
            .as_mut()
            .ok_or("a claim answer without claims")?;
        if claims.asking != Some(ticket) {
            return Err(format!("unknown claim ticket {ticket}"));
        }
        claims.asking = None;
        let id = u32::from_le_bytes(
            bytes
                .try_into()
                .map_err(|_| format!("a unit answer is 4 bytes, got {}", bytes.len()))?,
        );
        if id == NO_UNIT {
            claims.ended = true;
            claims.units.clear();
            return Ok(());
        }
        let unit = claims
            .units
            .remove(&id)
            .ok_or_else(|| format!("unit {id} is not in this scan's plan, or was given twice"))?;
        self.ready.extend(unit);
        Ok(())
    }

    /// Whether host reads or a claim are owed to the scan.
    pub fn host_reads_pending(&self) -> bool {
        !self.reads.is_empty() || more(self.claims.as_ref()) == More::Claiming
    }
}

fn more(claims: Option<&Claims>) -> More {
    match claims {
        None => More::Nothing,
        Some(claims) if claims.asking.is_some() => More::Claiming,
        Some(claims) if claims.ended => More::Nothing,
        Some(_) => More::Claimable,
    }
}

impl Claims {
    /// `units` by footer index: each names row groups of the file, `row_groups` by footer index.
    fn new(units: &[ClaimUnit], row_groups: &[u32]) -> Result<Self, String> {
        let index: BTreeMap<u32, usize> = row_groups
            .iter()
            .enumerate()
            .map(|(at, &group)| (group, at))
            .collect();
        let units = units
            .iter()
            .map(|unit| {
                let groups = unit
                    .row_groups
                    .iter()
                    .map(|group| {
                        index.get(group).copied().ok_or_else(|| {
                            format!(
                                "claim unit {} names row group {group} this scan has no plan for",
                                unit.id
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                Ok((unit.id, groups))
            })
            .collect::<Result<_, String>>()?;
        Ok(Self {
            units,
            asking: None,
            next_ticket: CLAIM_TICKETS.start,
            ended: false,
        })
    }
}

/// What `batch`, newly lent, needs besides the scanner's: its row group's dictionaries, when
/// the row group is new, and its row ids.
fn begin(batch: &Batch<'_>, lending: &mut Lending) -> Result<(), String> {
    let Lending {
        columns,
        row_groups,
        source,
        dictionaries,
        dict_copied,
        dict_held,
        dict_held_peak,
        row_group,
        rows_lent,
        row_ids,
        roles,
    } = lending;
    if *row_group != Some(batch.row_group) {
        // A new `Arc` for each row group's dictionary: the kernels tell dictionaries apart by
        // pointer.
        dictionaries
            .iter_mut()
            .for_each(|dictionary| *dictionary = None);
        *row_group = Some(batch.row_group);
        *rows_lent = 0;
        *dict_held = 0;
    }
    let file_row_group = row_groups[batch.row_group];
    for (k, dictionary) in dictionaries.iter_mut().enumerate() {
        if !lent_slot(roles, k) {
            continue;
        }
        if let (
            None,
            Column::Ids {
                dictionary: entries,
                ..
            },
        ) = (&dictionary, batch.column(k))
        {
            let (entries, copied) = dictionary_entries(entries);
            *dict_copied += copied;
            *dict_held += copied;
            *dict_held_peak = (*dict_held_peak).max(*dict_held);
            *dictionary = Some(DictionaryValues {
                scope: file_row_group,
                column: columns[k],
                entries,
            });
        }
    }
    if let Some(ids) = row_ids.as_mut() {
        fill_row_ids(ids, *source, file_row_group, *rows_lent, batch.rows)?;
    }
    *rows_lent += batch.rows as u64;
    Ok(())
}

/// `batch` in the engine's shapes, over the row group's dictionaries and the row ids that
/// [`begin`] made for it.
fn lend<'s>(
    batch: Batch<'s>,
    lending: &'s Lending,
    views: &'s mut Vec<WcolColumn<'s>>,
) -> Result<WcolBatch<'s>, String> {
    let Lending {
        columns,
        row_groups,
        dictionaries,
        row_ids,
        roles,
        ..
    } = lending;
    let file_row_group = row_groups[batch.row_group];
    views.reserve_exact(columns.len() + usize::from(row_ids.is_some()));
    for (k, (&id, dictionary)) in columns.iter().zip(dictionaries).enumerate() {
        if !lent_slot(roles, k) {
            continue;
        }
        views.push(column_view(batch.column(k), id, dictionary.as_ref())?);
    }
    if let Some(ids) = row_ids {
        views.push(WcolColumn::I64 {
            column: ids.column,
            values: &ids.ids[..batch.rows],
            nulls: &ids.present[..batch.rows],
        });
    }
    let views: &'s Vec<WcolColumn<'s>> = views;
    Ok(WcolBatch {
        row_count: batch.rows,
        dict_scope: file_row_group,
        columns: views,
    })
}

fn fill_row_ids(
    ids: &mut RowIds,
    source: u16,
    row_group: u32,
    first: u64,
    rows: usize,
) -> Result<(), String> {
    let batch_rows = ids.ids.len();
    let slots = ids
        .ids
        .get_mut(..rows)
        .ok_or_else(|| format!("a batch of {rows} rows past the scan's {batch_rows}"))?;
    for (row, slot) in (first..).zip(slots) {
        *slot = row_id(RowPosition {
            source,
            row_group,
            row,
        })
        .ok_or_else(|| format!("row {row} of row group {row_group} has no id"))?;
    }
    Ok(())
}

fn lent_slot(roles: &[wcol_scanner_v2::ColumnRole], k: usize) -> bool {
    roles
        .get(k)
        .copied()
        .unwrap_or(wcol_scanner_v2::ColumnRole::Materialize)
        .materialize()
}

/// Scanner v2's column as the engine's: the same slices, under catalog column `id`.
fn column_view<'a>(
    column: Column<'a>,
    id: u32,
    dictionary: Option<&'a DictionaryValues>,
) -> Result<WcolColumn<'a>, String> {
    Ok(match column {
        Column::Int64 { values, present } => WcolColumn::I64 {
            column: id,
            values,
            nulls: present,
        },
        Column::Double { values, present } => WcolColumn::F64 {
            column: id,
            values,
            nulls: present,
        },
        Column::Bytes {
            offsets,
            lengths,
            bytes,
            present,
        } => WcolColumn::Utf8 {
            column: id,
            offsets,
            lengths,
            bytes,
            nulls: present,
        },
        Column::Ids { ids, present, .. } => WcolColumn::DictId {
            column: id,
            ids,
            nulls: present,
            dictionary: dictionary
                .ok_or_else(|| format!("column {id}'s ids have no dictionary"))?,
        },
    })
}

/// A dictionary's entries as the engine holds them: numbers as `i64` or `f64`, and byte
/// arrays' offsets after a leading 0.
///
/// The returned `Arc` is pointer-sized; the `u64` is its backing allocation. BOOL/INT32/FLOAT
/// widen (necessary for the engine's numeric kernels). INT64/DOUBLE and byte arrays are a
/// same-width copy so the engine retains entries after the scanner clears the row-group arena.
fn dictionary_entries(entries: Entries<'_>) -> (DictEntries, u64) {
    fn widen<const N: usize, T>(bytes: &[u8], value: impl Fn([u8; N]) -> T) -> Arc<Vec<T>> {
        let entry = |chunk: &[u8]| {
            let mut entry = [0; N];
            entry.copy_from_slice(chunk);
            value(entry)
        };
        Arc::new(bytes.chunks_exact(N).map(entry).collect())
    }
    match entries {
        Entries::Bools(bytes) => {
            let out = widen(bytes, |[b]| i64::from(b));
            let copied = (out.len() * size_of::<i64>()) as u64;
            (DictEntries::Int(out), copied)
        }
        Entries::Int32(bytes) => {
            let out = widen(bytes, |e| i64::from(i32::from_le_bytes(e)));
            let copied = (out.len() * size_of::<i64>()) as u64;
            (DictEntries::Int(out), copied)
        }
        Entries::Int64(bytes) => {
            let out = widen(bytes, i64::from_le_bytes);
            let copied = (out.len() * size_of::<i64>()) as u64;
            (DictEntries::Int(out), copied)
        }
        Entries::Float(bytes) => {
            let out = widen(bytes, |e| f64::from(f32::from_le_bytes(e)));
            let copied = (out.len() * size_of::<f64>()) as u64;
            (DictEntries::Float(out), copied)
        }
        Entries::Double(bytes) => {
            let out = widen(bytes, f64::from_le_bytes);
            let copied = (out.len() * size_of::<f64>()) as u64;
            (DictEntries::Float(out), copied)
        }
        Entries::Bytes(ends, bytes) => {
            let mut offsets = Vec::with_capacity(ends.len() + 1);
            offsets.push(0);
            offsets.extend_from_slice(ends);
            let copied = (offsets.len() * size_of::<u32>() + bytes.len()) as u64;
            (
                DictEntries::Bytes {
                    offsets: Arc::new(offsets),
                    bytes: Arc::new(bytes.to_vec()),
                },
                copied,
            )
        }
    }
}

/// A scan error naming the column, by its catalog name, and the row group in the file.
fn describe(error: Error, names: &[String], row_groups: &[u32]) -> String {
    let column = |k: usize| names.get(k).map_or("?", String::as_str);
    let row_group = |g: usize| row_groups.get(g).map_or(-1, |&group| i64::from(group));
    match error {
        Error::Column(ColumnError {
            column: k,
            row_group: g,
            problem,
        }) => format!(
            "scanner v2: column {} in row group {}: {problem:?}",
            column(k),
            row_group(g)
        ),
        Error::Unsupported {
            column: k,
            row_group: Some(g),
            why,
        } => format!(
            "scanner v2 cannot scan column {} in row group {}: {why:?}",
            column(k),
            row_group(g)
        ),
        Error::Unsupported {
            column: k,
            row_group: None,
            why,
        } => format!("scanner v2 cannot scan column {}: {why:?}", column(k)),
        other => format!("scanner v2: {other:?}"),
    }
}

#[cfg(test)]
mod tests;
