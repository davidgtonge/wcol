//! A scan of a table in memory: batches of columns the host holds, lent to the task where they
//! lie. Its program is a scan of Parquet's, each batch a row group, so its units are claimed as
//! row groups are; but nothing is read, no predicate is fused and nothing grows.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{WcolBatch, WcolColumn};

use super::program::scanner::chunk_columns;
use super::program::ScanProgram;
use super::source::{Claims, Lent, Next};
use crate::program::types::{CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};

/// A batch of a table in memory, which any number of scans may read at once.
pub trait HeldBatch: Send + Sync {
    fn rows(&self) -> usize;
    /// Its column `column`, by the table's own numbers, over all its rows.
    fn column(&self, column: u32) -> WcolColumn<'_>;
}

/// The batches of a table in memory, in order: its row groups.
pub type HeldTable = Arc<Vec<Box<dyn HeldBatch>>>;

pub struct MemoryScan {
    table: HeldTable,
    columns: Vec<u32>,
    batch_rows: usize,
    /// Its program's row groups, by place there: the table's batch each is.
    batches: Vec<u32>,
    /// The batches at hand and not yet lent, by place in `batches`.
    ready: VecDeque<usize>,
    claims: Option<Claims>,
    lent: Option<LentRows>,
}

/// The rows lent last: `rows` of batch `batch`.
struct LentRows {
    batch: u32,
    rows: Range<usize>,
}

impl MemoryScan {
    pub fn open(program: &ScanProgram, table: HeldTable) -> WcolResult<Self> {
        if program.row_id().is_some() {
            return Err(WcolError::new(
                ErrorClass::Refused,
                "a table in memory has no row ids",
            ));
        }
        let source = &program.source;
        let batches: Vec<u32> = source.groups.iter().map(|group| group.row_group).collect();
        if let Some(missing) = batches.iter().find(|&&at| at as usize >= table.len()) {
            return Err(format!("a table in memory has no batch {missing}").into());
        }
        let (ready, claims) = match source.claim_units.is_empty() {
            true => ((0..batches.len()).collect(), None),
            false => {
                let claims = Claims::new(&source.claim_units, &batches)?;
                (VecDeque::new(), Some(claims))
            }
        };
        Ok(Self {
            table,
            columns: chunk_columns(&source.groups),
            batch_rows: program.batch_rows as usize,
            batches,
            ready,
            claims,
            lent: None,
        })
    }

    /// Lend the next rows, or ask for the next unit.
    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        self.lent = self.after();
        if self.lent.is_some() {
            let lent = self.lent(views)?.ok_or("no rows were lent")?;
            return Ok(Next::Rows(lent.0, lent.1));
        }
        let Some(claims) = self.claims.as_mut().filter(|claims| !claims.ended) else {
            return Ok(Next::Done);
        };
        if claims.asking.is_some() {
            return Ok(Next::Claiming);
        }
        let ticket = claims.next_ticket;
        claims.next_ticket = match ticket + 1 {
            end if end == CLAIM_TICKETS.end => CLAIM_TICKETS.start,
            next => next,
        };
        claims.asking = Some(ticket);
        Ok(Next::Read {
            ticket,
            source: CLAIM_SOURCE,
            offset: 0,
            length: 4,
        })
    }

    /// The rows after those lent last: the rest of their batch, or the next with any.
    fn after(&mut self) -> Option<LentRows> {
        let rows_from = |batch: u32, start: usize| {
            let rows = self.table[batch as usize].rows();
            (start < rows).then(|| LentRows {
                batch,
                rows: start..rows.min(start + self.batch_rows),
            })
        };
        if let Some(rest) = (self.lent.as_ref()).and_then(|l| rows_from(l.batch, l.rows.end)) {
            return Some(rest);
        }
        while let Some(at) = self.ready.pop_front() {
            if let Some(first) = rows_from(self.batches[at], 0) {
                return Some(first);
            }
        }
        None
    }

    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> Result<Option<Lent<'v>>, String> {
        let Some(LentRows { batch, rows }) = &self.lent else {
            return Ok(None);
        };
        let held = &self.table[*batch as usize];
        let columns = self.columns.iter();
        views.extend(columns.map(|&column| sliced(held.column(column), rows.clone())));
        let views: &'v [WcolColumn<'s>] = views;
        let batch = WcolBatch {
            row_count: rows.len(),
            dict_scope: *batch,
            columns: views,
        };
        Ok(Some((batch, None)))
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        let claims = self.claims.as_mut().filter(|c| c.asking == Some(ticket));
        let claims = claims.ok_or_else(|| format!("unknown claim ticket {ticket}"))?;
        claims.asking = None;
        let id = u32::from_le_bytes(bytes.try_into().map_err(|_| "a unit answer is 4 bytes")?);
        if id == NO_UNIT {
            claims.ended = true;
            return Ok(());
        }
        let unit = claims.units.remove(&id);
        self.ready
            .extend(unit.ok_or_else(|| format!("unit {id} is not in this scan's plan"))?);
        Ok(())
    }

    pub fn cancel_claim(&mut self, ticket: u32) -> Result<(), String> {
        let claims = self.claims.as_mut().filter(|c| c.asking == Some(ticket));
        claims
            .ok_or_else(|| format!("unknown claim ticket {ticket}"))?
            .asking = None;
        Ok(())
    }
}

/// Rows `rows` of `column`.
fn sliced(column: WcolColumn<'_>, rows: Range<usize>) -> WcolColumn<'_> {
    match column {
        WcolColumn::I64 {
            column,
            values,
            nulls,
        } => WcolColumn::I64 {
            column,
            values: values.slice(rows.clone()),
            nulls: &nulls[rows],
        },
        WcolColumn::F64 {
            column,
            values,
            nulls,
        } => WcolColumn::F64 {
            column,
            values: values.slice(rows.clone()),
            nulls: &nulls[rows],
        },
        WcolColumn::DictId {
            column,
            ids,
            nulls,
            dictionary,
        } => WcolColumn::DictId {
            column,
            ids: &ids[rows.clone()],
            nulls: &nulls[rows],
            dictionary,
        },
        WcolColumn::Utf8 {
            column,
            offsets,
            lengths,
            bytes,
            nulls,
        } => WcolColumn::Utf8 {
            column,
            offsets: match lengths {
                Some(_) => &offsets[rows.clone()],
                None => &offsets[rows.start..rows.end + 1],
            },
            lengths: lengths.map(|lengths| &lengths[rows.clone()]),
            bytes,
            nulls: &nulls[rows],
        },
    }
}
