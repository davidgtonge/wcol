//! A query's answer as typed batches ([`Query::rows`]): the row frames that its last graph's sinks
//! write, as the types that its columns have.

use std::io;
use std::sync::atomic::AtomicBool;
use std::sync::OnceLock;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatVec, IntVec, OwnedColumn, OwnedData, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::json::check_time_of_day;
use wcol_plan::plan::job_plan::{answer_columns, answer_types, plan_rows, JobPlan};
use wcol_plan::plan::{ExecutionPlan, ResultType};

use super::{Batch, Column, Query, BATCH_ROWS};
use crate::native_job::{last_graph, run_steps, Runner};
use wcol_host::run_native::Threads;

/// The most rows of a batch [`Query::rows`] gives, and bytes, where its memory allows them: a
/// library that reads batches takes about as long for a small one as for a large one.
const ANSWER_ROWS: usize = 65_536;
const ANSWER_BYTES: u64 = 4 << 20;
/// The most of its memory that all of an answer's batches take, as one part of so many.
const ANSWER_PART: u64 = 8;

/// A query with its first graph planned, which each of its runs starts from.
pub struct Planned {
    pub(crate) query: Query,
    pub(crate) first: JobPlan,
    columns: Option<Vec<Column>>,
}

impl Planned {
    /// The columns of its answer: `None` where a subquery runs before the rest can be planned.
    pub fn columns(&self) -> Option<&[Column]> {
        self.columns.as_deref()
    }
}

impl Query {
    /// Plan it, but run none of it.
    pub fn planned(self) -> WcolResult<Planned> {
        let request = self.request(self.rows_job(0), BATCH_ROWS);
        let first = plan_rows(&request, &[])?;
        let other;
        let columns = match last_graph(&first) {
            Ok(last) => Some(last.columns.as_slice()),
            // Its first graph is not its last, and may be a late read's pick.
            Err(_) => {
                other = answer_columns(&request)?;
                other.as_deref()
            }
        };
        let columns = match columns {
            Some(columns) => Some(named(columns, &answer_types(&request, columns)?)),
            None => None,
        };
        Ok(Planned {
            columns,
            first,
            query: self,
        })
    }

    /// Run it on `threads`. `begin` is given the answer's columns, once they are known, and what
    /// it returns each batch of its rows as it is made: in order, from one thread at a time, if
    /// the query orders them, else from several at once. A thread waits while its call does, the
    /// run holding no more than its memory, and it ends early, with an error, once `stop` is set
    /// or a call fails.
    pub fn rows<To: Fn(Batch) -> WcolResult<()> + Sync>(
        &self,
        threads: Threads,
        stop: &AtomicBool,
        begin: impl FnOnce(Vec<Column>) -> WcolResult<To>,
    ) -> WcolResult<()> {
        self.rows_from(None, threads, stop, |columns, _| begin(columns))
    }

    /// [`Self::rows`], from its `first` graph if that is planned. `begin` is also told how many
    /// batches the query's memory has room for beside one in each call: as many may be kept once
    /// their calls have returned.
    pub(crate) fn rows_from<To: Fn(Batch) -> WcolResult<()> + Sync>(
        &self,
        first: Option<&JobPlan>,
        threads: Threads,
        stop: &AtomicBool,
        begin: impl FnOnce(Vec<Column>, usize) -> WcolResult<To>,
    ) -> WcolResult<()> {
        let request = self.request(self.rows_job(0), BATCH_ROWS);
        let next = |steps: &[&[u8]]| plan_rows(&request, steps);
        self.run(threads.into(), stop, |on| {
            let planned;
            let job = match first {
                Some(first) => first,
                None => {
                    planned = next(&[])?;
                    &planned
                }
            };
            let steps = run_steps(job, next, |exec, tables| on.run_graph(exec, tables))?;
            let last = last_graph(steps.last.as_ref().unwrap_or(job))?;
            let types = answer_types(&request, &last.columns)?;
            let sinks = sinks(&last.exec);
            let batch_bytes = answer_batch_bytes(on.memory, sinks);
            let answer = Reader {
                batch_bytes: batch_bytes as usize,
                to: begin(named(&last.columns, &types), sinks as usize)?,
                ids: last.columns.iter().map(|column| column.column).collect(),
                types: (types.into_iter().zip(&last.columns))
                    .map(|(ty, column)| (ty, column.print))
                    .collect(),
                failed: OnceLock::new(),
            };
            let rows = || Rows {
                frames: RowBatchWcsIngress::new(),
                filling: None,
                answer: &answer,
            };
            let ran = match &last.exec {
                ExecutionPlan::Footer(frames) => {
                    let mut rows = rows();
                    rows.take(frames).and_then(|()| rows.hand_over())
                }
                graph => {
                    let memory = on.memory - 2 * batch_bytes * sinks;
                    (Runner { memory, ..*on }.run(graph, &steps.tables, |_| Ok(rows()))).map(drop)
                }
            };
            // Why it took no more, which the run's own error says only in words.
            answer.failed.into_inner().map_or(ran, Err)
        })
    }
}

/// `columns`, each with its type.
fn named(columns: &[ResultColumn], types: &[ResultType]) -> Vec<Column> {
    let named = |(column, ty): (&ResultColumn, &ResultType)| Column {
        name: column.name.clone(),
        ty: *ty,
    };
    columns.iter().zip(types).map(named).collect()
}

/// How many of `exec`'s tasks send their rows to its caller: those no other reads.
fn sinks(exec: &ExecutionPlan) -> u64 {
    match exec {
        ExecutionPlan::Footer(_) => 1,
        ExecutionPlan::Graph(graph) => graph.sinks().count() as u64,
    }
}

/// The most bytes of a batch, of an answer in `memory` that `sinks` make: each has one it fills,
/// or hands over, and one that waits for the reader, within [`ANSWER_PART`] of the memory.
fn answer_batch_bytes(memory: u64, sinks: u64) -> u64 {
    ANSWER_BYTES.min(memory / (ANSWER_PART * 2 * sinks.max(1)))
}

/// Where a graph's sinks' rows go.
struct Reader<To> {
    /// The most bytes of a batch, unless one frame has more.
    batch_bytes: usize,
    to: To,
    /// The answer's columns, by the ids their rows carry. One may be there twice.
    ids: Vec<u32>,
    /// The type of each, and how its plan prints it.
    types: Vec<(ResultType, Print)>,
    /// Why it first took no more, which the run's own error says only in words.
    failed: OnceLock<WcolError>,
}

/// Where a sink writes its row frames, which fill one batch after another.
struct Rows<'a, To> {
    frames: RowBatchWcsIngress,
    filling: Option<OwnedWcolBatch>,
    answer: &'a Reader<To>,
}

impl<To: Fn(Batch) -> WcolResult<()>> Rows<'_, To> {
    fn take(&mut self, frames: &[u8]) -> WcolResult<()> {
        self.frames.feed(frames)?;
        for frame in self.frames.take_batches() {
            let fits = |filling: &OwnedWcolBatch| {
                filling.row_count() + frame.row_count() <= ANSWER_ROWS
                    && filling.plain_bytes() + frame.plain_bytes() <= self.answer.batch_bytes
            };
            if !self.filling.as_ref().is_some_and(fits) {
                self.hand_over()?;
            }
            let filling = match &mut self.filling {
                Some(filling) => filling,
                None => {
                    let row = (frame.plain_bytes() / frame.row_count().max(1)).max(1);
                    let rows = ANSWER_ROWS.min(self.answer.batch_bytes / row);
                    self.filling.insert(frame.with_room(rows)?)
                }
            };
            filling.append(&frame)?;
        }
        Ok(())
    }

    /// Give the reader the batch that was filling, if it has rows.
    fn hand_over(&mut self) -> WcolResult<()> {
        let Reader { to, ids, types, .. } = self.answer;
        let Some(mut batch) = self.filling.take().filter(|batch| batch.row_count() > 0) else {
            return Ok(());
        };
        batch.shrink();
        let Batch { rows, columns } = in_order(batch, ids)?;
        let columns = (columns.into_iter().zip(types))
            .map(|(column, (ty, print))| typed(column, *ty, *print))
            .collect::<WcolResult<_>>()?;
        to(Batch { rows, columns })
    }

    /// Keep why it took no more, if it is the first to: the run's own error says it in words.
    fn told(&self, done: WcolResult<()>) -> io::Result<()> {
        done.map_err(|why| {
            // Only the first is kept.
            let _ = self.answer.failed.set(why.clone());
            io::Error::other(why)
        })
    }
}

impl<To: Fn(Batch) -> WcolResult<()>> io::Write for Rows<'_, To> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let taken = self.take(bytes);
        self.told(taken).map(|()| bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let handed = self.hand_over();
        self.told(handed)
    }
}

/// `column`, which its plan prints as `print`, held as `ty` is. A subquery without a row is a
/// NULL of no type to the plan, which holds an integer beside it as one.
fn typed(column: OwnedColumn, ty: ResultType, print: Print) -> WcolResult<OwnedColumn> {
    let past = || WcolError::new(ErrorClass::Refused, PAST);
    let data = match (&column.data, ty) {
        (OwnedData::I64(values), ResultType::Float64) => {
            let values = values.view().iter().map(|value| value as f64);
            OwnedData::F64(FloatVec::F64(values.collect()))
        }
        (OwnedData::I64(values), ResultType::Decimal { scale, .. }) if print == Print::Plain => {
            let units = 10i64.checked_pow(scale.into()).ok_or_else(past)?;
            let scaled = |(value, valid): (i64, &u8)| match valid {
                0 => Ok(0),
                _ => value.checked_mul(units).ok_or_else(past),
            };
            let values = values.view().iter().zip(&column.nulls).map(scaled);
            OwnedData::I64(IntVec::I64(values.collect::<WcolResult<_>>()?))
        }
        (OwnedData::F64(_), ResultType::Decimal { .. }) if has_value(&column.nulls) => {
            return Err(past())
        }
        _ => {
            check(&column, ty, print)?;
            return Ok(column);
        }
    };
    Ok(OwnedColumn { data, ..column })
}

/// Why a DECIMAL that JSON prints as the double nearest it is no typed value.
const PAST: &str = "a DECIMAL past 64 bits as a typed value: write CAST(x AS DOUBLE)";

/// Whether a presence vector marks a row that is not NULL.
fn has_value(nulls: &[u8]) -> bool {
    nulls.iter().any(|valid| *valid != 0)
}

/// Refuse the values of a column of `ty`, printed as `print`, that no reader should have to: a
/// time outside the day, as the JSON does, and, of a type that is not what the plan prints, any
/// but NULL.
fn check(column: &OwnedColumn, ty: ResultType, print: Print) -> WcolResult<()> {
    if ty.print() != print && has_value(&column.nulls) {
        return Err(format!("a column of {ty:?} has values that print as {print:?}").into());
    }
    let (ResultType::Time { unit, .. }, OwnedData::I64(values)) = (ty, &column.data) else {
        return Ok(());
    };
    (values.view().iter().zip(&column.nulls))
        .filter(|(_, valid)| **valid != 0)
        .try_for_each(|(value, _)| check_time_of_day(value, unit))
}

/// `batch`'s columns in the order of `ids`.
fn in_order(batch: OwnedWcolBatch, ids: &[u32]) -> WcolResult<Batch> {
    let rows = batch.row_count();
    let mut held = batch.into_columns();
    let columns = ids.iter().enumerate().map(|(at, id)| {
        let found = held.iter().position(|column| column.column == *id);
        let found = found.ok_or_else(|| format!("the rows have no column {id}"))?;
        Ok(match ids[at + 1..].contains(id) {
            true => held[found].clone(),
            false => held.swap_remove(found),
        })
    });
    Ok(Batch {
        rows,
        columns: columns.collect::<WcolResult<_>>()?,
    })
}
