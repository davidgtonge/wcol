//! A query's answer as typed batches ([`Query::rows`]): the row frames that its last graph's sinks
//! write, as the types that its columns have.

use std::io;
use std::sync::atomic::AtomicBool;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatVec, IntVec, OwnedColumn, OwnedData, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::json::check_time_of_day;
use wcol_plan::plan::job_plan::{
    answer_columns, answer_types, plan_rows, JobPlan, PlanRequest, Savings,
};
use wcol_plan::plan::{ExecutionPlan, ResultType};

use super::{Batch, Column, Query, BATCH_ROWS};
use crate::native_job::{last_graph, run_steps, Runner};
use wcol_host::run_native::{Executor, Threads};

/// The most rows of a batch [`Query::rows`] gives, and bytes, where its memory allows them: a
/// library that reads batches takes about as long for a small one as for a large one.
const ANSWER_ROWS: usize = 65_536;
const ANSWER_BYTES: u64 = 4 << 20;
/// The most of its memory that all of an answer's batches take, as one part of so many.
const ANSWER_PART: u64 = 8;

/// A query with its first graph planned, which each of its runs starts from: none of one that
/// reads the clock, as a run is of its own time.
pub struct Planned {
    pub(crate) query: Query,
    pub(crate) first: Option<JobPlan>,
    columns: Option<Vec<Column>>,
}

impl Planned {
    /// The columns of its answer: `None` where a subquery runs before the rest can be planned.
    pub fn columns(&self) -> Option<&[Column]> {
        self.columns.as_deref()
    }
}

impl Query {
    /// What is planned for all of its rows, to run on `threads`.
    fn rows_request(&self, threads: Threads) -> PlanRequest {
        let workers = Executor::from(threads).workers();
        self.request(self.rows_job(0, workers), BATCH_ROWS)
    }

    /// Plan it to run on `threads`, but run none of it.
    pub fn planned(self, threads: Threads) -> WcolResult<Planned> {
        let request = self.rows_request(threads);
        let first = plan_rows(&request, &[], Savings::default())?;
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
            first: (!request.job.reads_clock()?).then_some(first),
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
        let request = self.rows_request(threads);
        self.run(threads.into(), stop, |on| {
            let planned;
            let job = match first {
                Some(first) => first,
                None => {
                    planned = plan_rows(&request, &[], Savings::default())?;
                    &planned
                }
            };
            let check = |job: &JobPlan, held| match last_graph(job) {
                Ok(last) => Room::of(on.memory, &last.exec).runner(on).check(job, held),
                Err(_) => on.check(job, held),
            };
            let steps = run_steps(&request, job, plan_rows, check, |exec, tables| {
                on.run_graph(exec, tables)
            })?;
            let last = last_graph(steps.last.as_ref().unwrap_or(job))?;
            let types = answer_types(&request, &last.columns)?;
            let room = Room::of(on.memory, &last.exec);
            let answer = Reader {
                batch_bytes: room.batch_bytes as usize,
                to: begin(named(&last.columns, &types), room.sinks as usize)?,
                columns: (types.into_iter().zip(&last.columns))
                    .map(|(ty, column)| Made {
                        id: column.column,
                        ty,
                        print: column.print,
                    })
                    .collect(),
            };
            let rows = || Rows {
                frames: RowBatchWcsIngress::new(),
                filling: None,
                answer: &answer,
            };
            match &last.exec {
                ExecutionPlan::Footer(frames) => {
                    let mut rows = rows();
                    rows.take(frames).and_then(|()| rows.hand_over())
                }
                graph => {
                    room.runner(on).run(graph, &steps.tables, |_| Ok(rows()))?;
                    Ok(())
                }
            }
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

/// How an answer's last graph shares its memory with the batches its sinks make: each has one it
/// fills, or hands over, and one that waits for the reader, within [`ANSWER_PART`] of the memory.
struct Room {
    sinks: u64,
    /// The most bytes of a batch.
    batch_bytes: u64,
    /// What the graph runs within: `u64::MAX`, no limit, where the memory has none.
    graph: u64,
}

impl Room {
    fn of(memory: u64, exec: &ExecutionPlan) -> Self {
        let sinks = sinks(exec);
        let batch_bytes = ANSWER_BYTES.min(memory / (ANSWER_PART * 2 * sinks.max(1)));
        Self {
            sinks,
            batch_bytes,
            graph: match memory {
                u64::MAX => u64::MAX,
                memory => memory - 2 * batch_bytes * sinks,
            },
        }
    }

    fn runner<'a>(&self, on: &Runner<'a>) -> Runner<'a> {
        Runner {
            memory: self.graph,
            ..*on
        }
    }
}

/// Where a graph's sinks' rows go.
struct Reader<To> {
    /// The most bytes of a batch, unless one frame has more.
    batch_bytes: usize,
    to: To,
    /// The answer's columns. One of the rows' may be there twice.
    columns: Vec<Made>,
}

/// How a column of the answer is made of its rows.
struct Made {
    /// The id its rows carry.
    id: u32,
    ty: ResultType,
    /// How its plan prints it.
    print: Print,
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
        let Reader { to, columns, .. } = self.answer;
        let Some(mut batch) = self.filling.take().filter(|batch| batch.row_count() > 0) else {
            return Ok(());
        };
        batch.shrink();
        to(made(batch, columns)?)
    }
}

impl<To: Fn(Batch) -> WcolResult<()>> io::Write for Rows<'_, To> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.take(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.hand_over().map_err(io::Error::other)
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
            let values = values.view().iter().zip(&column.present).map(scaled);
            OwnedData::I64(IntVec::I64(values.collect::<WcolResult<_>>()?))
        }
        (OwnedData::F64(_), ResultType::Decimal { .. } | ResultType::IntegerSum)
            if has_value(&column.present) =>
        {
            return Err(past())
        }
        _ => {
            check(&column, ty, print)?;
            return Ok(column);
        }
    };
    Ok(OwnedColumn { data, ..column })
}

/// Why a number that JSON prints as the double nearest it is no typed value.
const PAST: &str = "a number past 64 bits as a typed value: write CAST(x AS DOUBLE)";

/// Whether a presence vector marks a row that is not NULL.
fn has_value(present: &[u8]) -> bool {
    present.iter().any(|valid| *valid != 0)
}

/// Refuse the values of a column of `ty`, printed as `print`, that no reader should have to: a
/// time outside the day, as the JSON does, and, of a type that is not what the plan prints, any
/// but NULL.
fn check(column: &OwnedColumn, ty: ResultType, print: Print) -> WcolResult<()> {
    if ty.print() != print && has_value(&column.present) {
        return Err(format!("a column of {ty:?} has values that print as {print:?}").into());
    }
    let (ResultType::Time { unit, .. }, OwnedData::I64(values)) = (ty, &column.data) else {
        return Ok(());
    };
    (values.view().iter().zip(&column.present))
        .filter(|(_, valid)| **valid != 0)
        .try_for_each(|(value, _)| check_time_of_day(value, unit))
}

/// The answer's `columns`, made of `batch`'s.
fn made(batch: OwnedWcolBatch, columns: &[Made]) -> WcolResult<Batch> {
    let rows = batch.row_count();
    let mut held = batch.into_columns();
    let make = |(at, Made { id, ty, print }): (usize, &Made)| {
        let found = held.iter().position(|column| column.column == *id);
        let found = found.ok_or_else(|| format!("the rows have no column {id}"))?;
        let column = match columns[at + 1..].iter().any(|later| later.id == *id) {
            true => held[found].clone(),
            false => held.swap_remove(found),
        };
        typed(column, *ty, *print)
    };
    Ok(Batch {
        rows,
        columns: (columns.iter().enumerate().map(make)).collect::<WcolResult<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::super::{Limits, Table, Tables};
    use super::*;

    /// A graph with no limit keeps none beside its answer's batches, so nothing checks its floors.
    #[test]
    fn no_limit_stays_none_beside_an_answers_batches() {
        let answer = ExecutionPlan::Footer(Vec::new());
        assert_eq!(Room::of(u64::MAX, &answer).graph, u64::MAX);
        assert!(Room::of(1 << 30, &answer).graph < 1 << 30);
    }

    /// Within a budget that has room for the last graph's floors, but not beside the batches its
    /// sinks make, it is planned with fewer tasks, as one with no room for the floors is. Of such
    /// budgets it takes the largest: a scan may ask for a large page's room past its floor.
    #[test]
    fn an_answers_batches_count_where_its_graph_is_checked() {
        let hits =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
        let tables = Arc::new(Tables::open(vec![Table::new("hits", vec![hits])]).unwrap());
        let sql = "SELECT a.UserID, COUNT(*) AS n, COUNT(DISTINCT b.URL) AS u FROM hits a \
                   JOIN hits b ON a.WatchID = b.WatchID GROUP BY a.UserID";
        let query = |memory| Query::new(Arc::clone(&tables), sql, Limits::new(4, memory));
        let threads = Threads::new(1);
        let tips = |memory: &u64| {
            let on = Runner {
                memory: *memory,
                ..Runner::new(&[], threads.into())
            };
            let query = query(*memory);
            let request = query.rows_request(threads);
            let fits = |most_tasks| {
                let savings = Savings {
                    most_tasks,
                    ..Savings::default()
                };
                let job = plan_rows(&request, &[], savings).unwrap();
                let room = Room::of(*memory, job.exec());
                (
                    on.check(&job, 0).unwrap().fits(),
                    room.runner(&on).check(&job, 0).unwrap().fits(),
                )
            };
            fits(None) == (true, false) && fits(Some(1)).1
        };
        let memory = (64..256).map(|mib| mib << 20).rfind(tips).unwrap();
        let rows = |memory| {
            let rows = AtomicUsize::new(0);
            let count = |batch: Batch| {
                rows.fetch_add(batch.rows, Ordering::Relaxed);
                Ok(())
            };
            let ran = query(memory).rows(threads, &AtomicBool::new(false), |_| Ok(count));
            ran.unwrap_or_else(|why| panic!("within {memory}: {why}"));
            rows.into_inner()
        };
        assert_eq!(rows(memory), rows(4 << 30));
    }
}
