//! Queries nested in a job's statement that run before the query that reads them, each as a
//! step of the job ([`crate::plan::job_plan`]): a graph of its own, run before the next is
//! planned. A subquery in an expression, `x [NOT] IN (SELECT ...)` or `(SELECT ...)`, prints
//! its rows for the host to hand back, and its values then stand in its place as literals
//! ([`inline`]); one the footer answers runs no graph. A set that may be too large to list is
//! written as a table, which its reader is joined to if it is, and listed from if not. A CTE or
//! derived table that groups or cuts its rows writes them as Parquet, which the host keeps for the
//! job's later graphs and whose footers it hands back; its readers read that table, as they read
//! the job's own.
//!
//! [`inline`]: crate::plan::sql_parser::inline

use crate::plan::refusal::{bad_input, refused};
use std::borrow::Cow;

use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::job_plan::table_format;
use crate::plan::join_plan::{known_part, plan_join};
use crate::plan::made::{all_batches, batches, Made, Make, Nulls, SetOf};
use crate::plan::made_rows::plan_made_rows;
use crate::plan::physical_plan::{GroupBytes, PhysicalPlannerConfig, Sink, ESTIMATED_GROUP_BYTES};
use crate::plan::query_dispatch::{plan_inlined, plan_logical_job, sql_error};
use crate::plan::sources::{SourceTable, Sources, StepColumns};
use crate::plan::sql_parser::{
    excluded, hashed, implied_most, left_out, listed, null_type, set_joined, subquery, tested,
    Answer, CastKind, Expr, FoundColumn, Inlined, KeyKind, LookupTable, MostValues, Name, Nesting,
    NumberKind, Query, Reads, SelectItem, Value, Written, MAX_LISTED,
};
use crate::plan::table_files::TableFiles;
use crate::plan::union_table::{cast_floats, type_nulls, union_columns, written_columns};
use wcol_data::catalog::{CatalogColumn, TimeUnit};
use wcol_data::date::civil_from_days;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedWcolBatch, WcolBatch, WcolColumn};
use wcol_exec::program::compute::{Ticks, Type};
use wcol_exec::program::lookup::LookupOf;
use wcol_exec::program::native::NativeHost;
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::coordinator::ExportColumn;
use wcol_exec::tasks::scan::program::{BitsOf, Keep, RowSend, Rows, ScanOutput, INTEGERS_A_ROW};

/// The most a subquery's values may take compiled as an IN list ([`wcol_predicate::in_bytes`]),
/// which every scan that tests them holds, and its floor counts: 65,536 numbers, fewer texts.
/// The list is also every scan's literals, which a host carries to each. A set of integers that a
/// join implies is no list, and has more room where the host says what its memory is
/// (`GraphMemory::set`).
const MAX_SET_BYTES: usize = MAX_LISTED as usize * wcol_predicate::in_value_bytes(None);

/// What a job's step gave.
#[derive(Clone, Copy, Debug)]
pub enum Gave<'s> {
    /// The rows its root printed, or the footers of the table it wrote.
    Bytes(&'s [u8]),
    /// What the host made of its rows ([`Make::read`]).
    Made(&'s Made),
}

impl<'s> Gave<'s> {
    pub(crate) fn bytes(self) -> WcolResult<&'s [u8]> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::Made(_) => Err("a step's rows made for others than read them".into()),
        }
    }
}

/// What a query job's nested queries answered, from the steps run so far.
pub enum Answered<'s, 'a> {
    /// The query that reads them, each one's answer, by id, and the steps after theirs.
    All(Box<Written<'a>>, Vec<Answer>, &'s [Gave<'s>]),
    /// The graph of the next to run, under its result columns, and its estimated group-state
    /// bytes; and what to make of its rows, on a host that says what its memory is.
    Next(ExecutionPlan, Vec<ResultColumn>, GroupBytes, Option<Make>),
}

/// A nested query's graph, its estimated group-state bytes and the columns it gives.
type Step = (ExecutionPlan, GroupBytes, StepColumns);

/// Why no more nested queries are answered.
enum Stop {
    /// A step is yet to run, and its rows to be made that.
    Run(Box<Step>, Option<Make>),
    Failed(WcolError),
}

impl<E: Into<WcolError>> From<E> for Stop {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

/// What a job's steps gave, in the order they ran, but for those already taken.
struct Given<'s>(&'s [Gave<'s>]);

impl<'s> Given<'s> {
    /// What `step`, the job's next, gave, or the footer in its place, and its columns.
    fn take(&mut self, step: Step) -> Result<(Cow<'s, [u8]>, StepColumns), Stop> {
        match (step, self.0) {
            ((ExecutionPlan::Footer(rows), _, columns), _) => Ok((Cow::Owned(rows), columns)),
            ((_, _, columns), [given, rest @ ..]) => {
                self.0 = rest;
                Ok((Cow::Borrowed(given.bytes()?), columns))
            }
            (step, []) => Err(Stop::Run(Box::new(step), None)),
        }
    }

    /// What `make` makes of the rows that `step`, the job's next, gave.
    fn made(&mut self, step: Step, make: Make) -> Result<Made, Stop> {
        match (&step.0, self.0) {
            (ExecutionPlan::Footer(rows), _) => Ok(make.read(rows)?),
            (_, [given, rest @ ..]) => {
                self.0 = rest;
                Ok(match given {
                    Gave::Bytes(rows) => make.read(rows)?,
                    Gave::Made(made) => Made::clone(made),
                })
            }
            (_, []) => Err(Stop::Run(Box::new(step), Some(make))),
        }
    }
}

/// The queries nested in `written`, answered in id order over `sources`: from the footer where it
/// answers a subquery, else from the next of `steps`, the root rows of a subquery's graph or the
/// footers of the table a table step wrote, which `sources` gains. The first left without an
/// answer is the graph to run next.
pub fn answer_subqueries<'s, 'a>(
    written: Written<'a>,
    sources: &mut Sources,
    steps: &'s [Gave<'s>],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Answered<'s, 'a>> {
    let mut given = Given(steps);
    match answer_each(written, sources, &mut given, batch_rows, config) {
        Ok((written, answers)) => Ok(Answered::All(Box::new(written), answers, given.0)),
        Err(Stop::Run(step, make)) => {
            let (exec, group_bytes, columns) = *step;
            let make = make.filter(|_| config.memory.is_some());
            Ok(Answered::Next(exec, columns.results, group_bytes, make))
        }
        Err(Stop::Failed(error)) => Err(error),
    }
}

/// [`answer_subqueries`]: the query, joined to each set past a list's cap ([`set_joined`]), and
/// the answers.
fn answer_each<'a>(
    mut written: Written<'a>,
    sources: &mut Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<(Written<'a>, Vec<Answer>), Stop> {
    let mut answers: Vec<Answer> = Vec::new();
    loop {
        while let Some(id) = no_longer_merged(&written, &answers)? {
            let nested = subquery(&written, id, &answers).map_err(sql_error)?;
            let nested = nested.ok_or("a query merged before is not numbered as it was")?;
            let step = plan_nested(nested, sources, batch_rows, config)?;
            let (footers, columns) = given.take(step)?;
            answers[id] = Answer::Table(sources.add(id, &footers, columns)?);
        }
        let id = answers.len();
        let Some(nested) = subquery(&written, id, &answers).map_err(sql_error)? else {
            return Ok((written, answers));
        };
        let nesting = nested.nesting;
        if nesting == Nesting::Merged {
            answers.push(Answer::Merged);
            continue;
        }
        if let Nesting::Lookup { key } = nesting {
            match answer_lookup(nested, key, sources, given, batch_rows, config)? {
                Some(table) => answers.push(Answer::Lookup(table)),
                // Its number is the same, and it is nested there as any other.
                None => hashed(&mut written, id),
            }
            continue;
        }
        if let Some(most) = implied_most(&written, id) {
            let set = answer_implied(nested, most, sources, given, batch_rows, config)?;
            if set.is_none() {
                left_out(&mut written, id);
            }
            answers.push(set.unwrap_or(Answer::Merged));
            continue;
        }
        if let Nesting::Operand { first, count } = nesting {
            let operand = |id| {
                let found = subquery(&written, id, &answers).map_err(sql_error)?;
                found.ok_or_else(|| WcolError::from("a UNION's operands are not numbered"))
            };
            let operands = (first..first + count).map(operand);
            let operands = operands.collect::<WcolResult<_>>()?;
            for (id, step) in (first..).zip(plan_union(operands, sources, batch_rows, config)?) {
                let (footers, columns) = given.take(step)?;
                let table = sources.add(first, &footers, columns)?;
                check_excluded(&written, id, sources.table(&table)?)?;
                answers.push(Answer::Table(table));
            }
            continue;
        }
        let cut = nested.query.limit.is_some_and(|rows| rows <= MAX_LISTED);
        let step = plan_nested(capped(nested.clone()), sources, batch_rows, config)?;
        if nesting == Nesting::Listed && !cut && may_be_past_cap(step.1) {
            let set = match tests_integers(&written, id, sources) {
                true => {
                    let of = (u64::MAX, Nulls::Tested);
                    answer_bits(nested, of, sources, given, batch_rows, config)?
                }
                false => None,
            };
            if let Some(set) = set.flatten() {
                answers.push(set);
                continue;
            }
            if let Some(joined) = set_joined(&written, id) {
                let answer = answer_set(&joined, &answers, sources, given, batch_rows, config)?;
                if matches!(answer, Answer::Table(_)) {
                    written = joined;
                }
                answers.push(answer);
                continue;
            }
        }
        let (rows, columns) = given.take(step)?;
        if nesting == Nesting::Table {
            let table = sources.add(id, &rows, columns)?;
            check_excluded(&written, id, sources.table(&table)?)?;
            answers.push(Answer::Table(table));
            continue;
        }
        match values(&batches(&rows)?, &columns)? {
            Ok(mut values) => {
                if nesting == Nesting::Value && values.is_empty() {
                    values.push(null_value(&columns));
                }
                answers.push(Answer::Values(values));
            }
            Err(unlisted) => written = set_joined(&written, id).ok_or(unlisted)?,
        }
    }
}

/// The first nested query of `written` that was answered as merged into its reader, and cannot be
/// now: its reader was joined since to a set past a list's cap, and a JOIN reads no JOIN.
fn no_longer_merged(written: &Written<'_>, answers: &[Answer]) -> WcolResult<Option<usize>> {
    for (id, answer) in answers.iter().enumerate() {
        if matches!(answer, Answer::Merged) {
            let nested = subquery(written, id, answers).map_err(sql_error)?;
            if nested.is_some_and(|nested| nested.nesting == Nesting::Table) {
                return Ok(Some(id));
            }
        }
    }
    Ok(None)
}

/// The rows a set's step gives, eight bytes each, may take this many times the room of the set. They
/// are read once for each graph after it, and no scan holds them.
const ROWS_OF_A_SET: usize = 4;

/// The rows of `table`, a looked-up JOIN's right side, by its column at place `key`: `None` where
/// the JOIN is to join them instead, as no step can give them, two are of one key, or the host has
/// no room for them. No step runs where the footers tell that they are too many.
fn answer_lookup(
    mut table: Inlined<'_>,
    key: usize,
    sources: &Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Option<LookupTable>, Stop> {
    let Some(room) = config.memory.map(|memory| memory.lookup()) else {
        return Ok(None);
    };
    let most = (room / (size_of::<i64>() * table.query.select.len().max(1))) as u64;
    table.query.limit = Some(most + 1);
    let read = match table.query.from.table() {
        Some(read) => sources.table(read.0)?,
        None => return Ok(None),
    };
    let names: Vec<_> = table.written.iter().map(SelectItem::name).collect();
    let step = match plan_nested(table, sources, batch_rows, config) {
        Err(error) if error.class() == ErrorClass::Refused => return Ok(None),
        step => step?,
    };
    if known_rows(&step.0, read.files()).is_some_and(|rows| rows > most as f64) {
        return Ok(None);
    }
    let (results, numbers) = (step.2.results.clone(), step.2.numbers.clone());
    if results.iter().any(|column| column.print == Print::Uuid) {
        return Ok(None);
    }
    let typed = |id: u32| Some((id, scanned(&step.0)?.get(id as usize)?.clone()));
    let others = (results.iter().enumerate()).filter(|(at, _)| *at != key);
    let Some(columns) = others.map(|(_, result)| typed(result.column)).collect() else {
        return Ok(None);
    };
    let of = LookupOf {
        key: results[key].column,
        columns,
        room,
    };
    let Made::Lookup(Some(rows)) = given.made(step, Make::Lookup { of, most })? else {
        return Ok(None);
    };
    let mut place = 0;
    let columns = (names.into_iter().enumerate())
        .filter_map(|(at, name)| Some((at, name?)))
        .map(|(at, name)| {
            let found = (at != key).then(|| {
                place += 1;
                FoundColumn {
                    at: place - 1,
                    print: results[at].print,
                    number: numbers[at],
                }
            });
            (name.0.to_string(), found)
        });
    let columns = columns.collect();
    Ok(Some(LookupTable { rows, columns }))
}

/// The catalog of the rows that the scans of `step` give: none of an answer from the footers.
fn scanned(step: &ExecutionPlan) -> Option<&[CatalogColumn]> {
    let ExecutionPlan::Graph(graph) = step else {
        return None;
    };
    graph.tasks.iter().find_map(|task| match &task.program {
        TaskProgram::Scan(scan) => Some(&scan.catalog[..]),
        _ => None,
    })
}

/// The values of `set`, which a join implies: `None` where the join runs without it, as no step of
/// its own can give them, or they are more than `most`, or no list has them, or the host has no
/// room for them. No step runs where the footers tell that they are too many. Where only the step's
/// rows tell, the step is one of those `given`.
fn answer_implied(
    mut set: Inlined<'_>,
    most: MostValues,
    sources: &Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Option<Answer>, Stop> {
    let read = set_column(&set.query, sources)?;
    let integers = read
        .filter(|(table, column)| table.key_kind(column) == Some(KeyKind::Integer))
        .map(|(table, column)| table.integers_between(column));
    let room = (config.memory).map_or(MAX_SET_BYTES, |memory| memory.set());
    let listed = most.listed.min(MAX_LISTED);
    if integers.is_some() {
        let bits = (most.held, Nulls::Unmatched);
        if let Some(set) = answer_bits(set.clone(), bits, sources, given, batch_rows, config)? {
            return Ok(set);
        }
    }
    let most = match integers {
        // The footers may not tell how far apart they are: then the step may.
        Some(between) if between.is_none_or(|between| between / 8 <= room as u64) => most
            .held
            .min((room / size_of::<i64>() * ROWS_OF_A_SET) as u64),
        _ => listed,
    };
    set.query.limit = Some(most + 1);
    let keyed = read.and_then(|(table, column)| table.looks_like_key(column).then_some(table));
    if keyed.is_some() {
        // To group them would drop none, and read them all where the limit stops sooner.
        set.query.group_by.clear();
    }
    let step = match plan_nested(set, sources, batch_rows, config) {
        Err(error) if error.class() == ErrorClass::Refused => return Ok(None),
        step => step?,
    };
    // Each row it keeps is another value.
    let known = keyed.and_then(|table| known_rows(&step.0, table.files()));
    if known.is_some_and(|rows| rows > most as f64) {
        return Ok(None);
    }
    if integers.is_some() {
        let of = SetOf {
            column: step.2.results[0].column,
            most,
            room,
            listed,
        };
        return match given.made(step, Make::Set(of))? {
            Made::Set(set) => Ok(set),
            Made::Lookup(_) => Err(Stop::Failed("a set's rows made to be looked up".into())),
        };
    }
    let (rows, columns) = given.take(step)?;
    let Some(batches) = all_batches(&rows, most)? else {
        return Ok(None);
    };
    Ok(values(&batches, &columns)?.ok().map(Answer::Values))
}

/// Whether what `written` tests by IN of nested query `id` is a column of integers, as its set is to
/// be for bits of those to be one.
fn tests_integers(written: &Written<'_>, id: usize, sources: &Sources) -> bool {
    let tested = tested(written, id).and_then(|(table, column)| {
        let table = sources.table(table.0).ok()?;
        table.key_kind(column.0)
    });
    tested == Some(KeyKind::Integer)
}

/// The integers of `set`, which are of use where they are no more than `most`, as bits that each of
/// its step's scans collects, which sends no row: `None` where it selects no column of integers that
/// the footers tell the least and the greatest of, or does more than that, or its host has no room
/// for what they all send. Of a set that is of no use, none in it.
fn answer_bits(
    mut set: Inlined<'_>,
    (most, nulls): (u64, Nulls),
    sources: &Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Option<Option<Answer>>, Stop> {
    let Some((memory, host)) = config.memory.as_ref().zip(NativeHost::HERE) else {
        return Ok(None);
    };
    let keyed = set_column(&set.query, sources)?
        .filter(|(table, column)| table.key_kind(column) == Some(KeyKind::Integer));
    let range = keyed.and_then(|(table, column)| Some((table, column, table.integers(column)?)));
    let Some((table, column, (least, span))) = range.filter(|_| is_every_row(&set.query)) else {
        return Ok(None);
    };
    let is_key = table.looks_like_key(column);
    // Each scan has a value but once.
    set.query.group_by.clear();
    set.query.distinct = false;
    let mut step = match plan_nested(set, sources, batch_rows, config) {
        Err(error) if error.class() == ErrorClass::Refused => return Ok(Some(None)),
        step => step?,
    };
    let of = BitsOf {
        least,
        span,
        most,
        host,
    };
    if !gives_bits(&mut step.0, of, memory.set()) {
        return Ok(None);
    }
    // Each row of a key that it keeps is another value.
    let known = known_rows(&step.0, table.files()).filter(|_| is_key);
    if known.is_some_and(|rows| rows > most as f64) {
        return Ok(Some(None));
    }
    match given.made(step, Make::Bits(of, nulls))? {
        Made::Set(set) => Ok(Some(set)),
        Made::Lookup(_) => Err(Stop::Failed("a set's rows made to be looked up".into())),
    }
}

/// Whether `set`, of one column, has a value for each row its WHERE keeps, or each of those once.
fn is_every_row(set: &Query<'_>) -> bool {
    let is_key = |key: &Expr<'_>| *key == set.select[0].expr;
    let is_cut = set.limit.is_some() || set.offset.is_some();
    let is_filtered = set.having.is_some() || set.qualify.is_some() || !set.sets.is_empty();
    !is_cut && !is_filtered && set.group_by.iter().all(is_key)
}

/// `step`, which gives the rows of one column, with its tasks that send them giving `of` instead:
/// whether they can, in `room` for what they all send.
fn gives_bits(step: &mut ExecutionPlan, of: BitsOf, room: usize) -> bool {
    let ExecutionPlan::Graph(graph) = step else {
        return false;
    };
    let mut kept = Vec::new();
    for task in &mut graph.tasks {
        let output = match &mut task.program {
            TaskProgram::Scan(scan) => &mut scan.output,
            TaskProgram::Join(join) => &mut join.output,
            TaskProgram::Reducer(_) => return false,
            TaskProgram::Finaliser(_) => continue,
        };
        match output {
            ScanOutput::Rows(Rows {
                columns,
                keep,
                send: RowSend::Coordinator,
            }) if columns.len() == 1 && *keep == Keep::All => kept.push(keep),
            // To a join of the step's own.
            ScanOutput::Rows(Rows {
                send: RowSend::Hash { .. },
                ..
            }) => {}
            _ => return false,
        }
    }
    let sent = of.span.div_ceil(INTEGERS_A_ROW) * size_of::<i64>() as u64;
    let has_room = sent.saturating_mul(kept.len() as u64) <= room as u64;
    if has_room {
        kept.into_iter().for_each(|keep| *keep = Keep::Bits(of));
    }
    has_room
}

/// The table `set` reads and the one column of it that it selects, where that is all it is.
fn set_column<'s, 'q>(
    set: &Query<'q>,
    sources: &'s Sources,
) -> WcolResult<Option<(&'s SourceTable, &'q str)>> {
    let (Some(table), [item]) = (set.from.table(), &set.select[..]) else {
        return Ok(None);
    };
    let (Expr::Name(Name::Bare(column)) | Expr::Name(Name::Column { column, .. })) = &item.expr
    else {
        return Ok(None);
    };
    Ok(Some((sources.table(table.0)?, column.0)))
}

/// The rows of `files` that `step`, a graph of their scans, keeps, where the footers tell
/// ([`known_part`]).
fn known_rows(step: &ExecutionPlan, files: TableFiles<'_>) -> Option<f64> {
    let ExecutionPlan::Graph(graph) = step else {
        return None;
    };
    let filter = graph.tasks.iter().find_map(|task| match &task.program {
        TaskProgram::Scan(scan) => Some(&scan.filter),
        _ => None,
    })?;
    Some(known_part(filter, files.objects())? * files.rows() as f64)
}

/// Whether a set of `group_bytes` may give more than [`MAX_LISTED`], for all the footers tell.
fn may_be_past_cap(group_bytes: GroupBytes) -> bool {
    let (GroupBytes::Estimate(bytes) | GroupBytes::UpperBound(bytes)) = group_bytes;
    bytes > MAX_LISTED * ESTIMATED_GROUP_BYTES
}

/// The set that `joined`, the query joined to it, reads as its next nested query, run once: the
/// table it is joined to, or where that turns out within a list's cap, the values it holds.
fn answer_set(
    joined: &Written<'_>,
    answers: &[Answer],
    sources: &mut Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Answer, Stop> {
    let id = answers.len();
    let set = subquery(joined, id, answers).map_err(sql_error)?;
    let set = set.ok_or("a set joined to its reader is not numbered as it was")?;
    let (footers, columns) = given.take(plan_nested(set, sources, batch_rows, config)?)?;
    let table = sources.add(id, &footers, columns)?;
    if sources.table(&table)?.files().rows() <= MAX_LISTED {
        let listed = capped(listed(&table).map_err(sql_error)?);
        let (rows, columns) = given.take(plan_nested(listed, sources, batch_rows, config)?)?;
        if let Ok(values) = values(&batches(&rows)?, &columns)? {
            return Ok(Answer::Values(values));
        }
    }
    check_excluded(joined, id, sources.table(&table)?)?;
    Ok(Answer::Table(table))
}

/// Refuses `table`, nested query `id` of `written`, where it is a set that NOT IN tests by a join
/// and that has a NULL.
fn check_excluded(written: &Written<'_>, id: usize, table: &SourceTable) -> WcolResult<()> {
    let null = |column: &CatalogColumn| column.may_be_null();
    // A set has one column, which spares a look through the whole query for any other table.
    let one = table.files().leaves()?.len() == 1;
    if one && excluded(written, id) && table.files().catalog()?.iter().any(null) {
        return Err(refused(
            "NOT IN of a set past an IN list's cap that has a NULL, which keeps no row",
        ));
    }
    Ok(())
}

/// The step of each of a UNION ALL's `operands`, which write their rows to one table
/// ([`union_columns`]). Each is planned to learn what it writes, and again where that makes its
/// query another: its NULLs typed, or its integers cast to the table's floats.
/// A job's steps keep no plan, so this runs again for each of them.
fn plan_union(
    mut operands: Vec<Inlined<'_>>,
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Vec<Step>> {
    let plan = |operand: &Inlined<'_>| -> WcolResult<(Step, Vec<(ExportColumn, Print)>)> {
        let mut step = plan_nested(operand.clone(), sources, batch_rows, config)?;
        let written = written_columns(&mut step.0).into_iter().next();
        let written = written.ok_or("an operand of a UNION writes no file")?;
        let prints = step.2.results.iter().map(|column| column.print);
        let file = written.iter().cloned().zip(prints).collect();
        Ok((step, file))
    };
    let plan_all = |operands: &[Inlined<'_>]| -> WcolResult<(Vec<_>, Vec<_>)> {
        let planned: Vec<_> = operands.iter().map(plan).collect::<WcolResult<_>>()?;
        Ok(planned.into_iter().unzip())
    };
    let (mut steps, mut files) = plan_all(&operands)?;
    let types: Vec<Vec<_>> = (files.iter().zip(&steps))
        .map(|(file, (_, _, columns))| {
            let columns = file.iter().zip(&columns.numbers);
            columns
                .map(|((_, print), number)| null_among(*print, *number))
                .collect()
        })
        .collect();
    let mut queries: Vec<_> = operands
        .iter_mut()
        .map(|operand| &mut operand.query)
        .collect();
    if type_nulls(&mut queries, &types) {
        (steps, files) = plan_all(&operands)?;
    }
    let table = union_columns(&files)?;
    let numbers: Vec<_> = (0..table.len())
        .map(|at| {
            let of_each = steps.iter().filter_map(|step| step.2.numbers.get(at));
            of_each.max().copied()
        })
        .collect();
    for ((operand, step), file) in operands.iter_mut().zip(&mut steps).zip(&files) {
        if cast_floats(&mut operand.query, file, &table)? {
            (*step, _) = plan(operand)?;
        }
        for (number, widest) in step.2.numbers.iter_mut().zip(&numbers) {
            *number = widest.unwrap_or(*number);
        }
        for columns in written_columns(&mut step.0) {
            *columns = table.iter().map(|(column, _)| column.clone()).collect();
        }
    }
    Ok(steps)
}

/// `nested`, a subquery's to give at most one row past what is taken: past [`MAX_LISTED`] for IN,
/// past one for a value, so that more are refused.
fn capped(mut nested: Inlined<'_>) -> Inlined<'_> {
    let cap = match nested.nesting {
        Nesting::Listed => MAX_LISTED + 1,
        Nesting::Value => 2,
        Nesting::Table | Nesting::Merged | Nesting::Operand { .. } | Nesting::Lookup { .. } => {
            return nested
        }
    };
    let limit = &mut nested.query.limit;
    *limit = Some(limit.map_or(cap, |limit| limit.min(cap)));
    nested
}

/// The graph of `nested`, a query of one table among `sources`, a JOIN of two or a VALUES. A
/// subquery's root prints its one column. A table step's tasks write its rows as Parquet.
fn plan_nested(
    nested: Inlined<'_>,
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Step> {
    let Inlined {
        query,
        written,
        nesting,
    } = nested;
    let mut config = config.clone();
    match nesting {
        Nesting::Listed | Nesting::Value | Nesting::Lookup { .. } => {
            // Every row of it, whatever cap the job's answer has.
            config.sink = Sink::ROWS;
        }
        Nesting::Table | Nesting::Merged | Nesting::Operand { .. } => {
            config.sink = Sink::Parquet(table_format(&config));
            config.share_files(match nesting {
                Nesting::Operand { count, .. } => count,
                _ => 1,
            });
        }
    }
    let (exec, plan, columns) = match query.from {
        Reads::Made(rows) => {
            let (exec, columns) = plan_made_rows(&rows, &written, &config)?;
            return Ok((exec, GroupBytes::NONE, columns));
        }
        Reads::Join(_) => plan_join(query, &written, sources)?.place(batch_rows, &config)?,
        Reads::Table(table) => {
            let table = sources.table(table.0)?;
            let leaves = table.files().leaves()?;
            let planned = plan_inlined(query, &written, leaves, table.numbers())?;
            let output = planned.1.clone();
            let table = table.planned()?;
            let (exec, plan, results) = plan_logical_job(planned, &table, batch_rows, &config)?;
            (exec, plan, StepColumns::new(results, &output))
        }
    };
    let width = columns.results.len();
    if matches!(nesting, Nesting::Listed | Nesting::Value) && width != 1 {
        return Err(bad_input(format!("a subquery of {width} columns, not one")));
    }
    Ok((exec, plan.estimated_group_bytes(), columns))
}

/// The type of a NULL among values that print as `print`, `number`s in DuckDB if not texts. How
/// they are held only tells apart those that print plain, and a DECIMAL held as an integer of its
/// digits prints as a DECIMAL: every other number but an integer is held in a double.
fn null_among(print: Print, number: Option<NumberKind>) -> CastKind {
    let held = match number {
        None => Type::Text,
        Some(NumberKind::Integer) => Type::Int,
        Some(_) => Type::Float,
    };
    null_type(print, held)
}

/// A NULL of the first of `columns` as a literal, of the type its values' literals have: a
/// TIMESTAMP's is in microseconds ([`integer`]).
fn null_value(columns: &StepColumns) -> Value {
    let print = match columns.results[0].print {
        Print::Timestamp { utc, .. } => Print::Timestamp {
            unit: TimeUnit::Micros,
            utc,
        },
        print => print,
    };
    Value::Null(null_among(print, columns.numbers[0]))
}

/// The values of the first of `columns` in `batches`, as literals, or why no list has
/// them: one is no literal, or together they are past [`MAX_SET_BYTES`].
fn values(
    batches: &[OwnedWcolBatch],
    columns: &StepColumns,
) -> WcolResult<Result<Vec<Value>, WcolError>> {
    let (column, number) = (&columns.results[0], columns.numbers[0]);
    // A literal's time is in microseconds.
    if let Print::Time { .. }
    | Print::Uuid
    | Print::Timestamp {
        unit: TimeUnit::Nanos,
        ..
    } = column.print
    {
        return Ok(Err(refused(
            "a subquery of a TIME or UUID column, or of a TIMESTAMP in nanoseconds",
        )));
    }
    let (mut values, mut listed) = (Vec::new(), 0usize);
    for batch in batches {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = of_column(&view, column.column)?;
        for row in 0..view.row_count {
            let value = match found.entry(row)? {
                None => null_value(columns),
                Some(Entry::Int(value)) => match integer(value, column.print) {
                    Some(value) => value,
                    None => {
                        return Ok(Err(refused(
                            "a subquery's DATE or TIMESTAMP outside years 1 to 9999",
                        )))
                    }
                },
                Some(Entry::Float(value)) => {
                    Value::float(value, number.unwrap_or(NumberKind::Double))
                        .ok_or_else(|| refused("a subquery's NaN or infinity"))?
                }
                Some(Entry::Bytes(bytes)) => {
                    let Ok(text) = std::str::from_utf8(bytes) else {
                        return Ok(Err(refused("a subquery's text that is not UTF-8")));
                    };
                    // A SUM past `i64`, as the finaliser writes it.
                    let units = || {
                        let units = text.parse::<i128>();
                        units.map_err(|err| format!("a subquery's SUM: {err}"))
                    };
                    match (column.print, number) {
                        (Print::Decimal { scale }, _) => Value::Decimal {
                            units: units()?,
                            scale,
                        },
                        (_, Some(_)) => Value::Sum(units()?),
                        (_, None) => Value::Text(text.to_owned()),
                    }
                }
            };
            let text = match &value {
                Value::Text(text) => Some(text.as_str()),
                _ => None,
            };
            listed = listed.saturating_add(wcol_predicate::in_value_bytes(text));
            values.push(value);
        }
    }
    if listed > MAX_SET_BYTES {
        return Ok(Err(refused(format!(
            "a subquery's values, {listed} bytes or more as an IN list in each scan, past its cap \
             of {MAX_SET_BYTES}, but in a condition of WHERE or CASE"
        ))));
    }
    Ok(Ok(values))
}

/// The one column of a subquery's rows.
fn of_column<'a>(batch: &WcolBatch<'a>, column: u32) -> WcolResult<&'a WcolColumn<'a>> {
    let found = batch.columns.iter().find(|found| found.column() == column);
    found.ok_or_else(|| "a subquery's rows lack its column".into())
}

/// What `value`, of a column that prints as `print`, stands for: `None` of a day or time outside
/// the years 1 to 9999, which no literal names.
fn integer(value: i64, print: Print) -> Option<Value> {
    let named = |days| {
        let (year, month, day) = civil_from_days(days);
        (1..=9999)
            .contains(&year)
            .then(|| format!("{year:04}-{month:02}-{day:02}"))
    };
    Some(match print {
        Print::Date => Value::Date(named(value)?),
        Print::Timestamp { unit, utc } => {
            named(value.div_euclid(Ticks::Of(unit).per_day()))?;
            let digits = TimeUnit::Micros.digits().checked_sub(unit.digits())?;
            let micros = value.checked_mul(10i64.pow(digits.into()))?;
            Value::Timestamp { micros, utc }
        }
        Print::Decimal { scale } => Value::Decimal {
            units: value.into(),
            scale,
        },
        Print::Boolean => Value::Truth(value != 0),
        Print::Plain | Print::Time { .. } | Print::Uuid => Value::Int(value),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// In microseconds, whatever its column counts, and none outside the years a literal names.
    #[test]
    fn a_time_is_a_value_in_the_years_a_literal_names() {
        let read = |value, unit| integer(value, Print::Timestamp { unit, utc: true });
        let instant = |micros| Some(Value::Timestamp { micros, utc: true });
        assert_eq!(read(-1, TimeUnit::Millis), instant(-1000));
        assert_eq!(read(1, TimeUnit::Seconds), instant(1_000_000));
        assert_eq!(read(1, TimeUnit::Micros), instant(1));
        let last = 253_402_300_800_000_000;
        assert_eq!(read(last - 1, TimeUnit::Micros), instant(last - 1));
        for past in [last, i64::MAX, i64::MIN] {
            assert_eq!(read(past, TimeUnit::Micros), None, "{past}");
        }
        assert_eq!(integer(-719_163, Print::Date), None);
    }
}
