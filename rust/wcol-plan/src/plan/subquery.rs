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
use std::ops::Range;
use std::sync::Arc;

#[cfg(feature = "trino")]
use crate::plan::column_types::alike;
use crate::plan::column_types::{key_kind, typed_step};
use crate::plan::execution_graph::ExecutionPlan;
use crate::plan::job_plan::{table_format, take_footers};
use crate::plan::join_plan::plan_join;
use crate::plan::physical_plan::{
    GroupBytes, ParquetMetadataCatalog, PhysicalPlannerConfig, Sink, WcolPhysicalPlan,
    ESTIMATED_GROUP_BYTES,
};
use crate::plan::query_dispatch::{plan_inlined, plan_logical_job, sql_error, Table};
use crate::plan::result::row_frames;
use crate::plan::sql_parser::{
    excluded, implied_most, left_out, listed, null_print, null_type, one_value, set_joined,
    subquery, Answer, CastKind, Expr, Inlined, Nesting, NumberKind, OutputItem, Reads, Source,
    TableShape, Value, Written, MAX_LISTED,
};
use crate::plan::table_files::{TableFile, TableFiles};
use crate::plan::union_table::{cast_floats, type_nulls, union_columns, written_columns};
use wcol_data::catalog::{CatalogColumn, TimeUnit};
use wcol_data::date::{civil_from_days, days_from_text};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedColumn, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::compute::{Ticks, Type};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::coordinator::ExportColumn;
use wcol_parquet::Plan;

/// The most a subquery's values may take compiled as an IN list ([`wcol_predicate::in_bytes`]),
/// which every scan that tests them holds, and its floor counts: 65,536 numbers, fewer texts.
/// The list is also every scan's literals, which a host carries to each.
const MAX_SET_BYTES: usize = MAX_LISTED as usize * wcol_predicate::in_value_bytes(None);

/// The tables a job's graphs read: its own, in its request's order, then each table step's, in
/// the order the steps ran.
#[derive(Default)]
pub struct Sources {
    tables: Vec<SourceTable>,
}

/// How many integers there are from the least to the greatest of column `leaf` in `files`, where
/// every row group's statistics have both.
fn integers_between(files: &[(String, TableFile)], leaf: usize) -> Option<u64> {
    let files = TableFiles::of(files);
    let chunks = (files.objects().iter()).flat_map(|(_, footer)| &footer.chunks);
    let (mut least, mut most) = (i64::MAX, i64::MIN);
    for chunk in chunks.filter(|chunk| chunk.leaf as usize == leaf) {
        let (min, max) = chunk.int_range?;
        (least, most) = (least.min(min), most.max(max));
    }
    (least <= most).then(|| most.abs_diff(least).saturating_add(1))
}

/// A table a job's graphs read.
pub struct SourceTable {
    name: String,
    /// Its files by id, whose columns are the table's: of a table that has no data files, one of
    /// no rows, which no host has.
    files: Vec<(String, TableFile)>,
    /// Where its objects are among those of all the tables, in their order: the ReadAt sources
    /// its scans read. A host lists the objects it keeps so, after the job's sources.
    places: Range<usize>,
    /// [`TableFiles::statistics`] of its files, if the host keeps them.
    statistics: Option<Arc<ParquetMetadataCatalog>>,
    /// Of a step's table, what DuckDB computes each of its columns as: `None` of a text.
    numbers: Option<Vec<Option<NumberKind>>>,
}

/// The columns a step writes.
pub(crate) struct StepColumns {
    pub results: Vec<ResultColumn>,
    /// What DuckDB computes each as: `None` of a text.
    numbers: Vec<Option<NumberKind>>,
}

impl StepColumns {
    /// `results`, the result columns `output` of a query.
    pub fn new(results: Vec<ResultColumn>, output: &[OutputItem]) -> Self {
        let numbers = output.iter().map(|item| item.number).collect();
        Self { results, numbers }
    }
}

impl SourceTable {
    pub(crate) fn files(&self) -> TableFiles<'_> {
        TableFiles::of(&self.files)
    }

    pub fn places(&self) -> &Range<usize> {
        &self.places
    }

    /// Whether it is one of the job's own, not one a step wrote.
    pub fn is_own(&self) -> bool {
        self.numbers.is_none()
    }

    /// What DuckDB computes its columns as: of a step's table alone.
    pub fn numbers(&self) -> &[Option<NumberKind>] {
        self.numbers.as_deref().unwrap_or(&[])
    }

    /// What planning reads of it: its scans read its objects where they are among all the
    /// tables'.
    pub(crate) fn planned(&self) -> WcolResult<Table<'_>> {
        let (files, start) = (self.files(), self.places.start);
        match &self.statistics {
            Some(known) => Table::known(files, Cow::Borrowed(known), start),
            None => Table::new(files, start),
        }
    }
}

impl Sources {
    /// The next table, `name`, of `files` by id, of which a host has the first `hosted`.
    fn push(
        &mut self,
        name: &str,
        files: Vec<(String, TableFile)>,
        hosted: usize,
        statistics: Option<Arc<ParquetMetadataCatalog>>,
        numbers: Option<Vec<Option<NumberKind>>>,
    ) {
        let start = self.tables.last().map_or(0, |table| table.places.end);
        self.tables.push(SourceTable {
            name: name.to_string(),
            files,
            places: start..start + hosted,
            statistics,
            numbers,
        });
    }

    /// The job's next table, `table`, its files `files` by id, and their `statistics` if the host
    /// keeps them: each before any step's.
    pub fn add_own(
        &mut self,
        table: &str,
        files: Vec<(String, TableFile)>,
        statistics: Option<Arc<ParquetMetadataCatalog>>,
    ) {
        let hosted = files.len();
        self.push(table, files, hosted, statistics, None);
    }

    /// The job's next table, `table`, which has no data files, and `columns`' schema: a footer of
    /// no rows.
    pub fn add_empty(&mut self, table: &str, columns: Plan) {
        let file = TableFile::Parquet(Arc::new(columns));
        self.push(table, vec![(table.to_string(), file)], 0, None, None);
    }

    /// What a query's rewrites know of the job's own tables.
    pub fn shapes(&self) -> Vec<TableShape<'_>> {
        let own = self.tables.iter().filter(|table| table.is_own());
        own.filter_map(|table| {
            let files = &table.files;
            let leaves = files.first()?.1.leaves();
            Some(TableShape {
                name: &table.name,
                columns: leaves.iter().map(|leaf| leaf.name.as_str()).collect(),
                key: Box::new(|at| key_kind(&leaves[at])),
                is_bytes: (leaves.iter().map(|leaf| leaf.physical.is_bytes())).collect(),
                #[cfg(feature = "trino")]
                alike: leaves.iter().map(alike).collect(),
                rows: files.iter().map(|(_, file)| file.rows()).sum(),
                values: Box::new(|leaf| integers_between(files, leaf)),
            })
        })
        .collect()
    }

    /// Table `from`.
    pub fn table(&self, from: &str) -> WcolResult<&SourceTable> {
        let table = self
            .tables
            .iter()
            .find(|table| table.name.eq_ignore_ascii_case(from));
        table.ok_or_else(|| {
            let message = format!("FROM {from} is not a table in sources");
            bad_input(message)
        })
    }

    /// The table nested query `id` wrote of its `columns`, from `step`, the footers its
    /// host read of the objects it kept: its name. Its next objects, where the step before this
    /// one wrote it too.
    fn add(&mut self, id: usize, mut step: &[u8], columns: StepColumns) -> WcolResult<String> {
        let name = format!("#{id}");
        let footers = take_footers(&mut step)?;
        if !step.is_empty() {
            return Err("trailing bytes after a table step's footers".into());
        }
        let typed = footers.into_iter().map(|footer| {
            let typed = typed_step(Arc::unwrap_or_clone(footer), &columns.results);
            TableFile::Parquet(Arc::new(typed))
        });
        let last = self.tables.last_mut().filter(|last| last.name == name);
        let first = last.as_ref().map_or(0, |table| table.files.len());
        let ids = (first..).map(|at| format!("{name}#{at}"));
        let files: Vec<_> = ids.zip(typed).collect();
        match last {
            Some(table) => {
                table.places.end += files.len();
                table.files.extend(files);
            }
            None => {
                let hosted = files.len();
                self.push(&name, files, hosted, None, Some(columns.numbers));
            }
        }
        Ok(name)
    }
}

/// What a query job's nested queries answered, from the steps run so far.
pub enum Answered<'s, 'a> {
    /// The query that reads them, each one's answer, by id, and the steps after theirs.
    All(Box<Written<'a>>, Vec<Answer>, &'s [&'s [u8]]),
    /// The graph of the next to run, under its result columns, and its estimated group-state
    /// bytes.
    Next(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
}

/// A nested query's graph, its physical plan and the columns it gives.
type Step = (ExecutionPlan, WcolPhysicalPlan, StepColumns);

/// Why no more nested queries are answered.
enum Stop {
    /// A step is yet to run.
    Run(Box<Step>),
    Failed(WcolError),
}

impl<E: Into<WcolError>> From<E> for Stop {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

/// What a job's steps gave, in the order they ran, but for those already taken.
struct Given<'s>(&'s [&'s [u8]]);

impl<'s> Given<'s> {
    /// What `step`, the job's next, gave, or the footer in its place, and its columns.
    fn take(&mut self, step: Step) -> Result<(Cow<'s, [u8]>, StepColumns), Stop> {
        match (step, self.0) {
            ((ExecutionPlan::Footer(rows), _, columns), _) => Ok((Cow::Owned(rows), columns)),
            ((_, _, columns), [given, rest @ ..]) => {
                self.0 = rest;
                Ok((Cow::Borrowed(given), columns))
            }
            (step, []) => Err(Stop::Run(Box::new(step))),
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
    steps: &'s [&'s [u8]],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Answered<'s, 'a>> {
    let mut given = Given(steps);
    match answer_each(written, sources, &mut given, batch_rows, config) {
        Ok((written, answers)) => Ok(Answered::All(Box::new(written), answers, given.0)),
        Err(Stop::Run(step)) => {
            let (exec, plan, columns) = *step;
            let group_bytes = plan.estimated_group_bytes();
            Ok(Answered::Next(exec, columns.results, group_bytes))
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
        let id = answers.len();
        let Some(nested) = subquery(&written, id, &answers).map_err(sql_error)? else {
            return Ok((written, answers));
        };
        let nesting = nested.nesting;
        if nesting == Nesting::Merged {
            answers.push(Answer::Merged);
            continue;
        }
        if let Some(most) = implied_most(&written, id) {
            answers.push(
                match answer_implied(nested, most, sources, given, batch_rows, config)? {
                    Some(values) => Answer::Values(values),
                    None => {
                        left_out(&mut written, id);
                        Answer::Merged
                    }
                },
            );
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
        let step = plan_nested(nested, sources, batch_rows, config)?;
        if nesting == Nesting::Listed && !cut && may_be_past_cap(&step.1) {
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
        match values(&rows, &columns)? {
            Ok(mut values) => {
                if nesting == Nesting::Value && values.is_empty() {
                    let null = null_among(columns.results[0].print, columns.numbers[0]);
                    values.push(Value::Null(null));
                }
                answers.push(Answer::Values(values));
            }
            Err(unlisted) => written = set_joined(&written, id).ok_or(unlisted)?,
        }
    }
}

/// The values of `set`, which a join implies: `None` where they are more than `most`, or no list
/// has them, or no step of its own can give them, or the host has no room for them, as the join
/// runs without it. Its step has run by then all the same, and is one of those `given`.
fn answer_implied(
    mut set: Inlined<'_>,
    most: u64,
    sources: &Sources,
    given: &mut Given<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Option<Vec<Value>>, Stop> {
    set.query.limit = Some(most + 1);
    let step = match plan_nested(set, sources, batch_rows, config) {
        Err(error) if error.class() == ErrorClass::Refused => return Ok(None),
        step => step?,
    };
    let (rows, columns) = given.take(step)?;
    if !config.implied_sets {
        return Ok(None);
    }
    let listed = values(&rows, &columns)?.ok();
    Ok(listed.filter(|values| values.len() as u64 <= most))
}

/// Whether `plan`, a set's, may give more than [`MAX_LISTED`], for all the footers tell.
fn may_be_past_cap(plan: &WcolPhysicalPlan) -> bool {
    let (GroupBytes::Estimate(bytes) | GroupBytes::UpperBound(bytes)) =
        plan.estimated_group_bytes();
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
        let listed = listed(&table).map_err(sql_error)?;
        let (rows, columns) = given.take(plan_nested(listed, sources, batch_rows, config)?)?;
        if let Ok(values) = values(&rows, &columns)? {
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

/// The graph of `nested`, a query of one table among `sources`, or a JOIN of two. A subquery's
/// root prints its one column, at most one row past what is taken: past [`MAX_LISTED`] for IN,
/// past one for a value, so that more are refused. A table step's tasks write its rows as
/// Parquet.
fn plan_nested(
    nested: Inlined<'_>,
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Step> {
    let Inlined {
        mut query,
        written,
        nesting,
    } = nested;
    let mut config = config.clone();
    match nesting {
        Nesting::Listed | Nesting::Value => {
            let cap = if nesting == Nesting::Listed {
                MAX_LISTED + 1
            } else {
                2
            };
            query.limit = Some(query.limit.map_or(cap, |limit| limit.min(cap)));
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
    Ok((exec, plan, columns))
}

/// The type of a NULL among values that print as `print`, `number`s in DuckDB if not texts.
fn null_among(print: Print, number: Option<NumberKind>) -> CastKind {
    let held = match number {
        None => Type::Text,
        Some(NumberKind::Integer) => Type::Int,
        Some(_) => Type::Float,
    };
    null_type(print, held)
}

/// The values of the first of `columns` in row frames `rows`, as literals, or why no list has
/// them: one is no literal, or together they are past [`MAX_SET_BYTES`].
fn values(rows: &[u8], columns: &StepColumns) -> WcolResult<Result<Vec<Value>, WcolError>> {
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
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    ingress.finish_feed()?;
    let null = || Value::Null(null_among(column.print, number));
    let (mut values, mut listed) = (Vec::new(), 0usize);
    for batch in ingress.take_batches() {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = (view.columns.iter())
            .find(|found| found.column() == column.column)
            .ok_or("a subquery's rows lack its column")?;
        for row in 0..view.row_count {
            let value = match found.entry(row)? {
                None => null(),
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

/// The one row of `written` without FROM, each SELECT item a subquery's value from `answers`, as a
/// graph of no tasks and its result columns; `None` for a query with FROM.
pub fn one_row(
    written: &Written<'_>,
    answers: &[Answer],
) -> WcolResult<Option<(ExecutionPlan, Vec<ResultColumn>)>> {
    if written.from.source != Source::OneRow {
        return Ok(None);
    }
    let clauses = written.where_.is_some() || !written.group_by.is_empty();
    if clauses || written.having.is_some() || written.limit.is_some() || written.offset.is_some() {
        return Err(refused(
            "a SELECT without FROM with WHERE, GROUP BY, HAVING or LIMIT",
        ));
    }
    let mut made = Vec::new();
    let mut columns = Vec::with_capacity(written.select.len());
    for (column, item) in (0..).zip(&written.select) {
        let Expr::Subquery(subquery) = &item.expr else {
            return Err(refused("a SELECT without FROM of other than subqueries"));
        };
        let Some(Answer::Values(values)) = answers.get(subquery.id) else {
            return Err("a subquery used as a value has no answer".into());
        };
        let mut print = Print::Plain;
        let text = |text: &str| {
            let offsets = vec![0, text.len() as u32];
            OwnedColumn::utf8(column, offsets, text.as_bytes().to_vec(), vec![1])
        };
        let int = |value: i64| OwnedColumn::i64(column, vec![value], vec![1]);
        made.push(match one_value(values).map_err(sql_error)? {
            Some(Value::Int(value)) => int(*value),
            Some(&Value::Truth(truth)) => {
                print = Print::Boolean;
                int(truth.into())
            }
            Some(Value::Float(value, _)) => OwnedColumn::f64(column, vec![*value], vec![1]),
            Some(&Value::Decimal { units, scale }) => {
                print = Print::Decimal { scale };
                match i64::try_from(units) {
                    Ok(units) => int(units),
                    Err(_) => text(&units.to_string()),
                }
            }
            Some(Value::Date(date)) => {
                print = Print::Date;
                int(days_from_text(date.as_bytes()).ok_or("a subquery's DATE")?)
            }
            Some(&Value::Timestamp { micros, utc }) => {
                print = Print::Timestamp {
                    unit: TimeUnit::Micros,
                    utc,
                };
                int(micros)
            }
            Some(Value::Sum(units)) => text(&units.to_string()),
            Some(Value::Text(value)) => text(value),
            Some(&Value::Null(of)) => {
                print = null_print(of);
                OwnedColumn::i64(column, vec![0], vec![0])
            }
            None => return Err("a subquery used as a value has no value".into()),
        });
        columns.push(ResultColumn {
            name: item.alias.map_or("?column?", |alias| alias.0).to_string(),
            column,
            print,
        });
    }
    let batch = OwnedWcolBatch::of_columns(made)?;
    Ok(Some((ExecutionPlan::Footer(row_frames(batch)?), columns)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_query;
    use wcol_data::error::ErrorClass;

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

    /// More than one row for a value is the request's mistake without FROM, as it is with one.
    #[test]
    fn a_value_of_more_than_one_row_is_bad_input() {
        let written = parse_query("SELECT (SELECT a FROM t) AS a").unwrap();
        let row = |values| one_row(&written, &[Answer::Values(values)]);
        assert!(matches!(row(vec![Value::Int(1)]), Ok(Some(_))));
        let error = row(vec![Value::Int(1), Value::Int(2)]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }
}
