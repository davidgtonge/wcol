//! Queries nested in a job's statement that run before the query that reads them, each as a
//! step of the job ([`crate::plan::job_plan`]): a graph of its own, run before the next is
//! planned. A subquery in an expression, `x [NOT] IN (SELECT ...)` or `(SELECT ...)`, prints
//! its rows for the host to hand back, and its values then stand in its place as literals
//! ([`inline`]); one the footer answers runs no graph. A CTE or derived table that groups or
//! cuts its rows writes them as Parquet, which the host keeps for the job's later graphs and
//! whose footers it hands back; its readers read that table, as they read the job's own.
//!
//! [`inline`]: crate::plan::sql_parser::inline

use std::ops::Range;
use std::sync::Arc;

use crate::plan::column_types::typed_step;
use crate::plan::distributed::ParquetOutputPolicy;
use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::job_plan::take_footers;
use crate::plan::join_plan::plan_join;
use crate::plan::physical_plan::{
    CrossSlot, GroupBytes, PhysicalPlannerConfig, WcolPhysicalPlan, MAX_SCANS,
};
use crate::plan::query_dispatch::{plan_inlined, plan_logical_job, sql_error};
use crate::plan::result::row_frames;
use crate::plan::sql_parser::{
    excluded, one_value, set_joined, subquery, Answer, Expr, Inlined, Nesting, NumberKind,
    OutputItem, Reads, Source, TableShape, Value, Written,
};
use crate::plan::table_files::{TableFile, TableFiles};
use crate::plan::union_table::{cast_floats, union_columns, written_columns};
use wcol_data::catalog::CatalogColumn;
use wcol_data::date::days_from_text;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_exec::tasks::finalise::json::{cell, Print, ResultColumn};

/// The most a subquery's values may take compiled as an IN list ([`wcol_predicate::in_bytes`]),
/// which every scan that tests them holds, and its floor counts: 65,536 numbers, fewer texts.
/// The list is also every scan's literals, which a host carries to each.
const MAX_SET_BYTES: usize = 4 << 20;
/// The most values a list within [`MAX_SET_BYTES`] holds: as many numbers.
const MAX_VALUES: u64 = (MAX_SET_BYTES / wcol_predicate::in_value_bytes(None)) as u64;

/// The tables a job's graphs read, each a run of objects: its own, in its request's order, then
/// each table step's, in the order the steps ran. An object's place among them all is the ReadAt
/// source its scans read, so a host lists the objects it keeps in the same order, after the job's
/// sources.
#[derive(Default)]
pub struct Sources {
    files: Vec<(String, TableFile)>,
    tables: Vec<SourceTable>,
    /// How many of the objects are the job's own, the first.
    own: usize,
}

/// How many integers there are from the least to the greatest of column `leaf` in `files`, where
/// every row group's statistics have both.
fn integers_between(files: &[(String, TableFile)], leaf: usize) -> Option<u64> {
    let files = TableFiles::of(files);
    let chunks = (files.objects().iter()).flat_map(|(_, footer)| &footer.chunks);
    let (mut least, mut most) = (i64::MAX, i64::MIN);
    for chunk in chunks.filter(|chunk| chunk.leaf as usize == leaf) {
        least = least.min(chunk.min_i64?);
        most = most.max(chunk.max_i64?);
    }
    (least <= most).then(|| most.abs_diff(least).saturating_add(1))
}

struct SourceTable {
    name: String,
    /// Its objects' places.
    places: Range<usize>,
    /// A step's: what DuckDB computes the numbers of each of its columns as.
    numbers: Vec<NumberKind>,
}

/// The columns a step writes.
pub(crate) struct StepColumns {
    pub results: Vec<ResultColumn>,
    numbers: Vec<NumberKind>,
}

impl StepColumns {
    /// `results`, the result columns `output` of a query.
    pub fn new(results: Vec<ResultColumn>, output: &[OutputItem]) -> Self {
        let numbers = output.iter().map(|item| item.number).collect();
        Self { results, numbers }
    }
}

impl Sources {
    /// The job's next table, `table`, its files `files` by id: each before any step's.
    pub fn add_own(&mut self, table: &str, files: Vec<(String, TableFile)>) {
        let start = self.files.len();
        self.files.extend(files);
        self.own = self.files.len();
        self.tables.push(SourceTable {
            name: table.to_string(),
            places: start..self.own,
            numbers: Vec::new(),
        });
    }

    /// What a query's rewrites know of the job's own tables.
    pub fn shapes(&self) -> Vec<TableShape<'_>> {
        let own = self
            .tables
            .iter()
            .filter(|table| self.is_own(&table.places));
        own.filter_map(|table| {
            let files = &self.files[table.places.clone()];
            let (_, first) = files.first()?;
            Some(TableShape {
                name: &table.name,
                columns: first
                    .leaves()
                    .iter()
                    .map(|leaf| leaf.name.as_str())
                    .collect(),
                rows: files.iter().map(|(_, file)| file.rows()).sum(),
                values: Box::new(|leaf| integers_between(files, leaf)),
            })
        })
        .collect()
    }

    /// Whether the objects at `places` are a table of the job's own, not one a step wrote.
    pub fn is_own(&self, places: &Range<usize>) -> bool {
        places.start < self.own
    }

    /// The places of the objects of table `from`.
    pub fn read(&self, from: &str) -> WcolResult<Range<usize>> {
        self.table(from)
            .map(|table| table.places.clone())
            .ok_or_else(|| {
                let message = format!("FROM {from} is not a table in sources");
                WcolError::new(ErrorClass::BadInput, message)
            })
    }

    /// What DuckDB computes the numbers of table `from`'s columns as: of a step's table alone.
    pub fn numbers(&self, from: &str) -> &[NumberKind] {
        self.table(from).map_or(&[], |table| &table.numbers)
    }

    fn table(&self, name: &str) -> Option<&SourceTable> {
        self.tables.iter().find(|table| table.name == name)
    }

    pub fn files(&self, places: Range<usize>) -> TableFiles<'_> {
        TableFiles::of(&self.files[places])
    }

    /// The scan nodes a plan over the objects at `places` takes at most, of `max_nodes`. A scan
    /// reads one object, so a table of more objects takes one each, up to `most`, the input
    /// streams of the task that reads them all: a step's, which are as many as the tasks that
    /// wrote them, and on the native host, whose nodes are only tasks, the job's own too.
    pub fn nodes(
        &self,
        places: &Range<usize>,
        max_nodes: u32,
        most: u32,
        cross_slot: CrossSlot,
    ) -> u32 {
        if self.is_own(places) && cross_slot != CrossSlot::Thread {
            return max_nodes.min(most);
        }
        let objects = u32::try_from(places.len()).unwrap_or(u32::MAX);
        max_nodes.max(objects).min(most)
    }

    /// The table nested query `id` wrote of its `columns`, from `step`, the footers its
    /// host read of the objects it kept: its name. Its next objects, where the step before this
    /// one wrote it too.
    fn add(&mut self, id: usize, mut step: &[u8], columns: StepColumns) -> WcolResult<String> {
        let name = format!("#{id}");
        let start = self.files.len();
        let footers = take_footers(&mut step)?;
        if !step.is_empty() {
            return Err("trailing bytes after a table step's footers".into());
        }
        let ids = (start..).map(|at| format!("{name}#{at}"));
        let typed = footers.into_iter().map(|footer| {
            let typed = typed_step(Arc::unwrap_or_clone(footer), &columns.results);
            TableFile::Parquet(Arc::new(typed))
        });
        self.files.extend(ids.zip(typed));
        let end = self.files.len();
        match self.tables.last_mut() {
            Some(last) if last.name == name => last.places.end = end,
            _ => self.tables.push(SourceTable {
                name: name.clone(),
                places: start..end,
                numbers: columns.numbers,
            }),
        }
        Ok(name)
    }
}

/// `exec`'s scans reading the objects of their table where they stand among a job's, the first
/// at `start`: planned over that table's alone, they read from 0.
pub(crate) fn shift_sources(exec: &mut ExecutionPlan, start: usize) -> WcolResult<()> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Ok(());
    };
    let start = u16::try_from(start).map_err(|_| "more than 65536 source objects")?;
    for task in tasks {
        if let TaskProgram::Scan(scan) = &mut task.program {
            let source = scan.source.source.checked_add(start);
            scan.source.source = source.ok_or("more than 65536 source objects")?;
        }
        if let Some(work) = &mut task.work {
            work.group += u32::from(start);
        }
    }
    Ok(())
}

/// What a query job's nested queries answered, from the steps run so far.
pub enum Answered<'s, 'a> {
    /// The query that reads them, each one's answer, by id, and the steps after theirs.
    All(Written<'a>, Vec<Answer>, &'s [&'s [u8]]),
    /// The graph of the next to run, under its result columns, and its estimated group-state
    /// bytes.
    Next(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
}

/// The queries nested in `written`, answered in id order over `sources`: from the footer where it
/// answers a subquery, else from the next of `steps`, the root rows of a subquery's graph or the
/// footers of the table a table step wrote, which `sources` gains. The first left without an
/// answer is the graph to run next. A set an IN tests that is past its cap runs again, as a table
/// that query is then joined to ([`set_joined`]).
pub fn answer_subqueries<'s, 'a>(
    mut written: Written<'a>,
    sources: &mut Sources,
    steps: &'s [&'s [u8]],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Answered<'s, 'a>> {
    let mut answers: Vec<Answer> = Vec::new();
    let mut ran = 0;
    loop {
        let id = answers.len();
        let Some(nested) = subquery(&written, id, &answers).map_err(sql_error)? else {
            return Ok(Answered::All(written, answers, &steps[ran..]));
        };
        let nesting = nested.nesting;
        if nesting == Nesting::Merged {
            answers.push(Answer::Merged);
            continue;
        }
        let (exec, plan, columns) = match nesting {
            Nesting::Operand { first, count } => {
                let operand = |id| {
                    let found = subquery(&written, id, &answers).map_err(sql_error)?;
                    found.ok_or_else(|| WcolError::from("a UNION's operands are not numbered"))
                };
                let operands = (first..first + count).map(operand);
                let operands = operands.collect::<WcolResult<_>>()?;
                plan_operand(operands, id - first, sources, batch_rows, config)?
            }
            _ => plan_nested(nested, sources, batch_rows, config)?,
        };
        let step = match (&exec, steps.get(ran)) {
            (ExecutionPlan::Footer(rows), _) => rows.as_slice(),
            (ExecutionPlan::Graph { .. }, Some(step)) => {
                ran += 1;
                step
            }
            (ExecutionPlan::Graph { .. }, None) => {
                let group_bytes = plan.estimated_group_bytes();
                return Ok(Answered::Next(exec, columns.results, group_bytes));
            }
        };
        let table = match nesting {
            Nesting::Table => Some(id),
            Nesting::Operand { first, .. } => Some(first),
            _ => None,
        };
        if let Some(table) = table {
            let table = sources.add(table, step, columns)?;
            let files = sources.files(sources.read(&table)?);
            let null = |column: &CatalogColumn| column.may_be_null();
            if excluded(&written, id) && files.catalog()?.iter().any(null) {
                return Err(refused(
                    "NOT IN of a set past an IN list's cap that has a NULL, which keeps no row",
                ));
            }
            answers.push(Answer::Table(table));
            continue;
        }
        let (values, bytes) = values(step, &columns.results[0], columns.numbers[0])?;
        if bytes > MAX_SET_BYTES {
            written = set_joined(&written, id).ok_or_else(|| {
                refused(format!(
                    "a subquery's values, {bytes} bytes or more as an IN list in each scan, past \
                     its cap of {MAX_SET_BYTES}, but in a condition of WHERE or CASE"
                ))
            })?;
            continue;
        }
        answers.push(Answer::Values(values));
    }
}

/// The graph of operand `at` of a UNION ALL's `operands`, which writes its rows as they all write
/// theirs, to one table ([`union_columns`]).
fn plan_operand(
    mut operands: Vec<Inlined<'_>>,
    at: usize,
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, StepColumns)> {
    let plan = |operand: &Inlined<'_>| plan_nested(operand.clone(), sources, batch_rows, config);
    let mut files = Vec::with_capacity(operands.len());
    let mut numbers = Vec::new();
    for operand in &operands {
        let (mut exec, _, columns) = plan(operand)?;
        numbers.push(columns.numbers);
        let written = written_columns(&mut exec).into_iter().next();
        let written = std::mem::take(written.ok_or("an operand of a UNION writes no file")?);
        let prints = columns.results.into_iter().map(|column| column.print);
        files.push(written.into_iter().zip(prints).collect::<Vec<_>>());
    }
    let table = union_columns(&files)?;
    let operand = &mut operands[at];
    cast_floats(&mut operand.query, &files[at], &table)?;
    let (mut exec, physical, mut columns) = plan(operand)?;
    for (at, number) in columns.numbers.iter_mut().enumerate() {
        let of_each = numbers
            .iter()
            .filter_map(|numbers| numbers.get(at).copied());
        *number = of_each.max().unwrap_or(*number);
    }
    let table: Vec<_> = table.into_iter().map(|(column, _)| column).collect();
    for columns in written_columns(&mut exec) {
        columns.clone_from(&table);
    }
    Ok((exec, physical, columns))
}

/// The graph of `nested`, a query of one table among `sources`, or a JOIN of two. A subquery's
/// root prints its one column, at most one row past what is taken: past [`MAX_VALUES`] for IN,
/// past one for a value, so that more are refused. A table step's tasks write its rows as
/// Parquet.
fn plan_nested(
    nested: Inlined<'_>,
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, StepColumns)> {
    let Inlined {
        mut query,
        written,
        nesting,
    } = nested;
    let mut config = config.clone();
    match nesting {
        Nesting::Listed | Nesting::Value => {
            let cap = if nesting == Nesting::Listed {
                MAX_VALUES + 1
            } else {
                2
            };
            query.limit = Some(query.limit.map_or(cap, |limit| limit.min(cap)));
        }
        Nesting::Table | Nesting::Merged | Nesting::Operand { .. } => {
            let rows = ParquetOutputPolicy::default().target_row_group_rows;
            config.parquet = Some(ExportFormat::plain(rows as u32));
            config.share_files(match nesting {
                Nesting::Operand { count, .. } => count,
                _ => 1,
            });
        }
    }
    let (exec, plan, columns) = match query.from {
        Reads::Join(_) => plan_join(query, &written, sources, batch_rows, &config)?,
        Reads::Table(table) => {
            let places = sources.read(table.0)?;
            let files = sources.files(places.clone());
            config.max_nodes =
                sources.nodes(&places, config.max_nodes, MAX_SCANS, config.cross_slot);
            let numbers = sources.numbers(table.0);
            let planned = plan_inlined(query, &written, files.leaves()?, numbers)?;
            let output = planned.1.clone();
            let (mut exec, plan, results) =
                plan_logical_job(planned, files, config.max_nodes, batch_rows, &config)?;
            shift_sources(&mut exec, places.start)?;
            (exec, plan, StepColumns::new(results, &output))
        }
    };
    let width = columns.results.len();
    if matches!(nesting, Nesting::Listed | Nesting::Value) && width != 1 {
        return Err(WcolError::new(
            ErrorClass::BadInput,
            format!("a subquery of {width} columns, not one"),
        ));
    }
    Ok((exec, plan, columns))
}

/// The values of `column`, `number`s in DuckDB, in row frames `rows`, as literals, and what they
/// take compiled.
fn values(
    rows: &[u8],
    column: &ResultColumn,
    number: NumberKind,
) -> WcolResult<(Vec<Value>, usize)> {
    let date = match column.print {
        Print::Plain => false,
        Print::Date => true,
        Print::Decimal { .. } => false,
        _ => return Err(refused("a subquery of a TIME, TIMESTAMP or UUID column")),
    };
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    ingress.finish_feed()?;
    let (mut values, mut listed) = (Vec::new(), 0usize);
    for batch in ingress.take_batches() {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = (view.columns.iter())
            .find(|found| found.column() == column.column)
            .ok_or("a subquery's rows lack its column")?;
        let mask = batch.effective_selection_mask();
        for row in (0..view.row_count).filter(|&row| mask.is_selected(row)) {
            let value = match cell(found, row)? {
                None => Value::Null,
                Some(Entry::Int(days)) if date => {
                    let (year, month, day) = wcol_data::date::civil_from_days(days);
                    if !(1..=9999).contains(&year) {
                        return Err(refused("a subquery's DATE outside years 1 to 9999"));
                    }
                    Value::Date(format!("{year:04}-{month:02}-{day:02}"))
                }
                Some(Entry::Int(value)) => match column.print {
                    Print::Decimal { scale } => Value::decimal(value.into(), scale),
                    _ => Value::Int(value),
                },
                Some(Entry::Float(value)) => Value::float(value, number)
                    .ok_or_else(|| refused("a subquery's NaN or infinity"))?,
                Some(Entry::Bytes(bytes)) => {
                    let text = std::str::from_utf8(bytes)
                        .map_err(|_| refused("a subquery's text that is not UTF-8"))?;
                    match column.print {
                        // A SUM past `i64`, as the finaliser writes it.
                        Print::Decimal { scale } => {
                            let units = text.parse().map_err(|_| "a subquery's DECIMAL")?;
                            Value::decimal(units, scale)
                        }
                        _ => Value::Text(text.to_owned()),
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
    Ok((values, listed))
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
    let mut batch = OwnedWcolBatch::empty();
    let mut columns = Vec::with_capacity(written.select.len());
    for (column, item) in (0..).zip(&written.select) {
        let Expr::Subquery(subquery) = &item.expr else {
            return Err(refused("a SELECT without FROM of other than subqueries"));
        };
        let Some(Answer::Values(values)) = answers.get(subquery.id) else {
            return Err("a subquery used as a value has no answer".into());
        };
        let mut print = Print::Plain;
        match one_value(values).map_err(sql_error)? {
            Some(Value::Int(value)) => batch.push_i64_column(column, vec![*value], vec![1]),
            Some(Value::Float { text, negative }) => {
                let value: f64 = text.parse().map_err(|_| "a subquery's float")?;
                let value = if *negative { -value } else { value };
                batch.push_f64_column(column, vec![value], vec![1]);
            }
            Some(Value::Decimal {
                text,
                scale,
                negative,
            }) => {
                print = Print::Decimal { scale: *scale };
                let digits: i128 = (text.replace('.', "").parse()).map_err(|_| "a DECIMAL")?;
                let units = if *negative { -digits } else { digits };
                match i64::try_from(units) {
                    Ok(units) => batch.push_i64_column(column, vec![units], vec![1]),
                    Err(_) => {
                        let text = units.to_string().into_bytes();
                        batch.push_utf8_column(column, vec![0, text.len() as u32], text, vec![1]);
                    }
                }
            }
            Some(Value::Date(text)) => {
                print = Print::Date;
                let days = days_from_text(text.as_bytes()).ok_or("a subquery's DATE")?;
                batch.push_i64_column(column, vec![days], vec![1]);
            }
            Some(Value::Text(text)) => {
                let offsets = vec![0, text.len() as u32];
                batch.push_utf8_column(column, offsets, text.clone().into_bytes(), vec![1]);
            }
            Some(Value::Null) | None => batch.push_i64_column(column, vec![0], vec![0]),
        }
        columns.push(ResultColumn {
            name: item.alias.map_or("?column?", |alias| alias.0).to_string(),
            column,
            print,
        });
    }
    batch.set_row_count(1)?;
    Ok(Some((ExecutionPlan::Footer(row_frames(batch)?), columns)))
}

fn refused(why: impl Into<String>) -> WcolError {
    WcolError::new(ErrorClass::Refused, why.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_sql_v0;
    use wcol_parquet::Plan;

    /// A table of more files than the job's nodes takes a scan a file on the native host, up to
    /// what its reader takes; elsewhere only a table a step wrote does.
    #[test]
    fn a_table_of_many_files_takes_a_scan_for_each() {
        let empty = Arc::new(Plan {
            rows: 0,
            leaves: Vec::new(),
            row_groups: Vec::new(),
            chunks: Vec::new(),
            min_bytes: Default::default(),
            max_bytes: Default::default(),
        });
        let mut sources = Sources::default();
        for (table, files) in [("a", 1), ("b", 70)] {
            let file = (String::new(), TableFile::Parquet(Arc::clone(&empty)));
            sources.add_own(table, vec![file; files]);
        }
        // A step's objects follow the job's own.
        let (one, many, step) = (0..1, 1..71, 71..111);
        assert!(sources.is_own(&many) && !sources.is_own(&step));
        let nodes = |places, most, cross_slot| sources.nodes(places, 8, most, cross_slot);
        assert_eq!(nodes(&one, MAX_SCANS, CrossSlot::Thread), 8);
        assert_eq!(nodes(&many, MAX_SCANS, CrossSlot::Thread), 70);
        assert_eq!(nodes(&many, 64, CrossSlot::Thread), 64);
        assert_eq!(nodes(&many, MAX_SCANS, CrossSlot::DoRpcWcs), 8);
        assert_eq!(nodes(&step, MAX_SCANS, CrossSlot::DoRpcWcs), 40);
    }

    /// More than one row for a value is the request's mistake without FROM, as it is with one.
    #[test]
    fn a_value_of_more_than_one_row_is_bad_input() {
        let written = parse_sql_v0("SELECT (SELECT a FROM t) AS a").unwrap();
        let row = |values| one_row(&written, &[Answer::Values(values)]);
        assert!(matches!(row(vec![Value::Int(1)]), Ok(Some(_))));
        let error = row(vec![Value::Int(1), Value::Int(2)]).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
    }
}
