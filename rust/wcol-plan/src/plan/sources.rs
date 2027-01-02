//! The tables a job's graphs read, its own and those its steps wrote, and what planning knows of
//! each.

use crate::plan::refusal::bad_input;
use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

#[cfg(feature = "trino")]
use crate::plan::column_types::alike;
use crate::plan::column_types::{key_kind, typed_step};
use crate::plan::job_plan::take_footers;
use crate::plan::physical_plan::ParquetMetadataCatalog;
use crate::plan::query_dispatch::Table;
use crate::plan::sql_parser::{KeyKind, NumberKind, OutputItem, TableShape};
use crate::plan::table_files::{TableFile, TableFiles};
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_parquet::{Leaf, Plan};

/// The tables a job's graphs read: its own, in its request's order, then each table step's, in
/// the order the steps ran.
#[derive(Default)]
pub struct Sources {
    tables: Vec<SourceTable>,
}

/// The least integer of column `leaf` in `files`, and how many there are from it to the greatest,
/// where every row group's statistics have both.
fn integers(files: &[(String, TableFile)], leaf: usize) -> Option<(i64, u64)> {
    let files = TableFiles::of(files);
    let chunks = (files.objects().iter()).flat_map(|(_, footer)| &footer.chunks);
    let (mut least, mut most) = (i64::MAX, i64::MIN);
    for chunk in chunks.filter(|chunk| chunk.leaf as usize == leaf) {
        let (min, max) = chunk.int_range?;
        (least, most) = (least.min(min), most.max(max));
    }
    (least <= most).then(|| (least, most.abs_diff(least).saturating_add(1)))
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
    pub numbers: Vec<Option<NumberKind>>,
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

    /// Whether integer column `name` looks like the table's key, each row's another, by its
    /// footers: it has room for as many integers as there are rows, and not for many times more,
    /// as ids drawn at random do, which many rows may share.
    pub(crate) fn looks_like_key(&self, name: &str) -> bool {
        let integers = self.integers_between(name);
        let rows = self.files().rows();
        integers.is_some_and(|integers| (rows..=rows.saturating_mul(8)).contains(&integers))
    }

    /// [`integers`] of column `name`.
    pub(crate) fn integers(&self, name: &str) -> Option<(i64, u64)> {
        integers(&self.files, self.leaf(name)?.0)
    }

    /// How many [`Self::integers`] of column `name` there are.
    pub(crate) fn integers_between(&self, name: &str) -> Option<u64> {
        self.integers(name).map(|(_, between)| between)
    }

    /// What column `name` is as a join's key ([`key_kind`]).
    pub(crate) fn key_kind(&self, name: &str) -> Option<KeyKind> {
        key_kind(self.leaf(name)?.1)
    }

    /// Column `name`, and its place.
    fn leaf(&self, name: &str) -> Option<(usize, &Leaf)> {
        let mut leaves = self.files.first()?.1.leaves().iter().enumerate();
        leaves.find(|(_, leaf)| leaf.name.eq_ignore_ascii_case(name))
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

    /// The job's next table, `name` of `footer`, as if a step had written it.
    #[cfg(test)]
    pub fn add_made(&mut self, name: &str, footer: Plan) {
        let file = TableFile::Parquet(Arc::new(footer));
        self.push(name, vec![(name.into(), file)], 1, None, Some(Vec::new()));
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
                stored: leaves.iter().map(|leaf| leaf.physical).collect(),
                #[cfg(feature = "trino")]
                alike: leaves.iter().map(alike).collect(),
                rows: files.iter().map(|(_, file)| file.rows()).sum(),
                values: Box::new(|leaf| integers(files, leaf).map(|(_, between)| between)),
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
    pub(crate) fn add(
        &mut self,
        id: usize,
        mut step: &[u8],
        columns: StepColumns,
    ) -> WcolResult<String> {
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
