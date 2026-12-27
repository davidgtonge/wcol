//! Late materialization for a few of a table's wide rows (`SELECT * … LIMIT k`), the first by
//! an `ORDER BY` or, without one, any.
//!
//! Decoding every selected column of a row group at once does not fit a node when the row
//! is wide. So the query runs as two ordinary row graphs:
//!
//! 1. The filter and sort columns pick the rows. The graph prints only their row ids, in
//!    result order.
//! 2. Scans read the `SELECT` list back for those ids only. Each scan reads a group of
//!    columns sized to fit a node, over the row groups that hold winners.
//!
//! The second graph's root puts the column groups' rows back together in the first graph's
//! order (`RowsInput::ReadBack`), then prints them or writes them as one Parquet file.

use crate::plan::refusal::refused;
use std::collections::BTreeSet;

use crate::plan::column_types::{check_read, narrowest};
use crate::plan::execution_graph::{
    build_row_graph, row_root_program, ExecutionPlan, TaskWork, WorkGroup,
};
use crate::plan::logical::{Body, Limit, WcolLogicalPlan};
use crate::plan::physical_plan::{GraphMemory, PhysicalPlannerConfig, ReadWindow, Sink, MAX_SCANS};
use crate::plan::query_dispatch::{
    lower_rows, node_programs, root_project, scan_graph, scans_whole, NodeProgram, PlannedQuery,
    Table,
};
use crate::plan::result::{i64_column_values, row_result_columns, row_sink};
use crate::plan::table_files::TableFiles;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::program::row_id::{row_position, MAX_GROUP_ROWS, MAX_ROW_GROUPS};
use wcol_exec::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_exec::program::NodeId;
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, TailProgram};
use wcol_exec::tasks::finalise::RowsInput;
use wcol_parquet::Plan;
use wcol_predicate::{Literal, Predicate};

/// Largest `OFFSET + LIMIT` read late: the second graph filters by a list of this many ids.
pub const LATE_MAX_ROWS: u64 = 1024;
/// Rows in a read-back scan's batches under the scanner, which holds a batch of every column it
/// reads. A read-back keeps at most [`LATE_MAX_ROWS`] rows, so a larger batch only holds more
/// of the rows it drops.
pub const READ_BACK_BATCH_ROWS: u32 = 4096;

/// Uncompressed bytes per row group that one second-graph scan decodes. A larger column gets a
/// scan of its own.
const SCAN_GROUP_BYTES: u64 = 32 << 20;

/// A limited row query whose printed columns are worth reading late.
#[derive(Debug, PartialEq)]
pub(crate) struct LateQuery {
    table: String,
    predicates: Vec<Predicate>,
    keys: Vec<SortKey>,
    skip: u64,
    fetch: u64,
    /// The `SELECT` list's columns, each once, in order.
    projection: Vec<u32>,
    /// Columns the pick reads: the filter's and sort's, or the narrowest where they name none, as a
    /// scan finds its rows by a column's pages.
    narrow: Vec<u32>,
    row_id: u32,
}

/// The parts of a row query that keeps a few of its rows, the first by its sort or any, or
/// `None` for any other.
fn limited_rows(plan: &WcolLogicalPlan, row_id: u32) -> Option<LateQuery> {
    // A window reads every row, not the winners alone; and the graphs compute no column.
    let Body::Rows { project, windows } = &plan.body else {
        return None;
    };
    if !windows.is_empty() || !plan.computed.is_empty() {
        return None;
    }
    let Some(Limit {
        skip,
        fetch: Some(fetch),
    }) = plan.limit
    else {
        return None;
    };
    let mut narrow = BTreeSet::new();
    for key in &plan.sort {
        let SortTarget::Column(column) = key.target else {
            return None;
        };
        narrow.insert(column);
    }
    narrow.extend(plan.filter.iter().flat_map(Predicate::columns));
    let mut seen = BTreeSet::new();
    let projection = project
        .as_deref()
        .unwrap_or(&plan.columns)
        .iter()
        .copied()
        .filter(|column| seen.insert(*column))
        .collect();
    Some(LateQuery {
        table: plan.table.clone(),
        predicates: plan.filter.clone(),
        keys: plan.sort.clone(),
        skip,
        fetch,
        projection,
        narrow: narrow.into_iter().collect(),
        row_id,
    })
}

/// Whether `query` (`logical`) over `table` reads its printed columns late: a small LIMIT,
/// rows that fit a row id, and printed-only columns too large to decode with the filter.
fn worth_reading_late(
    query: &LateQuery,
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<bool> {
    let objects = table.files.objects();
    let wide: Vec<u32> = query
        .projection
        .iter()
        .copied()
        .filter(|column| !query.narrow.contains(column))
        .collect();
    let fits_ids = fits_row_ids(objects.iter().map(|(_, footer)| *footer));
    if query.skip.saturating_add(query.fetch) > LATE_MAX_ROWS || wide.is_empty() || !fits_ids {
        return Ok(false);
    }
    Ok(!scans_whole(logical, table, batch_rows, config)?)
}

/// Whether every row of `footers`' files has a row id.
pub(crate) fn fits_row_ids<'a>(mut footers: impl Iterator<Item = &'a Plan>) -> bool {
    footers.all(|footer| {
        footer.chunks.iter().all(|chunk| {
            chunk.row_group < MAX_ROW_GROUPS
                && footer.row_groups[chunk.row_group as usize] < MAX_GROUP_ROWS
        })
    })
}

/// The weight ([`wcol_parquet::footer::Chunk::weight`]) of `columns` in each row group of `footer`
/// that `keep` accepts.
fn group_bytes<'a>(
    footer: &'a Plan,
    columns: &'a [u32],
    keep: impl Fn(u32) -> bool + 'a,
) -> impl Iterator<Item = u64> + 'a {
    let mut groups = std::collections::BTreeMap::<u32, u64>::new();
    for chunk in footer
        .chunks
        .iter()
        .filter(|chunk| columns.contains(&chunk.leaf) && keep(chunk.row_group))
    {
        *groups.entry(chunk.row_group).or_default() += chunk.pages.weight();
    }
    groups.into_values()
}

/// The late query of `logical` and the table it reads, `objects`, the job's sources from
/// `start` on, or `None` when one pass reads it.
fn late_query<'a>(
    logical: &WcolLogicalPlan,
    objects: &[(&'a str, &'a Plan)],
    start: usize,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Option<(LateQuery, Table<'a>)>> {
    let files = TableFiles::Parquet(objects.to_vec());
    check_read(&logical.columns, &files)?;
    let row_id = files.leaves()?.len() as u32;
    let Some(mut query) = limited_rows(logical, row_id) else {
        return Ok(None);
    };
    let table = Table::new(files, start)?;
    if !worth_reading_late(&query, logical, &table, batch_rows, config)? {
        return Ok(None);
    }
    if query.narrow.is_empty() {
        query.narrow.extend(narrowest(&table.files));
    }
    Ok(Some((query, table)))
}

/// `project` of the rows that pass `filter`, scanning `read` too.
fn scan_plan(
    table: &str,
    read: &[u32],
    filter: Vec<Predicate>,
    project: Vec<u32>,
) -> WcolLogicalPlan {
    let columns: BTreeSet<u32> = read.iter().chain(&project).copied().collect();
    WcolLogicalPlan {
        table: table.to_string(),
        computed: Vec::new(),
        columns: columns.into_iter().collect(),
        filter,
        body: Body::Rows {
            project: Some(project),
            windows: Vec::new(),
        },
        sort: Vec::new(),
        limit: None,
    }
}

impl LateQuery {
    /// `columns` of `table` to read back for rows another graph picked: no pick of its own.
    pub(crate) fn of_columns(table: &str, columns: Vec<u32>, row_id: u32) -> Self {
        Self {
            table: table.to_string(),
            predicates: Vec::new(),
            keys: Vec::new(),
            skip: 0,
            fetch: 0,
            projection: columns,
            narrow: Vec::new(),
            row_id,
        }
    }

    /// The winners' row ids, in result order. Rows tied on the query's keys go by row id, their
    /// position in the table, so the same rows win at the cut whichever scan arrives first.
    fn pick(&self) -> WcolLogicalPlan {
        let scan = scan_plan(
            &self.table,
            &self.narrow,
            self.predicates.clone(),
            vec![self.row_id],
        );
        let by_position = SortKey {
            target: SortTarget::Column(self.row_id),
            order: KeyOrder::ASCENDING,
        };
        // Without keys any rows do, and its scans end once they have enough.
        let position = (!self.keys.is_empty()).then_some(by_position);
        WcolLogicalPlan {
            sort: self.keys.iter().cloned().chain(position).collect(),
            limit: Some(Limit {
                skip: self.skip,
                fetch: Some(self.fetch),
            }),
            ..scan
        }
    }

    /// `columns` and the row id of the rows `ids` names.
    fn read_back(&self, columns: &[u32], ids: &[i64]) -> WcolLogicalPlan {
        let filter = Predicate::In {
            column: self.row_id,
            values: ids.iter().map(|&id| Literal::Int(id)).collect(),
            negated: false,
        };
        let mut project = columns.to_vec();
        project.push(self.row_id);
        scan_plan(&self.table, &[], vec![filter], project)
    }
}

/// The first graph of a late row query: its winners' row ids, under one result column
/// that names the row-id column. `None` when the query reads its rows in one pass. It reads
/// `objects` as the job's sources from `start` on, which its row ids name.
pub(crate) fn plan_late_pick(
    (logical, _): &PlannedQuery,
    objects: &[(&str, &Plan)],
    start: usize,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Option<(ExecutionPlan, crate::plan::ScanPlan, Vec<ResultColumn>)>> {
    let Some((query, table)) = late_query(logical, objects, start, batch_rows, config)? else {
        return Ok(None);
    };
    let plan = lower_rows(&query.pick(), &table, config.max_nodes, config)?;
    let columns = vec![ResultColumn {
        name: "__row_id".to_string(),
        column: query.row_id,
        print: Print::Plain,
    }];
    let exec = scan_graph(&plan, &table, batch_rows, config, &columns)?;
    Ok(Some((ExecutionPlan::Graph(exec), plan, columns)))
}

/// The second graph of a late row query, under its result columns, `items`: scans that read
/// the `SELECT` list back for the row ids in `picked` (the first graph's row frames), one per
/// column group and row group holding a picked row, and a root that puts the rows back
/// together in the pick's order and sends them to `sink`, a file of them as any row root's is
/// ([`row_sink`]). With no rows picked the root runs alone and sends an empty answer. The pick
/// read `objects` as the job's sources from `start` on, which its row ids name.
pub(crate) fn plan_late_read(
    (logical, items): &PlannedQuery,
    objects: &[(&str, &Plan)],
    start: usize,
    picked: &[u8],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    sink: Sink,
) -> WcolResult<(ExecutionPlan, Vec<ResultColumn>)> {
    let (query, table) = late_query(logical, objects, start, batch_rows, config)?
        .ok_or("this query does not read its rows late")?;
    let columns = row_result_columns(items)?;
    let ids = i64_column_values(picked, query.row_id)?;
    let project = root_project(sink, &Some(query.projection.clone()), &columns);
    let then = TailProgram {
        steps: (project.map(CoordinatorStep::Project).into_iter()).collect(),
        sink: row_sink(sink, &table.catalog, &[], &columns)?,
    };
    let (sources, beside) = ((objects, start), Vec::new());
    let exec = read_back_graph(&query, sources, ids, beside, then, batch_rows, config)?;
    Ok((exec, columns))
}

/// A graph that reads `query`'s columns back for the rows `ids` names, of `objects`, the
/// job's sources from `start` on: scans, and a root that puts their rows together in `ids`'
/// order with `beside`, row frames of one more column group of those rows, then runs `then`.
pub(crate) fn read_back_graph(
    query: &LateQuery,
    (objects, start): (&[(&str, &Plan)], usize),
    ids: Vec<i64>,
    beside: Vec<u8>,
    then: TailProgram,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionPlan> {
    let nodes = read_back_scans(query, objects, start, &ids, batch_rows, config)?;
    let rows = RowsInput::ReadBack {
        row_id: query.row_id,
        ids,
        beside,
    };
    let root = row_root_program(nodes.len() as u32, rows, then);
    build_row_graph(nodes, root, config).map(ExecutionPlan::Graph)
}

/// The scans that read `query`'s `SELECT` list back for the rows `ids` names: one per column
/// group and row group holding one, in slots of their own. None when `ids` is empty.
fn read_back_scans(
    query: &LateQuery,
    objects: &[(&str, &Plan)],
    start: usize,
    ids: &[i64],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Vec<NodeProgram>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    // A read-back takes a few rows' pages of each chunk, not its columns' pages in step, so its
    // window is not split a column (`scan_reads`).
    let config = &PhysicalPlannerConfig {
        read_window: ReadWindow {
            ahead: None,
            ..config.read_window
        },
        ..config.clone()
    };
    let read_back_rows = batch_rows.min(READ_BACK_BATCH_ROWS);
    let winners = winning_groups(ids)?;
    let narrowed: Vec<Plan> = objects
        .iter()
        .zip(start..)
        .map(|((_, footer), source)| Plan {
            rows: footer.rows,
            leaves: footer.leaves.clone(),
            field_ids: footer.field_ids.clone(),
            row_groups: footer.row_groups.clone(),
            // The ids are of rows a scan kept, so of none deleted.
            deleted: Vec::new(),
            chunks: footer
                .chunks
                .iter()
                .filter(|chunk| winners.contains(&(source as u16, chunk.row_group)))
                .cloned()
                .collect(),
            // The file's bounds, which hold for any of its row groups; a read-back sorts nothing.
            min_bytes: footer.min_bytes.clone(),
            max_bytes: footer.max_bytes.clone(),
        })
        .collect();
    let width = |column: u32| {
        narrowed
            .iter()
            .flat_map(|footer| group_bytes(footer, std::slice::from_ref(&column), |_| true))
            .max()
            .unwrap_or(0)
    };
    let ids_of = objects.iter().map(|(id, _)| *id);
    let narrowed = TableFiles::Parquet(ids_of.zip(&narrowed).collect());
    let table = Table::new(narrowed, start)?;
    let groups = column_groups(&query.projection, width, SCAN_GROUP_BYTES, |group| {
        let logical = query.read_back(group, ids);
        scans_whole(&logical, &table, read_back_rows, config)
    })?;
    // The job's scan budget, shared by the column groups: each group spreads its winning row
    // groups over its share, so no scan decodes every row group holding a pick. A scan reads one
    // object, so a group takes at least one for each that holds a pick.
    let read: BTreeSet<u16> = winners.iter().map(|(source, _)| *source).collect();
    let read = read.len() as u32;
    if read.saturating_mul(groups.len() as u32) > MAX_SCANS {
        return Err(refused(format!(
            "a LIMIT of rows this wide from {read} files, read back in {} scans of each: \
                 more than {MAX_SCANS} scans",
            groups.len()
        )));
    }
    let share = (config.max_nodes / groups.len().max(1) as u32).max(read);
    let holders = (winners.len() as u32).clamp(1, share);
    let mut group_config = config.clone();
    group_config.max_nodes = holders;
    let plans = groups
        .iter()
        .map(|group| lower_rows(&query.read_back(group, ids), &table, holders, &group_config))
        .collect::<WcolResult<Vec<_>>>()?;
    // Each scan is planned as if alone, so no page is refused for the scans beside its own.
    let planned = plans.iter().map(|plan| {
        let config = PhysicalPlannerConfig {
            memory: group_config.memory.map(|memory| GraphMemory {
                scans: memory.row_scan().saturating_mul(plan.scans.len()),
                ..memory
            }),
            ..group_config.clone()
        };
        node_programs(plan, &table, read_back_rows, &config, &[])
    });
    let mut nodes: Vec<NodeProgram> = Vec::new();
    for (set, programs) in (0u16..).zip(planned) {
        // Every group plans nodes from 0: shift them so each scan has its own slot. Its scans
        // balance among themselves only: another group's units are not in their catalog.
        let base = nodes.len() as u32;
        nodes.extend(programs?.into_iter().map(|program| NodeProgram {
            node: NodeId(base + program.node.0),
            work: program.work.map(|work| TaskWork {
                group: WorkGroup { set, ..work.group },
                ..work
            }),
            ..program
        }));
    }
    Ok(nodes)
}

/// The (source, row group) of every id.
fn winning_groups(ids: &[i64]) -> WcolResult<BTreeSet<(u16, u32)>> {
    ids.iter()
        .map(|&id| {
            row_position(id)
                .map(|position| (position.source, position.row_group))
                .ok_or_else(|| WcolError::from(format!("{id} is not a row id")))
        })
        .collect()
}

/// `columns` in order, cut into runs whose widths sum to at most `budget` and that `fits`
/// accepts. A column wider than `budget`, or that does not fit with its neighbours, is a run
/// of its own. `fits` is whether the scanner can hold the run's pages without squeezing the
/// arena below the footer's bound — the same check as a one-pass scan.
fn column_groups(
    columns: &[u32],
    width: impl Fn(u32) -> u64,
    budget: u64,
    mut fits: impl FnMut(&[u32]) -> WcolResult<bool>,
) -> WcolResult<Vec<Vec<u32>>> {
    let mut groups: Vec<Vec<u32>> = Vec::new();
    let mut used = 0u64;
    for &column in columns {
        let bytes = width(column);
        let joined = match groups.last_mut() {
            Some(group) if used.saturating_add(bytes) <= budget => {
                group.push(column);
                let fit = fits(group)?;
                if !fit {
                    group.pop();
                }
                fit
            }
            _ => false,
        };
        if joined {
            used += bytes;
        } else {
            groups.push(vec![column]);
            used = bytes;
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_predicate::CmpOp;

    #[test]
    fn column_groups_fill_the_budget_in_order() {
        let width = |column: u32| [10, 20, 5, 50, 1][column as usize];
        assert_eq!(
            column_groups(&[0, 1, 2, 3, 4], width, 35, |_| Ok(true)),
            Ok(vec![vec![0, 1, 2], vec![3], vec![4]])
        );
        assert_eq!(
            column_groups(&[0, 1, 2], width, 35, |group| Ok(group.len() < 2)),
            Ok(vec![vec![0], vec![1], vec![2]])
        );
        // A group the scanner cannot be sized for fails the read-back, and is no group apart.
        let failed = column_groups(&[0, 1], width, 35, |_| Err("no such column".into()));
        assert_eq!(failed.unwrap_err().as_str(), "no such column");
    }

    #[test]
    fn only_a_limited_scan_is_read_late() {
        let scan = scan_plan(
            "t",
            &[0, 1, 2],
            vec![Predicate::Compare {
                column: 2,
                op: CmpOp::GtEq,
                value: Literal::Int(0),
            }],
            vec![0, 1, 2],
        );
        let sorted = WcolLogicalPlan {
            sort: vec![SortKey {
                target: SortTarget::Column(1),
                order: KeyOrder::ASCENDING,
            }],
            ..scan.clone()
        };
        let topk = WcolLogicalPlan {
            limit: Some(Limit {
                skip: 0,
                fetch: Some(10),
            }),
            ..sorted.clone()
        };
        let query = limited_rows(&topk, 3).unwrap();
        assert_eq!(query.projection, vec![0, 1, 2]);
        assert_eq!(query.narrow, vec![1, 2]);
        assert!(limited_rows(&sorted, 3).is_none());
        assert!(limited_rows(&scan, 3).is_none());
        let unordered = WcolLogicalPlan {
            limit: topk.limit,
            ..scan
        };
        let query = limited_rows(&unordered, 3).unwrap();
        assert_eq!(query.narrow, vec![2]);
        assert!(query.pick().sort.is_empty(), "any rows do");
    }
}
