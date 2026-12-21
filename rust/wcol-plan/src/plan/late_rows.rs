//! Late materialization for a row top-k over wide rows (`SELECT * … ORDER BY … LIMIT k`).
//!
//! Decoding every selected column of a row group at once does not fit a node when the row
//! is wide. So the query runs as two ordinary row graphs:
//!
//! 1. The filter and sort columns pick the winners. The graph prints only their row ids, in
//!    result order.
//! 2. Scans read the `SELECT` list back for those ids only. Each scan reads a group of
//!    columns sized to fit a node, over the row groups that hold winners.
//!
//! The second graph's root puts the column groups' rows back together in the first graph's
//! order (`CoordinatorStep::RowsById`), then prints them or writes them as one Parquet file.

use std::collections::BTreeSet;

use crate::plan::column_types::check_read;
use crate::plan::execution_graph::{build_row_graph, row_root_program, ExecutionPlan, TaskWork};
use crate::plan::logical::{Body, Limit, WcolLogicalPlan};
use crate::plan::physical_plan::PhysicalPlannerConfig;
use crate::plan::query_dispatch::{
    likely_floor, lower_rows, node_programs, plan_sql, same_schema, scan_floor, scan_graph,
    scans_at_bounds, scans_whole, NodeProgram, Sql, Table,
};
use crate::plan::result::{export_columns_of, i64_column_values, row_result_columns};
use crate::plan::sql_parser::OutputItem;
use wcol_data::error::WcolResult;
use wcol_exec::program::row_id::{row_position, MAX_GROUP_ROWS, MAX_ROW_GROUPS, MAX_SOURCES};
use wcol_exec::program::types::{SortKey, SortTarget};
use wcol_exec::program::NodeId;
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_exec::tasks::finalise::json::{Print, ResultColumn};
use wcol_parquet::Plan;
use wcol_predicate::{Literal, Predicate};

/// Largest `OFFSET + LIMIT` read late: the second graph filters by a list of this many ids.
pub const LATE_MAX_ROWS: u64 = 1024;
/// Of the memory a host runs a read-back within, the share its scans' floors may take: it has
/// no reducers, only a root joining at most [`LATE_MAX_ROWS`] rows, which the eighth left holds.
const READ_BACK_SCAN_SHARE: f64 = 7.0 / 8.0;

/// Rows in a read-back scan's batches under the scanner, which holds a batch of every column it
/// reads. A read-back keeps at most [`LATE_MAX_ROWS`] rows, so a larger batch only holds more
/// of the rows it drops.
pub const READ_BACK_BATCH_ROWS: u32 = 4096;

/// Memory bounds that decide how a row top-k reads its printed columns late. It reads them
/// late when one pass does not fit the scanner whole (`query_dispatch::scans_whole`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LateRowsConfig {
    /// Uncompressed bytes per row group that one second-graph scan decodes. A larger column
    /// gets a scan of its own.
    pub group_bytes: u64,
}

impl Default for LateRowsConfig {
    fn default() -> Self {
        Self {
            group_bytes: 32 << 20,
        }
    }
}

/// A row top-k whose printed columns are worth reading late.
#[derive(Debug, PartialEq)]
struct LateQuery {
    table: String,
    predicates: Vec<Predicate>,
    keys: Vec<SortKey>,
    skip: u64,
    fetch: u64,
    /// The `SELECT` list's columns, each once, in order.
    projection: Vec<u32>,
    /// Columns the filter and sort read.
    narrow: Vec<u32>,
    row_id: u32,
}

/// The parts of a row query that keeps a prefix of its sorted rows, or `None` for any other.
fn row_topk(plan: &WcolLogicalPlan, row_id: u32) -> Option<LateQuery> {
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
    if plan.sort.is_empty() {
        return None;
    }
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

/// Whether `query` (`logical`) over `table` reads its printed columns late: a small top-k,
/// rows that fit a row id, and printed-only columns too large to decode with the filter.
fn worth_reading_late(
    query: &LateQuery,
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<bool> {
    let objects = table.objects;
    let wide: Vec<u32> = query
        .projection
        .iter()
        .copied()
        .filter(|column| !query.narrow.contains(column))
        .collect();
    let fits_ids = objects.len() as u64 <= u64::from(MAX_SOURCES)
        && objects.iter().all(|(_, footer)| {
            footer.chunks.iter().all(|chunk| {
                chunk.row_group < MAX_ROW_GROUPS
                    && footer.row_groups[chunk.row_group as usize] < MAX_GROUP_ROWS
            })
        });
    if query.skip.saturating_add(query.fetch) > LATE_MAX_ROWS || wide.is_empty() || !fits_ids {
        return Ok(false);
    }
    Ok(!scans_whole(logical, table, batch_rows, config)?)
}

/// Uncompressed bytes of `columns` in each row group of `footer` that `keep` accepts.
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
        *groups.entry(chunk.row_group).or_default() += chunk.pages.uncompressed;
    }
    groups.into_values()
}

/// A late query, its `SELECT` list and the table it reads.
type Late<'a> = (LateQuery, Vec<OutputItem>, Table<'a>);

/// The late query `sql` plans to over `objects`, or `None` when one pass reads it.
fn late_query<'a>(
    sql: Sql<'_>,
    objects: &'a [(&'a str, &'a Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Option<Late<'a>>> {
    let footer = same_schema(objects)?;
    let (logical, output) = plan_sql(sql, footer)?;
    check_read(&logical.columns, objects)?;
    let row_id = footer.leaves.len() as u32;
    let Some(query) = row_topk(&logical, row_id) else {
        return Ok(None);
    };
    let table = Table::new(&logical.table, objects)?;
    let late = worth_reading_late(&query, &logical, &table, batch_rows, config)?;
    Ok(late.then_some((query, output, table)))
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
            descending: false,
            nulls_first: false,
        };
        WcolLogicalPlan {
            sort: self.keys.iter().cloned().chain([by_position]).collect(),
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
/// that names the row-id column. `None` when `sql` reads its rows in one pass.
pub fn plan_late_pick<'s>(
    sql: impl Into<Sql<'s>>,
    objects: &[(&str, &Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Option<(ExecutionPlan, crate::plan::ScanPlan, Vec<ResultColumn>)>> {
    let Some((query, _, table)) = late_query(sql.into(), objects, batch_rows, config)? else {
        return Ok(None);
    };
    let plan = lower_rows(&query.pick(), &table, config.max_nodes, config)?;
    let columns = vec![ResultColumn {
        name: "__row_id".to_string(),
        column: query.row_id,
        print: Print::Plain,
    }];
    let exec = scan_graph(&plan, &table, batch_rows, config, &columns)?;
    Ok(Some((exec, plan, columns)))
}

/// Where a late read's root sends the rows it puts back together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LateOutput {
    /// Row frames, for a JSON answer.
    Rows,
    /// One Parquet file, its row groups at most `target_row_group_rows` rows.
    Parquet { target_row_group_rows: u32 },
}

/// The second graph of a late row query, under the query's result columns: scans that read
/// the `SELECT` list back for the row ids in `picked` (the first graph's row frames), one per
/// column group and row group holding a picked row, and a root that puts the rows back
/// together in the pick's order and sends them to `output`. With no rows picked the root
/// runs alone and sends an empty answer.
pub fn plan_late_read<'s>(
    sql: impl Into<Sql<'s>>,
    objects: &[(&str, &Plan)],
    picked: &[u8],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    output: LateOutput,
) -> WcolResult<(ExecutionPlan, Vec<ResultColumn>)> {
    let (query, items, table) = late_query(sql.into(), objects, batch_rows, config)?
        .ok_or("this query does not read its rows late")?;
    let columns = row_result_columns(&items)?;
    let ids = i64_column_values(picked, query.row_id)?;
    let nodes = read_back_scans(&query, objects, &ids, batch_rows, config)?;
    let mut steps = vec![
        CoordinatorStep::RowsById {
            row_id: query.row_id,
            ids,
        },
        CoordinatorStep::Project(query.projection.clone()),
    ];
    if let LateOutput::Parquet {
        target_row_group_rows,
    } = output
    {
        steps.push(CoordinatorStep::Parquet {
            target_row_group_rows,
            columns: export_columns_of(&query.projection, &table.catalog)?,
        });
    }
    let root = row_root_program(nodes.len() as u32, steps);
    Ok((build_row_graph(nodes, root, config)?, columns))
}

/// The scans that read `query`'s `SELECT` list back for the rows `ids` names: one per column
/// group and row group holding one, in slots of their own. None when `ids` is empty.
fn read_back_scans(
    query: &LateQuery,
    objects: &[(&str, &Plan)],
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
        reads_ahead: None,
        ..config.clone()
    };
    let read_back_rows = batch_rows.min(READ_BACK_BATCH_ROWS);
    let winners = winning_groups(ids)?;
    let narrowed: Vec<Plan> = objects
        .iter()
        .enumerate()
        .map(|(source, (_, footer))| Plan {
            rows: footer.rows,
            leaves: footer.leaves.clone(),
            row_groups: footer.row_groups.clone(),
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
    let narrowed: Vec<(&str, &Plan)> = objects
        .iter()
        .zip(&narrowed)
        .map(|((id, _), footer)| (*id, footer))
        .collect();
    let width = |column: u32| {
        narrowed
            .iter()
            .flat_map(|(_, footer)| group_bytes(footer, std::slice::from_ref(&column), |_| true))
            .max()
            .unwrap_or(0)
    };
    let table = Table::new(&query.table, &narrowed)?;
    let groups = column_groups(
        &query.projection,
        width,
        config.late_rows.group_bytes,
        |group| {
            let logical = query.read_back(group, ids);
            scans_whole(&logical, &table, read_back_rows, config).unwrap_or(false)
        },
    );
    // The job's scan budget, shared by the column groups: each group spreads its winning row
    // groups over its share, so no scan decodes every row group holding a pick.
    let share = (config.max_nodes / groups.len().max(1) as u32).max(1);
    let holders = (winners.len() as u32).clamp(1, share);
    let mut group_config = config.clone();
    group_config.max_nodes = holders;
    let plans = groups
        .iter()
        .map(|group| lower_rows(&query.read_back(group, ids), &table, holders, &group_config))
        .collect::<WcolResult<Vec<_>>>()?;
    let programs = |memory: &dyn Fn(usize) -> Option<usize>| {
        let mut group_config = group_config.clone();
        plans
            .iter()
            .enumerate()
            .map(|(index, plan)| {
                group_config.scans_memory = memory(index);
                node_programs(plan, &table, read_back_rows, &group_config)
            })
            .collect::<WcolResult<Vec<_>>>()
    };
    // And the scans' memory, `READ_BACK_SCAN_SHARE` of the graph's: evenly, then, where that
    // leaves some groups' scans short of their footer bounds, by need. A group at its bounds keeps
    // what its scans were planned in, as a file whose writer made a page a chunk needs its bounds;
    // the others share the rest in proportion to what their scans likely need (`likely_floor`):
    // one text column needs a fraction of what thirty small ones do.
    let scans_memory = config
        .memory
        .map(|memory| (memory as f64 * READ_BACK_SCAN_SHARE) as usize);
    let even = scans_memory.map(|memory| memory / plans.len().max(1));
    let mut planned = programs(&|_| even)?;
    let needs: Option<Vec<Need>> = planned.iter().map(|nodes| need(nodes)).collect();
    if let (Some(memory), Some(needs)) = (scans_memory, needs) {
        let kept: usize = needs.iter().map(Need::kept).sum();
        let likely: usize = needs.iter().map(Need::likely).sum();
        if likely > 0 && kept < memory {
            let rest = (memory - kept) as u128;
            let share = |index: usize| match needs[index] {
                Need::Kept(bytes) => Some(bytes),
                Need::Likely(bytes) => Some((rest * bytes as u128 / likely as u128) as usize),
            };
            planned = programs(&share)?;
        }
    }
    let mut nodes: Vec<NodeProgram> = Vec::new();
    for (index, programs) in planned.into_iter().enumerate() {
        // Every group plans nodes from 0: shift them so each scan has its own slot. Its scans
        // balance among themselves only: another group's units are not in their catalog.
        let base = nodes.len() as u32;
        nodes.extend(programs.into_iter().map(|program| NodeProgram {
            node: NodeId(base + program.node.0),
            work: program.work.map(|work| TaskWork {
                group: ((index as u32) << 16) | work.group,
                ..work
            }),
            ..program
        }));
    }
    Ok(nodes)
}

/// What a read-back column group's scans need of the scans' memory.
enum Need {
    /// At their footer bounds: the memory they were planned in, which plans them alike.
    Kept(usize),
    /// Short of them: their floors with the scanner at its likely needs.
    Likely(usize),
}

impl Need {
    fn kept(&self) -> usize {
        match self {
            Need::Kept(bytes) => *bytes,
            Need::Likely(_) => 0,
        }
    }

    fn likely(&self) -> usize {
        match self {
            Need::Kept(_) => 0,
            Need::Likely(bytes) => *bytes,
        }
    }
}

/// What a group's scans, planned in an even share, need of it; `None` if the scanner cannot
/// size one. Each scan of a group gets an even part of its memory, so scans at their bounds
/// are planned alike in as many parts of their largest floor.
fn need(nodes: &[NodeProgram]) -> Option<Need> {
    if nodes.iter().all(|node| scans_at_bounds(&node.program)) {
        let most = nodes.iter().map(|node| scan_floor(&node.program)).max()?;
        return Some(Need::Kept(most.saturating_mul(nodes.len())));
    }
    (nodes.iter())
        .map(|node| likely_floor(&node.program))
        .sum::<Option<usize>>()
        .map(Need::Likely)
}

/// The (source, row group) of every id.
fn winning_groups(ids: &[i64]) -> Result<BTreeSet<(u16, u32)>, String> {
    ids.iter()
        .map(|&id| {
            row_position(id)
                .map(|position| (position.source, position.row_group))
                .ok_or_else(|| format!("{id} is not a row id"))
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
    mut fits: impl FnMut(&[u32]) -> bool,
) -> Vec<Vec<u32>> {
    let mut groups: Vec<Vec<u32>> = Vec::new();
    let mut used = 0u64;
    for &column in columns {
        let bytes = width(column);
        let join = groups.last().is_some_and(|group| {
            if used.saturating_add(bytes) > budget {
                return false;
            }
            let mut trial = group.clone();
            trial.push(column);
            fits(&trial)
        });
        if join {
            groups.last_mut().expect("join").push(column);
            used += bytes;
        } else {
            groups.push(vec![column]);
            used = bytes;
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_predicate::CmpOp;

    #[test]
    fn column_groups_fill_the_budget_in_order() {
        let width = |column: u32| [10, 20, 5, 50, 1][column as usize];
        assert_eq!(
            column_groups(&[0, 1, 2, 3, 4], width, 35, |_| true),
            vec![vec![0, 1, 2], vec![3], vec![4]]
        );
        assert_eq!(
            column_groups(&[0, 1, 2], width, 35, |group| group.len() < 2),
            vec![vec![0], vec![1], vec![2]]
        );
    }

    #[test]
    fn only_a_sorted_limited_scan_is_a_row_topk() {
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
                descending: false,
                nulls_first: false,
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
        let query = row_topk(&topk, 3).unwrap();
        assert_eq!(query.projection, vec![0, 1, 2]);
        assert_eq!(query.narrow, vec![1, 2]);
        assert!(row_topk(&sorted, 3).is_none());
        assert!(row_topk(&scan, 3).is_none());
    }
}
